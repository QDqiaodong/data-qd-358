"""Tests for durable live capture (W/K) and sealed replay (H/R).

Each test drives the real service over raw loopback sockets.  Restart tests
use the same --replay-dir and verify acknowledged state and whole-operation
atomicity of a write whose reply was never read.
"""
import json
import os
import signal
from pathlib import Path
import socket
import struct
import tempfile
import threading
import time
import unittest

import replay
from monitor import FRAME, packet, STEREO
from session import install, launch, listen_port, stop

BLOCK_FRAMES = 256
PCM_SIZE = BLOCK_FRAMES * STEREO.size


class RpcClient:
    def __init__(self, port, timeout=5):
        self.sock = socket.create_connection(('127.0.0.1', port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.reader = self.sock.makefile('rb')

    def call(self, content):
        self.sock.sendall(packet(content))
        return self.read_reply()

    def read_reply(self):
        prefix = self.reader.read(4)
        if not prefix:
            raise ConnectionError('monitor closed')
        length, = struct.unpack('>I', prefix)
        body = self.reader.read(length)
        if len(body) != length:
            raise ConnectionError('truncated reply')
        return body

    def send(self, content):
        self.sock.sendall(packet(content))

    def close(self):
        try:
            self.reader.close()
        except OSError:
            pass
        self.sock.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def mixed(flag, left, right, voice, percent):
    gain = percent if flag else 100
    pair = (max(-32768, min(32767, voice + left * gain // 100)),
            max(-32768, min(32767, voice + right * gain // 100)))
    return pair


def w_request(block, flag=1, left=1000, right=-1000, voice=2000):
    body = b''.join(FRAME.pack(left, right, voice) for _ in range(BLOCK_FRAMES))
    return b'W' + struct.pack('>I', block) + bytes([flag]) + body


def k_request(watermark):
    return b'K' + struct.pack('>I', watermark)


def h_request(start, count):
    return b'H' + struct.pack('>II', start, count)


def parse_r(reply):
    assert reply[:1] == b'R', reply
    block, revision = struct.unpack('>II', reply[1:9])
    marker = reply[9]
    samples = list(STEREO.iter_unpack(reply[10:]))
    return block, revision, marker, samples


def replay_pcm(flag, left, right, voice, percent=25):
    return [mixed(flag, left, right, voice, percent)] * BLOCK_FRAMES


class ServiceFixture:
    """One profile directory, optionally one replay directory, re-launchable."""

    def __init__(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.profile = Path(self.tmp.name) / 'profile.json'
        self.replay_dir = Path(self.tmp.name) / 'replay'
        install(self.profile, 1, 25)
        self.proc = None
        self.port = None

    def start(self, replay_enabled=True, revision=1, gain=25):
        if revision != 1 or gain != 25:
            install(self.profile, revision, gain)
        self.stop()
        self.proc = launch(self.profile,
                           self.replay_dir if replay_enabled else None)
        self.port = listen_port(self.proc)
        return self.port

    def kill(self):
        self.proc.kill()
        self.proc.wait()

    def stop(self):
        if self.proc is not None:
            try:
                stop(self.proc)
            finally:
                self.proc.stdout.close()
                self.proc = None

    def close(self):
        self.stop()
        self.tmp.cleanup()

    def client(self, timeout=5):
        return RpcClient(self.port, timeout)

    def disk_usage(self):
        if not self.replay_dir.exists():
            return 0
        return sum(path.stat().st_size for path in self.replay_dir.iterdir())


class ReplayFixtureMixin(unittest.TestCase):
    def setUp(self):
        self.f = ServiceFixture()
        self.addCleanup(self.f.close)
        self.f.start()


class ProtocolTests(ReplayFixtureMixin):
    def test_disabled_replies_state(self):
        self.f.stop()
        self.f.start(replay_enabled=False)
        with self.f.client() as c:
            self.assertEqual(c.call(w_request(0)), b'!state')
            self.assertEqual(c.call(k_request(1)), b'!state')
            self.assertEqual(c.call(h_request(0, 1)), b'!state')
            self.assertEqual(c.call(b'R'), b'!state')

    def test_initial_buffered_silence_and_retry_across_hot_reload(self):
        with self.f.client() as c:
            # Block 1 is a genuine silent capture (speech flag 0, all zeros).
            self.assertEqual(c.call(w_request(1, flag=0, left=0, right=0, voice=0)),
                             b'W' + struct.pack('>I', 1))
            # Block 0 has non-zero input, mixed with revision 1 / 25%.
            self.assertEqual(c.call(w_request(0)), b'W' + struct.pack('>I', 1))
            install(self.f.profile, 2, 50)
            self.f.proc.send_signal(signal.SIGHUP)
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                status = json.loads(c.call(b'S')[1:])
                if status['revision'] == 2:
                    break
                time.sleep(0.01)
            else:
                self.fail('reload did not apply')
            # A retry with identical input returns the first accepted revision
            # and keeps the originally mixed PCM.
            self.assertEqual(c.call(w_request(0)), b'W' + struct.pack('>I', 1))
            self.assertEqual(c.call(w_request(0, flag=1, left=5, right=5, voice=5)),
                             b'!conflict')
            self.assertEqual(c.call(w_request(2048)), b'!range')

            self.assertEqual(c.call(h_request(0, 512)),
                             b'H' + struct.pack('>I', 512))
            self.assertEqual(c.call(b'R'), b'!pending')  # watermark still 0
            self.assertEqual(c.call(h_request(0, 512)), b'!busy')

        with self.f.client() as c:
            self.assertEqual(c.call(b'R'), b'!state')  # no cursor here
            self.assertEqual(c.call(k_request(2)), b'K' + struct.pack('>I', 2))
            self.assertEqual(c.call(k_request(2)), b'K' + struct.pack('>I', 2))
            self.assertEqual(c.call(k_request(1)), b'!range')
            self.assertEqual(c.call(k_request(131)), b'!range')
            self.assertEqual(c.call(k_request(3)), b'K' + struct.pack('>I', 3))

        with self.f.client() as owner:
            self.assertEqual(owner.call(h_request(0, 3)), b'H' + struct.pack('>I', 3))
            block, revision, marker, samples = parse_r(owner.call(b'R'))
            self.assertEqual((block, revision, marker), (0, 1, 1))
            self.assertEqual(samples, replay_pcm(1, 1000, -1000, 2000, 25))
            block, revision, marker, samples = parse_r(owner.call(b'R'))
            self.assertEqual((block, revision, marker), (1, 1, 1))
            self.assertEqual(samples, [(0, 0)] * BLOCK_FRAMES)  # recorded silence
            block, revision, marker, samples = parse_r(owner.call(b'R'))
            self.assertEqual((block, revision, marker), (2, 0, 0))
            self.assertEqual(samples, [(0, 0)] * BLOCK_FRAMES)  # missing segment
            self.assertEqual(owner.call(b'R'), b'!end')
            self.assertEqual(owner.call(b'R'), b'!state')
            # !end released the service-wide cursor.
            with self.f.client() as other:
                self.assertEqual(other.call(h_request(0, 1)),
                                 b'H' + struct.pack('>I', 1))
                self.assertEqual(parse_r(other.call(b'R'))[0], 0)
                # The owner still holds no cursor; only the other one is busy.
                self.assertEqual(owner.call(h_request(0, 1)), b'!busy')

    def test_replay_range_and_connection_release(self):
        with self.f.client() as c:
            self.assertEqual(c.call(k_request(2)), b'K' + struct.pack('>I', 2))
            for start, count in ((3, 1), (0, 0), (0, 513)):
                self.assertEqual(c.call(h_request(start, count)), b'!range')
            self.assertEqual(c.call(h_request(0xffffffff, 1)), b'!range')
            self.assertEqual(c.call(b'H\x00'), b'!range')

        with self.f.client() as owner:
            self.assertEqual(owner.call(h_request(2, 1)),
                             b'H' + struct.pack('>I', 3))  # start == watermark
            self.assertEqual(owner.call(b'R'), b'!pending')
        # Disconnect released the cursor even with a pending read.
        with self.f.client() as next_conn:
            self.assertEqual(next_conn.call(h_request(0, 1)),
                             b'H' + struct.pack('>I', 1))
            self.assertEqual(next_conn.call(b'R')[:1], b'R')

    def test_w_k_race_resolves_by_reply(self):
        with self.f.client() as writer, self.f.client() as sealer:
            self.assertEqual(writer.call(k_request(2)), b'K' + struct.pack('>I', 2))
            self.assertEqual(writer.call(w_request(3)), b'W' + struct.pack('>I', 1))
            self.assertEqual(sealer.call(k_request(4)), b'K' + struct.pack('>I', 4))
            # A late write below the committed watermark is rejected.
            self.assertEqual(writer.call(w_request(3)), b'!range')
            self.assertEqual(writer.call(w_request(4)), b'W' + struct.pack('>I', 1))
            self.assertEqual(sealer.call(k_request(5)), b'K' + struct.pack('>I', 5))
        with self.f.client() as reader:
            self.assertEqual(reader.call(h_request(0, 6)),
                             b'H' + struct.pack('>I', 6))
            for _ in range(3):
                self.assertEqual(parse_r(reader.call(b'R'))[1:3], (0, 0))
            block, revision, marker, samples = parse_r(reader.call(b'R'))
            self.assertEqual((block, revision, marker), (3, 1, 1))
            self.assertEqual(samples, replay_pcm(1, 1000, -1000, 2000))
            block, revision, marker, samples = parse_r(reader.call(b'R'))
            self.assertEqual((block, revision, marker), (4, 1, 1))
            self.assertEqual(samples, replay_pcm(1, 1000, -1000, 2000))
            self.assertEqual(reader.call(b'R'), b'!pending')  # block 5 unsealed

    def test_racing_w_and_k_never_half_record(self):
        for attempt in range(6):
            with self.f.client() as w, self.f.client() as k:
                result = {}

                def do_write():
                    result['w'] = w.call(w_request(0))
                thread = threading.Thread(target=do_write)
                thread.start()
                reply = k.call(k_request(1))
                thread.join()
                self.assertEqual(reply, b'K' + struct.pack('>I', 1))
                accepted = result['w'] == b'W' + struct.pack('>I', 1)
                self.assertIn(result['w'], (b'W' + struct.pack('>I', 1), b'!range'))
                with self.f.client() as r:
                    self.assertEqual(r.call(h_request(0, 1)),
                                     b'H' + struct.pack('>I', 1))
                    block, revision, marker, samples = parse_r(r.call(b'R'))
                    self.assertEqual(block, 0)
                    self.assertEqual(marker, 1 if accepted else 0)
                    if accepted:
                        self.assertEqual(revision, 1)
                        self.assertEqual(samples, replay_pcm(1, 1000, -1000, 2000))
                    else:
                        self.assertEqual(revision, 0)
                        self.assertEqual(samples, [(0, 0)] * BLOCK_FRAMES)
                    self.assertEqual(r.call(b'R'), b'!end')
            self.f.stop()
            self.f = ServiceFixture()
            self.addCleanup(self.f.close)
            self.f.start()

    def test_replay_survives_ring_reuse_and_retention_advance(self):
        with self.f.client() as c:
            for block, voice in ((0, 2000), (1, 0), (2, 2000), (3, 2000), (4, 4000)):
                self.assertEqual(c.call(w_request(block, voice=voice)),
                                 b'W' + struct.pack('>I', 1))
            self.assertEqual(c.call(k_request(5)), b'K' + struct.pack('>I', 5))
            self.assertEqual(c.call(h_request(0, 512)),
                             b'H' + struct.pack('>I', 512))
            for _ in range(4):  # leave block 4 unread
                self.assertEqual(parse_r(c.call(b'R'))[0] in (0, 1, 2, 3), True)
            # Keep writing near the end and seal far past the retention window.
            for block in range(2048, 2052):
                self.assertEqual(c.call(w_request(block)), b'W' + struct.pack('>I', 1))
            watermark = 5
            while watermark < 2053:
                step = min(128, 2053 - watermark)
                self.assertEqual(c.call(k_request(watermark + step)),
                                 b'K' + struct.pack('>I', watermark + step))
                watermark += step
            # Block 4100 lands in the same slot as block 4.
            self.assertEqual(c.call(w_request(4100)), b'W' + struct.pack('>I', 1))
            block, revision, marker, samples = parse_r(c.call(b'R'))
            self.assertEqual((block, revision, marker), (4, 1, 1))
            self.assertEqual(samples, replay_pcm(1, 1000, -1000, 4000))
            rest = [parse_r(c.call(b'R')) for _ in range(512 - 5)]
            self.assertEqual([r[0] for r in rest], list(range(5, 512)))
            self.assertEqual([r[1:3] for r in rest], [(0, 0)] * 507)
            self.assertEqual(c.call(b'R'), b'!end')
        with self.f.client() as fresh:
            # Block 0 has left the retained range for a new replay, while the
            # original connection keeps reading its pinned start.
            self.assertEqual(fresh.call(h_request(0, 512)), b'!range')
            self.assertEqual(fresh.call(h_request(4, 1)), b'!range')
            self.assertEqual(fresh.call(h_request(5, 508)),
                             b'H' + struct.pack('>I', 513))
            block, revision, marker, samples = parse_r(fresh.call(b'R'))
            self.assertEqual((block, revision, marker), (5, 0, 0))
            block, revision, marker, samples = parse_r(fresh.call(b'R'))
            self.assertEqual((block, revision, marker), (6, 0, 0))
            for _ in range(513 - 7):
                self.assertEqual(parse_r(fresh.call(b'R'))[1:3], (0, 0))
            self.assertEqual(fresh.call(b'R'), b'!end')

    def test_acknowledged_state_survives_kill(self):
        with self.f.client() as c:
            self.assertEqual(c.call(w_request(0)), b'W' + struct.pack('>I', 1))
            self.assertEqual(c.call(w_request(1, flag=0, left=0, right=0, voice=0)),
                             b'W' + struct.pack('>I', 1))
            self.assertEqual(c.call(k_request(2)), b'K' + struct.pack('>I', 2))
        self.f.kill()
        self.f.start()
        with self.f.client() as c:
            self.assertEqual(c.call(h_request(0, 4)), b'H' + struct.pack('>I', 4))
            block, revision, marker, samples = parse_r(c.call(b'R'))
            self.assertEqual((block, revision, marker), (0, 1, 1))
            self.assertEqual(samples, replay_pcm(1, 1000, -1000, 2000))
            block, revision, marker, samples = parse_r(c.call(b'R'))
            self.assertEqual((block, revision, marker), (1, 1, 1))
            self.assertEqual(samples, [(0, 0)] * BLOCK_FRAMES)
            self.assertEqual(c.call(b'R'), b'!pending')  # block 2 is unsealed
            self.assertEqual(c.call(k_request(3)), b'K' + struct.pack('>I', 3))
            block, revision, marker, samples = parse_r(c.call(b'R'))
            self.assertEqual((block, revision, marker), (2, 0, 0))
            self.assertEqual(samples, [(0, 0)] * BLOCK_FRAMES)
            self.assertEqual(c.call(b'R'), b'!pending')
            self.assertEqual(c.call(k_request(3)), b'K' + struct.pack('>I', 3))

    def test_unread_reply_write_is_all_or_nothing_across_kill(self):
        for _ in range(3):
            self.f.stop()
            self.f.start()
            with self.f.client() as c:
                c.send(w_request(0, voice=7000))  # reply deliberately unread
                time.sleep(0.2)
                self.f.kill()
            self.f.start()
            with self.f.client() as c:
                self.assertEqual(c.call(k_request(1)), b'K' + struct.pack('>I', 1))
                self.assertEqual(c.call(h_request(0, 1)),
                                 b'H' + struct.pack('>I', 1))
                block, revision, marker, samples = parse_r(c.call(b'R'))
                self.assertEqual(block, 0)
                if marker == 1:
                    self.assertEqual(revision, 1)
                    self.assertEqual(samples, replay_pcm(1, 1000, -1000, 7000))
                else:
                    self.assertEqual(revision, 0)
                    self.assertEqual(samples, [(0, 0)] * BLOCK_FRAMES)
                self.assertEqual(c.call(b'R'), b'!end')

    @staticmethod
    def _io(handle):
        return {key.rstrip(':'): value
                for key, value in (line.split() for line in handle)}

    def test_files_and_io_budget(self):
        self.assertLessEqual(self.f.disk_usage(), 6 * 1024 * 1024)
        with open(f'/proc/{self.f.proc.pid}/io') as handle:
            io = self._io(handle)
        base = int(io['wchar'])
        with self.f.client() as c:
            self.assertEqual(c.call(w_request(0)), b'W' + struct.pack('>I', 1))
        with open(f'/proc/{self.f.proc.pid}/io') as handle:
            io = self._io(handle)
        self.assertLessEqual(int(io['wchar']) - base, 128 * 1024)
        base = int(io['wchar'])
        with self.f.client() as c:
            self.assertEqual(c.call(k_request(1)), b'K' + struct.pack('>I', 1))
        with open(f'/proc/{self.f.proc.pid}/io') as handle:
            io = self._io(handle)
        self.assertLessEqual(int(io['wchar']) - base, 128 * 1024)
        # Before any replay, the whole directory is one small fixed file.
        self.assertEqual([p.name for p in self.f.replay_dir.iterdir()],
                         ['capture.dat'])
        self.assertLessEqual(self.f.disk_usage(), 6 * 1024 * 1024)


class CaptureStoreUnitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.service = replay.ReplayService(self.tmp.name)

    def tearDown(self):
        self.service.close()

    def test_u32_window_upper_bound(self):
        self.service.watermark = 0xfffffffe
        payload = b''.join(FRAME.pack(1, 1, 1) for _ in range(BLOCK_FRAMES))
        self.assertEqual(self.service.write(0xfffffffe, 1, payload, 7, 25),
                         b'W' + struct.pack('>I', 7))
        self.assertEqual(self.service.write(0xffffffff, 1, payload, 7, 25),
                         b'W' + struct.pack('>I', 7))  # upper bound clamps at 2^32
        self.assertEqual(self.service.write(0xfffffffd, 1, payload, 7, 25),
                         b'!range')  # below the watermark
        self.assertEqual(self.service.commit(0xffffffff),
                         b'K' + struct.pack('>I', 0xffffffff))
        self.assertEqual(self.service.commit(0xffffffff),
                         b'K' + struct.pack('>I', 0xffffffff))
        self.assertEqual(self.service.commit(0x100000000), b'!range')

    def test_replay_end_must_fit_u32(self):
        self.service.watermark = 0xfffffffd
        payload = b''.join(FRAME.pack(1, 1, 1) for _ in range(BLOCK_FRAMES))
        self.assertEqual(self.service.write(0xfffffffd, 1, payload, 7, 25),
                         b'W' + struct.pack('>I', 7))
        self.assertEqual(self.service.commit(0xfffffffe),
                         b'K' + struct.pack('>I', 0xfffffffe))
        self.assertEqual(self.service.open(None, 0xfffffffd, 3), b'!range')
        self.assertEqual(self.service.open(None, 0xfffffffd, 2),
                         b'H' + struct.pack('>I', 0xffffffff))
        reply = self.service.read(None)
        self.assertEqual(reply[:9], b'R\xff\xff\xff\xfd\x00\x00\x00\x07')
        self.assertEqual(self.service.read(None), b'!pending')
        self.service.commit(0xffffffff)
        reply = self.service.read(None)  # block 0xfffffffe was never recorded
        self.assertEqual(reply[:9], b'R\xff\xff\xff\xfe\x00\x00\x00\x00')
        self.assertEqual(reply[9], 0)
        self.assertEqual(self.service.read(None), b'!end')
        self.assertEqual(self.service.read(None), b'!state')

    def test_stale_slot_is_missing_not_wrong_sound(self):
        payload = b''.join(FRAME.pack(11, -11, 22) for _ in range(BLOCK_FRAMES))
        self.assertEqual(self.service.write(0, 1, payload, 3, 25),
                         b'W' + struct.pack('>I', 3))
        # Advance until block 0 leaves the writable window, then write the
        # block one full ring later: same slot, old record must read as
        # missing rather than handing back the new sound.
        target = replay.SLOTS
        while self.service.watermark < target:
            step = min(replay.MAX_ADVANCE, target - self.service.watermark)
            target_now = self.service.watermark + step
            self.assertEqual(self.service.commit(target_now),
                             b'K' + struct.pack('>I', target_now))
        self.assertEqual(self.service.store.read(0)[0], 3)
        # Window is [SLOTS, SLOTS+2048): the old block's slot is writable.
        self.assertEqual(self.service.write(replay.SLOTS, 1, payload, 9, 80),
                         b'W' + struct.pack('>I', 9))
        self.assertEqual(self.service.store.read(replay.SLOTS)[0], 9)
        self.assertIsNone(self.service.store.read(0))

    def test_short_or_foreign_capture_file_is_rebuilt(self):
        path = os.path.join(self.tmp.name, 'capture.dat')
        with open(path, 'wb') as handle:
            handle.write(b'not a capture')
        service = replay.ReplayService(self.tmp.name)
        try:
            self.assertEqual(service.watermark, 0)
            self.assertEqual(os.path.getsize(path), replay.DATA_SIZE)
            payload = b''.join(FRAME.pack(1, 1, 1) for _ in range(BLOCK_FRAMES))
            self.assertEqual(service.write(0, 1, payload, 1, 25),
                             b'W' + struct.pack('>I', 1))
        finally:
            service.close()


if __name__ == '__main__':
    unittest.main()
