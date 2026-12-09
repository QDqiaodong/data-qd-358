"""Acceptance tests for online service version replacement (Z<name>).

Each test drives the real ``monitor.py`` subprocess with ``--upgrade-dir``
and a real candidate deployment (a copy of the service's sources in
``DIR/<name>/``), using raw TCP clients for the mandated acceptance walk.
"""
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

import replay
from monitor import FRAME, STEREO, mix, packet, receive
from session import install, launch, listen_port, stop

ROOT = Path(__file__).resolve().parent
BLOCK_FRAMES = 256
INPUT = struct.Struct('<hhh')
INPUT_SIZE = BLOCK_FRAMES * INPUT.size
PCM_SIZE = BLOCK_FRAMES * STEREO.size


def synthetic(seed, frames=BLOCK_FRAMES):
    out = bytearray()
    for i in range(frames):
        value = (seed * 131 + i * 3) & 0x7fffffff
        out.extend(INPUT.pack((value * 7) % 32768 - 16384,
                              (value * 11) % 32768 - 16384,
                              (value * 13) % 32768 - 16384))
    return bytes(out)


class Rpc:
    def __init__(self, port, timeout=6):
        self.sock = socket.create_connection(('127.0.0.1', port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.reader = None

    def send(self, body):
        self.sock.sendall(packet(body))

    def read(self, timeout=None):
        if timeout is not None:
            self.sock.settimeout(timeout)
        if self.reader is None:
            self.reader = self.sock.makefile('rb')
        body = receive(self.reader)
        if body is None:
            raise ConnectionError('connection closed')
        return body

    def call(self, body):
        self.send(body)
        return self.read()

    def status(self):
        reply = self.call(b'S')
        assert reply[:1] == b'S', reply
        return json.loads(reply[1:])

    def close(self):
        self.sock.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def install_candidate(root, name):
    """Deploy a healthy candidate: the service's own sources."""
    target = Path(root) / 'upgrade' / name
    target.mkdir(parents=True, exist_ok=True)
    for source in ('monitor.py', 'processor.py', 'replay.py', 'delay.py',
                   'handover.py'):
        shutil.copy(ROOT / source, target / source)
    return target


def install_broken(root, name):
    target = Path(root) / 'upgrade' / name
    target.mkdir(parents=True, exist_ok=True)
    (target / 'monitor.py').write_text(
        'import sys\nsys.exit(3)\n')
    return target


class Harness:
    def __init__(self, replay_dir=True, delay_dir=True):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.profile = self.root / 'profile.json'
        self.upgrade = self.root / 'upgrade'
        self.replay_dir = self.root / 'replay' if replay_dir else None
        self.delay_dir = self.root / 'delay' if delay_dir else None
        install(self.profile, 1, 25)
        self.proc = None
        self.port = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.kill()
        self.tmp.cleanup()

    def start(self):
        command = [sys.executable, '-B', str(ROOT / 'monitor.py'),
                   str(self.profile), '--upgrade-dir', str(self.upgrade)]
        if self.replay_dir is not None:
            command += ['--replay-dir', str(self.replay_dir)]
        if self.delay_dir is not None:
            command += ['--delay-dir', str(self.delay_dir)]
        self.proc = subprocess.Popen(command, stdout=subprocess.PIPE,
                                     text=True)
        self.port = listen_port(self.proc)
        return self.port

    def client(self, timeout=6):
        return Rpc(self.port, timeout)

    def kill(self):
        if self.proc is not None:
            try:
                stop(self.proc)
                self.proc.stdout.close()
            except (OSError, ValueError):
                pass
            self.proc = None

    def wait_pid(self, pid, gone=True, timeout=2.0):
        """Wait for a PID to disappear; reap the direct child so no zombie
        keeps its /proc entry alive."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc is not None and self.proc.pid == pid:
                self.proc.poll()
                if self.proc.returncode is not None:
                    return gone
            alive = Path(f'/proc/{pid}').exists()
            if (not alive) == gone:
                return True
            time.sleep(0.01)
        return False


class ProtocolTests(unittest.TestCase):
    def test_disabled_replies_state_but_bare_z_is_unknown(self):
        plain = tempfile.TemporaryDirectory()
        try:
            profile = Path(plain.name) / 'profile.json'
            install(profile, 1, 25)
            proc = launch(profile)
            port = listen_port(proc)
            with Rpc(port) as c:
                self.assertEqual(c.call(b'Zalpha'), b'!state')
                self.assertEqual(c.call(b'Z'), b'!unknown monitor request')
                self.assertEqual(c.status()['pid'], proc.pid)
            stop(proc)
        finally:
            plain.cleanup()

    def test_name_validation(self):
        with Harness() as h:
            h.start()
            with h.client() as c:
                self.assertEqual(c.call(b'Z'), b'!name')
                self.assertEqual(c.call(b'ZAlpha'), b'!name')
                self.assertEqual(c.call(b'Z' + b'a' * 17), b'!name')
                self.assertEqual(c.call(b'Za-b'), b'!name')
                self.assertEqual(c.call(b'Za_b'), b'!name')
                self.assertEqual(c.call(b'Zghost'), b'!upgrade')

    def test_busy_while_another_upgrade_is_pending(self):
        with Harness() as h:
            h.start()
            install_broken(h.root, 'slow')
            # A candidate that never answers READY: write it to sleep.
            (h.upgrade / 'slow' / 'monitor.py').write_text(
                'import time\ntime.sleep(10)\n')
            first = h.client()
            first.send(b'Zslow')
            time.sleep(0.15)
            with h.client() as other:
                reply = other.call(b'Zslow')
                self.assertEqual(reply, b'!busy')
            self.assertEqual(first.read(), b'!upgrade')
            first.close()


class HandoverTests(unittest.TestCase):
    def test_healthy_upgrade_keeps_port_and_connection(self):
        with Harness() as h:
            h.start()
            install_candidate(h.root, 'beta')
            old_pid = h.proc.pid
            with h.client() as c:
                self.assertEqual(c.status()['pid'], old_pid)
                c.send(b'Zbeta')
                reply = c.read()
                self.assertEqual(reply[:1], b'Z')
                new_pid, = struct.unpack('>I', reply[1:5])
                self.assertNotEqual(new_pid, old_pid)
                self.assertTrue(h.wait_pid(old_pid, gone=True, timeout=1.0))
                # Same connection: S now reports the replacement.
                status = c.status()
                self.assertEqual(status['pid'], new_pid)
                self.assertEqual(status['processor'], 'builtin')
                self.assertEqual(status['revision'], 1)
            # Same port accepts a brand new connection.
            with h.client() as c:
                self.assertEqual(c.status()['pid'], new_pid)
                samples = c.call(b'M\x01' + synthetic(1, 3))
                self.assertEqual(samples[:1], b'M')

    def test_failed_candidate_keeps_old_pid_working(self):
        with Harness() as h:
            h.start()
            install_broken(h.root, 'broken')
            old_pid = h.proc.pid
            with h.client() as c:
                reply = c.call(b'Zbroken')
                self.assertEqual(reply, b'!upgrade')
                self.assertEqual(c.status()['pid'], old_pid)
                self.assertEqual(c.call(b'M\x00' + synthetic(2, 3))[:1], b'M')
            self.assertTrue(Path(f'/proc/{old_pid}').exists())
            # A later healthy name can still be selected.
            install_candidate(h.root, 'beta')
            with h.client() as c:
                reply = c.call(b'Zbeta')
                self.assertEqual(reply[:1], b'Z')

    def test_candidate_deadline(self):
        with Harness() as h:
            h.start()
            (h.upgrade / 'sleepy').mkdir(parents=True)
            (h.upgrade / 'sleepy' / 'monitor.py').write_text(
                'import time\ntime.sleep(5)\n')
            with h.client() as c:
                started = time.monotonic()
                self.assertEqual(c.call(b'Zsleepy'), b'!upgrade')
                self.assertLess(time.monotonic() - started, 2.0)

    def test_controls_stay_fast_when_idle(self):
        with Harness() as h:
            h.start()
            with h.client() as control, h.client() as probe:
                started = time.perf_counter()
                reply = probe.call(b'S')
                self.assertLess(time.perf_counter() - started, 0.3)
                block = b'M\x01' + synthetic(3, 3)
                started = time.perf_counter()
                self.assertEqual(probe.call(block)[:1], b'M')
                self.assertLess(time.perf_counter() - started, 0.3)


class DurableHandoverTests(unittest.TestCase):
    def test_import_survives_failed_then_healthy_upgrade(self):
        import gzip
        frames = 64
        pcm = bytearray()
        for i in range(frames):
            pcm.append(1)
            pcm.extend(INPUT.pack((i * 40) % 32768 - 16384,
                                  (i * 11) % 32768 - 16384,
                                  (i * 7) % 32768 - 16384))
        blob = gzip.compress(bytes(pcm))
        with Harness() as h:
            h.start()
            install_broken(h.root, 'broken')
            install_candidate(h.root, 'beta')
            control = h.client()
            importer = h.client()
            self.assertEqual(importer.call(b'B' + struct.pack('>I', frames)),
                             b'B')
            self.assertEqual(importer.call(b'D' + blob), b'D')
            # A failed candidate leaves the import and the connection intact.
            self.assertEqual(control.call(b'Zbroken'), b'!upgrade')
            self.assertEqual(importer.call(b'D' + blob[:10]), b'D')
            self.assertEqual(importer.call(b'D' + blob[10:]), b'D')
            # Upgrading mid-import: the same connection finishes the import.
            old_pid = h.proc.pid
            reply = control.call(b'Zbeta')
            self.assertEqual(reply[:1], b'Z')
            self.assertTrue(h.wait_pid(old_pid, gone=True, timeout=1.0))
            done = importer.call(b'F')
            self.assertEqual(done, b'F' + struct.pack('>I', 1))
            query = importer.call(b'Q' + struct.pack('>I', 0))
            self.assertEqual(query[:1], b'Q')
            status = control.status()
            self.assertNotEqual(status['pid'], old_pid)
            control.close()
            importer.close()

    def test_capture_replay_delay_survive_upgrade(self):
        with Harness() as h:
            h.start()
            install_candidate(h.root, 'beta')
            with h.client() as c:
                for block in range(4):
                    request = (b'W' + struct.pack('>I', block) + b'\x01'
                               + synthetic(block))
                    self.assertEqual(c.call(request)[:1], b'W')
                self.assertEqual(c.call(b'K' + struct.pack('>I', 3)),
                                 b'K' + struct.pack('>I', 3))
                self.assertEqual(c.call(b'H' + struct.pack('>II', 0, 3)),
                                 b'H' + struct.pack('>I', 3))
                first = c.call(b'R')
                self.assertEqual(first[1:5], struct.pack('>I', 0))
                a = b'A' + struct.pack('>I', 0) + b'\x01' + synthetic(7)
                self.assertEqual(c.call(a)[:1], b'A')
                self.assertEqual(c.call(b'L' + struct.pack('>I', 1)),
                                 b'L' + struct.pack('>I', 1))
                released = c.call(b'O' + struct.pack('>I', 0))
                self.assertEqual(released[:1], b'O')
                reply = c.call(b'Zbeta')
                self.assertEqual(reply[:1], b'Z')
                # Same connection continues the replay from its cursor.
                second = c.call(b'R')
                self.assertEqual(second[1:5], struct.pack('>I', 1))
                # Released read is still readable after the handover.
                again = c.call(b'O' + struct.pack('>I', 0))
                self.assertEqual(again, released)


class ProcessCountTests(unittest.TestCase):
    def test_three_upgrades_leave_at_most_three_servers(self):
        with Harness(delay_dir=False) as h:
            h.start()
            for i, name in enumerate(('a', 'b', 'c')):
                install_candidate(h.root, name)
                with h.client() as c:
                    reply = c.call(('Z' + name).encode())
                    self.assertEqual(reply[:1], b'Z')
                    pid, = struct.unpack('>I', reply[1:5])
                    time.sleep(0.2)
                    status = c.status()
                    self.assertEqual(status['pid'], pid)
            time.sleep(2.0)
            servers = self.count_servers(h)
            self.assertLessEqual(servers, 3)

    @staticmethod
    def count_servers(h):
        # Every service started from this root's deployment or the repo.
        count = 0
        for entry in os.listdir('/proc'):
            if not entry.isdigit():
                continue
            try:
                with open(f'/proc/{entry}/cmdline', 'rb') as source:
                    line = source.read()
            except OSError:
                continue
            if b'monitor.py' in line and (str(h.profile).encode() in line
                                          or str(h.root).encode() in line):
                count += 1
        return count


if __name__ == '__main__':
    unittest.main(verbosity=2)
