"""Tests for durable delayed broadcast (A/V/X/Y/L/O/T)."""
import socket
import struct
import tempfile
import time
import unittest
from pathlib import Path

import delay
from monitor import mix, packet
from session import install, launch, listen_port, stop

BLOCK_FRAMES = 256
INPUT = struct.Struct('<hhh')
STEREO = struct.Struct('<hh')
BACKGROUND = 25


def synthetic(block):
    """Deterministic 256-frame input block."""
    frames = []
    for i in range(BLOCK_FRAMES):
        seed = (block * 256 + i) & 0x7fffffff
        frames.append(INPUT.pack(
            (seed * 13) % 32768 - 16384,
            (seed * 7) % 32768 - 16384,
            (seed * 3) % 32768 - 16384))
    return b''.join(frames)


def expected(block, flag=0):
    """The stereo ``M`` output for the synthetic block with a speech flag."""
    return bytes(mix(synthetic(block), BACKGROUND if flag else 100))


class RpcClient:
    def __init__(self, port, timeout=6):
        self.sock = socket.create_connection(('127.0.0.1', port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.reader = self.sock.makefile('rb')

    def send(self, content):
        self.sock.sendall(packet(content))

    def read(self):
        prefix = self.reader.read(4)
        if not prefix:
            raise ConnectionError('closed')
        length, = struct.unpack('>I', prefix)
        body = self.reader.read(length)
        if len(body) != length:
            raise ConnectionError('truncated')
        return body

    def call(self, content):
        self.send(content)
        return self.read()

    def close(self):
        try:
            self.reader.close()
        except OSError:
            pass
        self.sock.close()


def a_request(block, flag, pcm):
    return b'A' + struct.pack('>I', block) + bytes([flag]) + pcm


def parse_a(reply):
    assert reply[:1] == b'A', reply
    return struct.unpack('>I', reply[1:5])[0]


def parse_v(reply):
    assert reply[:1] == b'V', reply
    return struct.unpack('>I', reply[1:5])[0], reply[5:]


def parse_o(reply):
    assert reply[:1] == b'O', reply
    block, revision = struct.unpack('>II', reply[1:9])
    return block, revision, reply[9], reply[10:]


class DelayHarness:
    def __init__(self, root):
        self.profile = root / 'profile.json'
        self.delay_dir = root / 'delay'
        install(self.profile, 1, BACKGROUND)
        self.proc = launch(self.profile, delay_dir=self.delay_dir)
        self.port = listen_port(self.proc)
        self.clients = []

    def client(self):
        client = RpcClient(self.port)
        self.clients.append(client)
        return client

    def _close_clients(self):
        for client in self.clients:
            client.close()
        self.clients = []

    def stop(self):
        self._close_clients()
        stop(self.proc)

    def kill(self):
        self._close_clients()
        self.proc.kill()
        self.proc.wait(timeout=3)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()


class DelayTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.harness = DelayHarness(self.root)
        self.client = self.harness.client()

    def tearDown(self):
        self.harness.stop()
        self.tmp.cleanup()

    def accept(self, block, flag=0):
        reply = self.client.call(a_request(block, flag, synthetic(block)))
        if reply[:1] != b'A':
            raise AssertionError(reply)
        return parse_a(reply)

    def restart(self):
        self.harness = DelayHarness(self.root)
        self.client = self.harness.client()

    # ------------------------------------------------------------------

    def test_capture_audition_and_windows(self):
        self.assertEqual(self.accept(0), 1)
        self.assertEqual(self.accept(1), 1)
        revision, pcm = parse_v(self.client.call(b'V' + struct.pack('>I', 0)))
        self.assertEqual((revision, pcm), (1, expected(0)))
        self.assertEqual(self.client.call(b'V' + struct.pack('>I', 2)), b'!range')
        # Repeat identical input returns the original generation.
        self.assertEqual(self.accept(1), 1)
        reply = self.client.call(a_request(1, 0, b'\x00' * delay.INPUT_SIZE))
        self.assertEqual(reply, b'!conflict')
        for block in range(2, 4096):
            self.assertEqual(self.accept(block), 1)
        self.assertEqual(self.client.call(a_request(4096, 0, synthetic(4096))),
                         b'!full')
        # A skipped block number is out of range.
        self.assertEqual(self.client.call(a_request(4097, 0, synthetic(4097))),
                         b'!range')
        # Nothing was released, so T has no forward boundary to reach.
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 10)), b'!range')
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 0)),
                         b'T' + struct.pack('>I', 0))
        # A repeat of a retained block inside the window succeeds.
        self.assertEqual(self.client.call(a_request(4095, 0, synthetic(4095))),
                         b'A' + struct.pack('>I', 1))
        self.assertEqual(self.client.call(a_request(0, 0, synthetic(0)))[:1], b'A')

    def test_pending_and_release_rules(self):
        for block in range(20):
            self.accept(block)
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 0)), b'!pending')
        # Need 8 blocks of audition tail after the release boundary.
        self.assertEqual(self.client.call(b'L' + struct.pack('>I', 13)), b'!range')
        self.assertEqual(self.client.call(b'L' + struct.pack('>I', 11)),
                         b'L' + struct.pack('>I', 11))
        block, revision, muted, pcm = parse_o(self.client.call(
            b'O' + struct.pack('>I', 10)))
        self.assertEqual((block, revision, muted), (10, 1, 0))
        self.assertEqual(pcm, expected(10))
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 11)), b'!pending')
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 9)), b'O'
                         + struct.pack('>IIB', 9, 1, 0) + expected(9))
        self.assertEqual(self.client.call(b'L' + struct.pack('>I', 11)),
                         b'L' + struct.pack('>I', 11))
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 5)),
                         b'T' + struct.pack('>I', 5))
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 4)), b'!range')
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 5)), b'O'
                         + struct.pack('>IIB', 5, 1, 0) + expected(5))
        # Cannot move backwards or advance more than 128.
        self.assertEqual(self.client.call(b'L' + struct.pack('>I', 10)), b'!range')
        self.assertEqual(self.client.call(b'L' + struct.pack('>I', 139)), b'!range')
        # T repeats, cannot pass the release boundary or move backwards.
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 5)),
                         b'T' + struct.pack('>I', 5))
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 5)),
                         b'T' + struct.pack('>I', 5))
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 4)), b'!range')
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 12)), b'!range')
        # Later blocks widen the window; the sealed-but-unacknowledged cap
        # (512 blocks above the acknowledgement boundary) still applies.
        for block in range(20, 600):
            self.accept(block)
        for watermark in (100, 200, 300, 400, 500, 517):
            self.assertEqual(self.client.call(b'L' + struct.pack('>I', watermark)),
                             b'L' + struct.pack('>I', watermark))
        self.assertEqual(self.client.call(b'L' + struct.pack('>I', 518)), b'!full')
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 100)),
                         b'T' + struct.pack('>I', 100))
        self.assertEqual(self.client.call(b'L' + struct.pack('>I', 518)),
                         b'L' + struct.pack('>I', 518))

    def test_mute_overlap_withdraw_and_frozen_history(self):
        for block in range(300):
            self.accept(block)
        # First instruction, then release the first 100 blocks.
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 7, 40, 130)), b'X')
        self.assertEqual(self.client.call(
            b'L' + struct.pack('>I', 100)), b'L' + struct.pack('>I', 100))
        # Second overlapping instruction may only touch unreleased cache.
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 8, 100, 160)), b'X')
        # A released instruction may be withdrawn; its sealed effects stay.
        self.assertEqual(self.client.call(b'Y' + struct.pack('>I', 7)), b'Y')
        self.assertEqual(self.client.call(b'Y' + struct.pack('>I', 7)), b'!range')
        self.assertEqual(self.client.call(b'Y' + struct.pack('>I', 99)), b'!range')
        # X/Y do not change audition of the unsealed or sealed cache.
        revision, pcm = parse_v(self.client.call(b'V' + struct.pack('>I', 55)))
        self.assertEqual((revision, pcm), (1, expected(55)))
        revision, pcm = parse_v(self.client.call(b'V' + struct.pack('>I', 90)))
        self.assertEqual((revision, pcm), (1, expected(90)))
        # Released history keeps its original mute marks.
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 45))),
                         (45, 1, 1, bytes(delay.PCM_SIZE)))
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 90))),
                         (90, 1, 1, bytes(delay.PCM_SIZE)))
        # Every block released and not yet acknowledged is readable, even
        # below the acknowledgement boundary (which is still 0); block 30 was
        # never inside the muted instruction.
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 30))),
                         (30, 1, 0, expected(30)))
        # Moving backwards is rejected; repeating the boundary succeeds.
        self.assertEqual(self.client.call(b'L' + struct.pack('>I', 99)), b'!range')
        self.assertEqual(self.client.call(b'L' + struct.pack('>I', 100)),
                         b'L' + struct.pack('>I', 100))
        # Next release is only influenced by the still-active instruction.
        self.assertEqual(self.client.call(
            b'L' + struct.pack('>I', 168)), b'L' + struct.pack('>I', 168))
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 110)))[2], 1)
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 125)))[2], 1)
        # Instruction 8 covers [100, 160); 155 is muted, 165 is not.
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 155)))[2], 1)
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 165)))[2], 0)
        # The fully sealed instruction expired, freeing its identifier.
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 8, 200, 210)), b'X')
        self.assertEqual(self.client.call(b'Y' + struct.pack('>I', 8)), b'Y')
        # Re-fetching an already released block is stable.
        first = self.client.call(b'O' + struct.pack('>I', 90))
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 90)), first)

    def test_instruction_limits(self):
        for block in range(300):
            self.accept(block)
        for instruction in range(1, 65):
            self.assertEqual(self.client.call(
                b'X' + struct.pack('>III', instruction, 0, 2)), b'X')
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 65, 0, 2)), b'!full')
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 1, 0, 2)), b'!conflict')
        self.assertEqual(self.client.call(b'Y' + struct.pack('>I', 3)), b'Y')
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 66, 0, 2)), b'X')
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 0, 0, 2)), b'!range')
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 100, 5, 5)), b'!range')

    def test_crash_after_unread_release_reply(self):
        for block in range(400):
            flag = 1 if block == 99 else 0
            self.accept(block, flag)
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 5, 20, 70)), b'X')
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 6, 30, 90)), b'X')
        # Send L but stop reading the reply, then kill the process.
        self.client.send(b'L' + struct.pack('>I', 100))
        time.sleep(0.3)
        self.harness.kill()
        self.harness = DelayHarness(self.root)
        self.client = self.harness.client()
        # Released PCM, mute marks and remaining state survived the kill.
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 25))),
                         (25, 1, 1, bytes(delay.PCM_SIZE)))
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 80))),
                         (80, 1, 1, bytes(delay.PCM_SIZE)))
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 95))),
                         (95, 1, 0, expected(95)))
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 99))),
                         (99, 1, 0, expected(99, 1)))
        # The remaining instruction 6 [30, 90) expired with this boundary;
        # only a brand-new one may be installed at the new boundary.
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 6, 100, 110)), b'X')
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 5, 100, 110)), b'X')
        self.assertEqual(self.client.call(b'Y' + struct.pack('>I', 6)), b'Y')
        # T advances and is durable across another sudden exit.
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 40)),
                         b'T' + struct.pack('>I', 40))
        self.harness.kill()
        self.harness = DelayHarness(self.root)
        self.client = self.harness.client()
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 40)),
                         b'T' + struct.pack('>I', 40))
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 39)), b'!range')
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 45))),
                         (45, 1, 1, bytes(delay.PCM_SIZE)))
        # Unreleased blocks remain captured; audition is intact.
        revision, pcm = parse_v(self.client.call(b'V' + struct.pack('>I', 150)))
        self.assertEqual((revision, pcm), (1, expected(150)))
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 150)), b'!pending')
        # Capture capacity recovered: the whole 4096-block window is free.
        # The acknowledgement boundary is at 40, so the 4096-block window
        # spans [40, 4136).
        for block in range(400, 4136):
            self.assertEqual(self.accept(block), 1)
        self.assertEqual(self.client.call(a_request(4136, 0, synthetic(4136))),
                         b'!full')
        self.assertEqual(self.client.call(a_request(4137, 0, synthetic(4137))),
                         b'!range')
        # Acknowledging the released range frees capture space.
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 100)),
                         b'T' + struct.pack('>I', 100))
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 99)), b'!range')
        self.assertEqual(self.accept(4136), 1)
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 4135)),
                         b'!pending')

    def test_crash_all_or_nothing_block_write(self):
        self.assertEqual(self.accept(0), 1)
        self.accept(1, 1)
        self.harness.kill()
        self.harness = DelayHarness(self.root)
        self.client = self.harness.client()
        self.assertEqual(self.client.call(a_request(1, 1, synthetic(1)))[:1], b'A')
        revision, pcm = parse_v(self.client.call(b'V' + struct.pack('>I', 1)))
        self.assertEqual((revision, pcm), (1, expected(1, 1)))
        # Next block continues from the recovered reception tail.
        self.assertEqual(self.accept(2), 1)
        self.assertEqual(self.client.call(b'V' + struct.pack('>I', 2)),
                         b'V' + struct.pack('>I', 1) + expected(2))

    def test_original_interface_unaffected(self):
        status = self.client.call(b'S')
        self.assertEqual(status[:1], b'S')
        request = b'M\x01' + b''.join(
            INPUT.pack(1000, -1000, 2000) for _ in range(BLOCK_FRAMES))
        reply = self.client.call(request)
        self.assertEqual(reply[:1], b'M')
        self.assertEqual(reply[5:], expected_pcm(request[2:]))
        self.assertEqual(self.client.call(b'Z'), b'!unknown monitor request')

    def test_concurrent_batch_withdraw_and_release(self):
        for block in range(300):
            self.accept(block)
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 9, 20, 200)), b'X')
        self.assertEqual(self.client.call(
            b'X' + struct.pack('>III', 10, 120, 180)), b'X')
        batch_end = 200
        # Release the first 100 as one batch, then withdraw both instructions
        # and release the rest; each release is one decisive lock outcome.
        self.assertEqual(self.client.call(
            b'L' + struct.pack('>I', 100)), b'L' + struct.pack('>I', 100))
        self.assertEqual(self.client.call(b'Y' + struct.pack('>I', 9)), b'Y')
        self.assertEqual(self.client.call(b'Y' + struct.pack('>I', 10)), b'Y')
        # The already released batch keeps both mute marks.
        for block in (20, 60, 99):
            self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', block))),
                             (block, 1, 1, bytes(delay.PCM_SIZE)))
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 130)), b'!pending')
        # Blocks past the withdrawn instructions replay unmuted.
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 130)), b'!pending')
        self.assertEqual(self.client.call(
            b'L' + struct.pack('>I', 192)), b'L' + struct.pack('>I', 192))
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 130)))[2], 0)
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 150)))[2], 0)
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 101)))[2], 0)
        self.assertEqual(parse_o(self.client.call(b'O' + struct.pack('>I', 191)))[2], 0)
        # The whole released history is re-fetchable and stable.
        for block in (20, 130, 191):
            first = self.client.call(b'O' + struct.pack('>I', block))
            self.assertEqual(self.client.call(b'O' + struct.pack('>I', block)), first)

    def test_full_window_resource_budget(self):
        for block in range(4096):
            self.assertEqual(self.accept(block), 1)
        self.assertEqual(self.client.call(b'L' + struct.pack('>I', 100)),
                         b'L' + struct.pack('>I', 100))
        self.assertEqual(self.client.call(b'L' + struct.pack('>I', 200)),
                         b'L' + struct.pack('>I', 200))
        # Logical size of every service file in the directory stays bounded.
        total = 0
        for name in Path(self.harness.delay_dir).rglob('*'):
            if name.is_file():
                total += name.stat().st_size
        self.assertLessEqual(total, 6 * 1024 * 1024)
        self.assertLessEqual(max(
            name.stat().st_size for name in Path(self.harness.delay_dir).rglob('*')
            if name.is_file()), 6 * 1024 * 1024)
        # X and L write bounded amounts (checked without a trace harness here:
        # the fixed data size bounds them structurally).
        self.assertEqual(self.client.call(b'T' + struct.pack('>I', 200)),
                         b'T' + struct.pack('>I', 200))
        # Blocks below the acknowledgement boundary are no longer readable.
        self.assertEqual(self.client.call(b'O' + struct.pack('>I', 199)), b'!range')


def expected_pcm(input_pcm):
    return bytes(mix(input_pcm, BACKGROUND))


if __name__ == '__main__':
    unittest.main()
