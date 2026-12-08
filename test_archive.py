"""Tests for revisioned archive import (B/D/F) and clipped-frame query (Q).

These launch the real monitor through the session fixture and use raw
loopback sockets with the same four-byte framing as production clients.
The heavy 3,000,000-frame and /proc resource checks live in the external
verification harness under /workspace/e2e.
"""
import socket
import struct
import unittest
import zlib

from session import monitoring, install, reload_until
from monitor import FRAME, packet


def gzip_member(data):
    compressor = zlib.compressobj(9, zlib.DEFLATED, 15 + 16)
    return compressor.compress(data) + compressor.flush()


def frame(marker, left, right, voice):
    return bytes([marker]) + FRAME.pack(left, right, voice)


def make_program(count, clip_at=None, gain_basis=25):
    """Deterministic frames; the optional clip frame clips only its left."""
    specs = []
    for i in range(count):
        specs.append((i & 1, 1000 + (i % 50), -1000 - (i % 50), 2000))
    if clip_at is not None:
        specs[clip_at] = (1, 32767, 0, 32767)  # L sum 40958; R is endpoint 32767
    raw = b''.join(frame(*s) for s in specs)
    return raw, specs


def oracle_segment(specs, hit, percent=25):
    start = max(0, hit - 8)
    end = min(len(specs), hit + 9)
    pairs = []
    for marker, left, right, voice in specs[start:end]:
        gain = percent if marker else 100
        ls = voice + left * gain // 100
        rs = voice + right * gain // 100
        pairs.append((max(-32768, min(32767, ls)),
                      max(-32768, min(32767, rs))))
    return start, pairs


class ArchiveClient:
    def __init__(self, port):
        self.sock = socket.create_connection(('127.0.0.1', port), timeout=5)
        self.sock.settimeout(5)
        self.reader = self.sock.makefile('rb')

    def call(self, content):
        self.sock.sendall(packet(content))
        prefix = self.reader.read(4)
        if not prefix:
            raise ConnectionError('closed')
        length, = struct.unpack('>I', prefix)
        body = self.reader.read(length)
        if len(body) != length:
            raise ConnectionError('truncated reply')
        return body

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


def publish(client, raw, sizes, count):
    blob = b''.join(
        gzip_member(raw[offset:offset + size])
        for offset, size in _offsets(sizes))
    b_reply = client.call(b'B' + struct.pack('>I', count))
    assert b_reply == b'B', b_reply
    for i in range(0, len(blob), 2047):
        d_reply = client.call(b'D' + blob[i:i + 2047])
        assert d_reply == b'D', d_reply
    return client.call(b'F')


def _offsets(sizes):
    offset = 0
    for size in sizes:
        yield offset, size
        offset += size


def parse_q(reply):
    assert reply[:1] == b'Q', reply
    revision, hit, segment_start = struct.unpack('>III', reply[1:13])
    samples = list(struct.iter_unpack('<hh', reply[13:]))
    return revision, hit, segment_start, samples


class ArchiveProtocolTests(unittest.TestCase):
    def test_q_empty_before_any_publish(self):
        with monitoring() as (_, _, _, port):
            with ArchiveClient(port) as c:
                self.assertEqual(c.call(b'Q' + struct.pack('>I', 0)), b'!empty')

    def test_publish_query_and_range_tokens(self):
        with monitoring() as (_, _, _, port):
            raw, specs = make_program(40, clip_at=12)
            with ArchiveClient(port) as up:
                reply = publish(up, raw, [len(raw)], 40)
                self.assertEqual(reply, b'F' + struct.pack('>I', 1))
            with ArchiveClient(port) as qc:
                reply = qc.call(b'Q' + struct.pack('>I', 0))
                rev, hit, seg_start, samples = parse_q(reply)
                self.assertEqual((rev, hit, seg_start), (1, 12, 4))
                expected_start, expected = oracle_segment(specs, 12)
                self.assertEqual(seg_start, expected_start)
                self.assertEqual(samples, expected)
                self.assertEqual(len(samples), 17)

                no_hit = b'Q' + struct.pack('>I', 1) + struct.pack('>I', 0xffffffff)
                self.assertEqual(qc.call(b'Q' + struct.pack('>I', 13)), no_hit)
                self.assertEqual(qc.call(b'Q' + struct.pack('>I', 40)), no_hit)
                self.assertEqual(qc.call(b'Q' + struct.pack('>I', 41)), b'!range')
                self.assertEqual(qc.call(b'Q' + struct.pack('>I', 0xffffffff)),
                                 b'!range')

    def test_cross_member_boundary_inside_clip_frame(self):
        # N=60 -> 420 bytes; boundary at 282 is inside frame 40 (bytes 280..286)
        # and splits its left sample (frame offset 2).
        raw, specs = make_program(60, clip_at=40)
        self.assertEqual(len(raw), 420)
        sizes = [282, 138]
        self.assertEqual(sum(sizes), len(raw))
        self.assertTrue(280 < 282 < 287)
        with monitoring() as (_, _, _, port):
            with ArchiveClient(port) as up:
                self.assertEqual(publish(up, raw, sizes, 60),
                                 b'F' + struct.pack('>I', 1))
            with ArchiveClient(port) as qc:
                rev, hit, seg_start, samples = parse_q(
                    qc.call(b'Q' + struct.pack('>I', 0)))
                self.assertEqual((rev, hit, seg_start), (1, 40, 32))
                _, expected = oracle_segment(specs, 40)
                self.assertEqual(samples, expected)
                self.assertEqual(samples[8], (32767, 32767))

    def test_busy_state_and_illegal_frames(self):
        with monitoring() as (_, _, _, port):
            with ArchiveClient(port) as c:
                for bad in (0, 3_000_001, 0xffffffff):
                    self.assertEqual(c.call(b'B' + struct.pack('>I', bad)),
                                     b'!archive')
                self.assertEqual(c.call(b'B' + b'\x00\x01'), b'!archive')
                self.assertEqual(c.call(b'Dx'), b'!state')
                self.assertEqual(c.call(b'F'), b'!state')

            with ArchiveClient(port) as owner:
                self.assertEqual(owner.call(b'B' + struct.pack('>I', 10)), b'B')
                with ArchiveClient(port) as other:
                    self.assertEqual(other.call(b'B' + struct.pack('>I', 10)),
                                     b'!busy')
                self.assertEqual(owner.call(b'B' + struct.pack('>I', 10)),
                                 b'!busy')
            # Owner disconnected -> the global slot is released.
            with ArchiveClient(port) as next_conn:
                self.assertEqual(next_conn.call(b'B' + struct.pack('>I', 7)), b'B')
                # No D and no members: empty stream is a bad archive.
                self.assertEqual(next_conn.call(b'F'), b'!archive')
                self.assertEqual(next_conn.call(b'Dx'), b'!state')
            with ArchiveClient(port) as qc:
                self.assertEqual(qc.call(b'Q' + struct.pack('>I', 0)), b'!empty')

    def test_bad_tail_keeps_published_archive(self):
        raw, specs = make_program(24, clip_at=7)
        with monitoring() as (proc, profile, client, port):
            with ArchiveClient(port) as up:
                self.assertEqual(publish(up, raw, [len(raw)], 24),
                                 b'F' + struct.pack('>I', 1))
            # Corrupt the final CRC trailer of a candidate.
            bad_raw, _ = make_program(400)
            bad_sizes = [len(bad_raw)]
            blob = bytearray(b''.join(
                gzip_member(bad_raw[o:o + s]) for o, s in _offsets(bad_sizes)))
            blob[-5] ^= 0xff
            with ArchiveClient(port) as bad:
                self.assertEqual(bad.call(b'B' + struct.pack('>I', 400)), b'B')
                for i in range(0, len(blob), 1500):
                    bad.call(b'D' + bytes(blob[i:i + 1500]))
                self.assertEqual(bad.call(b'F'), b'!archive')
            # The published small archive is still served, via the fixture's
            # original monitoring connection (Q on any connection).
            reply = client.exchange(b'Q' + struct.pack('>I', 0))
            rev, hit, seg_start, samples = parse_q(reply)
            self.assertEqual((rev, hit, seg_start), (1, 7, 0))
            _, expected = oracle_segment(specs, 7)
            self.assertEqual(samples, expected)

            # A live SIGHUP gain bump does not change the archive's frozen basis.
            install(profile, 2, 80)
            status = reload_until(proc, client, lambda s: s['revision'] == 2)
            self.assertEqual(status['pid'], proc.pid)
            revision, live_samples = client.samples(1)
            self.assertEqual(revision, 2)
            self.assertEqual(live_samples[0], (2800, 1200))
            with ArchiveClient(port) as qc:
                rev, hit, seg_start, samples = parse_q(
                    qc.call(b'Q' + struct.pack('>I', 0)))
                self.assertEqual(rev, 1)  # archive generation stays at B-time
                _, expected25 = oracle_segment(specs, 7, percent=25)
                self.assertEqual(samples, expected25)


if __name__ == '__main__':
    unittest.main()
