"""Acceptance tests for monitor.publish_aircheck handover publishing.

The recorder streams are synthetic AC01 byte streams delivered through a
forward-only, short-reading wrapper (no seek, never a full-length read) so
the tests exercise the exact production constraints.
"""
import io
import os
from pathlib import Path
import struct
import tempfile
import threading
import tracemalloc
import unittest
import zlib

from monitor import publish_aircheck
from session import monitoring
from test_archive import ArchiveClient, make_program, parse_q, publish


def block_pcm(seed):
    """Deterministic 1024 bytes of stereo int16 LE; equal seeds compare equal."""
    frames = []
    for i in range(256):
        left = (seed * 7919 + i * 37) & 0xffff
        right = (seed * 104729 + i * 131) & 0xffff
        if left >= 0x8000:
            left -= 0x10000
        if right >= 0x8000:
            right -= 0x10000
        frames.append(struct.pack('<hh', left, right))
    return b''.join(frames)


def make_record(block, pcm, bad_crc=False):
    crc = zlib.crc32(struct.pack('>I', block) + pcm) & 0xffffffff
    if bad_crc:
        crc ^= 0xdeadbeef
    return b'P' + struct.pack('>H', 1028) + struct.pack('>I', block) + pcm \
        + struct.pack('>I', crc)


def make_stream(records, end=True, magic=b'AC01', trailing=b''):
    return magic + b''.join(records) + (b'E' if end else b'') + trailing


class ShortStream:
    """Binary stream that forbids seek and hands out at most a few bytes."""

    def __init__(self, blob, max_read=7):
        self._buf = io.BytesIO(blob)
        self.max_read = max_read
        self.bytes_read = 0

    def read(self, size=-1):
        if size is None or size < 0:
            size = len(self._buf.getvalue())
        size = min(size, self.max_read)
        chunk = self._buf.read(size)
        self.bytes_read += len(chunk)
        return chunk

    def seek(self, *args):
        raise AssertionError('recorder streams are not seekable')

    def seekable(self):
        return False


def read_wave(path, count):
    raw = Path(path).read_bytes()
    assert raw[:4] == b'RIFF' and raw[8:12] == b'WAVE'
    assert raw[12:16] == b'fmt '
    fmt_size, audio_format, channels, sample_rate, byte_rate, block_align, \
        bits = struct.unpack('<IHHIIHH', raw[16:36])
    assert (fmt_size, audio_format, channels, sample_rate,
            byte_rate, block_align, bits) == (16, 1, 2, 48000, 192000, 4, 16)
    assert raw[36:40] == b'data'
    data_size, = struct.unpack('<I', raw[40:44])
    assert data_size == count * 1024
    assert len(raw) == 44 + data_size
    return [raw[44 + i * 1024:44 + (i + 1) * 1024] for i in range(count)]


class ScratchWatcher:
    """Polls the combined logical size of scratch and staging files."""

    def __init__(self, scratch, staging_dir):
        self.scratch = scratch
        self.staging_dir = staging_dir
        self.peak = 0
        self._stop = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _total(self):
        total = 0
        for entry in os.scandir(self.scratch):
            if entry.is_file():
                total += entry.stat().st_size
        for entry in os.scandir(self.staging_dir):
            if entry.name.startswith('.aircheck-') and entry.is_file():
                total += entry.stat().st_size
        return total

    def _run(self):
        while not self._stop.wait(0.005):
            self.peak = max(self.peak, self._total())

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *args):
        self._stop.set()
        self.thread.join()
        self.peak = max(self.peak, self._total())


class AircheckTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.scratch = self.tmp / 'scratch'
        self.scratch.mkdir()
        self.destination = self.tmp / 'program.wav'

    def tearDown(self):
        self._tmp.cleanup()

    def assert_cleaned_up(self):
        self.assertEqual(list(os.scandir(self.scratch)), [])
        leftovers = [p.name for p in self.tmp.iterdir()
                     if p.name.startswith('.aircheck-')]
        self.assertEqual(leftovers, [])

    def test_full_delivery_uses_backup_only_inside_alignment(self):
        first, count = 100, 8
        main_pcm = {b: block_pcm(1000 + b) for b in range(first, first + count)}
        # Block 103 has a bad CRC and blocks 104/105 are missing from the
        # main recorder; a valid main record follows the faults so later
        # main testimony still counts.
        main_records = []
        for block in range(first, first + count):
            if block in (104, 105):
                continue
            main_records.append(make_record(block, main_pcm[block],
                                            bad_crc=(block == 103)))
        main_blob = make_stream(main_records)

        # Backup streams blocks in decreasing local order.  Local 99 is a
        # legal record but lies outside the approved segment: no testimony.
        # Local 52 -> program 102 (joint bridge), 53 -> 103 (bad main CRC),
        # 54 -> 104 (backup-only, unique PCM), 55 -> 105 (missing on main).
        backup_pcm_53 = block_pcm(5053)
        backup_pcm_54 = block_pcm(5054)
        backup_pcm_55 = block_pcm(5055)
        backup_blob = make_stream([
            make_record(99, block_pcm(9099)),
            make_record(56, main_pcm[106]),
            make_record(55, backup_pcm_55),
            make_record(54, backup_pcm_54),
            make_record(53, backup_pcm_53),
            make_record(52, main_pcm[102]),
        ])
        main_stream = ShortStream(main_blob)
        backup_stream = ShortStream(backup_blob)

        result = publish_aircheck(
            main_stream, backup_stream, self.destination, self.scratch,
            first, count, [(50, 57, 100)])
        self.assertEqual(result, ('ok', 3))
        self.assertEqual(main_stream.bytes_read, len(main_blob))
        self.assertEqual(backup_stream.bytes_read, len(backup_blob))

        blocks = read_wave(self.destination, count)
        for i, block in enumerate(range(first, first + count)):
            with self.subTest(block=block):
                if block == 103:
                    self.assertEqual(blocks[i], backup_pcm_53)
                elif block == 104:
                    self.assertEqual(blocks[i], backup_pcm_54)
                elif block == 105:
                    self.assertEqual(blocks[i], backup_pcm_55)
                else:
                    self.assertEqual(blocks[i], main_pcm[block])
        self.assert_cleaned_up()

    def test_splice_rejection_keeps_old_wave_while_all_pcm_present(self):
        first, count = 200, 6
        shared = {b: block_pcm(2000 + b) for b in range(first, first + count)}
        backup_only_pcm = {b: block_pcm(7000 + b) for b in (204, 205)}

        # First handover: the main recorder lacks blocks 204/205, which the
        # backup fills; joint blocks 202/203 bridge the main-only and
        # backup-only regions so delivery succeeds and becomes the old WAVE.
        main_records = [make_record(b, shared[b])
                        for b in range(first, first + count)
                        if b not in (204, 205)]
        backup_records = [
            make_record(b - 150, shared[b]) for b in (202, 203)
        ] + [
            make_record(b - 150, backup_only_pcm[b]) for b in (204, 205)
        ]
        backup_records.sort(key=lambda item: struct.unpack('>I', item[3:7])[0],
                            reverse=True)
        alignment = [(50, 55, 200)]
        result = publish_aircheck(
            ShortStream(make_stream(main_records)),
            ShortStream(make_stream(backup_records)),
            self.destination, self.scratch, first, count, alignment)
        self.assertEqual(result, ('ok', 2))
        old_bytes = self.destination.read_bytes()
        old_inode = self.destination.stat().st_ino

        # Remove the main recorder's evidence at joint block 202.  Every
        # block still has PCM, but main-only 201 now abuts backup-only 202.
        main_records2 = [r for r in main_records
                         if struct.unpack('>I', r[3:7])[0] != 202]
        result = publish_aircheck(
            ShortStream(make_stream(main_records2)),
            ShortStream(make_stream(backup_records)),
            self.destination, self.scratch, first, count, alignment)
        self.assertEqual(result, ('splice', 202))
        self.assertEqual(self.destination.read_bytes(), old_bytes)
        self.assertEqual(self.destination.stat().st_ino, old_inode)
        self.assert_cleaned_up()
        # All blocks were nevertheless complete in the rejected handover.
        blocks = read_wave(self.destination, count)
        self.assertEqual(blocks[2], shared[202])
        self.assertEqual(blocks[4], backup_only_pcm[204])

    def test_conflict_missing_and_truncated_end_reasons_and_old_wave(self):
        first, count = 300, 6
        main_pcm = {b: block_pcm(3000 + b) for b in range(first, first + count)}
        # Main is missing block 304.
        main_blob = make_stream([
            make_record(b, main_pcm[b])
            for b in range(first, first + count) if b != 304])

        # Block 301 disagrees with the main recorder; the backup stream is
        # complete and otherwise identical where the main has evidence.
        backup_records = []
        for b in range(first, first + count):
            if b == 301:
                pcm = block_pcm(9999)
            elif b == 304:
                pcm = block_pcm(8004)
            else:
                pcm = main_pcm[b]
            backup_records.append(make_record(b - 250, pcm))
        backup_records.reverse()
        backup_blob = make_stream(backup_records)

        # Seed a previously published WAVE.
        old_payload = b'previous broadcast wav'
        self.destination.write_bytes(old_payload)

        # Conflict at 301 is earlier than the missing block 304.
        result = publish_aircheck(
            ShortStream(main_blob), ShortStream(backup_blob),
            self.destination, self.scratch, first, count, [(50, 56, 300)])
        self.assertEqual(result, ('conflict', 301))
        self.assertEqual(self.destination.read_bytes(), old_payload)

        # Missing-only case: drop both the conflicting 301 testimony and the
        # backup record mapped to 304 (local 54), leaving block 304 with no
        # evidence on either recorder.
        peaceful = [r for r in backup_records
                    if struct.unpack('>I', r[3:7])[0] not in (51, 54)]
        result = publish_aircheck(
            ShortStream(main_blob), ShortStream(make_stream(peaceful)),
            self.destination, self.scratch, first, count, [(50, 56, 300)])
        self.assertEqual(result, ('missing', 304))
        self.assertEqual(self.destination.read_bytes(), old_payload)

        # A truncated backup end marker invalidates the whole backup stream
        # and outranks the re-acquisition findings.
        truncated = make_stream(backup_records, end=False)
        result = publish_aircheck(
            ShortStream(main_blob), ShortStream(truncated),
            self.destination, self.scratch, first, count, [(50, 56, 300)])
        self.assertEqual(result, ('stream', 'backup'))
        self.assertEqual(self.destination.read_bytes(), old_payload)

        # Both streams invalid: the main stream is reported first.
        result = publish_aircheck(
            ShortStream(b'XX01' + b''), ShortStream(truncated),
            self.destination, self.scratch, first, count, [(50, 56, 300)])
        self.assertEqual(result, ('stream', 'main'))
        self.assertEqual(self.destination.read_bytes(), old_payload)
        self.assert_cleaned_up()

    def test_failure_leaves_nonexistent_destination_absent(self):
        first, count = 400, 2
        # Both streams structurally valid but the backup carries no
        # testimony, so block 400 must be re-acquired.
        main_blob = make_stream([make_record(401, block_pcm(2))])
        backup_blob = make_stream([make_record(999, block_pcm(9))])
        self.assertFalse(self.destination.exists())
        result = publish_aircheck(
            ShortStream(main_blob), ShortStream(backup_blob),
            self.destination, self.scratch, first, count, [])
        self.assertEqual(result, ('missing', 400))
        self.assertFalse(self.destination.exists())
        self.assert_cleaned_up()

    def test_full_length_wave_ordering_resources_and_heap_budget(self):
        first, count = 1000, 8192
        last = first + count - 1
        gap_index = 100
        gap_block = first + gap_index

        main_records = [
            make_record(b, block_pcm(b))
            for b in range(first, last + 1) if b != gap_block]
        # Backup covers every block; identical PCM everywhere except the one
        # block the main recorder lacks, which is flanked by joint blocks.
        backup_records = [
            make_record(b + 40000, block_pcm(gap_block) if b == gap_block
                        else block_pcm(b))
            for b in range(first, last + 1)]
        backup_records.reverse()
        main_blob = make_stream(main_records)
        backup_blob = make_stream(backup_records)
        main_stream = ShortStream(main_blob, max_read=4096)
        backup_stream = ShortStream(backup_blob, max_read=4096)

        # Measure only heap allocated during the call; the synthetic input
        # blobs predate the call and are not charged against the budget.
        tracemalloc.start()
        baseline = tracemalloc.get_traced_memory()[0]
        with ScratchWatcher(self.scratch, self.tmp) as watcher:
            try:
                result = publish_aircheck(
                    main_stream, backup_stream, self.destination,
                    self.scratch, first, count,
                    [(41000, 41000 + count - 1, first)])
                peak = tracemalloc.get_traced_memory()[1]
            finally:
                tracemalloc.stop()

        self.assertEqual(result, ('ok', 1))
        self.assertLess(peak - baseline, 3 * 1024 * 1024)
        # The WAVE itself plus any staging never exceeds the 11 MiB budget.
        self.assertLessEqual(watcher.peak, 11 * 1024 * 1024)
        self.assertEqual(main_stream.bytes_read, len(main_blob))
        self.assertEqual(backup_stream.bytes_read, len(backup_blob))
        self.assert_cleaned_up()

        expected_size = 44 + count * 1024
        self.assertEqual(self.destination.stat().st_size, expected_size)
        blocks = read_wave(self.destination, count)
        for i, block in enumerate(range(first, last + 1)):
            with self.subTest(block=block):
                if block == gap_block:
                    self.assertEqual(blocks[i], block_pcm(gap_block))
                else:
                    self.assertEqual(blocks[i], block_pcm(block))

    def test_structural_stream_faults(self):
        first, count = 500, 3
        good = [make_record(500 + i, block_pcm(i)) for i in range(count)]
        good_backup = [make_record(600 - i, block_pcm(i)) for i in range(count)]
        alignment = [(598, 600, 500)]

        def call(main_blob, backup_blob, seg=alignment):
            return publish_aircheck(
                ShortStream(main_blob), ShortStream(backup_blob),
                self.destination, self.scratch, first, count, seg)

        self.assertEqual(call(make_stream(good, magic=b'AC02'),
                              make_stream(good_backup))[0], 'stream')
        # Unknown tag.
        self.assertEqual(call(b'AC01X', make_stream(good_backup)),
                         ('stream', 'main'))
        # Wrong payload length.
        bad_len = b'P' + struct.pack('>H', 1027) + b'\x00' * 1030
        self.assertEqual(call(b'AC01' + bad_len, make_stream(good_backup)),
                         ('stream', 'main'))
        # Truncated record body.
        self.assertEqual(call(b'AC01' + good[0][:-5], make_stream(good_backup)),
                         ('stream', 'main'))
        # Main order violation: equal block numbers.
        dup = good + [make_record(502, block_pcm(3))]
        self.assertEqual(call(make_stream(dup), make_stream(good_backup)),
                         ('stream', 'main'))
        # Backup order violation: local numbers increasing.
        ascending = list(reversed(good_backup))
        self.assertEqual(call(make_stream(good), make_stream(ascending)),
                         ('stream', 'backup'))
        # Bytes after the end marker.
        self.assertEqual(call(make_stream(good),
                              make_stream(good_backup, trailing=b'x')),
                         ('stream', 'backup'))
        # Over 8192 records.
        overflow = [make_record(i, block_pcm(i)) for i in range(8193)]
        self.assertEqual(call(make_stream(overflow), make_stream(good_backup)),
                         ('stream', 'main'))
        # A CRC-bad record alone does not invalidate the stream.  Put the
        # failure on the final block 502.  Backup local blocks run 502..500
        # in decreasing order and map onto program blocks 502..500, so each
        # local block carries the PCM of its same-numbered program block.
        # Only block 502 ends up backup-only; 501 is the joint splice bridge.
        crc_bad = [make_record(500, block_pcm(0)),
                   make_record(501, block_pcm(1)),
                   make_record(502, block_pcm(2), bad_crc=True)]
        good_backup_full = [
            make_record(502, block_pcm(2)),
            make_record(501, block_pcm(1)),
            make_record(500, block_pcm(0)),
        ]
        full_alignment = [(500, 502, 500)]
        self.assertEqual(call(make_stream(crc_bad),
                              make_stream(good_backup_full),
                              seg=full_alignment),
                         ('ok', 1))
        self.assert_cleaned_up()
        self.assert_cleaned_up()

    def test_invalid_arguments_raise_value_error(self):
        good = make_stream([make_record(0, block_pcm(0))])

        def call(first=0, count=1, alignment=None, scratch=None,
                 destination=None):
            return publish_aircheck(
                ShortStream(good), ShortStream(good),
                destination or self.destination,
                scratch if scratch is not None else self.scratch,
                first, count,
                [] if alignment is None else alignment)

        with self.assertRaises(ValueError):
            call(count=0)
        with self.assertRaises(ValueError):
            call(count=8193)
        with self.assertRaises(ValueError):
            call(first=1 << 32)
        with self.assertRaises(ValueError):
            call(first=0xffffffff, count=2)
        with self.assertRaises(ValueError):
            call(alignment=[(1, 2, 0, 3)])
        with self.assertRaises(ValueError):
            call(alignment=[(5, 2, 0)])
        with self.assertRaises(ValueError):
            call(alignment=[(1, 5, 0), (4, 9, 10)])  # overlapping backup sides
        with self.assertRaises(ValueError):
            call(alignment=[(1, 5, 0), (6, 9, 4)])   # overlapping program sides
        with self.assertRaises(ValueError):
            call(alignment=[(1, 5, True)])
        with self.assertRaises(ValueError):
            call(alignment='nope')
        with self.assertRaises(ValueError):
            call(alignment=[(i, i, i) for i in range(65)])

        missing_scratch = self.tmp / 'no-such-scratch'
        with self.assertRaises(ValueError):
            call(scratch=missing_scratch)
        scratch_file = self.tmp / 'scratch-file'
        scratch_file.write_bytes(b'x')
        with self.assertRaises(ValueError):
            call(scratch=scratch_file)
        with self.assertRaises(ValueError):
            call(destination=self.tmp / 'no-dir' / 'w.wav')

    def test_multiple_alignment_segments_and_joint_verification(self):
        first, count = 600, 8
        main_pcm = {b: block_pcm(6000 + b) for b in range(first, first + count)}
        # Main lacks 601 and 606; backup fills them via two separate segments.
        # Joint blocks 600/602 and 604/607 bridge each backup-only region.
        main_records = [make_record(b, main_pcm[b])
                        for b in range(first, first + count)
                        if b not in (601, 606)]
        backup_records = [
            # segment (10,13) -> program 600..603, decreasing local order
            make_record(11, block_pcm(6601)),
            make_record(12, main_pcm[602]),
            make_record(10, main_pcm[600]),
            # segment (20,23) -> program 604..607; 605 is the joint bridge
            # into backup-only 606 and 607 the bridge back to main-only.
            make_record(22, block_pcm(6606)),
            make_record(21, main_pcm[605]),
            make_record(20, main_pcm[604]),
            make_record(23, main_pcm[607]),
        ]
        backup_records.sort(key=lambda item: struct.unpack('>I', item[3:7])[0],
                            reverse=True)
        result = publish_aircheck(
            ShortStream(make_stream(main_records)),
            ShortStream(make_stream(backup_records)),
            self.destination, self.scratch, first, count,
            [(10, 13, 600), (20, 23, 604)])
        self.assertEqual(result, ('ok', 2))
        blocks = read_wave(self.destination, count)
        self.assertEqual(blocks[1], block_pcm(6601))
        self.assertEqual(blocks[6], block_pcm(6606))
        self.assertEqual(blocks[0], main_pcm[600])
        self.assertEqual(blocks[7], main_pcm[607])
        self.assert_cleaned_up()

    def test_tcp_archive_q_still_works_alongside_aircheck(self):
        # The original TCP interface must remain operational.
        with monitoring() as (_, _, _, port):
            raw, specs = make_program(40, clip_at=12)
            with ArchiveClient(port) as c:
                self.assertEqual(publish(c, raw, [len(raw)], 40),
                                 b'F' + struct.pack('>I', 1))
            with ArchiveClient(port) as qc:
                revision, hit, segment_start, samples = parse_q(
                    qc.call(b'Q' + struct.pack('>I', 0)))
                self.assertEqual((revision, hit, segment_start), (1, 12, 4))
                self.assertEqual(len(samples), 17)


if __name__ == '__main__':
    unittest.main()
