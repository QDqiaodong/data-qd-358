"""Local live PCM monitor using revisioned gain rules and revisioned archives.

Live protocol (unchanged):
  S            -> S + JSON status (includes "processor": name, "builtin"
                  initially and after any processor fault)
  M<flag><PCM> -> M + >I revision + little-endian stereo frames

Online processor selection (enabled with --processor-dir DIR):
  U<name>      select DIR/<name>.sock ([a-z0-9]{1,16}); Ubuiltin returns to
               the builtin mixer.  Replies: U<name>, !state (disabled),
               !name (illegal), !busy (another selection running),
               !processor (readiness probe failed; selection unchanged).
  Processor wire: J -> J probe; M<gen:>I<gain:B><input PCM> -> legacy
               M<gen:>I<stereo PCM>.  Per-block 500 ms deadline, hangup or
               malformed reply falls back to builtin with the block's frozen
               config; the current processor then stays downgraded until a
               successful U.  Monitor connections pipeline M requests and
               receive replies in submission order.

Archive import (all new integers are big-endian unsigned 32-bit):
  B<frames>            start one global, per-connection import; reply B
  D<compressed bytes> append an arbitrary compressed chunk; reply D
  F                    finish and publish the candidate; reply F + >I revision
  Q<start>             query the published archive for the next clipped frame

Live capture/replay (enabled by --replay-dir DIR, all integers >I):
  W<block><flag><PCM>  record one 256-frame input block; reply W + >I revision
  K<watermark>         commit blocks older than the watermark; reply K + >I
  H<start><count>      open the service-wide replay cursor from a sealed block
  R                    read the next sealed block; reply R + block, revision,
                       one-byte present marker, then 256 little-endian <hh> frames

Delayed broadcast (enabled by --delay-dir DIR, all integers >I):
  A<block><flag><PCM>  record one 256-frame input block; reply A + revision
  V<block>             audition the original mix; reply V + revision + stereo
  X<id><start><end>    mute the unreleased range; reply X
  Y<id>                withdraw a mute instruction; reply Y
  L<watermark>         release blocks below the boundary; reply L + it
  O<block>             read a released unacknowledged block; reply O + block,
                       revision, mute marker, stereo (muted is all zero)
  T<acked>             acknowledge released blocks below the boundary; T + it

Archive data is a concatenation of 1..1024 gzip members.  The decompressed
byte stream is 7 bytes per frame: one speech marker (0/1) followed by the
three little-endian int16 samples used by M (left, right, voice).  Import
validation and query mixing use the revision/gain frozen when B was accepted.
Large archives are streamed to a private spool directory and indexed, so
neither import nor Q keeps the program in resident memory.
"""
import argparse
from bisect import bisect_right
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import socketserver
import struct
import tempfile
import threading
import time
import zlib
from threading import BoundedSemaphore

import processor
import replay
import delay

MAX_FRAMES = 256
FRAME = struct.Struct('<hhh')  # left, right, mono voice
STEREO = struct.Struct('<hh')
MAX_PACKET = 2048

ARCH_FRAME_SIZE = 1 + FRAME.size  # speech marker + three int16 samples
ARCHIVE_MAX_FRAMES = 3_000_000
MAX_COMPRESSED_TOTAL = 24 * 1024 * 1024
MAX_MEMBER_COMPRESSED = 80 * 1024
MAX_MEMBER_DECOMPRESSED = 65536
MIN_MEMBER_DECOMPRESSED = 256
MAX_MEMBERS = 1024
QUERY_WINDOW = 8
NO_HIT = 0xffffffff
CLIP_LIMIT_HIGH = 32767
CLIP_LIMIT_LOW = -32768


def packet(content):
    return struct.pack('>I', len(content)) + content


def receive(stream):
    prefix = stream.read(4)
    if not prefix:
        return None
    if len(prefix) != 4:
        raise ValueError('truncated packet prefix')
    length, = struct.unpack('>I', prefix)
    if not 1 <= length <= MAX_PACKET:
        raise ValueError('invalid packet length')
    content = stream.read(length)
    if len(content) != length:
        raise ValueError('truncated packet')
    return content


def clip(value):
    return max(-32768, min(32767, value))


def mix(payload, percent):
    if not payload or len(payload) % FRAME.size or len(payload) // FRAME.size > MAX_FRAMES:
        raise ValueError('invalid PCM block')
    result = bytearray()
    for left, right, voice in FRAME.iter_unpack(payload):
        result.extend(STEREO.pack(clip(voice + left * percent // 100),
                                  clip(voice + right * percent // 100)))
    return result


def frame_mix(left, right, voice, percent):
    """Same rounding/clipping as mix() for one archive frame."""
    return (clip(voice + left * percent // 100),
            clip(voice + right * percent // 100))


def frame_is_clipped(left, right, voice, percent):
    """Pre-clip sums outside the int16 range; endpoints themselves are safe."""
    left_sum = voice + left * percent // 100
    right_sum = voice + right * percent // 100
    return (left_sum > CLIP_LIMIT_HIGH or left_sum < CLIP_LIMIT_LOW
            or right_sum > CLIP_LIMIT_HIGH or right_sum < CLIP_LIMIT_LOW)


class ArchiveError(Exception):
    """The candidate archive failed header/integrity/size/frame/marker checks."""


class Archive:
    """An immutable published archive backed by pcm.bin and clips.idx.

    clips.idx is a sorted sequence of big-endian u32 clipped frame numbers.
    File descriptors stay open for the lifetime of the object; Q uses
    os.pread with exact small lengths so a query touches only O(log N)
    index bytes and at most 17 PCM frames.
    """

    def __init__(self, directory, revision, percent, frames, clip_count):
        self.directory = directory
        self.revision = revision
        self.percent = percent
        self.frames = frames
        self.clip_count = clip_count
        self.pcm_fd = os.open(os.path.join(directory, 'pcm.bin'), os.O_RDONLY)
        self.idx_fd = os.open(os.path.join(directory, 'clips.idx'), os.O_RDONLY)
        self.refs = 1

    def destroy(self):
        for fd in (self.pcm_fd, self.idx_fd):
            try:
                os.close(fd)
            except OSError:
                pass
        shutil.rmtree(self.directory, ignore_errors=True)

    def first_clip(self, start):
        lo, hi = 0, self.clip_count
        while lo < hi:
            mid = (lo + hi) >> 1
            raw = os.pread(self.idx_fd, 4, mid * 4)
            if len(raw) != 4:
                raise ArchiveError('truncated clip index')
            hit, = struct.unpack('>I', raw)
            if hit < start:
                lo = mid + 1
            else:
                hi = mid
        if lo >= self.clip_count:
            return None
        raw = os.pread(self.idx_fd, 4, lo * 4)
        if len(raw) != 4:
            raise ArchiveError('truncated clip index')
        hit, = struct.unpack('>I', raw)
        return hit if hit >= start else None

    def segment(self, hit):
        start = max(0, hit - QUERY_WINDOW)
        end = min(self.frames, hit + QUERY_WINDOW + 1)
        count = end - start
        raw = os.pread(self.pcm_fd, count * ARCH_FRAME_SIZE,
                       start * ARCH_FRAME_SIZE)
        if len(raw) != count * ARCH_FRAME_SIZE:
            raise ArchiveError('truncated archive PCM')
        samples = bytearray(count * STEREO.size)
        for i in range(count):
            base = i * ARCH_FRAME_SIZE
            marker = raw[base]
            left, right, voice = FRAME.unpack_from(raw, base + 1)
            gain = self.percent if marker else 100
            lout, rout = frame_mix(left, right, voice, gain)
            STEREO.pack_into(samples, i * STEREO.size, lout, rout)
        return start, bytes(samples)


class CompressedReader:
    """Sequential byte reader over the spooled compressed stream.

    A small in-memory buffer holds read-ahead; ``pos`` is the logical cursor
    in the concatenated gzip byte stream so member compressed sizes can be
    measured exactly.  Unconsumed bytes after a deflate stream are pushed
    back for the next member.
    """

    def __init__(self, path):
        self.fd = os.open(path, os.O_RDONLY)
        self.buf = b''
        self.eof = False
        self.pos = 0

    def close(self):
        os.close(self.fd)

    def _refill(self):
        chunk = os.read(self.fd, 8192)
        if chunk:
            self.buf += chunk
        else:
            self.eof = True

    def read(self, n):
        while len(self.buf) < n:
            if self.eof:
                raise ArchiveError('truncated gzip member')
            self._refill()
        data = self.buf[:n]
        self.buf = self.buf[n:]
        self.pos += n
        return data

    def read_magic(self):
        if len(self.buf) >= 2:
            data = self.buf[:2]
            self.buf = self.buf[2:]
            self.pos += 2
            return data
        while not self.eof:
            self._refill()
            if len(self.buf) >= 2:
                data = self.buf[:2]
                self.buf = self.buf[2:]
                self.pos += 2
                return data
        if not self.buf:
            return None
        raise ArchiveError('incomplete gzip member header')

    def take(self, max_n):
        if not self.buf and not self.eof:
            self._refill()
        data = self.buf[:max_n]
        self.buf = self.buf[len(data):]
        self.pos += len(data)
        return data

    def unread(self, data):
        if data:
            self.buf = data + self.buf
            self.pos -= len(data)


def build_archive(comp_path, directory, total_frames, percent):
    """Validate the spooled gzip stream and materialize pcm.bin + clips.idx.

    Raises ArchiveError (or zlib/OS/struct errors treated as bad streams)
    on any header, integrity, size, frame-count or marker failure.  All
    working buffers are bounded; the decompressed program never resides in
    memory as a whole.
    """
    pcm_path = os.path.join(directory, 'pcm.bin')
    idx_path = os.path.join(directory, 'clips.idx')
    reader = CompressedReader(comp_path)
    pcm = open(pcm_path, 'wb', buffering=65536)
    idx = open(idx_path, 'wb', buffering=65536)
    leftover = b''
    frames_done = 0
    clip_count = 0
    total_out = 0
    member_count = 0
    previous_member_out = None
    try:
        while True:
            member_start = reader.pos
            magic = reader.read_magic()
            if magic is None:
                break  # clean end of the concatenated member stream
            if magic != b'\x1f\x8b':
                raise ArchiveError('trailing garbage or bad gzip magic')
            member_count += 1
            if member_count > MAX_MEMBERS:
                raise ArchiveError('too many gzip members')
            if previous_member_out is not None and not (
                    MIN_MEMBER_DECOMPRESSED <= previous_member_out
                    <= MAX_MEMBER_DECOMPRESSED):
                raise ArchiveError('non-final member decompressed size invalid')

            header = bytearray(magic)
            method = reader.read(1)
            flags_byte = reader.read(1)
            header += method + flags_byte
            if method != b'\x08':
                raise ArchiveError('unsupported gzip compression method')
            flags = flags_byte[0]
            if flags & 0xe0:
                raise ArchiveError('reserved gzip header flag set')
            header += reader.read(4)  # modification time
            header += reader.read(2)  # XFL + OS

            if flags & 0x04:  # FEXTRA
                extra_len, = struct.unpack('<H', reader.read(2))
                header += struct.pack('<H', extra_len)
                header += reader.read(extra_len)
            if flags & 0x08:  # FNAME
                while True:
                    byte = reader.read(1)
                    header += byte
                    if byte == b'\x00':
                        break
            if flags & 0x10:  # FCOMMENT
                while True:
                    byte = reader.read(1)
                    header += byte
                    if byte == b'\x00':
                        break
            if flags & 0x02:  # FHCRC
                stored_crc16, = struct.unpack('<H', reader.read(2))
                if (zlib.crc32(bytes(header)) & 0xffff) != stored_crc16:
                    raise ArchiveError('gzip header CRC mismatch')

            decompressor = zlib.decompressobj(-zlib.MAX_WBITS)  # raw deflate
            member_out = 0
            member_crc = 0
            while not decompressor.eof:
                chunk = reader.take(4096)
                if not chunk:
                    raise ArchiveError('incomplete gzip deflate stream')
                piece = chunk
                while piece:
                    out = decompressor.decompress(piece, 16384)
                    if out:
                        member_out += len(out)
                        total_out += len(out)
                        if member_out > MAX_MEMBER_DECOMPRESSED:
                            raise ArchiveError('gzip member decompressed too large')
                        member_crc = zlib.crc32(out, member_crc)
                        pcm.write(out)

                        data = leftover + out
                        complete = len(data) // ARCH_FRAME_SIZE
                        for frame_index in range(complete):
                            base = frame_index * ARCH_FRAME_SIZE
                            marker = data[base]
                            if marker not in (0, 1):
                                raise ArchiveError('invalid speech marker')
                            left, right, voice = FRAME.unpack_from(data, base + 1)
                            gain = percent if marker else 100
                            if frame_is_clipped(left, right, voice, gain):
                                idx.write(struct.pack('>I', frames_done))
                                clip_count += 1
                            frames_done += 1
                        consumed = complete * ARCH_FRAME_SIZE
                        leftover = data[consumed:]
                    if decompressor.eof:
                        break
                    piece = decompressor.unconsumed_tail

            tail = decompressor.unused_data
            if len(tail) >= 8:
                trailer = tail[:8]
                reader.unread(tail[8:])
            elif tail:
                trailer = tail + reader.read(8 - len(tail))
            else:
                trailer = reader.read(8)
            stored_crc, stored_size = struct.unpack('<II', trailer)
            if (member_crc & 0xffffffff) != stored_crc:
                raise ArchiveError('gzip CRC integrity check failed')
            if (member_out & 0xffffffff) != stored_size:
                raise ArchiveError('gzip ISIZE check failed')

            member_compressed = reader.pos - member_start
            if member_compressed > MAX_MEMBER_COMPRESSED:
                raise ArchiveError('gzip member compressed size too large')
            previous_member_out = member_out

        if member_count == 0:
            raise ArchiveError('archive contains no gzip member')
        if leftover:
            raise ArchiveError('truncated final PCM frame')
        if frames_done != total_frames:
            raise ArchiveError('declared total frame count mismatch')
        if total_out != total_frames * ARCH_FRAME_SIZE:
            raise ArchiveError('archive decompressed size mismatch')
        if not (1 <= previous_member_out <= MAX_MEMBER_DECOMPRESSED):
            raise ArchiveError('final gzip member size invalid')

        pcm.flush()
        idx.flush()
        pcm.close()
        idx.close()
        reader.close()
        # Revision/gain are attached by the server from the B-time snapshot.
        return Archive(directory, 0, 0, total_frames, clip_count)
    except BaseException:
        for handle in (pcm, idx):
            try:
                handle.close()
            except OSError:
                pass
        try:
            reader.close()
        except OSError:
            pass
        raise


# ---- handover aircheck publishing --------------------------------------

AIRCHECK_MAGIC = b'AC01'
AIRCHECK_RECORD = ord('P')
AIRCHECK_END = ord('E')
AIRCHECK_PAYLOAD_LEN = 1028
AIRCHECK_PCM_LEN = 1024
AIRCHECK_MAX_RECORDS = 8192
AIRCHECK_MAX_SEGMENTS = 64
AIRCHECK_WAVE_HEADER = 44

# Per-program-block source bits inside a compact bytearray:
MAIN_EVIDENCE = 1
BACKUP_EVIDENCE = 2
CONFLICT_BIT = 4


def _read_fully(stream, length):
    """Read exactly *length* bytes from a forward-only, possibly short stream."""
    parts = []
    remaining = length
    while remaining:
        chunk = stream.read(remaining)
        if not chunk:
            return None
        parts.append(chunk)
        remaining -= len(chunk)
    if len(parts) == 1:
        return parts[0]
    return b''.join(parts)


def _is_u32(value):
    return type(value) is int and 0 <= value <= 0xffffffff


def _validate_alignment(alignment):
    if not isinstance(alignment, (list, tuple)) or len(alignment) > AIRCHECK_MAX_SEGMENTS:
        raise ValueError('alignment must be at most 64 approved segments')
    segments = []
    prev_backup = -1
    prev_program = -1
    for segment in alignment:
        if not isinstance(segment, (list, tuple)) or len(segment) != 3:
            raise ValueError('each alignment segment must be a 3-tuple')
        backup_first, backup_last, program_first = segment
        if not all(_is_u32(v) for v in segment):
            raise ValueError('alignment numbers must fit in u32')
        if backup_first > backup_last:
            raise ValueError('backup segment range is empty or reversed')
        if backup_first <= prev_backup:
            raise ValueError('backup segments must be ordered and non-overlapping')
        backup_span = backup_last - backup_first
        program_last = program_first + backup_span
        if program_last > 0xffffffff:
            raise ValueError('mapped program block must fit in u32')
        if program_first <= prev_program:
            raise ValueError('program segments must be ordered and non-overlapping')
        segments.append((backup_first, backup_last, program_first))
        prev_backup = backup_last
        prev_program = program_last
    return segments


def _parse_aircheck(stream, descending, record_cb):
    """Parse one AC01 stream, calling record_cb(block, pcm) for CRC-valid records.

    Returns True for a structurally valid stream and False for any header,
    tag, length, ordering, truncation, record-count or trailing-byte fault.
    CRC-bad records carry no PCM evidence but still participate in the order
    and count checks, as later records remain admissible testimony.
    """
    try:
        if _read_fully(stream, 4) != AIRCHECK_MAGIC:
            return False
        records = 0
        last_local_block = None
        while True:
            tag = stream.read(1)
            if not tag:
                return False
            tag = tag[0]
            if tag == AIRCHECK_END:
                trailing = stream.read(1)
                return not trailing
            if tag != AIRCHECK_RECORD:
                return False
            header = _read_fully(stream, 6)
            if header is None:
                return False
            payload_len, local_block = struct.unpack('>HI', header)
            if payload_len != AIRCHECK_PAYLOAD_LEN:
                return False
            body = _read_fully(stream, AIRCHECK_PCM_LEN + 4)
            if body is None:
                return False
            pcm = body[:AIRCHECK_PCM_LEN]
            stored_crc, = struct.unpack('>I', body[AIRCHECK_PCM_LEN:])
            records += 1
            if records > AIRCHECK_MAX_RECORDS:
                return False
            if last_local_block is not None:
                if descending:
                    if local_block >= last_local_block:
                        return False
                elif local_block <= last_local_block:
                    return False
            last_local_block = local_block
            if zlib.crc32(struct.pack('>I', local_block) + pcm) & 0xffffffff == stored_crc:
                record_cb(local_block, pcm)
    except (OSError, ValueError, struct.error):
        return False


def publish_aircheck(main, backup, destination, scratch, first, count, alignment):
    """Reconcile two recorder AC01 streams into one broadcast-ready WAVE.

    The main recorder numbers blocks in strictly increasing local order and
    its local numbers are already program block numbers; the backup recorder
    runs strictly decreasing and only records inside approved *alignment*
    segments can testify.  Evidence is spooled into one WAVE-sized staging
    file in the destination directory (never into the destination itself),
    so a rejected handover leaves any previously published WAVE byte-for-byte
    untouched and at most ``count * 1024`` bytes of scratch exist at once.
    """
    if not _is_u32(first):
        raise ValueError('first must be a u32 program block number')
    if type(count) is not int or not 1 <= count <= AIRCHECK_MAX_RECORDS:
        raise ValueError('count must be 1..8192')
    last_block = first + count - 1
    if last_block > 0xffffffff:
        raise ValueError('final program block must fit in u32')
    segments = _validate_alignment(alignment)
    scratch_path = os.fspath(scratch)
    destination_path = os.fspath(destination)
    if not os.path.isdir(scratch_path) or not os.access(scratch_path, os.W_OK):
        raise ValueError('scratch must be a writable directory')
    parent = os.path.dirname(destination_path) or os.curdir
    if not os.path.isdir(parent):
        raise ValueError('destination directory does not exist')

    data_size = count * AIRCHECK_PCM_LEN
    total_size = AIRCHECK_WAVE_HEADER + data_size
    fd, stage_path = tempfile.mkstemp(prefix='.aircheck-', suffix='.wav.tmp',
                                      dir=parent)
    # Preallocate the whole WAVE with ftruncate (no Python heap buffer); PCM
    # evidence overwrites the zero-fill block by block.
    os.ftruncate(fd, total_size)
    # One byte per program block: source bits plus a conflict marker.
    sources = bytearray(count)
    segment_starts = [seg[0] for seg in segments]
    try:
        stage = os.fdopen(fd, 'w+b', buffering=0)
        stage_replaced = False

        def discard_stage():
            stage.close()
            try:
                os.remove(stage_path)
            except OSError:
                pass

        with stage:
            def on_main(block, pcm):
                if first <= block <= last_block:
                    index = block - first
                    sources[index] |= MAIN_EVIDENCE
                    offset = AIRCHECK_WAVE_HEADER + index * AIRCHECK_PCM_LEN
                    stage.seek(offset)
                    stage.write(pcm)

            main_ok = _parse_aircheck(main, False, on_main)

            def on_backup(block, pcm):
                pos = bisect_right(segment_starts, block) - 1
                if pos < 0:
                    return
                backup_first, backup_last, program_first = segments[pos]
                if not backup_first <= block <= backup_last:
                    return
                program_block = program_first + (block - backup_first)
                if not first <= program_block <= last_block:
                    return
                index = program_block - first
                offset = AIRCHECK_WAVE_HEADER + index * AIRCHECK_PCM_LEN
                stage.seek(offset)
                if sources[index] & MAIN_EVIDENCE:
                    existing = os.pread(stage.fileno(), AIRCHECK_PCM_LEN, offset)
                    if existing != pcm:
                        sources[index] |= CONFLICT_BIT
                        return
                    # Identical testimony: a jointly verified block.
                    sources[index] |= BACKUP_EVIDENCE
                else:
                    stage.write(pcm)
                    sources[index] |= BACKUP_EVIDENCE

            backup_ok = _parse_aircheck(backup, True, on_backup)

            if not main_ok or not backup_ok:
                result = ('stream', 'main') if not main_ok else ('stream', 'backup')
                discard_stage()
                return result

            first_problem = None
            previous_single = 0
            backup_only = 0
            for index in range(count):
                source = sources[index]
                if not (source & (MAIN_EVIDENCE | BACKUP_EVIDENCE)):
                    first_problem = ('missing', first + index)
                    break
                if source & CONFLICT_BIT:
                    first_problem = ('conflict', first + index)
                    break
                if source == MAIN_EVIDENCE:
                    if previous_single == BACKUP_EVIDENCE:
                        first_problem = ('splice', first + index)
                        break
                    previous_single = MAIN_EVIDENCE
                elif source == BACKUP_EVIDENCE:
                    backup_only += 1
                    if previous_single == MAIN_EVIDENCE:
                        first_problem = ('splice', first + index)
                        break
                    previous_single = BACKUP_EVIDENCE
                else:
                    # A jointly verified block resets the splice chain:
                    # single-source regions separated by shared testimony
                    # have a verifiable join on both sides.
                    previous_single = 0
            if first_problem is not None:
                discard_stage()
                return first_problem

            header = struct.pack(
                '<4sI4s4sIHHIIHH4sI',
                b'RIFF', AIRCHECK_WAVE_HEADER - 8 + data_size, b'WAVE',
                b'fmt ', 16, 1, 2, 48000, 48000 * 4, 4, 16,
                b'data', data_size)
            assert len(header) == AIRCHECK_WAVE_HEADER
            stage.seek(0)
            stage.write(header)
            stage.flush()
            os.fsync(stage.fileno())
        os.replace(stage_path, destination_path)
        stage_replaced = True
        return ('ok', backup_only)
    except BaseException:
        if not stage_replaced:
            try:
                os.remove(stage_path)
            except OSError:
                pass
        raise


class ImportSession:
    """A single unfinished import bound to one connection handler."""

    def __init__(self, owner, revision, percent, frames, directory, comp_path):
        self.owner = owner
        self.revision = revision
        self.percent = percent
        self.frames = frames
        self.directory = directory
        self.comp_path = comp_path
        self.comp_file = open(comp_path, 'wb', buffering=8192)
        self.comp_bytes = 0

    def write(self, data):
        self.comp_file.write(data)
        self.comp_bytes += len(data)

    def close_comp(self):
        if self.comp_file is not None:
            self.comp_file.close()
            self.comp_file = None

    def discard(self):
        self.close_comp()
        shutil.rmtree(self.directory, ignore_errors=True)


class Monitor(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, profile, replay_dir=None, processor_dir=None,
                 delay_dir=None):
        self.profile = profile
        self.active = (0, 100, 'initializing')
        self.slots = BoundedSemaphore(16)
        self.reload()
        if self.active[2] != 'accepted':
            raise ValueError(self.active[2])
        self.state_lock = threading.Lock()
        self.active_import = None
        self.archive = None
        self.spool = tempfile.mkdtemp(prefix='monitor-archive-')
        self.import_seq = 0
        self.replay_dir = replay_dir
        self.replay_service = replay.ReplayService(replay_dir) if replay_dir else None
        self.delay_dir = delay_dir
        self.delay_service = delay.DelayService(delay_dir) if delay_dir else None
        self.processors = processor.ProcessorManager(processor_dir)
        super().__init__(('127.0.0.1', 0), Listener)

    def server_close(self):
        try:
            self.processors.close()
            if self.replay_service is not None:
                self.replay_service.close()
            if self.delay_service is not None:
                self.delay_service.close()
            shutil.rmtree(self.spool, ignore_errors=True)
        finally:
            super().server_close()

    def reload(self):
        try:
            with self.profile.open('rb') as source:
                raw = source.read(4097)
            if len(raw) > 4096:
                raise ValueError('profile exceeds 4096 bytes')
            profile = json.loads(raw)
            fields = {'revision', 'background_percent'}
            if not isinstance(profile, dict) or profile.keys() != fields:
                raise ValueError('invalid profile fields')
            if any(type(profile[key]) is not int for key in fields):
                raise ValueError('profile values must be integers')
            revision, percent = profile['revision'], profile['background_percent']
            if not self.active[0] < revision <= 0xffffffff or not 0 <= percent <= 100:
                raise ValueError('stale revision or invalid gain')
        except (OSError, ValueError, RecursionError) as exc:
            self.active = (*self.active[:2], f'rejected: {exc}')
            return
        self.active = (revision, percent, 'accepted')

    def process_request(self, request, address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()

    # ---- archive state machine ---------------------------------------

    def begin_import(self, handler, frames):
        with self.state_lock:
            if self.active_import is not None:
                return b'!busy'
            revision, percent, _outcome = self.active
            self.import_seq += 1
            directory = os.path.join(
                self.spool, f'cand-{os.getpid()}-{self.import_seq}')
            os.mkdir(directory)
            comp_path = os.path.join(directory, 'compressed.gz')
            self.active_import = ImportSession(
                handler, revision, percent, frames, directory, comp_path)
            return b'B'

    def handle_import_data(self, handler, data):
        with self.state_lock:
            imp = self.active_import
            if imp is None or imp.owner is not handler:
                return b'!state'
            if not data or imp.comp_bytes + len(data) > MAX_COMPRESSED_TOTAL:
                self.active_import = None
                imp.discard()
                return b'!archive'
            imp.write(data)
            return b'D'

    def finish_import(self, handler, well_formed):
        with self.state_lock:
            imp = self.active_import
            if imp is None or imp.owner is not handler:
                return b'!state'
            self.active_import = None
        if not well_formed:
            imp.discard()
            return b'!archive'
        imp.close_comp()
        try:
            arc = build_archive(imp.comp_path, imp.directory,
                                imp.frames, imp.percent)
        except (ArchiveError, OSError, zlib.error, ValueError, struct.error):
            imp.discard()
            return b'!archive'
        arc.revision = imp.revision
        arc.percent = imp.percent
        try:
            os.remove(imp.comp_path)
        except OSError:
            pass
        with self.state_lock:
            old = self.archive
            self.archive = arc
            if old is not None:
                old.refs -= 1
                if old.refs == 0:
                    old.destroy()
        return b'F' + struct.pack('>I', arc.revision)

    def connection_closed(self, handler):
        with self.state_lock:
            imp = self.active_import
            if imp is not None and imp.owner is handler:
                self.active_import = None
                imp.discard()
        if self.replay_service is not None:
            self.replay_service.disconnect(handler)

    def query_archive(self, start):
        with self.state_lock:
            arc = self.archive
            if arc is None:
                return b'!empty'
            arc.refs += 1
        try:
            if start > arc.frames:
                return b'!range'
            hit = arc.first_clip(start)
            if hit is None:
                return (b'Q' + struct.pack('>I', arc.revision)
                        + struct.pack('>I', NO_HIT))
            segment_start, samples = arc.segment(hit)
            return (b'Q' + struct.pack('>I', arc.revision)
                    + struct.pack('>I', hit)
                    + struct.pack('>I', segment_start) + samples)
        finally:
            with self.state_lock:
                arc.refs -= 1
                if arc.refs == 0:
                    arc.destroy()

    # ---- live capture / replay ---------------------------------------

    def handle_w(self, handler, request):
        service = self.replay_service
        if service is None:
            return b'!state'
        if len(request) != 6 + replay.INPUT_SIZE:
            return b'!invalid block'
        block, = struct.unpack('>I', request[1:5])
        flag = request[5]
        if flag not in (0, 1):
            return b'!invalid block'
        revision, percent, outcome = self.active
        if outcome != 'accepted':
            # A rejected profile never becomes active, so this cannot happen
            # once startup succeeded; be defensive rather than record garbage.
            return b'!state'
        return service.write(block, flag, request[6:], revision, percent)

    def handle_k(self, handler, request):
        service = self.replay_service
        if service is None:
            return b'!state'
        if len(request) != 5:
            return b'!range'
        watermark, = struct.unpack('>I', request[1:5])
        return service.commit(watermark)

    def handle_h(self, handler, request):
        service = self.replay_service
        if service is None:
            return b'!state'
        if len(request) != 9:
            return b'!range'
        start, count = struct.unpack('>II', request[1:9])
        return service.open(handler, start, count)

    # ---- delayed broadcast -------------------------------------------

    def handle_a(self, job, request):
        service = self.delay_service
        if service is None:
            return b'!state'
        if len(request) != 6 + delay.INPUT_SIZE:
            return b'!range'
        block, = struct.unpack('>I', request[1:5])
        flag = request[5]
        if flag not in (0, 1):
            return b'!range'
        revision, percent, outcome = job.revision, job.percent, job.outcome
        if outcome != 'accepted':
            return b'!state'
        return service.write(block, flag, request[6:], revision, percent)

    def handle_v(self, request):
        service = self.delay_service
        if service is None:
            return b'!state'
        if len(request) != 5:
            return b'!range'
        block, = struct.unpack('>I', request[1:5])
        return service.audition(block)

    def handle_x(self, request):
        service = self.delay_service
        if service is None:
            return b'!state'
        if len(request) != 13:
            return b'!range'
        instruction, start, end = struct.unpack('>III', request[1:13])
        return service.schedule_mute(instruction, start, end)

    def handle_delay_y(self, request):
        service = self.delay_service
        if service is None:
            return b'!state'
        if len(request) != 5:
            return b'!range'
        instruction, = struct.unpack('>I', request[1:5])
        return service.withdraw_mute(instruction)

    def handle_delay_l(self, request):
        service = self.delay_service
        if service is None:
            return b'!state'
        if len(request) != 5:
            return b'!range'
        watermark, = struct.unpack('>I', request[1:5])
        return service.release(watermark)

    def handle_delay_o(self, request):
        service = self.delay_service
        if service is None:
            return b'!state'
        if len(request) != 5:
            return b'!range'
        block, = struct.unpack('>I', request[1:5])
        return service.released(block)

    def handle_delay_t(self, request):
        service = self.delay_service
        if service is None:
            return b'!state'
        if len(request) != 5:
            return b'!range'
        acked, = struct.unpack('>I', request[1:5])
        return service.acknowledge(acked)


class Job:
    """One accepted TCP request with its fixed config and processor selection."""

    __slots__ = ('seq', 'request', 'accepted_at', 'revision',
                 'percent', 'outcome', 'selection')

    def __init__(self, seq, request, accepted_at, revision, percent,
                 outcome, selection):
        self.seq = seq
        self.request = request
        self.accepted_at = accepted_at
        self.revision = revision
        self.percent = percent
        self.outcome = outcome
        self.selection = selection


class OrderedReplyWriter:
    """Serialize replies onto one TCP socket in submission (sequence) order.

    Request jobs may finish out of order (pipelined M blocks waiting on
    processors); a single writer thread emits each reply only after every
    earlier sequence has been written, so TCP reply order equals submission
    order and each request is written exactly once.
    """

    def __init__(self, wfile):
        self.wfile = wfile
        self.cond = threading.Condition()
        self.next_seq = 0
        self.expected = 0
        self.finished = False
        self.pending = {}
        self.unwritten = 0
        self.thread = threading.Thread(
            target=self._run, name='tcp-reply-writer', daemon=True)
        self.thread.start()

    def mark_dispatched(self):
        with self.cond:
            self.unwritten += 1

    def submit(self, seq, body):
        with self.cond:
            self.pending[seq] = body
            self.cond.notify_all()

    def busy(self):
        with self.cond:
            return self.unwritten > 0

    def close(self, expected):
        with self.cond:
            self.expected = expected
            self.finished = True
            self.cond.notify_all()
        # Every job is bounded (processor waits have a 500 ms deadline;
        # archive/replay work is bounded by protocol limits), so draining
        # here lets the handler finish only after all replies are emitted.
        self.thread.join(timeout=30)

    def _run(self):
        while True:
            with self.cond:
                while self.next_seq not in self.pending:
                    if self.finished and self.next_seq >= self.expected:
                        return
                    self.cond.wait(timeout=1.0)
                body = self.pending.pop(self.next_seq)
                self.next_seq += 1
            try:
                self.wfile.write(packet(body))
            except OSError:
                # The TCP peer is gone; stop emitting.  Job threads still
                # finish their (bounded) processing and discard their result.
                with self.cond:
                    self.unwritten = 0
                return
            with self.cond:
                self.unwritten -= 1


def is_m_request(request):
    return (len(request) >= 2 and request[0:1] == b'M'
            and request[1] in (0, 1))


class Listener(socketserver.StreamRequestHandler):
    timeout = 3

    def handle(self):
        try:
            self.serve_connection()
        finally:
            self.server.connection_closed(self)

    def serve_connection(self):
        writer = OrderedReplyWriter(self.wfile)
        count = 0
        try:
            while True:
                try:
                    request = receive(self.rfile)
                except socket.timeout:
                    # The 3 s idle policy still applies, but a connection with
                    # pipelined work in flight must not be torn down while
                    # its replies are pending.
                    if writer.busy():
                        continue
                    raise
                except (OSError, ValueError):
                    return
                if request is None:
                    return
                # Acceptance point: freeze the active config generation and
                # the processor selection for this complete request.
                revision, percent, outcome = self.server.active
                selection = self.server.processors.current_token()
                job = Job(count, request, time.monotonic(), revision,
                          percent, outcome, selection)
                writer.mark_dispatched()
                count += 1
                if is_m_request(request):
                    # Mixing may wait on an external processor; run it on its
                    # own thread so later pipelined blocks are still accepted.
                    thread = threading.Thread(
                        target=self._run_m_job, args=(writer, job),
                        name=f'tcp-m-{count}', daemon=True)
                    thread.start()
                else:
                    # Control/stateful messages keep the historic per-connection
                    # sequential semantics (import chunk ordering, etc.).
                    body = self._safe_process(job)
                    writer.submit(job.seq, body)
        except (OSError, ValueError):
            pass
        finally:
            writer.close(count)

    def _safe_process(self, job):
        try:
            return self.process(job)
        except Exception:
            # A malformed/unexpected request must never kill the connection
            # loop; report a generic failure and keep the connection.
            if job.request[:1] in (b'B', b'D', b'F'):
                return b'!archive'
            return b'!error'

    def _run_m_job(self, writer, job):
        writer.submit(job.seq, self._safe_process(job))

    def process(self, job):
        request = job.request
        revision, percent, outcome = job.revision, job.percent, job.outcome
        if request == b'S':
            return b'S' + json.dumps(
                {'pid': os.getpid(), 'revision': revision,
                 'reload': outcome,
                 'processor': self.server.processors.current_name()}).encode()
        if is_m_request(request):
            return self.handle_m(job)
        if request[:1] == b'U':
            return self.server.processors.select(request[1:])
        command = request[:1]
        if command == b'B':
            return self.handle_b(request)
        if command == b'D':
            return self.server.handle_import_data(self, request[1:])
        if command == b'F':
            return self.server.finish_import(self, request == b'F')
        if command == b'Q':
            return self.handle_q(request)
        if command == b'W':
            return self.server.handle_w(self, request)
        if command == b'K':
            return self.server.handle_k(self, request)
        if command == b'H':
            return self.server.handle_h(self, request)
        if command == b'R':
            return self.handle_r(request)
        if command == b'A':
            return self.server.handle_a(job, request)
        if command == b'V':
            return self.server.handle_v(request)
        if command == b'X':
            return self.server.handle_x(request)
        if command == b'Y':
            return self.server.handle_delay_y(request)
        if command == b'L':
            return self.server.handle_delay_l(request)
        if command == b'O':
            return self.server.handle_delay_o(request)
        if command == b'T':
            return self.server.handle_delay_t(request)
        return b'!unknown monitor request'

    def handle_m(self, job):
        request = job.request
        flag = request[1]
        pcm = request[2:]
        gain = job.percent if flag else 100
        # Validate and prepare the builtin result up front: a client-side
        # malformed block is a protocol error, never a processor fault.
        try:
            builtin_pcm = mix(pcm, gain)
        except ValueError as exc:
            return b'!' + str(exc).encode()
        builtin_reply = (b'M' + struct.pack('>I', job.revision)
                         + builtin_pcm)
        if job.selection.name == 'builtin':
            return builtin_reply
        deadline = job.accepted_at + processor.BLOCK_TIMEOUT
        processor_reply = self.server.processors.mix(
            job.selection, job.revision, gain, pcm, deadline)
        if processor_reply is not None:
            # Validated legacy M body: its generation equals the frozen
            # revision and its frame count matches the request.
            return processor_reply
        return builtin_reply

    def handle_r(self, request):
        if len(request) != 1:
            return b'!invalid replay request'
        service = self.server.replay_service
        if service is None:
            return b'!state'
        return service.read(self)

    def handle_b(self, request):
        if len(request) != 5:
            return b'!archive'
        frames, = struct.unpack('>I', request[1:5])
        if not 1 <= frames <= ARCHIVE_MAX_FRAMES:
            return b'!archive'
        return self.server.begin_import(self, frames)

    def handle_q(self, request):
        if len(request) != 5:
            return b'!invalid query'
        start, = struct.unpack('>I', request[1:5])
        return self.server.query_archive(start)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', type=Path)
    parser.add_argument('--replay-dir', type=Path,
                        help='enable durable live capture/replay in this directory')
    parser.add_argument('--processor-dir', type=Path,
                        help='directory holding <name>.sock external mix processors')
    parser.add_argument('--delay-dir', type=Path,
                        help='enable durable delayed broadcast in this directory')
    args = parser.parse_args()
    with Monitor(args.profile, args.replay_dir, args.processor_dir,
                 args.delay_dir) as server:
        signal.signal(signal.SIGHUP, lambda *_: server.reload())

        def _terminate(_signum, _frame):
            # shutdown() must run off the serve_forever thread; the handler
            # only wakes the loop so the context manager can spool-clean.
            threading.Thread(target=server.shutdown, daemon=True).start()

        signal.signal(signal.SIGTERM, _terminate)
        print(server.server_address[1], flush=True)
        server.serve_forever(poll_interval=0.1)


if __name__ == '__main__':
    main()
