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
import select
import shutil
import signal
import subprocess
import sys
import socket
import socketserver
import struct
import tempfile
import threading
import time
import zlib
import re
from threading import BoundedSemaphore

_BASE = os.environ.get('MONITOR_BASE')
if _BASE and os.path.isdir(_BASE):
    # A candidate runs from its own deployed directory; the trusted runtime
    # modules live beside the service that spawned it.
    sys.path.insert(0, _BASE)
import handover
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

UPGRADE_NAME_RE = re.compile(rb'^[a-z0-9]{1,16}$')
UPGRADE_DECISION = 1.9      # Z must be decided within the mandated 2 seconds
FREEZE_WAIT = 2.0           # how long a foreign request may take to settle
DEPART_WAIT = 1.0           # old PID exit bound after a successful handover


def packet(content):
    return struct.pack('>I', len(content)) + content


def receive(stream):
    prefix = _exact(stream, 4)
    if prefix is None:
        return None
    length, = struct.unpack('>I', prefix)
    if not 1 <= length <= MAX_PACKET:
        raise ValueError('invalid packet length')
    content = _exact(stream, length)
    if content is None:
        raise ValueError('truncated packet')
    return content


def _exact(stream, size):
    """Read exactly *size* bytes; a short read resumes rather than truncates."""
    data = bytearray()
    while len(data) < size:
        chunk = stream.read(size - len(data))
        if not chunk:
            return None
        data.extend(chunk)
    return bytes(data)


class Frozen(Exception):
    """The connection was frozen for an online service handover."""


class RequestReader:
    """Resumable request reader that stops cleanly for a handover.

    Every byte read is recorded until one complete request has been
    assembled; ``tail()`` is then empty (there is never read-ahead beyond
    the request).  A partially received request stays in ``chunks`` across
    idle timeouts and is published to the replacement, together with the
    socket, so a paused upload resumes exactly where it stopped.  Reading
    polls the freeze flag, so a handover stops a blocked reader promptly.
    """

    __slots__ = ('frozen', 'chunks', 'queue', 'idle')

    def __init__(self, queue=b'', idle=3.0):
        self.frozen = False
        self.chunks = []
        self.queue = bytearray(queue)
        self.idle = idle

    def freeze(self):
        self.frozen = True

    def tail(self):
        return b''.join(self.chunks)

    def _pull(self, sock, size):
        if self.queue:
            chunk = bytes(self.queue[:size])
            del self.queue[:len(chunk)]
            return chunk
        deadline = time.monotonic() + self.idle
        while True:
            if self.frozen:
                raise Frozen()
            try:
                chunk = sock.recv(size)
            except socket.timeout:
                if time.monotonic() >= deadline:
                    raise socket.timeout('idle connection')
                continue
            if not chunk:
                return b''
            return chunk

    def read(self, sock):
        data = bytearray()
        while len(data) < 4:
            chunk = self._pull(sock, 4 - len(data))
            if not chunk:
                if self.frozen:
                    raise Frozen()
                return None
            self.chunks.append(chunk)
            data.extend(chunk)
        length, = struct.unpack('>I', bytes(data[:4]))
        if not 1 <= length <= MAX_PACKET:
            raise ValueError('invalid packet length')
        while len(data) < 4 + length:
            chunk = self._pull(sock, 4 + length - len(data))
            if not chunk:
                if self.frozen:
                    raise Frozen()
                return None
            self.chunks.append(chunk)
            data.extend(chunk)
        self.chunks = []
        return bytes(data[4:])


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

    def __init__(self, owner, revision, percent, frames, directory, comp_path,
                 owner_id=None):
        self.owner = owner
        self.owner_id = owner_id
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
                 delay_dir=None, upgrade_dir=None, wrap=None):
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
        self.upgrade_dir = Path(upgrade_dir) if upgrade_dir is not None else None
        self.upgrade_lock = threading.Lock()
        self.accept_lock = threading.RLock()   # one handover decision at a time
        # ---- handover bookkeeping -------------------------------------
        self.departing = False
        self.handlers = {}          # id(handler) -> handler, under state_lock
        self.ids = {}               # id(handler) -> carried connection id
        self.jobs = 0               # accepted requests not yet answered
        self.jobs_lock = threading.Lock()
        self.seeds = {}             # fileno -> (conn_id, tail) for inherited
        self._handed_lock = threading.Lock()
        self._handed_sockets = set()
        self.import_owner = None    # carried import's owning connection id
        self.replay_owner = None    # carried replay cursor owner, if any
        self._departing_lock = threading.Lock()
        self._departure_lock = threading.Lock()
        self._departure_started = False
        super().__init__((('127.0.0.1', 0) if wrap is None else
                          wrap.getsockname()), Listener, bind_and_activate=False)
        if wrap is None:
            self.server_bind()
            self.server_activate()
        else:
            self.socket.close()
            self.socket = wrap
            self.server_address = wrap.getsockname()

    def shutdown_request(self, request):
        """Close this process's descriptor without a TCP half-close.

        A successful handover shares the connection's file description with
        the replacement; both ``shutdown(SHUT_WR)`` and closing the last
        descriptor would end the connection for that process.  A handed-over
        socket is therefore simply abandoned (the process exits soon and the
        replacement owns the live description).
        """
        with self._handed_lock:
            if id(request) in self._handed_sockets:
                return
        try:
            request.close()
        except OSError:
            pass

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
        handler = None
        try:
            if self.departing:
                # New connections belong to the replacement.
                self.shutdown_request(request)
                return
            handler = self.RequestHandlerClass(request, address, self)
        finally:
            if handler is not None:
                # The replacement may have started jobs on a handed-over
                # socket; let those settle before this process exits.
                handler.done.wait(2.0)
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
                handler, revision, percent, frames, directory, comp_path,
                owner_id=self.ids.get(id(handler)))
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

    def register_handler(self, handler):
        with self.state_lock:
            self.handlers[id(handler)] = handler
            self.ids[id(handler)] = handler.conn_id

    def unregister_handler(self, handler):
        with self.state_lock:
            self.handlers.pop(id(handler), None)
            self.ids.pop(id(handler), None)

    def rebind_connection(self, handler, conn_id):
        """Attach an inherited handler to the state it owned before."""
        with self.state_lock:
            if self.import_owner is not None and self.import_owner == conn_id:
                imp = self.active_import
                if imp is not None:
                    imp.owner = handler
                    self.import_owner = None
            if (self.replay_owner is not None
                    and self.replay_owner == conn_id
                    and self.replay_service is not None):
                if self.replay_service.rebind(handler):
                    self.replay_owner = None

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

    # ---- online service upgrade ---------------------------------------
    #
    # A candidate runs as its own process from the operator's trusted
    # directory.  It is connected to this service by a private Unix socket
    # pair and must announce readiness within the 2-second decision budget.
    # The old service then seals its state, freezes every other connection
    # at a request boundary and hands each socket (with any partially
    # received bytes) and the listening socket to the candidate.  Requests
    # already accepted are answered by the old service before it exits; the
    # replacement starts reading only the bytes not yet consumed.

    def upgrade_enabled(self):
        return self.upgrade_dir is not None

    def upgrade(self, handler):
        """Run one Z<name> attempt; returns the reply body."""
        if not self.accept_lock.acquire(blocking=False):
            return b'!busy'
        try:
            return self._upgrade(handler)
        finally:
            self.accept_lock.release()

    def _upgrade(self, handler):
        started = time.monotonic()
        name = handler.upgrade_name
        entry = self.upgrade_dir / name / 'monitor.py'
        here, there = handover.Channel.pair()
        environment = os.environ.copy()
        environment['MONITOR_HANDOVER_FD'] = str(there.fileno())
        environment['MONITOR_BASE'] = str(Path(__file__).resolve().parent)
        environment['MONITOR_CANDIDATE'] = name
        environment['MONITOR_PROFILE'] = str(self.profile)
        try:
            process = subprocess.Popen(
                [sys.executable, '-B', str(entry),
                 str(self.server_address[1])],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                pass_fds=(there.fileno(),),
                env=environment, cwd=str(entry.parent))
        except (OSError, ValueError):
            here.close()
            there.close()
            return b'!upgrade'
        there.close()
        channel = handover.Channel(here)
        # Phase 1: readiness within the whole decision budget.
        try:
            here.settimeout(max(0.01, started + UPGRADE_DECISION - time.monotonic()))
            body, fds = channel.recv()
            if body != b'READY' or fds or time.monotonic() > started + UPGRADE_DECISION:
                raise handover.ChannelError('candidate not ready')
        except (OSError, handover.ChannelError) as exc:
            self._discard(process, here)
            return b'!upgrade'
        # Phase 2: the candidate adopts the state, then every socket moves.
        try:
            here.settimeout(max(0.01, started + UPGRADE_DECISION - time.monotonic()))
            channel.send(b'STATE')
            channel.send(self._seal(handler))
            if channel.recv()[0] != b'A':
                raise handover.ChannelError('candidate refused state')
            self.departing = True
            handler.frozen = True
            self._stop_accepting()
            for other in self._others(handler):
                other.frozen = True
                other.reader.freeze()
            # Wait for every foreign handler to reach its request boundary;
            # accepted jobs keep running and answer on the same socket.
            for other in self._others(handler):
                if not other.settled.wait(FREEZE_WAIT):
                    raise handover.ChannelError('request did not settle')
            channel.send(b'TRANSFER')
            # The Z connection itself and every other live connection travel
            # with their unconsumed bytes; the replacement serves them next.
            for other in self._others(handler) + [handler]:
                if other.frozen_done.is_set() and other is handler:
                    continue
                channel.send(b'C' + other.conn_id + b'\0' + other.reader.tail(),
                             [other.request.fileno()])
            channel.send(b'LISTEN', [self.socket.fileno()])
            channel.send(b'DONE')
            if channel.recv()[0] != b'D':
                raise handover.ChannelError('candidate never bound')
        except (OSError, handover.ChannelError) as exc:
            # The old service still owns every socket and connection.
            self.departing = False
            handler.frozen = False
            for other in self._others(handler):
                other.frozen = False
                other.reader.frozen = False
                other.settled.clear()
            self._resume_accepting()
            self._discard(process, here)
            return b'!upgrade'
        here.close()
        return b'Z' + struct.pack('>I', process.pid)

    def _others(self, handler):
        with self.state_lock:
            return [h for h in self.handlers.values() if h is not handler]

    def _seal(self, handler):
        return json.dumps(self._snapshot(handler)).encode()

    def _snapshot(self, handler):
        with self.state_lock:
            others = [h for h in self.handlers.values() if h is not handler]
            tokens = {h.conn_id for h in others}
        imp = self.active_import
        import_state = None
        if imp is not None:
            import_state = {
                'owner': imp.owner_id if imp.owner_id in tokens else None,
                'revision': imp.revision, 'percent': imp.percent,
                'frames': imp.frames, 'directory': imp.directory,
                'comp_path': imp.comp_path, 'comp_bytes': imp.comp_bytes}
        archive = None
        if self.archive is not None:
            arc = self.archive
            archive = {'directory': arc.directory, 'revision': arc.revision,
                       'percent': arc.percent, 'frames': arc.frames,
                       'clip_count': arc.clip_count}
        return {
            'profile': str(self.profile),
            'replay_dir': None if self.replay_dir is None
            else str(self.replay_dir),
            'processor_dir': None if self.processors.directory is None
            else str(self.processors.directory),
            'delay_dir': None if self.delay_dir is None
            else str(self.delay_dir),
            'upgrade_dir': None if self.upgrade_dir is None
            else str(self.upgrade_dir),
            'spool': self.spool, 'import_seq': self.import_seq,
            'active': list(self.active),
            'processor': self.processors.export_state(),
            'archive': archive, 'import': import_state,
            'replay': None if self.replay_service is None
            else self.replay_service.export_state(),
            'replay_owner': self.replay_owner
            if self.replay_owner in tokens else None,
            'delay': None if self.delay_service is None
            else self.delay_service.export_state(),
        }

    def _stop_accepting(self):
        threading.Thread(target=self.shutdown, name='upgrade-stop',
                         daemon=True).start()

    def _resume_accepting(self):
        # shutdown() has already been requested; start a fresh serving loop.
        threading.Thread(target=self.serve_forever, args=(0.1,),
                         name='upgrade-resume', daemon=True).start()

    @staticmethod
    def _discard(process, channel):
        try:
            process.kill()
        except OSError:
            pass
        try:
            process.wait(timeout=1.0)
        except subprocess.TimeoutExpired:
            pass
        try:
            channel.close()
        except OSError:
            pass

    def job_started(self):
        with self.jobs_lock:
            self.jobs += 1

    def job_finished(self):
        with self.jobs_lock:
            self.jobs = max(0, self.jobs - 1)

    def request_departure(self):
        """Call once the successful Z reply has been written."""
        with getattr(self, '_departure_lock', threading.Lock()):
            if getattr(self, '_departure_started', False):
                return
            self._departure_started = True
        threading.Thread(target=self._depart, name='upgrade-depart',
                         daemon=True).start()

    def _depart(self):
        # The Z connection itself is not a job; every other accepted request
        # finishes and writes its reply before the process leaves.
        deadline = time.monotonic() + DEPART_WAIT
        while time.monotonic() < deadline:
            with self.jobs_lock:
                if self.jobs == 0:
                    break
            time.sleep(0.005)
        with self.jobs_lock:
            pass
        time.sleep(0.02)
        os._exit(0)

    # ---- restoration in the replacement -------------------------------

    def take_seed(self, fileno):
        with self.state_lock:
            return self.seeds.pop(fileno, None)

    def adopt_inherited(self, inherited):
        """Start an ordinary worker for each transferred connection."""
        for conn_id, fileno, tail in inherited:
            sock = socket.socket(fileno=fileno)
            sock.settimeout(Listener.timeout)
            with self.state_lock:
                self.seeds[sock.fileno()] = (conn_id, tail)
            self.slots.acquire()
            threading.Thread(
                target=self.process_request_thread, args=(sock, None),
                name='inherited-conn', daemon=True).start()

    def restore(self, state):
        revision, percent, outcome = state['active']
        self.active = (revision, percent, outcome)
        self.spool = state['spool']
        self.import_seq = state['import_seq']
        self.replay_owner = state.get('replay_owner')
        archive = state.get('archive')
        if archive is not None:
            self.archive = Archive(archive['directory'], archive['revision'],
                                   archive['percent'], archive['frames'],
                                   archive['clip_count'])
        session = state.get('import')
        if session is not None:
            imp = ImportSession(None, session['revision'], session['percent'],
                                session['frames'], session['directory'],
                                session['comp_path'],
                                owner_id=session['owner'])
            imp.comp_bytes = session['comp_bytes']
            self.active_import = imp
            self.import_owner = session['owner']
        if self.delay_service is not None:
            self.delay_service.import_state(state.get('delay'))
        if self.replay_service is not None:
            self.replay_service.import_state(state.get('replay'))
        self.processors.adopt(state.get('processor', 'builtin'))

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
        self.barrier_on = False
        self.drained = threading.Event()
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

    def barrier(self, expected):
        """Wait until every earlier dispatched reply has been written."""
        with self.cond:
            self.barrier_on = True
            self.expected = expected
            self.finished = True
            self.cond.notify_all()
        return self.drained.wait(UPGRADE_DECISION)

    def reset_barrier(self):
        """A failed upgrade leaves this connection and its writer usable."""
        with self.cond:
            self.barrier_on = False
            self.finished = False
            self.drained.clear()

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
                    if self.barrier_on:
                        # A handover waits for every dispatched reply, not
                        # just for the next sequence number: an earlier block
                        # may still be mixing on its own thread.
                        if self.unwritten == 0:
                            self.drained.set()
                        if self.finished and self.next_seq >= self.expected:
                            return
                        self.cond.wait(timeout=0.5)
                        continue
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
                if self.barrier_on:
                    self.cond.notify_all()


def is_m_request(request):
    return (len(request) >= 2 and request[0:1] == b'M'
            and request[1] in (0, 1))


class Listener(socketserver.StreamRequestHandler):
    timeout = 3

    def setup(self):
        super().setup()
        seed = self.server.take_seed(self.request.fileno())
        if seed is None:
            self.conn_id = os.urandom(8).hex().encode()
            self.imported = False
            self.reader = RequestReader()
        else:
            # A connection inherited through a handover: its owner identity
            # and any bytes already consumed travel with it.
            self.conn_id, tail = seed
            self.imported = True
            self.reader = RequestReader(queue=tail)
        self.frozen = False
        self.settled = threading.Event()
        self.done = threading.Event()
        self.upgrade_name = None
        self.transferred = False
        self.server.register_handler(self)

    def finish(self):
        try:
            self.server.unregister_handler(self)
            if not self.transferred:
                self.server.connection_closed(self)
        finally:
            try:
                super().finish()
            except OSError:
                pass
            self.done.set()
            self.settled.set()

    def handle(self):
        try:
            if self.imported:
                self.serve_imported()
            else:
                self.serve_connection()
        finally:
            # The connection has reached a request boundary (or ended).
            self.settled.set()

    # ---- a connection inherited from the departing service ------------

    def serve_imported(self):
        self.server.rebind_connection(self, self.conn_id)
        writer = OrderedReplyWriter(self.wfile)
        count = 0
        try:
            while True:
                request = self._read(writer)
                if request is None:
                    return
                body = self._answer(writer, count, request)
                if body is None:
                    return
                writer.submit(count, body)
                count += 1
                if body[:1] in (b'Z', b'!') or not is_m_request(request):
                    # The inherited service already settled its earlier
                    # jobs; every request here completes before the next read.
                    pass
        except (OSError, ValueError, Frozen):
            return
        finally:
            writer.close(count)

    # ---- an ordinary connection ---------------------------------------

    def serve_connection(self):
        writer = OrderedReplyWriter(self.wfile)
        count = 0
        try:
            while True:
                request = self._read(writer)
                if request is None:
                    return
                if request[:1] == b'Z' and self.server.upgrade_dir is not None:
                    self.upgrade_name = request[1:].decode('ascii') \
                        if UPGRADE_NAME_RE.fullmatch(request[1:]) else None
                    body = self._upgrade(writer, count)
                    try:
                        self.wfile.write(packet(body))
                        self.wfile.flush()
                    except OSError:
                        pass
                    if body[:1] == b'Z':
                        # The socket now belongs to the replacement; leave
                        # only after the reply is on the wire.
                        self.transferred = True
                        with self.server._handed_lock:
                            self.server._handed_sockets.add(id(self.request))
                        self.server.request_departure()
                        return
                    # Failed upgrade: this connection keeps serving.
                    writer.reset_barrier()
                    count += 1
                    continue
                revision, percent, outcome = self.server.active
                selection = self.server.processors.current_token()
                job = Job(count, request, time.monotonic(), revision,
                          percent, outcome, selection)
                writer.mark_dispatched()
                self.server.job_started()
                count += 1
                if is_m_request(request):
                    threading.Thread(
                        target=self._run_m_job, args=(writer, job),
                        name=f'tcp-m-{count}', daemon=True).start()
                else:
                    body = self._safe_process(job)
                    writer.submit(job.seq, body)
                    self.server.job_finished()
        except (OSError, ValueError, Frozen):
            pass
        finally:
            writer.close(count)

    def _read(self, writer):
        while True:
            try:
                return self.reader.read(self.request)
            except socket.timeout:
                if writer.busy() or self.reader.chunks:
                    # Pipelined replies or a paused upload keep the
                    # connection; the 3 s idle rule applies only to a quiet,
                    # request-free connection.
                    continue
                raise

    def _answer(self, writer, seq, request):
        revision, percent, outcome = self.server.active
        selection = self.server.processors.current_token()
        job = Job(seq, request, time.monotonic(), revision, percent, outcome,
                  selection)
        return self._safe_process(job)

    def _upgrade(self, writer, seq):
        """Drain earlier replies, then hand over; returns the Z reply."""
        if self.server.upgrade_dir is None:
            return b'!state'
        if self.upgrade_name is None:
            return b'!name'
        if not writer.barrier(seq):
            return b'!upgrade'
        return self.server.upgrade(self)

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
        try:
            body = self._safe_process(job)
        finally:
            self.server.job_finished()
        writer.submit(job.seq, body)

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
        if command == b'Z' and request[1:]:
            # Z<name> is only meaningful with --upgrade-dir; a bare Z keeps
            # the historic unknown-request reply.
            return b'!state'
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
    parser.add_argument('--upgrade-dir', type=Path,
                        help='directory holding trusted <name>/monitor.py candidates')
    args = parser.parse_args()
    if os.environ.get('MONITOR_HANDOVER_FD') is not None:
        # Started by a running service as a replacement candidate.
        candidate_main()
        return
    with Monitor(args.profile, args.replay_dir, args.processor_dir,
                 args.delay_dir, args.upgrade_dir) as server:
        _install_signals(server)
        print(server.server_address[1], flush=True)
        server.serve_forever(poll_interval=0.1)


def _install_signals(server):
    signal.signal(signal.SIGHUP, lambda *_: server.reload())

    def _terminate(_signum, _frame):
        # shutdown() must run off the serve_forever thread; the handler
        # only wakes the loop so the context manager can spool-clean.
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _terminate)


def candidate_main():
    """Serve in a departing process's place after an online upgrade."""
    channel = handover.Channel(socket.socket(
        socket.AF_UNIX, socket.SOCK_SEQPACKET,
        fileno=int(os.environ['MONITOR_HANDOVER_FD'])))
    channel.send(b'READY')
    if channel.recv()[0] != b'STATE':
        os._exit(2)
    state = json.loads(channel.recv()[0])
    headers = {'profile', 'replay_dir', 'processor_dir', 'delay_dir',
               'upgrade_dir', 'spool', 'import_seq', 'active', 'processor',
               'archive', 'import', 'replay', 'replay_owner', 'delay'}
    if set(state) != headers:
        os._exit(2)
    # State validated: tell the old service it may freeze and transfer.  If
    # this process dies now the old service keeps serving every socket.
    channel.send(b'A')
    if channel.recv()[0] != b'TRANSFER':
        os._exit(2)
    listener = None
    inherited = []
    while True:
        body, fds = channel.recv()
        if body == b'DONE':
            break
        if body == b'LISTEN':
            if len(fds) != 1 or listener is not None:
                os._exit(2)
            listener = socket.socket(fileno=fds[0])
            continue
        if listener is None or len(fds) != 1 or not body.startswith(b'C\0'):
            os._exit(2)
        conn_id, tail = body[1:].split(b'\0', 1)
        inherited.append((conn_id, fds[0], tail))
    if listener is None:
        os._exit(2)
    # Every inherited job is started before the old process is told to exit;
    # the sockets are ours from now on and the old process only finishes
    # the requests it had already accepted.
    server = Monitor(
        Path(state['profile']), _path(state['replay_dir']),
        _path(state['processor_dir']), _path(state['delay_dir']),
        _path(state['upgrade_dir']), wrap=listener)
    server.restore(state)
    _install_signals(server)
    server.adopt_inherited(inherited)
    channel.send(b'D')
    # Keep this channel open: it is the departing process's only confirmation
    # that the replacement is bound, and it closes when that process exits.
    server.serve_forever(poll_interval=0.1)


def _path(value):
    return None if value is None else Path(value)


if __name__ == '__main__':
    main()
