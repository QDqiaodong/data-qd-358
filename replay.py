"""Durable, disjoint live capture and sealed-range replay.

The capture file is a fixed-size ring of 4096 block slots.  Each slot is
overwritten only by the block whose number is 4096 greater, so every block in
the sealed retention window (the 2048 blocks below the committed watermark)
still has its original record until it leaves that window.  An open replay pins every block of its range as it is sealed (the pins are
taken under the same lock that commits the watermark), so the range stays
readable after the capture ring has moved far beyond it.

Record identity is the block number stored inside the record, plus a CRC over
the record body, so a torn or stale slot is treated as missing.
"""
import hashlib
import os
import struct
import threading
import zlib

BLOCK_FRAMES = 256
INPUT = struct.Struct('<hhh')
STEREO = struct.Struct('<hh')
FRAME_SIZE = INPUT.size
PCM_SIZE = BLOCK_FRAMES * STEREO.size
INPUT_SIZE = BLOCK_FRAMES * FRAME_SIZE

SLOTS = 4096
SLOT_MASK = SLOTS - 1
MAX_RETENTION = 2048
MAX_WINDOW = 2048
MAX_ADVANCE = 128
MAX_REPLAY = 512
U32_LIMIT = 0x100000000
U32_MAX = 0xffffffff

HEADER_SIZE = 4096
HEADER_SLOTS = (0, HEADER_SIZE // 2)
HEADER = struct.Struct('>4sIIII')      # magic, version, seq, watermark, crc
ENTRY = struct.Struct('>IIB16sI')      # block, revision, flag, digest, crc
ENTRY_SIZE = ENTRY.size + PCM_SIZE     # 1053
DATA_SIZE = HEADER_SIZE + SLOTS * ENTRY_SIZE
MAGIC = b'RPLY'
VERSION = 1
SILENCE = bytes(PCM_SIZE)


def digest_input(flag, payload):
    return hashlib.blake2b(bytes([flag]) + payload, digest_size=16).digest()


def mix_block(payload, percent):
    """Mix one 256-frame input block exactly as M does."""
    if len(payload) != INPUT_SIZE:
        raise ValueError('invalid PCM block')
    result = bytearray(PCM_SIZE)
    offset = 0
    for left, right, voice in INPUT.iter_unpack(payload):
        lo = max(-32768, min(32767, voice + left * percent // 100))
        hi = max(-32768, min(32767, voice + right * percent // 100))
        STEREO.pack_into(result, offset, lo, hi)
        offset += STEREO.size
    return bytes(result)


class CaptureStore:
    """Fixed-size ring file with a double-buffered, fsync-ordered header.

    Two header slots alternate.  A commit writes the inactive slot with a new
    sequence number and fsyncs before reporting success, so a torn header
    update falls back to the previous durable watermark and records are
    addressed by their stored block number rather than by trust in a slot.
    """

    def __init__(self, directory):
        os.makedirs(directory, exist_ok=True)
        self.path = os.path.join(directory, 'capture.dat')
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        size = os.fstat(self.fd).st_size
        if size < HEADER_SIZE:
            os.ftruncate(self.fd, 0)
            os.ftruncate(self.fd, DATA_SIZE)
            self.sequence = 0
            self.watermark = 0
            self._write_header(0, 0)
            return
        if size < DATA_SIZE:
            # Keep the valid header and grow the ring; records beyond the
            # prior end were never part of an acknowledged range.
            os.ftruncate(self.fd, DATA_SIZE)
        best = None
        for offset in HEADER_SLOTS:
            raw = os.pread(self.fd, HEADER.size, offset)
            fields = self._parse_header(raw)
            if fields is not None and (best is None or fields[0] > best[0]):
                best = fields
        if best is None:
            os.ftruncate(self.fd, 0)
            os.ftruncate(self.fd, DATA_SIZE)
            self.sequence = 0
            self.watermark = 0
            self._write_header(0, 0)
        else:
            self.sequence, self.watermark = best

    @staticmethod
    def _parse_header(raw):
        if len(raw) != HEADER.size:
            return None
        magic, version, sequence, watermark, crc = HEADER.unpack(raw)
        prefix = HEADER.pack(magic, version, sequence, watermark, 0)[:16]
        if (magic != MAGIC or version != VERSION
                or (zlib.crc32(prefix) & 0xffffffff) != crc):
            return None
        return sequence, watermark

    def _write_header(self, sequence, watermark):
        prefix = HEADER.pack(MAGIC, VERSION, sequence, watermark, 0)[:16]
        raw = HEADER.pack(MAGIC, VERSION, sequence, watermark,
                          zlib.crc32(prefix) & 0xffffffff)
        self._pwrite(raw, HEADER_SLOTS[sequence & 1])
        os.fsync(self.fd)

    def _pwrite(self, data, offset):
        view = memoryview(data)
        while view:
            written = os.pwrite(self.fd, view, offset)
            if not written:
                raise OSError('short write to replay capture')
            view = view[written:]
            offset += written

    def _slot_offset(self, block):
        return HEADER_SIZE + (block & SLOT_MASK) * ENTRY_SIZE

    def read(self, block):
        raw = os.pread(self.fd, ENTRY_SIZE, self._slot_offset(block))
        if len(raw) != ENTRY_SIZE:
            return None
        stored_block, revision, flag, digest, crc = ENTRY.unpack_from(raw)
        body = raw[ENTRY.size:]
        if stored_block != block:
            return None
        check = zlib.crc32(raw[:ENTRY.size - 4] + body) & 0xffffffff
        if check != crc:
            return None
        return revision, flag, digest, body

    def write(self, block, revision, flag, digest, pcm):
        head = ENTRY.pack(block, revision, flag, digest, 0)[:-4]
        crc = zlib.crc32(head + pcm) & 0xffffffff
        raw = ENTRY.pack(block, revision, flag, digest, crc) + pcm
        self._pwrite(raw, self._slot_offset(block))
        os.fsync(self.fd)

    def commit(self, watermark):
        if watermark != self.watermark:
            sequence = (self.sequence + 1) & 0xffffffff
            self._write_header(sequence, watermark)
            self.sequence = sequence
            self.watermark = watermark

    def close(self):
        try:
            os.close(self.fd)
        except OSError:
            pass


class ReplaySession:
    def __init__(self, owner, start, end):
        self.owner = owner
        self.start = start
        self.end = end
        self.cursor = start
        # block -> (revision, pcm) or None (sealed but never recorded)
        self.pins = {}


class ReplayService:
    """Serialized W/K decisions and the single service-wide replay cursor."""

    def __init__(self, directory):
        self.lock = threading.RLock()
        self.store = CaptureStore(directory)
        self.watermark = self.store.watermark
        self.active = None

    def close(self):
        self.store.close()

    # ---- capture ------------------------------------------------------

    def write(self, block, flag, payload, revision, percent):
        with self.lock:
            upper = min(self.watermark + MAX_WINDOW, U32_LIMIT)
            if not self.watermark <= block < upper:
                return b'!range'
            digest = digest_input(flag, payload)
            record = self.store.read(block)
            if record is not None:
                stored_revision, _stored_flag, stored_digest, _pcm = record
                if stored_digest == digest:
                    return b'W' + struct.pack('>I', stored_revision)
                return b'!conflict'
            pcm = mix_block(payload, percent if flag else 100)
            self.store.write(block, revision, flag, digest, pcm)
            return b'W' + struct.pack('>I', revision)

    def commit(self, new_watermark):
        with self.lock:
            old = self.watermark
            if (new_watermark > U32_MAX or new_watermark < old
                    or new_watermark > min(old + MAX_ADVANCE, U32_MAX)):
                return b'!range'
            if new_watermark == old:
                return b'K' + struct.pack('>I', old)
            self._pin_range(old, new_watermark)
            self.store.commit(new_watermark)
            self.watermark = new_watermark
            return b'K' + struct.pack('>I', new_watermark)

    # ---- replay -------------------------------------------------------

    def _record(self, block):
        record = self.store.read(block)
        if record is None:
            return None
        revision, _flag, _digest, pcm = record
        return revision, pcm

    def _pin_range(self, low, high):
        session = self.active
        if session is None:
            return
        first = max(session.start, low)
        last = min(session.end, high)
        for block in range(first, last):
            if block not in session.pins:
                session.pins[block] = self._record(block)

    def open(self, owner, start, count):
        with self.lock:
            watermark = self.watermark
            low = max(0, watermark - MAX_RETENTION)
            if (count < 1 or count > MAX_REPLAY
                    or not low <= start <= watermark):
                return b'!range'
            end = start + count
            if end > U32_MAX:
                return b'!range'
            if self.active is not None:
                return b'!busy'
            session = ReplaySession(owner, start, end)
            # Sealed blocks are pinned while still under the decision lock, so
            # the set is consistent with the watermark just read.
            for block in range(start, min(end, watermark)):
                session.pins[block] = self._record(block)
            self.active = session
            return b'H' + struct.pack('>I', end)

    def read(self, owner):
        with self.lock:
            session = self.active
            if session is None or session.owner is not owner:
                return b'!state'
            if session.cursor >= session.end:
                self.active = None
                return b'!end'
            block = session.cursor
            if block >= self.watermark:
                return b'!pending'
            if block not in session.pins:
                session.pins[block] = self._record(block)
            record = session.pins[block]
            session.cursor += 1
            if record is None:
                return (b'R' + struct.pack('>I', block)
                        + struct.pack('>I', 0) + b'\x00' + SILENCE)
            revision, pcm = record
            return (b'R' + struct.pack('>I', block)
                    + struct.pack('>I', revision) + b'\x01' + pcm)

    def disconnect(self, owner):
        with self.lock:
            if self.active is not None and self.active.owner is owner:
                self.active = None

    # ---- online upgrade state -----------------------------------------

    def export_state(self):
        """Snapshot of the live replay cursor and its pinned blocks."""
        with self.lock:
            session = self.active
            if session is None:
                return None
            pins = []
            for block, record in sorted(session.pins.items()):
                if record is None:
                    pins.append([block, None])
                else:
                    pins.append([block, [record[0], record[1].hex()]])
            return {'start': session.start, 'end': session.end,
                    'cursor': session.cursor, 'pins': pins}

    def import_state(self, state):
        """Adopt a carried cursor; its owner is rebound to the connection."""
        if not state:
            return
        with self.lock:
            session = ReplaySession(None, state['start'], state['end'])
            session.cursor = state['cursor']
            for block, record in state['pins']:
                if record is None:
                    session.pins[block] = None
                else:
                    session.pins[block] = (record[0], bytes.fromhex(record[1]))
            self.active = session

    def rebind(self, owner):
        """Bind a carried cursor to the connection that carried it."""
        with self.lock:
            session = self.active
            if session is None:
                return False
            session.owner = owner
            return True
