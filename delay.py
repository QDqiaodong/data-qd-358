"""Durable delayed airing between live capture and sealed broadcast output.

The service keeps one fixed data file holding two header slots plus 4096
block slots.  A slot carries one 256-frame input block, already mixed with
the gain/revision that were active when it was accepted, so auditioning
(``V``) never changes with mute instructions or the release boundary.

A block is *retained* while its slot still addresses the current block:
``acked <= block < received``.  ``report`` (``L``) freezes the muted flag
of the released blocks; afterwards the flag and audio of a sealed block can
never change.  ``T`` advances the acknowledged boundary; only blocks in
``[acked, watermark)`` are readable via ``O``.

The header is double-buffered with a sequence number and CRC, so every
acknowledged ``X``/``Y``/``L``/``T`` decision survives a sudden process
exit: an update is written to the inactive slot and fsynced before replying.
Slot records carry their block number and a CRC, so a torn write reads as
absent and an un-replied ``A`` is either wholly present or wholly absent.
"""
import os
import struct
import threading
import zlib
import hashlib

BLOCK_FRAMES = 256
INPUT = struct.Struct('<hhh')
STEREO = struct.Struct('<hh')
INPUT_SIZE = BLOCK_FRAMES * INPUT.size      # 1536
PCM_SIZE = BLOCK_FRAMES * STEREO.size       # 1024

SLOTS = 4096
MAX_UNACK = 4096
MAX_SEALED_UNACK = 512
MAX_ADVANCE = 128
TAIL_MARGIN = 8
MAX_INSTRUCTIONS = 64
U32_MAX = 0xffffffff

HEADER_SIZE = 1024
HEADER_SLOTS = (0, HEADER_SIZE)
HEADER = struct.Struct('>4sIIIII')          # magic, version, seq, wm, acked, count
INSTRUCTION = struct.Struct('>III')         # id, start, end (end exclusive)
SLOT = struct.Struct('>IIB16s1024sI')       # block, revision, state, digest, pcm, crc
SLOT_SIZE = SLOT.size                       # 1049
DATA_SIZE = HEADER_SIZE * 2 + SLOTS * SLOT_SIZE

MAGIC = b'DLY1'
VERSION = 1
SEALED = 1
MUTED = 2
SILENCE = bytes(PCM_SIZE)


def digest_input(flag, payload):
    return hashlib.blake2b(bytes([flag]) + payload, digest_size=16).digest()


def mix_block(payload, percent):
    """Mix one 256-frame input block exactly as live ``M`` does."""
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


HEADER_PREFIX = HEADER.size + MAX_INSTRUCTIONS * INSTRUCTION.size
HEADER_END = HEADER_PREFIX + 4             # CRC follows the filled entries


def _header_bytes(sequence, watermark, acked, instructions):
    entries = b''.join(INSTRUCTION.pack(*entry) for entry in instructions)
    prefix = HEADER.pack(MAGIC, VERSION, sequence, watermark, acked,
                         len(instructions)) + entries
    # Pad to the full fixed extent so the CRC always sits at HEADER_PREFIX.
    prefix += bytes(HEADER_PREFIX - len(prefix))
    raw = prefix + struct.pack('>I', zlib.crc32(prefix) & 0xffffffff)
    return raw + bytes(HEADER_SIZE - len(raw))


def _parse_header(raw):
    if len(raw) != HEADER_SIZE:
        return None
    prefix = raw[:HEADER_PREFIX]
    stored_crc, = struct.unpack_from('>I', raw, HEADER_PREFIX)
    if (zlib.crc32(prefix) & 0xffffffff) != stored_crc:
        return None
    magic, version, sequence, watermark, acked, count = HEADER.unpack_from(raw)
    if magic != MAGIC or version != VERSION or count > MAX_INSTRUCTIONS:
        return None
    entries = []
    offset = HEADER.size
    for _ in range(count):
        entries.append(INSTRUCTION.unpack_from(raw, offset))
        offset += INSTRUCTION.size
    return sequence, watermark, acked, entries


class DelayStore:
    """One fixed data file: two durable header slots and the block ring."""

    def __init__(self, directory):
        os.makedirs(directory, exist_ok=True)
        self.path = os.path.join(directory, 'delay.dat')
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        size = os.fstat(self.fd).st_size
        if size < DATA_SIZE:
            # Grow to the fixed logical size; a short file has no usable
            # header or records, so fresh state falls back to zeros.
            os.ftruncate(self.fd, DATA_SIZE)
        best = None
        for offset in HEADER_SLOTS:
            fields = _parse_header(os.pread(self.fd, HEADER_SIZE, offset))
            if fields is not None and (best is None or fields[0] > best[0]):
                best = fields
        if best is None:
            self.sequence = 0
            self.watermark = 0
            self.acked = 0
            self.instructions = []
            self._write_header(0, 0, 0, [])
        else:
            self.sequence, self.watermark, self.acked, self.instructions = best

    def _pwrite(self, data, offset):
        view = memoryview(data)
        while view:
            written = os.pwrite(self.fd, view, offset)
            if not written:
                raise OSError('short write to delay data')
            view = view[written:]
            offset += written

    def _slot_offset(self, block):
        return HEADER_SIZE * 2 + (block % SLOTS) * SLOT_SIZE

    def read_slot(self, block):
        raw = os.pread(self.fd, SLOT_SIZE, self._slot_offset(block))
        if len(raw) != SLOT_SIZE:
            return None
        stored_block, revision, state, digest, pcm, crc = SLOT.unpack(raw)
        if stored_block != block:
            return None
        check = zlib.crc32(raw[:SLOT_SIZE - 4]) & 0xffffffff
        if check != crc:
            return None
        return revision, state, digest, pcm

    def _slot_bytes(self, block, revision, state, digest, pcm):
        head = SLOT.pack(block, revision, state, digest, pcm, 0)[:-4]
        crc = zlib.crc32(head) & 0xffffffff
        return SLOT.pack(block, revision, state, digest, pcm, crc)

    def write_slot(self, block, revision, state, digest, pcm, sync=True):
        self._pwrite(self._slot_bytes(block, revision, state, digest, pcm),
                     self._slot_offset(block))
        if sync:
            os.fsync(self.fd)

    def sync(self):
        os.fsync(self.fd)

    def write_header(self, sequence, watermark, acked, instructions):
        raw = _header_bytes(sequence, watermark, acked, instructions)
        self._pwrite(raw, HEADER_SLOTS[sequence & 1])
        os.fsync(self.fd)

    def _write_header(self, sequence, watermark, acked, instructions):
        self.write_header(sequence, watermark, acked, instructions)

    def close(self):
        try:
            os.close(self.fd)
        except OSError:
            pass


class DelayService:
    """Serialized A/V/X/Y/L/O/T decisions for one service-wide buffer."""

    def __init__(self, directory):
        self.lock = threading.RLock()
        self.store = DelayStore(directory)
        self.watermark = self.store.watermark
        self.acked = self.store.acked
        # An instruction whose whole interval lies inside the released range
        # expired before the process exited; do not resurrect it.
        self.instructions = [entry for entry in self.store.instructions
                             if entry[2] > self.watermark]
        # Highest contiguous received block; blocks < it occupy the ring.
        self.received = self._recover_received()

    def close(self):
        self.store.close()

    def _recover_received(self):
        # Receipt is contiguous from the acknowledgement boundary; a slot
        # proves a block was accepted (an interrupted write reads as absent).
        block = self.acked
        limit = min(self.acked + MAX_UNACK, U32_MAX)
        while block < limit and self.store.read_slot(block) is not None:
            block += 1
        return block

    # -------- instruction helpers -------------------------------------

    def _active_ids(self):
        return {entry[0] for entry in self.instructions}

    def _is_muted(self, block):
        for _id, start, end in self.instructions:
            if start <= block < end:
                return True
        return False

    def _commit(self):
        sequence = (self.store.sequence + 1) & 0xffffffff
        self.store.write_header(sequence, self.watermark, self.acked,
                                self.instructions)
        self.store.sequence = sequence

    # -------- capture -------------------------------------------------

    def write(self, block, flag, payload, revision, percent):
        with self.lock:
            if block >= U32_MAX:
                return b'!range'
            if block < self.acked:
                return b'!range'
            digest = digest_input(flag, payload)
            if block >= self.received:
                if block != self.received:
                    return b'!range'
                if self.received - self.acked >= MAX_UNACK:
                    return b'!full'
                pcm = mix_block(payload, percent if flag else 100)
                self.store.write_slot(block, revision, 0, digest, pcm)
                self.received = block + 1
                return b'A' + struct.pack('>I', revision)
            record = self.store.read_slot(block)
            if record is None:
                return b'!conflict'
            stored_revision, _state, stored_digest, _pcm = record
            if stored_digest == digest:
                return b'A' + struct.pack('>I', stored_revision)
            return b'!conflict'

    # -------- audition / released read ---------------------------------

    def audition(self, block):
        with self.lock:
            if block >= U32_MAX:
                return b'!range'
            if block < self.acked or block >= self.received:
                return b'!range'
            record = self.store.read_slot(block)
            if record is None:
                return b'!range'
            revision, _state, _digest, pcm = record
            return b'V' + struct.pack('>I', revision) + pcm

    def release(self, new_watermark):
        with self.lock:
            if new_watermark < self.watermark:
                return b'!range'
            if new_watermark == self.watermark:
                return b'L' + struct.pack('>I', self.watermark)
            if new_watermark - self.watermark > MAX_ADVANCE:
                return b'!range'
            if new_watermark > self.received:
                return b'!range'
            if self.received - new_watermark < TAIL_MARGIN:
                return b'!range'
            if new_watermark >= U32_MAX:
                return b'!range'
            if new_watermark - self.acked > MAX_SEALED_UNACK:
                return b'!full'
            former = self.watermark
            # Validate every block to seal before changing any slot, so a
            # rejected release leaves all released flags untouched.
            for block in range(former, new_watermark):
                if self.store.read_slot(block) is None:
                    return b'!range'
            for block in range(former, new_watermark):
                revision, _state, digest, pcm = self.store.read_slot(block)
                state = SEALED | (MUTED if self._is_muted(block) else 0)
                self.store.write_slot(block, revision, state, digest, pcm,
                                      sync=False)
            self.store.sync()
            # Any instruction whose whole interval now lies released expires;
            # one that still reaches past the boundary keeps muting the
            # blocks that have not been released yet.
            remaining = [entry for entry in self.instructions
                         if entry[2] > new_watermark]
            self.watermark = new_watermark
            self.instructions = remaining
            self._commit()
            return b'L' + struct.pack('>I', new_watermark)

    def acknowledge(self, new_acked):
        with self.lock:
            if new_acked < self.acked or new_acked > self.watermark:
                return b'!range'
            if new_acked == self.acked:
                return b'T' + struct.pack('>I', self.acked)
            self.acked = new_acked
            self._commit()
            return b'T' + struct.pack('>I', new_acked)

    def released(self, block):
        with self.lock:
            if block >= U32_MAX:
                return b'!range'
            if block < self.acked:
                return b'!range'
            if block >= self.watermark:
                return b'!pending'
            record = self.store.read_slot(block)
            if record is None:
                return b'!range'
            revision, state, _digest, pcm = record
            muted = state & MUTED
            body = SILENCE if muted else pcm
            return (b'O' + struct.pack('>I', block)
                    + struct.pack('>I', revision)
                    + bytes([1 if muted else 0]) + body)

    # -------- online upgrade state ------------------------------------

    def export_state(self):
        """Carry every retained (unacknowledged) slot and the boundaries.

        The header always holds the durable watermark, acknowledgement and
        instruction set; blocks above the acknowledgement boundary are only
        in ring slots, so their content travels as a snapshot.
        """
        with self.lock:
            slots = []
            for block in range(self.acked, self.received):
                record = self.store.read_slot(block)
                if record is None:
                    continue
                revision, state, digest, pcm = record
                slots.append([block, revision, state, digest.hex(),
                              pcm.hex()])
            return {'watermark': self.watermark, 'acked': self.acked,
                    'received': self.received,
                    'instructions': [list(entry) for entry in self.instructions],
                    'slots': slots}

    def import_state(self, state):
        """Adopt carried slots and boundaries in the new service."""
        if not state:
            return
        with self.lock:
            slots = [(int(block), int(revision), int(state_bits),
                      bytes.fromhex(digest), bytes.fromhex(pcm))
                     for block, revision, state_bits, digest, pcm
                     in state.get('slots', [])]
            for block, revision, state_bits, digest, pcm in slots:
                self.store.write_slot(block, revision, state_bits, digest, pcm,
                                      sync=False)
            if slots:
                self.store.sync()
            instructions = [tuple(entry) for entry in
                            state.get('instructions', self.instructions)]
            watermark = state.get('watermark', self.watermark)
            acked = state.get('acked', self.acked)
            if watermark > self.watermark or instructions != self.instructions \
                    or acked != self.acked:
                sequence = (self.store.sequence + 1) & 0xffffffff
                self.store.write_header(sequence, watermark, acked,
                                        instructions)
                self.store.sequence = sequence
            self.watermark = watermark
            self.acked = acked
            self.instructions = instructions
            self.received = max(self.received,
                                int(state.get('received', self.received)))


    def schedule_mute(self, instruction_id, start, end):
        with self.lock:
            if instruction_id == 0 or start >= end or end >= U32_MAX:
                return b'!range'
            if not (self.watermark <= start and end <= self.received):
                return b'!range'
            if instruction_id in self._active_ids():
                return b'!conflict'
            if len(self.instructions) >= MAX_INSTRUCTIONS:
                return b'!full'
            self.instructions.append((instruction_id, start, end))
            self._commit()
            return b'X'

    def withdraw_mute(self, instruction_id):
        with self.lock:
            if instruction_id == 0:
                return b'!range'
            found = None
            for entry in self.instructions:
                if entry[0] == instruction_id:
                    found = entry
                    break
            if found is None:
                return b'!range'
            self.instructions.remove(found)
            self._commit()
            return b'Y'
