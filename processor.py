"""Online external mix processors over controlled Unix stream sockets.

A processor directory contains ``<name>.sock`` listening Unix stream sockets
for every ready processor.  ``name`` is 1..16 lowercase ASCII letters/digits;
``builtin`` is reserved and never names a socket.

Wire protocol (same big-endian u32 length prefix and 2048-byte body cap as
the TCP monitor protocol):

  J                         readiness probe; the processor answers ``J``
  M<gen:>I><gain:B><pcm>    mix request.  ``gen`` is the frozen profile
                            revision (the configuration generation),
                            ``gain`` is the block's effective percentage
                            (speech flag ? background : 100), and ``pcm`` is
                            the original ``M`` input PCM (three little-endian
                            int16 samples per frame).
  M<gen:>I><stereo pcm>     legacy TCP M reply; generation, frame count and
                            PCM correspond to the request.

The service opens at most two Unix connections per processor.  Each
connection runs one writer and one reader thread; requests are written and
responses matched in strict submission (FIFO) order.  A per-block 500 ms
deadline measured from receipt of the complete TCP ``M`` drives builtin
fallback; every block receives exactly one TCP reply.

A successful ``U<name>`` publishes a new immutable selection token (epoch).
Block jobs capture the token at acceptance.  Faults only downgrade the
current selection when their token is still the published one, so late
answers or failures from an old processor can never rewrite a later
successful selection.
"""
import collections
import queue
import re
import socket
import struct
import threading
import time
from pathlib import Path

MAX_PACKET = 2048
NAME_RE = re.compile(rb'^[a-z0-9]{1,16}$')
PROBE_TIMEOUT = 0.5
BLOCK_TIMEOUT = 0.5
MAX_CONNS_PER_PROCESSOR = 2
# Slightly under one second so the observed release stays inside the
# mandated one-second bound even with timer/scheduler latency.  Every block
# deadline is 500 ms, so pre-switch blocks have already settled by then.
RELEASE_DELAY = 0.9

U32 = struct.Struct('>I')
STEREO_FRAME_SIZE = 4
INPUT_FRAME_SIZE = 6
MAX_FRAMES = 256


def packet(content):
    return U32.pack(len(content)) + content


class ProcessorProtocolError(Exception):
    """A processor sent a framing or protocol reply that cannot be used."""


def recv_exact(sock, size, deadline=None):
    """Read exactly ``size`` bytes; ``deadline`` is an absolute monotonic time."""
    data = bytearray()
    while len(data) < size:
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('processor receive deadline exceeded')
            # Wait up to the absolute deadline for each recv; a slow but
            # within-budget candidate must not be aborted by a shorter cap.
            sock.settimeout(remaining)
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise ConnectionError('processor connection closed')
        data.extend(chunk)
    return bytes(data)


def read_packet(sock, deadline=None):
    prefix = recv_exact(sock, 4, deadline)
    length, = U32.unpack(prefix)
    if not 1 <= length <= MAX_PACKET:
        raise ProcessorProtocolError('processor packet length out of range')
    return recv_exact(sock, length, deadline)


def valid_m_reply(body, generation, input_frames):
    """Structural check of a processor's legacy M response."""
    if len(body) < 5 or body[0] != ord('M'):
        return False
    reply_gen, = U32.unpack_from(body, 1)
    if reply_gen != generation:
        return False
    pcm = body[5:]
    if input_frames < 1 or input_frames > MAX_FRAMES:
        return False
    return len(pcm) == input_frames * STEREO_FRAME_SIZE


class Selection:
    """Immutable processor/configuration epoch captured by one accepted block."""

    __slots__ = ('epoch', 'name')

    def __init__(self, epoch, name):
        self.epoch = epoch
        self.name = name


class Slot:
    """One FIFO-matched request on a Unix connection."""

    __slots__ = ('event', 'response', 'error', 'abandoned')

    def __init__(self):
        self.event = threading.Event()
        self.response = None
        self.error = None
        # Set by the block worker once its own deadline elapsed; the slot
        # stays in the connection FIFO so late wire replies keep matching
        # in order instead of shifting onto the next request.
        self.abandoned = False


class UnixConn:
    """One established Unix stream connection with FIFO request matching."""

    def __init__(self, name, sock):
        self.name = name
        self.sock = sock
        self._send_queue = queue.Queue()
        self.pending = collections.deque()
        self.alive = True
        self._closing = False
        self._writer = threading.Thread(
            target=self._write_loop, name=f'proc-{name}-write', daemon=True)
        self._reader = threading.Thread(
            target=self._read_loop, name=f'proc-{name}-read', daemon=True)
        self._writer.start()
        self._reader.start()

    def submit(self, body):
        slot = Slot()
        self._send_queue.put((body, slot))
        return slot

    def close(self):
        self._closing = True
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass
        try:
            self._send_queue.put_nowait(None)
        except queue.Full:
            pass

    def _die(self):
        self.alive = False
        try:
            self.sock.close()
        except OSError:
            pass

    def _fail_all(self, error):
        while True:
            try:
                slot = self.pending.popleft()
            except IndexError:
                break
            if slot.response is None and slot.error is None:
                slot.error = error
                slot.event.set()

    def _write_loop(self):
        while True:
            item = self._send_queue.get()
            if item is None:
                return
            body, slot = item
            # Append before writing so reader-side matching order is exactly
            # the order bytes are written on this connection.
            self.pending.append(slot)
            try:
                self.sock.sendall(packet(body))
            except OSError as exc:
                self._fail_all(exc)
                self._die()
                return

    def _read_loop(self):
        try:
            while True:
                body = read_packet(self.sock)
                try:
                    slot = self.pending.popleft()
                except IndexError:
                    raise ProcessorProtocolError('unsolicited processor reply')
                slot.response = body
                slot.event.set()
        except Exception as exc:  # hangup, timeout, framing/protocol error
            if not self._closing:
                self._fail_all(exc)
        finally:
            self._die()


class ProcessorPool:
    """At most two Unix connections to one processor name."""

    def __init__(self, name, socket_path):
        self.name = name
        self.path = Path(socket_path)
        self.lock = threading.Lock()
        self.open_lock = threading.Lock()
        self.conns = []
        self.timer = None

    def adopt(self, sock):
        conn = UnixConn(self.name, sock)
        with self.lock:
            self.conns.append(conn)
        return conn

    def _connect(self, deadline):
        """Open a new connection and start its FIFO threads (not registered)."""
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            remaining = deadline - time.monotonic()
            sock.settimeout(max(0.01, remaining))
            sock.connect(str(self.path))
            sock.settimeout(None)
            return UnixConn(self.name, sock)
        except BaseException:
            try:
                sock.close()
            except OSError:
                pass
            raise

    def acquire(self, deadline):
        """Return a live connection, opening a second one for pipeline depth.

        Connection creation is serialized so the per-processor two-socket
        cap can never be exceeded even when many block jobs arrive at once.
        """
        with self.open_lock:
            with self.lock:
                alive = [c for c in self.conns if c.alive]
                self.conns = alive
                if alive:
                    chosen = min(alive, key=lambda c: len(c.pending))
                    if (len(alive) >= MAX_CONNS_PER_PROCESSOR
                            or len(chosen.pending) == 0):
                        return chosen
                else:
                    chosen = None
            try:
                conn = self._connect(deadline)
            except OSError:
                if chosen is not None and chosen.alive:
                    return chosen
                raise
            with self.lock:
                self.conns.append(conn)
            return conn

    def close_all(self):
        timer = self.timer
        if timer is not None:
            timer.cancel()
            self.timer = None
        with self.lock:
            conns = list(self.conns)
            self.conns = []
        for conn in conns:
            conn.close()

    def schedule_release(self, delay=RELEASE_DELAY):
        """Release connections after a switch/failure grace period."""
        timer = threading.Timer(delay, self.close_all)
        timer.daemon = True
        with self.lock:
            if self.timer is not None:
                self.timer.cancel()
            self.timer = timer
        timer.start()


class ProcessorManager:
    """Owns the current selection, per-processor pools and selection lock."""

    def __init__(self, directory):
        self.directory = Path(directory) if directory is not None else None
        self.lock = threading.RLock()
        self._epoch = 0
        self.current = Selection(0, 'builtin')
        # At most one active pool (the current named selection); retired
        # pools linger only for the one-second release grace period.
        self.pools = {}
        self.retired = []
        # A single selection at a time service-wide; concurrent U gets !busy.
        self.select_lock = threading.Lock()

    @property
    def enabled(self):
        return self.directory is not None

    def current_name(self):
        with self.lock:
            return self.current.name

    def current_token(self):
        with self.lock:
            return self.current

    def _retire_locked(self, pool):
        """Move an active pool to the one-second release path (lock held)."""
        self.retired.append(pool)
        pool.schedule_release()

    def _close_retired_for(self, name):
        """Release any lingering pool of ``name`` before probing it again.

        Keeps the service's total established connections to one processor
        at or below two even when a name is re-selected inside the grace
        window.
        """
        with self.lock:
            pending = [p for p in self.retired if p.name == name]
            self.retired = [p for p in self.retired if p.name != name]
        for pool in pending:
            pool.close_all()

    # ---- selection (TCP U) -------------------------------------------

    def export_state(self):
        """The selection name carried across an online service upgrade."""
        with self.lock:
            return self.current.name

    def adopt(self, name):
        """Re-establish a carried-over selection in a new process.

        The selection name is preserved even if the readiness probe fails;
        the first block then uses the builtin fallback and the usual fault
        downgrade applies, exactly as after a processor failure.
        """
        if self.directory is None or name == 'builtin':
            return
        with self.lock:
            self._epoch += 1
            self.current = Selection(self._epoch, name)
        try:
            sock = self.probe(name)
        except Exception:
            return
        pool = ProcessorPool(name, self.directory / f'{name}.sock')
        pool.adopt(sock)
        with self.lock:
            stale = self.pools.pop(name, None)
            self.pools[name] = pool
        if stale is not None:
            stale.close_all()


    def probe(self, name):
        """Connect and complete J/J within PROBE_TIMEOUT; return the socket."""
        path = self.directory / f'{name}.sock'
        deadline = time.monotonic() + PROBE_TIMEOUT
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.settimeout(PROBE_TIMEOUT)
            sock.connect(str(path))
            sock.sendall(packet(b'J'))
            body = read_packet(sock, deadline)
            if body != b'J':
                raise ProcessorProtocolError('processor did not answer J')
            sock.settimeout(None)
            return sock
        except BaseException:
            try:
                sock.close()
            except OSError:
                pass
            raise

    def select(self, name_bytes):
        """Handle a U<name> request; return the exact TCP reply body."""
        if self.directory is None:
            return b'!state'
        if NAME_RE.fullmatch(name_bytes) is None:
            return b'!name'
        name = name_bytes.decode('ascii')
        if not self.select_lock.acquire(blocking=False):
            return b'!busy'
        try:
            if name == 'builtin':
                with self.lock:
                    for old_name in list(self.pools):
                        pool = self.pools.pop(old_name)
                        self._retire_locked(pool)
                    self._epoch += 1
                    self.current = Selection(self._epoch, 'builtin')
                return b'Ubuiltin'

            with self.lock:
                already_current = self.current.name == name
            if already_current:
                # The active selection was already proven ready; idempotent.
                return b'U' + name_bytes

            # Tear down any grace-period pool of this same processor first so
            # the probe connection stays within the two-connection cap.
            self._close_retired_for(name)

            try:
                sock = self.probe(name)
            except Exception:
                # Candidate failed readiness: keep the original selection.
                return b'!processor'

            with self.lock:
                stale_pool = self.pools.pop(name, None)
                pool = ProcessorPool(name, self.directory / f'{name}.sock')
                pool.adopt(sock)  # the J connection is pool connection #1
                self.pools[name] = pool
                self._epoch += 1
                self.current = Selection(self._epoch, name)
                retired_names = [n for n in self.pools if n != name]
                for old_name in retired_names:
                    old_pool = self.pools.pop(old_name)
                    self._retire_locked(old_pool)
            # A same-name active pool can only exist via the earlier-current
            # shortcut path; replace it outright.
            if stale_pool is not None:
                stale_pool.close_all()
            return b'U' + name_bytes
        finally:
            self.select_lock.release()

    # ---- block mixing -------------------------------------------------

    def _fault(self, token):
        """Downgrade to builtin only if this exact selection is current."""
        pool_to_close = None
        with self.lock:
            if self.current is token:
                self._epoch += 1
                self.current = Selection(self._epoch, 'builtin')
                pool_to_close = self.pools.pop(token.name, None)
        if pool_to_close is not None:
            pool_to_close.close_all()

    def mix(self, token, generation, gain, pcm, deadline):
        """Return the validated processor M body, or None for builtin fallback."""
        with self.lock:
            pool = self.pools.get(token.name)
        if pool is None:
            self._fault(token)
            return None
        try:
            conn = pool.acquire(deadline)
        except OSError:
            self._fault(token)
            return None

        request_body = (b'M' + U32.pack(generation)
                         + bytes((gain,)) + pcm)
        slot = conn.submit(request_body)
        remaining = deadline - time.monotonic()
        if not slot.event.wait(max(0.0, remaining)):
            slot.abandoned = True
            self._fault(token)
            return None
        if slot.error is not None:
            self._fault(token)
            return None
        reply = slot.response
        frames = len(pcm) // INPUT_FRAME_SIZE
        if not valid_m_reply(reply, generation, frames):
            try:
                conn.close()
            except OSError:
                pass
            self._fault(token)
            return None
        return reply

    def close(self):
        with self.lock:
            pools = list(self.pools.values()) + list(self.retired)
            self.pools.clear()
            self.retired.clear()
        for pool in pools:
            pool.close_all()
