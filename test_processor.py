"""Acceptance tests for online external processor switching.

An independent scripted Unix-stream processor (separate socket endpoint, own
protocol implementation) and raw pipelining TCP clients drive the real
``monitor.py`` subprocess launched with ``--processor-dir``.

The tests exercise the mandated acceptance scenario:

  alpha holds one in-flight block -> select beta -> SIGHUP between two
  differently-audible blocks -> beta answers its first block with half a
  response and stalls until the 500 ms fallback -> three complete replies
  on one TCP connection are accurate, ordered and exactly-once; control
  S / U / builtin-M calls meet the 300 ms budget; an old processor's late
  failure/result after a later successful selection cannot move the choice.

Plus the two-connection cap, reconnect, busy/name/state replies and the
four-connection/eight-block pipeline load against a hung processor.
"""
import json
import select
import signal
import socket
import struct
import tempfile
import threading
import time
import unittest
from pathlib import Path

from monitor import FRAME, STEREO, mix, packet, receive
from session import install, launch, listen_port, stop

# Three-frame blocks with strongly distinct audio.
AUDIO_A = b''.join(FRAME.pack(*f) for f in (
    (1000, -1000, 2000), (32767, -32768, 5000), (-100, -104, -32768)))
AUDIO_B1 = b''.join(FRAME.pack(*f) for f in (
    (500, 600, 700), (-2000, 3000, -4000), (10, 20, 30)))
AUDIO_B2 = b''.join(FRAME.pack(*f) for f in (
    (-1500, 1200, 8000), (30000, -30000, 1000), (-5, 7, -9)))
AUDIO_CTRL = b''.join(FRAME.pack(*f) for f in (
    (111, 222, 333), (-444, 555, -666), (777, -888, 999)))


def clip16(value):
    return max(-32768, min(32767, value))


def m_request(pcm, flag=1):
    return b'M' + bytes([flag]) + pcm


def m_reply(revision, pcm, gain):
    return b'M' + struct.pack('>I', revision) + mix(pcm, gain)


def distinctive_reply(gen, gain, pcm):
    """A processor output that is provably not the builtin mix: +1/lane."""
    base = mix(pcm, gain)
    out = bytearray()
    for left, right in STEREO.iter_unpack(base):
        out += STEREO.pack(clip16(left + 1), clip16(right + 1))
    return b'M' + struct.pack('>I', gen) + bytes(out)


def block_payload(seed):
    return b''.join(FRAME.pack(
        (seed * 100 + k * 1000) % 30000 - 15000,
        (seed * 200 + k * 700) % 30000 - 15000,
        (seed * 300 + k * 300) % 30000 - 15000) for k in range(3))


class TcpClient:
    def __init__(self, port, timeout=6):
        self.sock = socket.create_connection(('127.0.0.1', port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.reader = self.sock.makefile('rb')

    def send(self, body):
        self.sock.sendall(packet(body))

    def read_reply(self):
        body = receive(self.reader)
        if body is None:
            raise ConnectionError('monitor closed before a reply')
        return body

    def call(self, body):
        self.send(body)
        return self.read_reply()

    def timed_call(self, body):
        started = time.perf_counter()
        reply = self.call(body)
        return reply, time.perf_counter() - started

    def no_more_data(self, wait=0.4):
        ready, _, _ = select.select([self.sock], [], [], wait)
        return not ready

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


class FakeProcessor:
    """Independent scripted Unix-stream processor at DIR/<name>.sock."""

    def __init__(self, directory, name, j_delay=0.0, j_hang=False,
                 behavior=None):
        self.directory = Path(directory)
        self.name = name
        self.path = self.directory / f'{name}.sock'
        self.j_delay = j_delay
        self.j_hang = j_hang
        self.behavior = behavior or self._default_behavior
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)
        self.mixes = []
        self.j_count = 0
        self.active_conns = 0
        self.max_active_conns = 0
        self.conn_socks = set()
        self.held = None
        self._stop = threading.Event()
        self.listen = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listen.bind(str(self.path))
        self.listen.listen(16)
        self.listen.settimeout(0.2)
        self._accept_thread = threading.Thread(
            target=self._accept_loop, name=f'fake-proc-{name}', daemon=True)
        self._accept_thread.start()

    @staticmethod
    def _default_behavior(index, gen, gain, pcm, sock):
        return ('reply', None)

    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                sock, _ = self.listen.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with self.lock:
                self.conn_socks.add(sock)
                self.active_conns += 1
                self.max_active_conns = max(self.max_active_conns,
                                          self.active_conns)
            threading.Thread(target=self._handle_conn, args=(sock,),
                             name=f'fake-conn-{self.name}', daemon=True).start()

    def _handle_conn(self, sock):
        reader = sock.makefile('rb')
        try:
            while not self._stop.is_set():
                try:
                    body = receive(reader)
                except (OSError, ValueError):
                    return
                if body is None:
                    return
                if body == b'J':
                    with self.cond:
                        self.j_count += 1
                        self.cond.notify_all()
                    if self.j_hang:
                        continue
                    if self.j_delay:
                        time.sleep(self.j_delay)
                    try:
                        sock.sendall(packet(b'J'))
                    except OSError:
                        return
                    continue
                if body[:1] == b'M' and len(body) >= 5:
                    gen, = struct.unpack_from('>I', body, 1)
                    gain = body[5]
                    pcm = body[6:]
                    with self.cond:
                        index = len(self.mixes)
                        self.mixes.append({'gen': gen, 'gain': gain, 'pcm': pcm})
                        self.cond.notify_all()
                    action = self.behavior(index, gen, gain, pcm, sock)
                    kind = action[0]
                    if kind == 'reply':
                        reply_body = action[1]
                        if reply_body is None:
                            reply_body = (b'M' + struct.pack('>I', gen)
                                          + mix(pcm, gain))
                        try:
                            sock.sendall(packet(reply_body))
                        except OSError:
                            return
                    elif kind == 'hold':
                        with self.lock:
                            self.held = {'sock': sock, 'gen': gen,
                                         'gain': gain, 'pcm': pcm}
                    elif kind == 'half':
                        framed = packet(b'M' + struct.pack('>I', gen)
                                        + mix(pcm, gain))
                        cut = max(2, len(framed) // 2)
                        try:
                            sock.sendall(framed[:cut])
                        except OSError:
                            return
                        with self.lock:
                            self.held = {'sock': sock, 'gen': gen,
                                         'gain': gain, 'pcm': pcm}
                    elif kind == 'garbage':
                        try:
                            sock.sendall(packet(
                                b'M' + struct.pack('>I', gen) + b'not-pcm'))
                        except OSError:
                            return
                    elif kind == 'close':
                        return
        finally:
            with self.lock:
                self.conn_socks.discard(sock)
                self.active_conns -= 1
            try:
                reader.close()
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def wait_mixes(self, count, timeout=3.0):
        deadline = time.monotonic() + timeout
        with self.cond:
            while len(self.mixes) < count:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError(
                        f'{self.name}: waited for {count} mixes, got '
                        f'{len(self.mixes)}')
                self.cond.wait(remaining)
            return list(self.mixes)

    def reply_held(self):
        with self.lock:
            held = self.held
        if held is None:
            raise AssertionError(f'{self.name}: no held request')
        reply = (b'M' + struct.pack('>I', held['gen'])
                 + mix(held['pcm'], held['gain']))
        held['sock'].sendall(packet(reply))

    def fail_all_conns(self):
        with self.lock:
            socks = list(self.conn_socks)
        for sock in socks:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def stop(self):
        self._stop.set()
        try:
            self.listen.close()
        except OSError:
            pass
        self.fail_all_conns()


class Harness:
    def __init__(self, enable_processors=True):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.profile = self.root / 'profile.json'
        self.proc_dir = self.root / 'procs'
        self.proc_dir.mkdir()
        install(self.profile, 1, 25)
        self.enable_processors = enable_processors
        self.proc = None
        self.port = None
        self.fakes = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        for fake in self.fakes:
            fake.stop()
        if self.proc is not None:
            stop(self.proc)
            try:
                self.proc.stdout.close()
            except OSError:
                pass
        self.tmp.cleanup()

    def start_service(self):
        processor_dir = self.proc_dir if self.enable_processors else None
        self.proc = launch(self.profile, processor_dir=processor_dir)
        self.port = listen_port(self.proc)
        return self.port

    def add_proc(self, name, **kwargs):
        fake = FakeProcessor(self.proc_dir, name, **kwargs)
        self.fakes.append(fake)
        return fake

    def client(self, timeout=6):
        return TcpClient(self.port, timeout)

    def status(self, client):
        reply = client.call(b'S')
        assert reply[:1] == b'S', reply
        return json.loads(reply[1:])

    def sighup(self, revision=2, gain=50):
        install(self.profile, revision, gain)
        self.proc.send_signal(signal.SIGHUP)

    def wait_status(self, client, **expected):
        deadline = time.monotonic() + 3.0
        last = None
        while time.monotonic() < deadline:
            last = self.status(client)
            if all(last.get(k) == v for k, v in expected.items()):
                return last
            time.sleep(0.02)
        raise AssertionError(f'status never matched {expected}: {last}')


class SelectionProtocolTests(unittest.TestCase):
    def test_disabled_without_processor_dir(self):
        with Harness(enable_processors=False) as h:
            h.start_service()
            with h.client() as c:
                self.assertEqual(c.call(b'Ualpha'), b'!state')
                status = h.wait_status(c, processor='builtin', revision=1)
                self.assertEqual(status['pid'], h.proc.pid)
                reply = c.call(m_request(AUDIO_A))
                self.assertEqual(reply, m_reply(1, AUDIO_A, 25))

    def test_name_validation_and_missing_candidate(self):
        with Harness() as h:
            h.start_service()
            with h.client() as c:
                self.assertEqual(c.call(b'U'), b'!name')
                self.assertEqual(c.call(b'UAlpha'), b'!name')
                self.assertEqual(c.call(b'U' + b'a' * 17), b'!name')
                self.assertEqual(c.call(b'Ua-b'), b'!name')
                self.assertEqual(c.call(b'Ua' + b'_' + b'b'), b'!name')
                # Well-formed name but no socket: readiness fails fast.
                self.assertEqual(c.call(b'Ughost'), b'!processor')
                self.assertEqual(h.status(c)['processor'], 'builtin')
                self.assertEqual(c.call(b'Ubuiltin'), b'Ubuiltin')

    def test_busy_while_selection_probe_is_pending(self):
        with Harness() as h:
            h.start_service()
            h.add_proc('slow', j_hang=True)
            h.add_proc('fast', j_delay=0.05)
            c1 = h.client()
            c1.send(b'Uslow')
            time.sleep(0.15)  # inside the 500 ms probe window
            with h.client() as c2:
                self.assertEqual(c2.call(b'Ufast'), b'!busy')
            self.assertEqual(c1.read_reply(), b'!processor')
            c1.close()
            with h.client() as c3:
                started = time.perf_counter()
                reply = c3.call(b'Ufast')
                elapsed = time.perf_counter() - started
                self.assertEqual(reply, b'Ufast')
                self.assertLess(elapsed, 0.3)
                self.assertEqual(h.status(c3)['processor'], 'fast')

    def test_candidate_answering_near_deadline_still_selected(self):
        with Harness() as h:
            h.start_service()
            h.add_proc('slowish', j_delay=0.42)
            with h.client() as c:
                started = time.perf_counter()
                reply = c.call(b'Uslowish')
                elapsed = time.perf_counter() - started
                self.assertEqual(reply, b'Uslowish')
                self.assertGreaterEqual(elapsed, 0.4)
                self.assertLess(elapsed, 1.0)
                self.assertEqual(h.status(c)['processor'], 'slowish')

    def test_select_forwards_generation_gain_and_pcm(self):
        with Harness() as h:
            h.start_service()
            alpha = h.add_proc('alpha')
            with h.client() as ctl:
                self.assertEqual(ctl.call(b'Ualpha'), b'Ualpha')
                status = h.wait_status(ctl, processor='alpha')
                self.assertEqual(status['pid'], h.proc.pid)
            with h.client() as c:
                reply = c.call(m_request(AUDIO_A, flag=1))
                self.assertEqual(reply, m_reply(1, AUDIO_A, 25))
                reply0 = c.call(m_request(AUDIO_A, flag=0))
                self.assertEqual(reply0, m_reply(1, AUDIO_A, 100))
            mixes = alpha.wait_mixes(2)
            self.assertEqual(mixes[0], {'gen': 1, 'gain': 25, 'pcm': AUDIO_A})
            self.assertEqual(mixes[1], {'gen': 1, 'gain': 100, 'pcm': AUDIO_A})
            with h.client() as ctl:
                self.assertEqual(ctl.call(b'Ubuiltin'), b'Ubuiltin')
                self.assertEqual(h.wait_status(ctl, processor='builtin')
                                 ['revision'], 1)
            with h.client() as c:
                self.assertEqual(c.call(m_request(AUDIO_A, flag=1)),
                                 m_reply(1, AUDIO_A, 25))

    def test_malformed_processor_reply_falls_back_and_downgrades(self):
        with Harness() as h:
            h.start_service()
            bad = h.add_proc('bad', behavior=lambda *a: ('garbage',))
            with h.client() as ctl:
                self.assertEqual(ctl.call(b'Ubad'), b'Ubad')
            with h.client() as c:
                reply = c.call(m_request(AUDIO_A))
                self.assertEqual(reply, m_reply(1, AUDIO_A, 25))
                # Subsequent blocks stay on builtin without touching bad.
                reply2 = c.call(m_request(AUDIO_B1))
                self.assertEqual(reply2, m_reply(1, AUDIO_B1, 25))
            bad.wait_mixes(1)
            with h.client() as ctl:
                self.assertEqual(h.status(ctl)['processor'], 'builtin')

    def test_processor_hangup_falls_back_and_downgrades(self):
        with Harness() as h:
            h.start_service()
            h.add_proc('die', behavior=lambda *a: ('close',))
            with h.client() as ctl:
                self.assertEqual(ctl.call(b'Udie'), b'Udie')
            with h.client() as c:
                reply = c.call(m_request(AUDIO_A))
                self.assertEqual(reply, m_reply(1, AUDIO_A, 25))
            with h.client() as ctl:
                self.assertEqual(h.status(ctl)['processor'], 'builtin')


class MandatedChaosAcceptanceTests(unittest.TestCase):
    def test_three_ordered_replies_across_switch_sighup_and_half_reply(self):
        with Harness() as h:
            h.start_service()
            # alpha holds its first (and only) block indefinitely.
            alpha = h.add_proc('alpha',
                               behavior=lambda *a: ('hold',))
            # beta answers its first block with half a response, then serves
            # healthy distinctive replies (used after a successful re-U).
            def beta_behavior(index, gen, gain, pcm, sock):
                if index == 0:
                    return ('half',)
                return ('reply', distinctive_reply(gen, gain, pcm))
            beta = h.add_proc('beta', behavior=beta_behavior)

            ctl = h.client()
            self.assertEqual(ctl.call(b'Ualpha'), b'Ualpha')
            h.wait_status(ctl, processor='alpha')

            main = h.client(timeout=8)
            # Block 1: accepted under alpha, which keeps the in-flight block.
            main.send(m_request(AUDIO_A, flag=1))
            alpha.wait_mixes(1)

            # Switch to beta while alpha's block is still outstanding.
            self.assertEqual(ctl.call(b'Ubeta'), b'Ubeta')
            h.wait_status(ctl, processor='beta')

            # Block 2: beta accepts it and emits only half a response.
            main.send(m_request(AUDIO_B1, flag=1))
            beta.wait_mixes(1)

            # A normal S during the stall is immediate and still reports beta.
            with h.client() as sc:
                status_reply, s_latency = sc.timed_call(b'S')
                self.assertLess(s_latency, 0.3, f'S latency {s_latency:.3f}s')
                status = json.loads(status_reply[1:])
                self.assertEqual(status['processor'], 'beta')
                self.assertEqual(status['pid'], h.proc.pid)

            # Change config between the two differently-audible submissions.
            h.sighup(2, 50)
            h.wait_status(ctl, revision=2)

            # Beta's half reply exceeds the 500 ms deadline: the block is
            # builtin-filled and the current selection downgrades to builtin.
            h.wait_status(ctl, processor='builtin')

            # Builtin M under the new config meets the latency budget.
            with h.client() as bc:
                reply, bm_latency = bc.timed_call(m_request(AUDIO_CTRL, flag=1))
                self.assertLess(bm_latency, 0.3,
                                f'builtin M latency {bm_latency:.3f}s')
                self.assertEqual(reply, m_reply(2, AUDIO_CTRL, 50))

            # Re-select the recovered beta with a fast J reply; U is timely.
            with h.client() as uc:
                u_reply, u_latency = uc.timed_call(b'Ubeta')
                self.assertLess(u_latency, 0.3, f'U latency {u_latency:.3f}s')
                self.assertEqual(u_reply, b'Ubeta')
            h.wait_status(ctl, processor='beta', revision=2)

            # Block 3: accepted after SIGHUP and after the successful re-U,
            # so it is fixed to beta generation 2 / gain 50.
            main.send(m_request(AUDIO_B2, flag=1))

            r0 = main.read_reply()
            r1 = main.read_reply()
            r2 = main.read_reply()

            # Three complete replies, in submission order, each exact.
            self.assertEqual(r0, m_reply(1, AUDIO_A, 25),
                             'alpha in-flight block must fallback rev1/25')
            self.assertEqual(r1, m_reply(1, AUDIO_B1, 25),
                             'beta half-reply block must fallback rev1/25')
            self.assertEqual(r2, distinctive_reply(2, 50, AUDIO_B2),
                             'post-SIGHUP block must come from beta gen2/50')
            self.assertNotEqual(r2, m_reply(2, AUDIO_B2, 50),
                               'third reply must be the processor output')

            # Exactly once: nothing more is queued on the monitoring conn.
            self.assertTrue(main.no_more_data(0.5))
            main.close()

            # The processor wire saw the frozen generations/gains/PCM.
            alpha_mixes = alpha.wait_mixes(1)
            self.assertEqual(alpha_mixes[0]['gen'], 1)
            self.assertEqual(alpha_mixes[0]['gain'], 25)
            self.assertEqual(alpha_mixes[0]['pcm'], AUDIO_A)
            beta_mixes = beta.wait_mixes(2)
            self.assertEqual((beta_mixes[0]['gen'], beta_mixes[0]['gain'],
                              beta_mixes[0]['pcm']), (1, 25, AUDIO_B1))
            self.assertEqual((beta_mixes[1]['gen'], beta_mixes[1]['gain'],
                              beta_mixes[1]['pcm']), (2, 50, AUDIO_B2))

            # Original PID and control connection keep working.
            self.assertEqual(h.status(ctl)['pid'], h.proc.pid)
            self.assertEqual(h.status(ctl)['processor'], 'beta')
            ctl.close()

    def test_old_processor_failure_after_new_selection_keeps_choice(self):
        with Harness() as h:
            h.start_service()
            alpha = h.add_proc('alpha', behavior=lambda *a: ('hold',))
            beta = h.add_proc('beta')  # healthy standard mixer
            ctl = h.client()
            self.assertEqual(ctl.call(b'Ualpha'), b'Ualpha')
            main = h.client()
            main.send(m_request(AUDIO_A))
            alpha.wait_mixes(1)
            self.assertEqual(ctl.call(b'Ubeta'), b'Ubeta')
            h.wait_status(ctl, processor='beta')

            # The old alpha processor fails (hangs up) AFTER beta succeeded.
            alpha.fail_all_conns()

            # The held alpha block gets exactly one complete fallback reply.
            r0 = main.read_reply()
            self.assertEqual(r0, m_reply(1, AUDIO_A, 25))
            self.assertTrue(main.no_more_data(0.4))

            # The later failure must not rewrite the successful beta choice.
            status = h.status(ctl)
            self.assertEqual(status['processor'], 'beta')
            self.assertEqual(status['pid'], h.proc.pid)

            # The original monitoring connection still carries beta audio.
            main.send(m_request(AUDIO_B2))
            r1 = main.read_reply()
            self.assertEqual(r1, m_reply(1, AUDIO_B2, 25))
            self.assertTrue(main.no_more_data(0.4))
            self.assertTrue(main.call(b'S').startswith(b'S'))
            main.close()
            ctl.close()

    def test_late_old_processor_result_is_discarded(self):
        with Harness() as h:
            h.start_service()
            alpha = h.add_proc('alpha', behavior=lambda *a: ('hold',))
            beta = h.add_proc('beta')
            ctl = h.client()
            ctl.call(b'Ualpha')
            main = h.client()
            main.send(m_request(AUDIO_A))
            alpha.wait_mixes(1)
            ctl.call(b'Ubeta')
            h.wait_status(ctl, processor='beta')

            # Service-side 500 ms deadline elapses and the block is answered
            # with builtin before alpha's late result arrives.
            r0 = main.read_reply()
            self.assertEqual(r0, m_reply(1, AUDIO_A, 25))
            time.sleep(0.2)
            alpha.reply_held()  # late, valid-looking alpha response
            time.sleep(0.3)
            self.assertTrue(main.no_more_data(0.5),
                            'late old result must not produce a second reply')

            main.send(m_request(AUDIO_B1))
            r1 = main.read_reply()
            self.assertEqual(r1, m_reply(1, AUDIO_B1, 25))
            main.close()
            ctl.close()


class CapacityAndLoadTests(unittest.TestCase):
    def test_at_most_two_unix_connections_and_pipelined_forwarding(self):
        with Harness() as h:
            h.start_service()

            def slow_reply(index, gen, gain, pcm, sock):
                time.sleep(0.04)
                return ('reply', None)

            cap = h.add_proc('cap', behavior=slow_reply)
            with h.client() as ctl:
                self.assertEqual(ctl.call(b'Ucap'), b'Ucap')
            with h.client(timeout=10) as c:
                payloads = [block_payload(i) for i in range(16)]
                for pcm in payloads:
                    c.send(m_request(pcm))
                for i, pcm in enumerate(payloads):
                    reply = c.read_reply()
                    self.assertEqual(reply, m_reply(1, pcm, 25),
                                     f'pipelined block {i} mismatch')
            # The probe connection plus at most one extra pipeline connection.
            self.assertLessEqual(cap.max_active_conns, 2,
                                 f'service opened {cap.max_active_conns} '
                                 f'concurrent Unix connections to cap')
            self.assertEqual(len(cap.wait_mixes(16)), 16)

    def test_reconnect_after_processor_restart(self):
        with Harness() as h:
            h.start_service()
            first = h.add_proc('rc')
            with h.client() as ctl:
                self.assertEqual(ctl.call(b'Urc'), b'Urc')
            with h.client() as c:
                self.assertEqual(c.call(m_request(AUDIO_A)),
                                 m_reply(1, AUDIO_A, 25))
            # Processor restarts: old endpoint and sockets disappear.
            first.stop()
            try:
                first.path.unlink()
            except OSError:
                pass
            time.sleep(0.3)  # let the service observe the dead connections
            second = FakeProcessor(h.proc_dir, 'rc')
            h.fakes.append(second)
            with h.client(timeout=6) as c:
                reply = c.call(m_request(AUDIO_B1))
                self.assertEqual(reply, m_reply(1, AUDIO_B1, 25))
            with h.client() as ctl:
                self.assertEqual(h.status(ctl)['processor'], 'rc')

    def test_hung_processor_pipeline_load_does_not_block_controls(self):
        with Harness() as h:
            h.start_service()
            hung = h.add_proc('hang',
                              behavior=lambda *a: ('hold',))
            fast = h.add_proc('fast', j_delay=0.05)
            with h.client() as ctl:
                self.assertEqual(ctl.call(b'Uhang'), b'Uhang')

            seeds = [[c * 8 + j + 1 for j in range(8)] for c in range(4)]
            clients = [h.client(timeout=10) for _ in range(4)]
            payloads = []
            for ci, client in enumerate(clients):
                row = []
                for seed in seeds[ci]:
                    pcm = block_payload(seed)
                    row.append(pcm)
                    client.send(m_request(pcm))
                payloads.append(row)

            time.sleep(0.15)  # let all 32 blocks enter the hung processor

            # Control traffic must meet the 300 ms budget despite the stall.
            with h.client() as sc:
                _, s_dt = sc.timed_call(b'S')
                self.assertLess(s_dt, 0.3, f'S took {s_dt:.3f}s under load')
            with h.client() as uc:
                u_reply, u_dt = uc.timed_call(b'Ufast')
                self.assertEqual(u_reply, b'Ufast')
                self.assertLess(u_dt, 0.3, f'U took {u_dt:.3f}s under load')
            with h.client() as bc:
                self.assertEqual(bc.call(b'Ubuiltin'), b'Ubuiltin')
                ctrl_pcm = block_payload(999)
                m_reply_bytes, m_dt = bc.timed_call(m_request(ctrl_pcm))
                self.assertLess(m_dt, 0.3,
                                f'builtin M took {m_dt:.3f}s under load')
                self.assertEqual(m_reply_bytes, m_reply(1, ctrl_pcm, 25))

            # All 32 pipelined blocks still receive their ordered, exact
            # builtin fallback replies, once each.
            for ci, client in enumerate(clients):
                for j, pcm in enumerate(payloads[ci]):
                    reply = client.read_reply()
                    self.assertEqual(reply, m_reply(1, pcm, 25),
                                     f'load conn {ci} block {j} wrong')
                self.assertTrue(client.no_more_data(0.3))
                client.close()

            self.assertLessEqual(hung.max_active_conns, 2)
            with h.client() as ctl:
                self.assertEqual(h.status(ctl)['processor'], 'builtin')
            # The freshly selected fast processor still serves normally.
            with h.client() as c:
                self.assertEqual(c.call(b'Ufast'), b'Ufast')
                self.assertEqual(c.call(m_request(AUDIO_A)),
                                 m_reply(1, AUDIO_A, 25))


if __name__ == '__main__':
    unittest.main(verbosity=2)
