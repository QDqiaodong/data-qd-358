#!/usr/bin/env python3
"""Standalone reference external mix processor for the monitor service.

Run alongside a monitor started with ``--processor-dir DIR``::

    python3 -B processor_demo.py DIR alpha
    python3 -B processor_demo.py DIR beta --mode half-first

It binds ``DIR/<name>.sock`` (a Unix stream socket), speaks the same
big-endian-u32-length-prefixed 2048-byte framing as the monitor, answers
``J`` with ``J`` and mixes every ``M<gen:>I<gain:B><pcm>`` request with the
gain carried in the request, replying with the legacy TCP ``M`` body.

Modes (used by the acceptance walkthrough):
  mix         answer every block normally (default)
  hold-first  keep the first mix request unanswered
  half-first  answer the first mix with only half a framed response, then
              stall on that connection; later blocks are answered normally

``--transform offset`` adds one to every output sample (clipped) so a test
can prove the service forwarded the processor's PCM rather than falling back.
``--j-delay-ms`` delays the J readiness reply.
"""
import argparse
import struct
import socket
import threading
import time
from pathlib import Path

MAX_PACKET = 2048
FRAME = struct.Struct('<hhh')
STEREO = struct.Struct('<hh')
PREFIX = struct.Struct('>I')


def packet(content):
    return PREFIX.pack(len(content)) + content


def recv_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise ConnectionError('closed')
        data.extend(chunk)
    return bytes(data)


def read_packet(sock):
    prefix = recv_exact(sock, 4)
    length, = PREFIX.unpack(prefix)
    if not 1 <= length <= MAX_PACKET:
        raise ValueError('bad length')
    return recv_exact(sock, length)


def clip(value):
    return max(-32768, min(32767, value))


def mix(pcm, gain, transform):
    out = bytearray()
    for left, right, voice in FRAME.iter_unpack(pcm):
        lo = clip(voice + left * gain // 100)
        hi = clip(voice + right * gain // 100)
        if transform == 'offset':
            lo = clip(lo + 1)
            hi = clip(hi + 1)
        out.extend(STEREO.pack(lo, hi))
    return bytes(out)


class Processor:
    def __init__(self, directory, name, mode, transform, j_delay_ms):
        self.path = Path(directory) / f'{name}.sock'
        self.mode = mode
        self.transform = transform
        self.j_delay = j_delay_ms / 1000.0
        self._mix_seen = 0
        self._lock = threading.Lock()
        self.stop_event = threading.Event()
        self.server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.server.bind(str(self.path))
        self.server.listen(16)
        self.server.settimeout(0.2)

    def serve(self):
        while not self.stop_event.is_set():
            try:
                conn, _ = self.server.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            threading.Thread(target=self.handle, args=(conn,),
                             daemon=True).start()

    def handle(self, conn):
        try:
            while not self.stop_event.is_set():
                try:
                    body = read_packet(conn)
                except (OSError, ValueError):
                    return
                if body == b'J':
                    if self.j_delay:
                        time.sleep(self.j_delay)
                    conn.sendall(packet(b'J'))
                    continue
                if body[:1] != b'M' or len(body) < 6:
                    continue
                gen, = PREFIX.unpack_from(body, 1)
                gain = body[5]
                pcm = body[6:]
                with self._lock:
                    index = self._mix_seen
                    self._mix_seen += 1
                reply = packet(b'M' + PREFIX.pack(gen)
                               + mix(pcm, gain, self.transform))
                if self.mode == 'hold-first' and index == 0:
                    # Leave the request unanswered; keep the connection open.
                    while not self.stop_event.is_set():
                        time.sleep(0.2)
                    return
                if self.mode == 'half-first' and index == 0:
                    conn.sendall(reply[:max(2, len(reply) // 2)])
                    # Stall after the partial response until the service
                    # times out and closes the connection.
                    while not self.stop_event.is_set():
                        time.sleep(0.2)
                    return
                conn.sendall(reply)
        except OSError:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def stop(self):
        self.stop_event.set()
        try:
            self.server.close()
        except OSError:
            pass
        try:
            self.path.unlink()
        except OSError:
            pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('name')
    parser.add_argument('--mode', choices=('mix', 'hold-first', 'half-first'),
                        default='mix')
    parser.add_argument('--transform', choices=('none', 'offset'),
                        default='none')
    parser.add_argument('--j-delay-ms', type=int, default=0)
    args = parser.parse_args()
    if not (1 <= len(args.name) <= 16
            and all(c in 'abcdefghijklmnopqrstuvwxyz0123456789'
                     for c in args.name)):
        parser.error('name must be 1..16 lowercase letters/digits')
    args.directory.mkdir(parents=True, exist_ok=True)
    proc = Processor(args.directory, args.name, args.mode,
                    args.transform, args.j_delay_ms)
    print(f'processor {args.name} listening on {proc.path}', flush=True)
    try:
        proc.serve()
    except KeyboardInterrupt:
        pass
    finally:
        proc.stop()


if __name__ == '__main__':
    main()
