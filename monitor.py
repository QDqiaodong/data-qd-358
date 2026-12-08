"""Local live PCM monitor using revisioned gain rules."""
import argparse
import json
import os
from pathlib import Path
import signal
import socketserver
import struct
from threading import BoundedSemaphore

MAX_FRAMES = 256
FRAME = struct.Struct('<hhh')  # left, right, mono voice
STEREO = struct.Struct('<hh')
MAX_PACKET = 2048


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


class Monitor(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, profile):
        self.profile = profile
        self.active = (0, 100, 'initializing')
        self.slots = BoundedSemaphore(16)
        self.reload()
        if self.active[2] != 'accepted':
            raise ValueError(self.active[2])
        super().__init__(('127.0.0.1', 0), Listener)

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


class Listener(socketserver.StreamRequestHandler):
    timeout = 3

    def handle(self):
        while True:
            try:
                request = receive(self.rfile)
            except (OSError, ValueError):
                return
            if request is None:
                return
            revision, percent, outcome = self.server.active
            if request == b'S':
                result = b'S' + json.dumps({'pid': os.getpid(), 'revision': revision,
                                             'reload': outcome}).encode()
            elif len(request) >= 2 and request[0:1] == b'M' and request[1] in (0, 1):
                try:
                    result = b'M' + struct.pack('>I', revision) + mix(request[2:], percent if request[1] else 100)
                except ValueError as exc:
                    result = b'!' + str(exc).encode()
            else:
                result = b'!unknown monitor request'
            try:
                self.wfile.write(packet(result))
            except OSError:
                return


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', type=Path)
    args = parser.parse_args()
    with Monitor(args.profile) as server:
        signal.signal(signal.SIGHUP, lambda *_: server.reload())
        print(server.server_address[1], flush=True)
        server.serve_forever()


if __name__ == '__main__':
    main()
