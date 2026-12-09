"""Synthetic monitor client and local process fixture."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import select
import signal
import socket
import struct
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

from monitor import FRAME, packet, receive, STEREO

FRAMES = ((1000, -1000, 2000), (32767, -32768, 5000), (-100, -104, -32768))


class Client:
    def __init__(self, conn, reader):
        self.conn, self.reader = conn, reader

    def exchange(self, content):
        self.conn.sendall(packet(content))
        reply = receive(self.reader)
        if reply is None:
            raise ConnectionError('monitor closed before replying')
        return reply

    def status(self):
        reply = self.exchange(b'S')
        if reply[:1] != b'S':
            raise ValueError('missing status reply')
        return json.loads(reply[1:])

    def samples(self, speech):
        request = b'M' + bytes([speech]) + b''.join(FRAME.pack(*frame) for frame in FRAMES)
        reply = self.exchange(request)
        if reply[:1] != b'M':
            raise ValueError('missing PCM reply')
        revision, = struct.unpack('>I', reply[1:5])
        return revision, list(STEREO.iter_unpack(reply[5:]))


def install(path, revision, gain):
    next_profile = path.with_suffix('.new')
    next_profile.write_text(json.dumps({'revision': revision, 'background_percent': gain}))
    os.replace(next_profile, path)


def reload_until(proc, client, condition):
    proc.send_signal(signal.SIGHUP)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        status = client.status()
        if condition(status):
            return status
        time.sleep(0.01)
    raise TimeoutError('monitor failed to report the expected reload')


def launch(profile, replay_dir=None, processor_dir=None, delay_dir=None):
    command = [sys.executable, '-B', str(Path(__file__).with_name('monitor.py')),
               str(profile)]
    if replay_dir is not None:
        command += ['--replay-dir', str(replay_dir)]
    if processor_dir is not None:
        command += ['--processor-dir', str(processor_dir)]
    if delay_dir is not None:
        command += ['--delay-dir', str(delay_dir)]
    return subprocess.Popen(command, stdout=subprocess.PIPE, text=True)


def listen_port(proc):
    if not select.select([proc.stdout], [], [], 3)[0]:
        raise TimeoutError('monitor did not report a listen port')
    return int(proc.stdout.readline())


def stop(proc):
    proc.terminate()
    try:
        proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=3)


@contextmanager
def monitoring(replay=False):
    with TemporaryDirectory() as tmp:
        profile = Path(tmp) / 'monitor-profile.json'
        install(profile, 1, 25)
        replay_dir = Path(tmp) / 'replay' if replay else None
        with launch(profile, replay_dir) as proc:
            try:
                port = listen_port(proc)
                with socket.create_connection(('127.0.0.1', port), timeout=2) as conn:
                    with conn.makefile('rb') as reader:
                        yield proc, profile, Client(conn, reader), port
            finally:
                stop(proc)
