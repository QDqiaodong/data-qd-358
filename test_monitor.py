import socket
import struct
import unittest

from session import install, monitoring, reload_until


class MonitorTests(unittest.TestCase):
    def test_audio_and_hot_reload_on_original_connection(self):
        with monitoring() as (proc, profile, client, _):
            self.assertEqual(client.status()['pid'], proc.pid)
            self.assertEqual(client.samples(0), (1, [(3000, 1000), (32767, -27768), (-32768, -32768)]))
            self.assertEqual(client.samples(1), (1, [(2250, 1750), (13191, -3192), (-32768, -32768)]))
            install(profile, 2, 50)
            status = reload_until(proc, client, lambda status: status['revision'] == 2)
            self.assertEqual(status['pid'], proc.pid)
            self.assertEqual(client.samples(1), (2, [(2500, 1500), (21383, -11384), (-32768, -32768)]))

    def test_bad_or_stale_profile_retains_audio(self):
        with monitoring() as (proc, profile, client, _):
            before = client.samples(1)
            install(profile, 2, 101)
            rejected = reload_until(proc, client, lambda status: status['reload'].startswith('rejected'))
            self.assertIn('invalid gain', rejected['reload'])
            self.assertEqual(client.samples(1), before)
            profile.write_text('{')
            reload_until(proc, client, lambda status: 'Expecting' in status['reload'])
            self.assertEqual(client.samples(1), before)
            install(profile, 1, 75)
            reload_until(proc, client, lambda status: 'stale revision' in status['reload'])
            self.assertEqual(client.samples(1), before)

    def test_reject_packet_then_reuse_and_isolate_connection(self):
        with monitoring() as (_, _, client, port):
            self.assertEqual(client.exchange(b'M\x01\x00'), b'!invalid PCM block')
            self.assertEqual(client.samples(1)[1][0], (2250, 1750))
            with socket.create_connection(('127.0.0.1', port), timeout=2) as other:
                other.sendall(struct.pack('>I', 5000))
                self.assertEqual(other.recv(1), b'')
            self.assertEqual(client.status()['revision'], 1)
