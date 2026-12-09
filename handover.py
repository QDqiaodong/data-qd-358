"""Private channel between a running monitor and its replacement process.

A candidate is spawned by the old service and inherits one end of a Unix
``SOCK_SEQPACKET`` socket pair (`MONITOR_HANDOVER_FD`).  A sequenced packet
socket keeps each message in one piece and attaches descriptors to exactly
the message they were sent with, so the listening socket and each
established connection can be transferred with SCM_RIGHTS without ambiguity.

Every message is a big-endian u32 length followed by that many bytes.  The
channel is local and private, never part of the network protocol.
"""
import socket
import struct

U32 = struct.Struct('>I')
MAX_MESSAGE = 16 * 1024 * 1024
MAX_FDS = 64


class ChannelError(Exception):
    """The peer closed, stalled or sent an unusable handover message."""


class Channel:
    def __init__(self, sock):
        self.sock = sock

    @staticmethod
    def pair():
        """A sequenced packet socket pair: (service end, candidate end)."""
        return socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def send(self, body, fds=()):
        payload = U32.pack(len(body)) + body
        if fds:
            socket.send_fds(self.sock, [payload], list(fds))
        else:
            self.sock.sendall(payload)

    def recv(self):
        while True:
            chunk, ancillary, _flags, _address = self.sock.recvmsg(
                65536, socket.CMSG_SPACE(MAX_FDS * 4))
            if not chunk and not ancillary:
                raise ChannelError('handover channel closed')
            if len(chunk) < 4:
                raise ChannelError('truncated handover message')
            length, = U32.unpack(chunk[:4])
            if length != len(chunk) - 4:
                raise ChannelError('handover message length mismatch')
            fds = []
            for _level, kind, data in ancillary:
                if kind != socket.SCM_RIGHTS:
                    continue
                numbers = struct.unpack('=' + 'i' * (len(data) // 4), data)
                fds.extend(number for number in numbers if number >= 0)
            return chunk[4:], fds
