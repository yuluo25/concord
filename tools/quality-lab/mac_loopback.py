"""Observe macOS counters as a loopback receiver pauses and resumes reading."""

import json
import socket
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from run import build_probe


def connection_info(stream):
    # Darwin netinet/tcp.h TCP_CONNECTION_INFO, through tcpi_txretransmitpackets.
    return stream.getsockopt(socket.IPPROTO_TCP, 0x106, 112)


def fill(sender):
    block = b"x" * (2 * 1024 * 1024)
    sender.setblocking(False)
    submitted = 0
    for _ in range(32):
        try:
            submitted += sender.send(block)
        except BlockingIOError:
            break
        time.sleep(0.01)
    sender.settimeout(5)
    return submitted


def exchange(probe, sender, receiver, pause):
    receiver.settimeout(5)
    if pause:
        submitted = fill(sender)
        time.sleep(pause)
    else:
        submitted = 8192
        sender.sendall(b"x" * submitted)
    window, queued = struct.unpack_from("=II", connection_info(sender), 28)
    delivered = 0
    while delivered < submitted:
        chunk = receiver.recv(min(submitted - delivered, 65536))
        if not chunk or chunk != b"x" * len(chunk):
            raise ValueError("incomplete or corrupt loopback data")
        delivered += len(chunk)
    receiver.sendall(b".")
    if sender.recv(1) != b".":
        raise EOFError("receiver acknowledgement missing")

    raw = subprocess.check_output([probe], stdin=sender, text=True, timeout=5)
    sent, retrans, segments, rtt = map(int, raw.split())
    received = struct.unpack_from("=Q", connection_info(receiver), 88)[0]
    print(json.dumps(dict(
        pause_s=pause, window_before_read=window, queued_before_read=queued,
        sent=sent, retrans=retrans, segments=segments, rtt_us=rtt,
        peer_tcp_bytes=received, delivered=delivered, sent_minus_delivered=sent - delivered,
    )), flush=True)
    if sent != received or (not pause and (sent != delivered or retrans)):
        raise ValueError("loopback endpoint counters disagree")


if __name__ == "__main__":
    if sys.platform != "darwin":
        raise SystemExit("macOS only")
    with tempfile.TemporaryDirectory() as tmp:
        executable = Path(tmp) / "probe"
        build_probe(executable)
        for pause in (0, 0.08, 0.08, 0.08, 10.4):
            with socket.create_server(("127.0.0.1", 0)) as listener:
                with socket.create_connection(listener.getsockname(), timeout=5) as sender:
                    with listener.accept()[0] as receiver:
                        exchange(executable, sender, receiver, pause)
