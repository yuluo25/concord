"""Measure only the private loopback created by run.py."""

import fcntl
import json
import platform
import socket
import struct
import subprocess
import termios
import time
from contextlib import ExitStack
from pathlib import Path


def tc(*args):
    return subprocess.check_output(["tc", *map(str, args)], text=True, timeout=5)


def sample(stream):
    # Inheriting the socket keeps the probe on the exact same connection.
    raw = subprocess.check_output(["/probe"], stdin=stream, text=True, timeout=5)
    return tuple(map(int, raw.split()))


def receive(stream, count):
    data = bytearray()
    while len(data) < count:
        chunk = stream.recv(count - len(data))
        if not chunk:
            raise EOFError(f"received {len(data)} of {count} bytes")
        data.extend(chunk)
    stream.setsockopt(socket.IPPROTO_TCP, socket.TCP_QUICKACK, 1)
    return data


def settle(*streams):
    deadline = time.monotonic() + 5
    while any(fcntl.ioctl(s, termios.TIOCOUTQ, bytes(4)) != bytes(4) for s in streams):
        if time.monotonic() > deadline:
            raise TimeoutError("unconfirmed data at measurement boundary")
        time.sleep(0.001)


def pair(stack, delay_ms=0):
    with socket.create_server(("127.0.0.1", 0)) as server:
        if delay_ms:
            tc("qdisc", "add", "dev", "lo", "root", "handle", "1:", "prio",
               "bands", 3, "priomap", *([0] * 16))
            tc("qdisc", "add", "dev", "lo", "parent", "1:3", "netem", "delay", f"{delay_ms}ms")
            for field in ("src_port", "dst_port"):
                tc("filter", "add", "dev", "lo", "parent", "1:", "protocol", "ip",
                   "flower", "ip_proto", "tcp", field, server.getsockname()[1], "classid", "1:3")
        client = stack.enter_context(socket.create_connection(server.getsockname(), timeout=5))
        peer = stack.enter_context(server.accept()[0])
    for stream in (client, peer):
        stream.settimeout(5)
        stream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return client, peer


def connect(stack, delay_ms):
    client, proxy = pair(stack, delay_ms)
    relay, origin = pair(stack)
    address = b"\x01\x7f\x00\x00\x01"
    target = address + struct.pack("!H", origin.getsockname()[1])
    bound = address + struct.pack("!H", relay.getsockname()[1])
    for src, dst, message in [
        (client, proxy, b"\x05\x01\x00"),
        (proxy, client, b"\x05\x00"),
        (client, proxy, b"\x05\x01\x00" + target),
        (proxy, client, b"\x05\x00\x00" + bound),
    ]:
        src.sendall(message)
        assert receive(dst, len(message)) == message
    settle(client, proxy)
    return client, proxy, relay, origin


def measure(parts):
    # Sequence overlap accounts for partial and repeated retransmissions.
    assert parts, "no TCP data captured"
    start = parts[0][0]
    ranges = sorted(((seq - start) % (1 << 32), size) for seq, size in parts)
    end = total = 0
    for offset, size in ranges:
        assert offset <= end, ("missing sequence range", end, offset)
        end = max(end, offset + size)
        total += size
    return total, total - end


class Trace:
    def __init__(self, stack, client, proxy):
        self.ports = client.getsockname()[1], proxy.getsockname()[1]
        self.parts = {"up": [], "down": []}
        self.dropped = 0
        # A datagram packet socket starts at the IP header. Read only the minimum
        # IPv4 + TCP header, before ingress loss, for this isolated exchange.
        self.capture = stack.enter_context(
            socket.socket(socket.AF_PACKET, socket.SOCK_DGRAM, socket.htons(3))
        )
        self.capture.bind(("lo", 0))

    def read(self):
        header, source = self.capture.recvfrom(40)
        if source[2] != socket.PACKET_OUTGOING or source[1] != 0x0800:
            return
        if len(header) < 40 or header[0] != 0x45 or header[9] != socket.IPPROTO_TCP:
            return
        src, dst, seq = struct.unpack_from("!HHI", header, 20)
        length = int.from_bytes(header[2:4], "big") - 20 - (header[32] >> 4) * 4
        if (src, dst) in (self.ports, self.ports[::-1]) and length > 0:
            direction = "up" if src == self.ports[0] else "down"
            self.parts[direction].append((seq, length))
            return direction

    def drain(self):
        self.capture.setblocking(False)
        try:
            while True:
                self.read()
        except BlockingIOError:
            return

    def send(self, src, dst, data, drop):
        if drop:
            tc("filter", "add", "dev", "lo", "ingress", "protocol", "ip", "pref", 7,
               "flower", "ip_proto", "tcp", "src_port", src.getsockname()[1],
               "dst_port", dst.getsockname()[1], "action", "drop")
        src.sendall(data)
        if drop:
            self.capture.settimeout(4)
            while self.read() != drop:
                pass
            stats = json.loads(tc("-s", "-j", "filter", "show", "dev", "lo", "ingress"))
            self.dropped = sum(a["stats"]["drops"] for entry in stats
                               for a in entry.get("options", {}).get("actions", []))
            tc("filter", "del", "dev", "lo", "ingress", "pref", 7)
        return receive(dst, len(data))


def experiment(drop=None, delay_ms=0):
    with ExitStack() as stack:
        client, proxy, relay, origin = connect(stack, delay_ms)
        trace = Trace(stack, client, proxy)
        before = sample(client)
        request, response = b"x" * 1024, b"y" * 2048
        times = []
        rounds = 8
        for i in range(rounds):
            start = time.monotonic_ns()
            drop_up = i == 0 and drop == "up"
            drop_down = i == 0 and drop == "down"
            relay.sendall(trace.send(client, proxy, request, "up" if drop_up else None))
            assert receive(origin, len(request)) == request
            origin.sendall(response)
            reply = receive(relay, len(response))
            if drop_down:
                settle(client, proxy)
            result = trace.send(proxy, client, reply, "down" if drop_down else None)
            assert result == response
            times.append((time.monotonic_ns() - start) // 1000)
            trace.drain()
        settle(client, proxy)
        after = sample(client)
        trace.drain()
        sent, retrans = measure(trace.parts["up"])
        received, reverse = measure(trace.parts["down"])
        snapshot = dict(sent=after[0] - before[0], retrans=after[1] - before[1],
                        segments=after[2] - before[2], rtt_us=after[3])
        packets = dict(sent=sent, retrans=retrans, reverse_sent=received, reverse_retrans=reverse)
        print(json.dumps(dict(drop=drop, dropped=trace.dropped, delay_ms=delay_ms,
                              min_exchange_us=min(times), max_exchange_us=max(times),
                              packets=packets, socket=snapshot)), flush=True)
        assert trace.dropped == int(drop is not None)
        assert sent - retrans == rounds * len(request)
        assert received - reverse == rounds * len(response)
        assert (sent, retrans) == (snapshot["sent"], snapshot["retrans"])
        assert retrans == (len(request) if drop == "up" else 0)
        assert reverse == (len(response) if drop == "down" else 0)
        assert snapshot["segments"] == int(drop == "up")
        if delay_ms:
            assert min(times) >= delay_ms * 2000 - 1000
            assert delay_ms * 2000 - 1000 <= snapshot["rtt_us"] <= max(times) + 1000


if __name__ == "__main__":
    if not __debug__ or not Path("/.dockerenv").exists() or any(
        name != "lo" and int(Path(f"/sys/class/net/{name}/flags").read_text(), 16) & 1
        for _, name in socket.if_nameindex()
    ):
        raise SystemExit("run in a disposable Docker network namespace with only loopback up")
    print(json.dumps(dict(kernel=platform.release(), arch=platform.machine())), flush=True)
    tc("qdisc", "add", "dev", "lo", "clsact")
    experiment()
    experiment("up")
    experiment("down")
    experiment(delay_ms=25)
