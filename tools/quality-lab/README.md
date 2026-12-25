# TCP retransmission calibration

## Controlled Linux loss and delay

From the Concord root, use local Docker with a Linux kernel supporting `tc` flower,
clsact, prio and netem. The host needs Python 3.9+, Cargo and rustc. Install the
Rust target matching the Docker server architecture once.

```sh
rustup target add aarch64-unknown-linux-musl  # x86_64-unknown-linux-musl for amd64
python3 tools/quality-lab/run.py
```

The launcher builds only `concord-platform` and its dependencies, then links a
small probe to that library. Image creation needs Alpine, Python and iproute2-tc.
The experiment runs with no external interfaces or published ports. NET_ADMIN
configures only the temporary container's loopback. NET_RAW reads IP and TCP
headers from its synthetic traffic. The launcher removes the container and
temporary image tag. Do not run `check.py` directly on a host.

Each case opens one SOCKS5 connection and relays eight 1 KiB requests and 2 KiB
responses to a second loopback endpoint. Sampling starts after the handshake
is acknowledged. The probe inherits the client's socket before and after the
exchange. A separate observer reads only 40 header bytes per packet and counts
overlapping TCP sequence ranges in each direction before any ingress drop.

The JSON output reports cumulative **deltas in bytes** and the final smoothed
RTT in microseconds. The run fails if a drop count, unique length, client socket
delta or delay check disagrees with the fixture.

| Case | Client sent including repeats | Client retransmitted | Reverse retransmitted |
| --- | ---: | ---: | ---: |
| Baseline | 8192 | 0 | 0 |
| Drop first request | 9216 | 1024 | 0 |
| Drop first response | 8192 | 0 | 2048 |
| Add 25 ms in each direction | 8192 | 0 | 0 |

Only the client-to-proxy hop is delayed. The expected RTT starts at 50 ms.
The check allows 1 ms for timer granularity and uses the slowest timed exchange
as its upper reference. This experiment checks Linux socket counter semantics.
It cannot infer downstream loss from the client's retransmissions, quantify
end-to-end packet loss, or establish how another platform counts bytes.

## macOS loopback observation

On macOS, run `python3 -B tools/quality-lab/mac_loopback.py` from the Concord
root. It builds the same probe natively. It needs no Docker, packet capture or
network settings changes. It sends synthetic data to a local IPv4 listener.

The baseline drains immediately. Subsequent connections stop reading briefly
or long enough to observe a possible zero window. The output includes the
sender's window and queued bytes just before reading resumes. After delivery
the script compares the sender's `tcpi_txbytes` with the peer's `tcpi_rxbytes`
and reports the application byte count separately.

Scheduling and flow control affect these observations. A particular pause
does not guarantee retransmissions. After a zero window reopens, the kernel
can report more retransmitted bytes than the difference between the TCP byte
count and the delivered data. This check observes the socket readings
without injecting loss.
