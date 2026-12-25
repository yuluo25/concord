# Passive outbound TCP observation

The Rust engine exposes a diagnostic snapshot for controlled experiments. The
collector defaults to off. Its state belongs to one engine. It has no RPC,
persistent store, traffic generator, health signal or routing input.

## Reading a period

```rust
use std::num::NonZeroUsize;

engine.start_quality(NonZeroUsize::new(capacity).unwrap());
// Open the test connections after starting the observation period.
if let Some(snapshot) = engine.quality_snapshot() {
    let summaries = snapshot.summaries();
    // Inspect snapshot.events for attempts and gaps before using summaries.
}
engine.stop_quality();
```

A fresh start replaces the previous period. A network change replaces an active
period and rotates its identifiers. Read before the change if the old history is
needed. Existing sockets keep forwarding and do not join the new period. A
configuration reload gives new flows a new configuration identifier within the
period. A selection change leaves existing flows with their original entries.
Stopping or replacing the period releases its duplicate handles even if a read
is in flight. An old dial cannot register another socket in a retired period.
Starts during or after shutdown are ignored until the engine reopens. A read
racing with replacement may return `None`.

`capacity` caps both the number of retained events and the number of sampled
sockets, independently. Each sampled socket costs one duplicate handle. A full
registry, descriptor pressure or a duplication failure skips observation and
records a gap. A live read samples each socket at most once per connection
reporting interval. The last stream guard also attempts a final sample before
releasing the duplicate. This is the last observable value at release. Later
retransmissions by the OS are outside the window. No polling task is installed.

`started` is wall time. Each event has a monotonic offset from the start and a
sequence number beginning at one. Track the pair `(run, sequence)` across
reads. `dropped` counts events evicted from the ring since the period began.
A gap can remove a flow's opening event while its final reading remains.
`summaries()` covers retained intervals only. Do not sum overlapping snapshots.
`active` counts tracked physical sockets, including pooled sockets.

## Interpreting a trace

- An `Attempt` identifies a flow and attempt number, inbound kind, route,
  selected exit, optional carrier and time to complete that attempt. The route
  identifies the routing decision. Check the carrier and actual TCP entry
  separately when a node dials through another group. A retry
  adds an attempt. Only `Failed` gives the final dial failure. A successful
  outbound followed by a failed local reply yields `Aborted`. Cancellation,
  local resource exhaustion and a peer failure have different meanings.
- `Established` and `Ended` describe the logical connection. `Coverage`
  distinguishes observed TCP, a shared transport, a non-TCP entry and an
  unobserved path. A shared pool may predate the period. An unobserved or
  non-TCP path supplies no evidence of zero retransmissions.
- `Tcp` belongs to a physical socket at the actual entry. `owner` links a
  dedicated socket to its flow and attempt. A shared or potentially mixed
  transport has no owner, even when a particular stream opened it. Its bytes
  contribute once to a separate summary. Individual multiplexed streams and
  downstream hops never inherit these counters. Host and internal requests
  do not start observations.
- Identifiers for configuration, provider, node, route and peer are opaque
  within a period. Node identity includes provider, name, address and kind.
  A snapshot carries no target strings, credentials, request data or socket
  descriptors. The identifiers are for correlation within a test run.

## Reading the system fields

| Target | Interface | Raw RTT unit | Available counters |
|---|---|---|---|
| macOS | TCP_CONNECTION_INFO | ms | tx bytes, retransmitted bytes and packets |
| Linux and Android | TCP_INFO | µs | retransmitted segments, sent and retransmitted bytes when the kernel returns those fields |
| Windows | SIO_TCP_INFO v0 | µs | bytes out, 32-bit retransmitted bytes |
| Other | Unsupported | — | None |

The API returns RTT as a duration. Zero RTT and fields beyond the returned
structure length are absent. The first cumulative reading starts from zero
on a newly opened socket. A failed read breaks continuity. The next successful
read establishes a new baseline. A decrease, including a counter wrap, discards
that interval. Idle, partial, inconsistent and unavailable readings do not add
to paired byte totals. Raw fields, segment counts and reasons remain visible
in events. Inspect `paired_intervals` alongside `readings` and `dropped`.

Only calibrated Linux and Android sender counters on dedicated sockets with
positive paired bytes expose `retransmitted_fraction()`. It divides the sum of
retransmitted bytes by the sum of sent bytes including repeats over the same
intervals. This includes handshake traffic on observed sockets even when the
attempt later fails. It describes local TCP transmission to the peer. It cannot
determine download retransmissions, end-to-end packet loss or fault location.
Darwin zero-window behaviour and the Windows denominator need independent
validation before exposing a fraction.

## Replaying the checks

From the Concord root, run the selection test with output enabled for an
example of a redacted snapshot and its per-entry summaries.

```sh
cargo test --locked -p concord-engine --test quality a_selection -- --show-output
cargo test --locked -p concord-engine --test quality
cargo test --locked -p concord-engine --test e2e quality
cargo test --locked -p concord-tunnel --lib quality
cargo test --locked -p concord-platform --lib tcp_info
cargo test --locked -p concord-engine --test quality quality_churn -- --ignored --exact --nocapture
```

The [calibration lab](../tools/quality-lab/README.md) checks the raw platform
counters against independent, isolated traffic.
