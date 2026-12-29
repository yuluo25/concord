use concord_common::{IpVersion, OwnedTcp};
use concord_platform::NativePlatform;
use concord_test_support::tcp_pair;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

fn counts(sent: u64, retransmitted: u64) -> TcpInfo {
    TcpInfo {
        sent_bytes: Some(sent),
        retransmitted_bytes: Some(retransmitted),
        retransmitted_segments: None,
        rtt: Some(Duration::from_millis(24)),
    }
}

#[test]
fn deltas_do_not_impute_missing_fields_or_bridge_failed_reads() {
    let mut previous = Some(counts(100, 10));
    let idle = Reading::next(&mut previous, Ok(counts(100, 10)));
    assert_eq!(idle.status, Status::Idle);
    assert_eq!(idle.delta.sent_bytes, Some(0));
    let partial = TcpInfo {
        retransmitted_bytes: None,
        retransmitted_segments: Some(43),
        ..counts(200, 0)
    };
    let reading = Reading::next(&mut previous, Ok(partial));
    assert_eq!(reading.status, Status::Partial);
    assert_eq!(reading.delta.sent_bytes, Some(100));
    assert_eq!(reading.delta.retransmitted_bytes, None);
    assert_eq!(reading.raw.unwrap().retransmitted_segments, Some(43));
    let reading = Reading::next(&mut previous, Ok(counts(400, 10)));
    assert_eq!(reading.status, Status::Partial);
    let reading = Reading::next(&mut previous, Ok(counts(600, 10)));
    assert_eq!(reading.status, Status::Measured);
    assert_eq!(reading.delta.retransmitted_bytes, Some(0));
    for (error, expected) in [
        (io::ErrorKind::Unsupported, Status::Unsupported),
        (io::ErrorKind::InvalidData, Status::ShortRead),
        (io::ErrorKind::NotConnected, Status::Unavailable),
    ] {
        assert_eq!(
            Reading::next(&mut previous, Err(error.into())).status,
            expected
        );
        let fresh = Reading::next(&mut previous, Ok(counts(800, 45)));
        assert_eq!(fresh.status, Status::Rebased);
        assert_eq!(fresh.delta, Delta::default());
        assert_eq!(fresh.raw.unwrap().rtt, Some(Duration::from_millis(24)));
    }
}

#[test]
fn summaries_pair_only_valid_intervals_and_quarantine_pooled_samples() {
    let session = session(16);
    let entry = session.node(1, &example(OutboundKind::Vless), None);
    let mut endpoint = Endpoint {
        socket: 9,
        matches: Matches::default(),
        entry,
        peer: Some(42),
        ipv6: Some(false),
        owner: Some((2, 1)),
    };
    let mut previous = Some(counts(0, 0));
    endpoint.report(&session, Reading::next(&mut previous, Ok(counts(900, 0))));
    endpoint.report(&session, Reading::next(&mut previous, Ok(counts(1000, 20))));
    endpoint.report(&session, Reading::next(&mut previous, Ok(counts(1000, 20))));
    endpoint.report(&session, Reading::next(&mut previous, Ok(counts(1, 0))));
    endpoint.report(
        &session,
        Reading::next(&mut previous, Err(io::ErrorKind::InvalidData.into())),
    );
    endpoint.report(&session, Reading::next(&mut previous, Ok(counts(9000, 20))));
    endpoint.owner = None;
    endpoint.socket = 10;
    endpoint.report(
        &session,
        Reading::next(&mut previous, Ok(counts(10000, 900))),
    );
    let snapshot = session.snapshot();
    let summaries = snapshot.summaries();
    assert_eq!(summaries.len(), 2);
    let user = &summaries[0];
    assert_eq!(user.readings, 6);
    assert_eq!(user.paired_intervals, 2);
    assert_eq!((user.sent_bytes, user.retransmitted_bytes), (1000, 20));
    assert_eq!(user.latest_rtt, Some(Duration::from_millis(24)));
    assert_eq!(
        user.retransmitted_fraction(),
        cfg!(any(target_os = "linux", target_os = "android")).then_some(0.02)
    );
    let pooled = &summaries[1];
    assert_eq!(pooled.source, Source::SharedOrMixed);
    assert_eq!(pooled.retransmitted_bytes, 880);
    assert_eq!(pooled.retransmitted_fraction(), None);
    assert_eq!(summaries, session.snapshot().summaries());
}

#[test]
fn a_windows_wrap_discards_the_interval_and_rebases_both_counters() {
    let sent = u64::from(u32::MAX) * 5;
    let mut previous = Some(counts(sent, u64::from(u32::MAX)));
    let reset = Reading::next(&mut previous, Ok(counts(sent + 100, 2)));
    assert_eq!(reset.status, Status::Reset);
    assert_eq!(reset.delta, Delta::default());
    let next = Reading::next(&mut previous, Ok(counts(sent + 120, 5)));
    assert_eq!(next.status, Status::Measured);
    assert_eq!(next.delta.sent_bytes, Some(20));
    assert_eq!(next.delta.retransmitted_bytes, Some(3));
    let bad = Reading::next(&mut previous, Ok(counts(sent + 120, 6)));
    assert_eq!(bad.status, Status::Inconsistent);
    assert_eq!(bad.delta.retransmitted_bytes, Some(1));
}

fn example(kind: OutboundKind) -> OutboundInfo {
    OutboundInfo {
        name: "hidden-proxy".into(),
        kind,
        addr: "private.test:443".into(),
        udp: false,
        provider: Some("hidden-source".into()),
        ip_version: IpVersion::Dual,
    }
}

fn session(capacity: usize) -> Arc<Session> {
    Session::new(NonZeroUsize::new(capacity).unwrap())
}

fn flow(session: &Arc<Session>) -> Arc<Flow> {
    let flow = Flow::new(session, 1, InboundKind::Socks5, Source::User);
    flow.attempt();
    flow
}

#[test]
fn node_identity_separates_providers_and_configs_and_rotates_per_session() {
    let first = session(8);
    let mut info = example(OutboundKind::Socks5);
    let node = first.node(1, &info, None);
    assert_eq!(first.node(1, &info, None), node);
    assert_ne!(first.node(2, &info, None), node);
    assert_ne!(session(8).node(1, &info, None), node);
    info.provider = Some("other".into());
    assert_ne!(first.node(1, &info, None).id, node.id);
    info.addr = "updated.test:443".into();
    assert_ne!(first.node(1, &info, None).id, node.id);
    let failed = flow(&first);
    let platform: Arc<dyn Platform> = Arc::new(NativePlatform::new());
    let _ = failed.observer(&info, None, &platform);
    failed.failed(&io::Error::other("do not retain this message"));
    let output = format!("{:?}", first.snapshot());
    for private in ["do not retain", "hidden", ".test", "other"] {
        assert!(!output.contains(private));
    }
}

#[test]
fn a_direct_handoff_credits_the_node_that_took_the_connection() {
    let session = session(8);
    let platform: Arc<dyn Platform> = Arc::new(NativePlatform::new());
    let direct = example(OutboundKind::Direct);
    let carrier = example(OutboundKind::Tailscale);
    let node = session.node(1, &carrier, None);
    let handoff = || {
        let flow = flow(&session);
        let observer = flow.observer(&direct, None, &platform).unwrap();
        let _ = observer.via(&carrier, None);
        flow
    };
    let failed = handoff();
    failed.failed(&io::ErrorKind::TimedOut.into());
    let live = handoff();
    live.established();
    live.ended(EndReason::Reset);
    let snapshot = session.snapshot();
    assert_eq!(
        snapshot
            .events
            .iter()
            .map(|e| e.observation)
            .collect::<Vec<_>>(),
        [
            Observation::Failed {
                flow: failed.id,
                exit: Some(node),
                reason: FailureKind::Timeout
            },
            Observation::Established {
                flow: live.id,
                exit: node,
                coverage: Coverage::Shared
            },
            Observation::Ended {
                flow: live.id,
                exit: node,
                reason: EndReason::Reset
            },
        ]
    );
}

#[test]
fn the_journal_reports_exact_evictions_and_no_tcp_for_quic() {
    let session = session(2);
    flow(&session).failed(&io::ErrorKind::TimedOut.into());
    let flow = flow(&session);
    let info = example(OutboundKind::Hysteria2);
    let platform: Arc<dyn Platform> = Arc::new(NativePlatform::new());
    assert!(flow.observer(&info, None, &platform).is_none());
    flow.established();
    flow.ended(EndReason::Reset);
    let snapshot = session.snapshot();
    assert_eq!(snapshot.dropped, 1);
    assert_eq!(snapshot.events.len(), 2);
    assert_eq!(snapshot.events[0].sequence, 2);
    assert!(matches!(
        snapshot.events[0].observation,
        Observation::Established {
            coverage: Coverage::NonTcp,
            ..
        }
    ));
    assert!(matches!(
        snapshot.events[1].observation,
        Observation::Ended {
            reason: EndReason::Reset,
            ..
        }
    ));
}

#[tokio::test]
async fn one_final_read_at_the_last_half_and_no_timer_or_stale_fd() {
    let session = session(16);
    let flow = flow(&session);
    let platform: Arc<dyn Platform> = Arc::new(NativePlatform::new());
    let observer = flow
        .observer(&example(OutboundKind::Socks5), None, &platform)
        .unwrap();
    let (stream, mut peer) = tcp_pair().await;
    let tcp = OwnedTcp::from(stream).observed(observer.as_ref());
    let (read, mut write) = tcp.into_halves();
    write.write_all(b"hello").await.unwrap();
    peer.read_exact(&mut [0; 5]).await.unwrap();
    let first = session.snapshot();
    assert_eq!(first.events.len(), 1);
    assert_eq!(first.active, 1);
    drop(read);
    assert_eq!(session.snapshot().events, first.events);
    write.write_all(b"more").await.unwrap();
    peer.read_exact(&mut [0; 4]).await.unwrap();
    drop(write);
    let closed = session.snapshot();
    assert_eq!(closed.active, 0);
    assert_eq!(closed.events.len(), 2);
    let Observation::Tcp {
        owner,
        reading,
        socket,
        ..
    } = closed.events[1].observation
    else {
        panic!()
    };
    assert!(reading.final_sample);
    assert_eq!(owner, Some((flow.id, 1)));
    if let Some(sent) = reading.delta.sent_bytes {
        assert_eq!(sent, 4);
    }
    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    let (second, _peer) = tcp_pair().await;
    let ticket = observer.connected(&second, None).unwrap();
    drop(ticket);
    let last = session.snapshot().events.pop().unwrap();
    assert!(matches!(last.observation, Observation::Tcp { socket: id, .. } if id != socket));
}

#[tokio::test]
async fn a_period_boundary_and_the_last_half_cannot_both_finalize_a_socket() {
    let session = session(8);
    let platform: Arc<dyn Platform> = Arc::new(NativePlatform::new());
    let flow = flow(&session);
    let observer = flow
        .observer(&example(OutboundKind::Socks5), None, &platform)
        .unwrap();
    let (mut stream, mut peer) = tcp_pair().await;
    let ticket = observer.connected(&stream, None).unwrap();
    stream.write_all(b"a").await.unwrap();
    assert_eq!(peer.read_u8().await.unwrap(), b'a');
    session.retire(true);
    stream.write_all(b"b").await.unwrap();
    assert_eq!(peer.read_u8().await.unwrap(), b'b');
    drop(ticket);
    let snapshot = session.snapshot();
    assert_eq!(snapshot.active, 0);
    assert_eq!(snapshot.events.len(), 1);
    assert!(matches!(
        snapshot.events[0].observation,
        Observation::Tcp {
            reading: Reading {
                final_sample: true,
                ..
            },
            ..
        }
    ));
    assert!(observer.connected(&stream, None).is_none());
}

#[tokio::test]
async fn an_idle_snapshot_racing_a_close_includes_the_final_read_once() {
    let platform: Arc<dyn Platform> = Arc::new(NativePlatform::new());
    for _ in 0..32 {
        let session = session(8);
        let flow = flow(&session);
        let observer = flow
            .observer(&example(OutboundKind::Direct), None, &platform)
            .unwrap();
        let (stream, _peer) = tcp_pair().await;
        let owned = OwnedTcp::from(stream).observed(observer.as_ref());
        let barrier = std::sync::Barrier::new(2);
        let check = |snapshot: Snapshot| {
            if snapshot.active == 0 {
                assert_eq!(
                    snapshot
                        .events
                        .iter()
                        .filter(|event| matches!(
                            event.observation,
                            Observation::Tcp {
                                reading: Reading {
                                    final_sample: true,
                                    ..
                                },
                                ..
                            }
                        ))
                        .count(),
                    1
                );
            }
        };
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                drop(owned);
            });
            barrier.wait();
            check(session.snapshot());
        });
        let last = session.snapshot();
        assert_eq!(last.active, 0);
        check(last);
    }
}

#[tokio::test]
async fn a_full_descriptor_budget_skips_the_sample_and_still_relays() {
    let mut session = session(8);
    Arc::get_mut(&mut session).unwrap().fd_ceiling = Some(0);
    let platform: Arc<dyn Platform> = Arc::new(NativePlatform::new());
    let flow = flow(&session);
    let observer = flow
        .observer(&example(OutboundKind::Socks5), None, &platform)
        .unwrap();
    let (stream, mut peer) = tcp_pair().await;
    let mut owned = OwnedTcp::from(stream).observed(observer.as_ref());
    owned.write_all(b"x").await.unwrap();
    assert_eq!(peer.read_u8().await.unwrap(), b'x');
    let snapshot = session.snapshot();
    assert_eq!(snapshot.active, 0);
    assert!(matches!(
        snapshot.events[0].observation,
        Observation::Tcp {
            reading: Reading {
                status: Status::Limit,
                ..
            },
            ..
        }
    ));
}

#[tokio::test]
async fn capacity_limits_monitoring_without_closing_either_socket() {
    let session = session(1);
    let platform: Arc<dyn Platform> = Arc::new(NativePlatform::new());
    let observer = flow(&session)
        .observer(&example(OutboundKind::Direct), None, &platform)
        .unwrap();
    let (one, _peer) = tcp_pair().await;
    let (mut two, mut peer) = tcp_pair().await;
    let first = observer.connected(&one, None).unwrap();
    assert!(observer.connected(&two, None).is_none());
    assert!(matches!(
        lock(&session.journal).events[0].observation,
        Observation::Tcp {
            reading: Reading {
                status: Status::Limit,
                ..
            },
            ..
        }
    ));
    two.write_all(b"x").await.unwrap();
    assert_eq!(peer.read_u8().await.unwrap(), b'x');
    drop(first);
    assert!(observer.connected(&two, None).is_some());
}

#[tokio::test]
async fn an_in_flight_read_cannot_keep_or_add_sockets_after_a_period_ends() {
    let capacity = NonZeroUsize::new(8).unwrap();
    let platform: Arc<dyn Platform> = Arc::new(NativePlatform::new());
    for end in [
        Monitor::stop,
        Monitor::network_changed,
        |monitor: &Monitor| monitor.start(NonZeroUsize::new(8).unwrap()),
    ] {
        let monitor = Monitor::default();
        monitor.start(capacity);
        let in_flight = monitor.session.load_full().unwrap();
        let observer = flow(&in_flight)
            .observer(&example(OutboundKind::Direct), None, &platform)
            .unwrap();
        let (stream, mut peer) = tcp_pair().await;
        let mut owned = OwnedTcp::from(stream).observed(observer.as_ref());
        assert_eq!(in_flight.snapshot().active, 1);
        let slot = lock(&in_flight.active)
            .sockets
            .values()
            .next()
            .unwrap()
            .clone();
        end(&monitor);
        assert!(lock(&slot).is_none());
        assert_eq!(in_flight.snapshot().active, 0);
        assert!(observer.connected(owned.stream(), None).is_none());
        owned.write_all(b"x").await.unwrap();
        assert_eq!(peer.read_u8().await.unwrap(), b'x');
        drop(owned);
        assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        if let Some(current) = monitor.snapshot() {
            assert_ne!(current.run, in_flight.run);
            assert_eq!(current.active, 0);
            assert!(current.events.is_empty());
        }
    }
}

#[tokio::test]
async fn stopping_an_observation_period_releases_its_handles_while_the_socket_is_live() {
    let monitor = Monitor::default();
    monitor.start(NonZeroUsize::new(8).unwrap());
    let session = monitor.session.load_full().unwrap();
    let weak = Arc::downgrade(&session);
    let platform: Arc<dyn Platform> = Arc::new(NativePlatform::new());
    let observer = flow(&session)
        .observer(&example(OutboundKind::Direct), None, &platform)
        .unwrap();
    let (stream, mut peer) = tcp_pair().await;
    let mut owned = OwnedTcp::from(stream).observed(observer.as_ref());
    drop(session);
    monitor.stop();
    assert!(weak.upgrade().is_none());
    assert!(monitor.snapshot().is_none());
    owned.write_all(b"x").await.unwrap();
    assert_eq!(peer.read_u8().await.unwrap(), b'x');
    monitor.start(NonZeroUsize::new(8).unwrap());
    drop(owned);
    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    assert!(monitor.snapshot().unwrap().events.is_empty());
}
