use std::time::Duration;

use concord_common::{
    Address, EndReason, FailureKind, InboundKind, IpVersion, Network, OutboundKind, ProcessInfo,
};

use super::*;
use crate::quality::{Coverage, Delta, Monitor, Reading, Status, TcpInfo};

struct Wire;

impl Measure for Wire {
    fn batch(&self, batch: &Batch) -> usize {
        1 + batch.entries.len() + batch.entries.len().saturating_sub(1)
    }

    fn entry(&self, _entry: &Entry) -> usize {
        1
    }
}

fn settings() -> Settings {
    Settings {
        key: [42; 32],
        scope: "primary".into(),
        app: "sampleapp".into(),
        service: "service.test".into(),
    }
}

fn recorder(capacity: usize) -> Recorder {
    let recorder = Recorder::new(settings(), NonZeroUsize::new(capacity).unwrap());
    recorder.start_period(1);
    recorder
}

fn info() -> OutboundInfo {
    OutboundInfo {
        name: "western entrance".into(),
        kind: OutboundKind::Socks5,
        addr: "gateway.test:443".into(),
        provider: Some("source".into()),
        udp: false,
        ip_version: IpVersion::Dual,
    }
}

fn name(recorder: &Recorder, id: u64) -> Node {
    let node = Node {
        id,
        provider: None,
        kind: OutboundKind::Socks5,
        config: 3,
    };
    let mut outbound = info();
    outbound.name = format!("node-{id}").into();
    recorder.identify(1, node, &outbound, None);
    node
}

fn established(exit: Node) -> Observation {
    Observation::Established {
        flow: 1,
        exit,
        coverage: Coverage::Tcp,
    }
}

fn tcp(entry: Node, shared: bool, sent: u64, resent: u64) -> Observation {
    Observation::Tcp {
        socket: 2,
        entry,
        peer: Some(456),
        ipv6: None,
        owner: (!shared).then_some((1, 1)),
        reading: Reading {
            status: if sent == 0 {
                Status::Idle
            } else {
                Status::Measured
            },
            raw: Some(TcpInfo {
                rtt: Some(Duration::from_millis(24)),
                ..Default::default()
            }),
            delta: Delta {
                sent_bytes: Some(sent),
                retransmitted_bytes: Some(resent),
                ..Default::default()
            },
            final_sample: true,
        },
    }
}

#[test]
fn match_exact_process_and_dns_suffix_without_looking_up_or_retaining_names() {
    let settings = settings();
    let mut flow = crate::tcp::inner_flow(
        &Address::Domain("Api.SerVice.Test.".into(), 443),
        Network::Tcp,
        None,
    );
    flow.process = Some(Arc::new(ProcessInfo {
        name: "example".into(),
        path: r"C:\Programs\SampleApp".into(),
        uid: None,
    }));
    assert_eq!(
        settings.matches(&flow),
        Matches {
            app: true,
            service: true
        }
    );
    flow.sniff_host = Some("notservice.test".into());
    flow.process = None;
    assert_eq!(settings.matches(&flow), Matches::default());
    flow.sniff_host = Some("service.test".into());
    assert_eq!(
        settings.matches(&flow),
        Matches {
            app: false,
            service: true
        }
    );
    flow.sniff_host = Some("服务.test".into());
    assert_eq!(settings.matches(&flow), Matches::default());
}

#[test]
fn hiding_both_focus_filters_keeps_every_connection_in_the_same_node_group() {
    let settings = Settings {
        app: String::new(),
        service: String::new(),
        ..settings()
    };
    let mut flow = crate::tcp::inner_flow(
        &Address::Domain("api.service.test".into(), 443),
        Network::Tcp,
        None,
    );
    flow.process = Some(Arc::new(ProcessInfo {
        name: "sampleapp".into(),
        path: String::new(),
        uid: None,
    }));
    let recorder = Recorder::new(settings, NonZeroUsize::new(4).unwrap());
    recorder.start_period(1);
    let node = name(&recorder, 1);
    let mut live = lock(&recorder.live);
    for _ in 0..2 {
        let matches = recorder.settings.matches(&flow);
        live.observe(established(node), matches, 1234, 4);
        live.observe(tcp(node, false, 100, 2), matches, 1234, 4);
        flow.process = None;
        flow.host = None;
    }
    drop(live);
    let batch = recorder.take(100, &Wire, || {}).unwrap();
    assert_eq!(batch.entries.len(), 2);
    let rows = &batch.entries;
    assert!(rows.iter().all(|row| !row.app && !row.service));
    assert_eq!(rows[0].established, 2);
    assert_eq!((rows[1].samples, rows[1].sent_bytes), (2, 200));
    assert_eq!(rows[1].retransmitted_bytes, 4);
}

#[tokio::test]
async fn a_pool_carrying_probes_keeps_logical_opens_but_no_passive_sender_samples() {
    use concord_platform::{NativePlatform, Platform};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let monitor = Monitor::default();
    monitor.configure(settings(), NonZeroUsize::new(8).unwrap());
    let session = monitor.session.load_full().unwrap();
    let flow = crate::quality::Flow::new(
        &session,
        1,
        InboundKind::Socks5,
        crate::quality::Source::User,
    );
    flow.attempt();
    let platform: Arc<dyn Platform> = Arc::new(NativePlatform::new());
    let pooled = flow.observer(&info(), None, &platform).unwrap().shared();
    let (mut stream, mut peer) = concord_test_support::tcp_pair().await;
    let ticket = pooled.connected(&stream, stream.peer_addr().ok());
    flow.established();
    stream.write_all(b"mixed").await.unwrap();
    peer.read_exact(&mut [0; 5]).await.unwrap();
    drop(ticket);
    flow.ended(EndReason::Finished);
    let recorder = session.recorder.as_ref().unwrap();
    let batch = recorder.take(100, &Wire, || {}).unwrap();
    assert_eq!(batch.entries.len(), 1);
    let row = &batch.entries[0];
    assert_eq!(row.established, 1);
    assert_eq!(row.missing, Missing::Shared);
    assert_eq!(row.rtt_us(), None);
    assert_eq!((row.sent_bytes, row.retransmitted_bytes), (0, 0));
    assert!(!row.calibrated());
}

#[test]
fn node_and_peer_tokens_are_local_and_labels_fall_back_on_endpoint_or_credential_text() {
    let outbound = info();
    let peer = "192.0.2.10:81".parse().unwrap();
    let tokens = |settings: Settings, info: &OutboundInfo| {
        let monitor = Monitor::default();
        monitor.configure(settings, NonZeroUsize::new(4).unwrap());
        let current = monitor.session.load_full().unwrap();
        let node = current.node(123, info, None);
        let recorder = current.recorder.as_ref().unwrap();
        recorder.observe(current.run, established(node), Matches::default());
        let batch = recorder.take(2, &Wire, || {}).unwrap();
        let entry = &batch.entries[0];
        (
            entry.node,
            recorder.peer(node, peer),
            entry.label.clone(),
            entry.lookup,
        )
    };
    let expected = tokens(settings(), &outbound);
    let rate = OutboundInfo {
        name: "🇯🇵 Tokyo 01 0.5x".into(),
        ..outbound.clone()
    };
    assert_eq!(safe_label(&rate), rate.name);
    assert_eq!(tokens(settings(), &rate).3, 0x88f6297deda82900);
    let unicode = tokens(
        Settings {
            scope: "配置-A".into(),
            ..settings()
        },
        &OutboundInfo {
            name: "节点01".into(),
            ..outbound.clone()
        },
    );
    assert_eq!(unicode.3, 0xb1ee6c8a7fe9da35);
    assert_eq!(tokens(settings(), &outbound), expected);
    assert_eq!(expected.2.as_ref(), "western entrance");
    let other = tokens(
        Settings {
            key: [0; 32],
            ..settings()
        },
        &outbound,
    );
    assert_ne!(other.0, expected.0);
    assert_ne!(other.1, expected.1);
    assert_ne!(other.3, expected.3);
    let changed = tokens(
        Settings {
            scope: "secondary".into(),
            ..settings()
        },
        &outbound,
    );
    assert_ne!(changed.0, expected.0);
    assert_ne!(changed.1, expected.1);
    assert_ne!(changed.3, expected.3);
    for mut altered in [
        OutboundInfo {
            addr: "alternative.test:81".into(),
            ..outbound.clone()
        },
        OutboundInfo {
            provider: Some("other provider".into()),
            ..outbound.clone()
        },
        OutboundInfo {
            name: "other name".into(),
            ..outbound.clone()
        },
    ] {
        let other = tokens(settings(), &altered);
        assert_ne!(other.0, expected.0);
        assert_eq!(other.1, expected.1);
        assert_eq!(other.3 == expected.3, altered.name == outbound.name);
        altered.kind = OutboundKind::Direct;
        assert_eq!(tokens(settings(), &altered).1, None);
    }
    for label in [
        "name@host",
        "gateway.test",
        "私人.测试",
        "私人。测试",
        "192.0.2.1",
        "node-192.0.2.1-west",
        "node-192.0.2.01",
        "https://private.test/x",
        "node\nspoof",
    ] {
        let altered = OutboundInfo {
            name: label.into(),
            ..outbound.clone()
        };
        assert_eq!(tokens(settings(), &altered).2.as_ref(), "Socks5");
    }
}

#[test]
fn a_full_identity_cache_cannot_silently_drop_every_new_node_until_a_network_change() {
    let recorder = recorder(2);
    let old = name(&recorder, 1);
    let _second = name(&recorder, 2);
    let fresh = name(&recorder, 3);
    recorder.observe(1, established(old), Matches::default());
    recorder.observe(1, established(fresh), Matches::default());
    let batch = recorder.take(2, &Wire, || {}).unwrap();
    assert_eq!(batch.entries.len(), 1);
    assert_eq!(&*batch.entries[0].label, "node-3");
    assert_eq!(batch.dropped, 1);
}

#[test]
fn count_only_business_timeouts_and_unplanned_abnormal_ends() {
    let recorder = recorder(4);
    let node = name(&recorder, 10);
    let mut live = lock(&recorder.live);
    let mut observe = |event| live.observe(event, Matches::default(), 1000, 4);
    observe(Observation::Failed {
        flow: 1,
        exit: Some(node),
        reason: FailureKind::Timeout,
    });
    observe(Observation::Failed {
        flow: 2,
        exit: None,
        reason: FailureKind::Other,
    });
    for reason in [
        EndReason::Local,
        EndReason::Remote,
        EndReason::Finished,
        EndReason::Core,
        EndReason::Reset,
        EndReason::Error,
        EndReason::Timeout,
    ] {
        observe(Observation::Ended {
            flow: 3,
            exit: node,
            reason,
        });
    }
    observe(Observation::Established {
        flow: 4,
        exit: node,
        coverage: Coverage::NonTcp,
    });
    drop(live);
    let batch = recorder.take(4, &Wire, || {}).unwrap();
    assert_eq!(batch.entries.len(), 2);
    let entry = &batch.entries[0];
    assert_eq!((entry.failed, entry.timeouts, entry.abnormal), (1, 2, 3));
    let quic = &batch.entries[1];
    assert_eq!(quic.missing, Missing::NonTcp);
    assert!(!quic.calibrated());
    assert_eq!(quic.rtt_us(), None);
}

#[test]
fn count_retries_once_and_keep_shared_bytes_out_of_exclusive_samples() {
    let recorder = recorder(16);
    let a = name(&recorder, 1);
    let b = name(&recorder, 2);
    let mut live = lock(&recorder.live);
    let mut add = |event| {
        live.observe(
            event,
            Matches {
                app: true,
                service: true,
            },
            1234,
            16,
        )
    };
    for (number, exit, failure) in [(1, a, Some(FailureKind::Timeout)), (2, b, None)] {
        add(Observation::Attempt {
            flow: 1,
            number,
            inbound: InboundKind::Socks5,
            route: 8,
            via: None,
            exit,
            elapsed: Duration::from_millis(5),
            failure,
            local_exhaustion: false,
        });
    }
    add(established(b));
    add(Observation::Ended {
        flow: 1,
        exit: b,
        reason: EndReason::Core,
    });
    add(tcp(a, false, 100, 5));
    add(tcp(a, false, 200, 0));
    add(tcp(a, true, 700, 20));
    add(tcp(a, false, 0, 0));
    drop(live);
    let batch = recorder.take(100, &Wire, || {}).unwrap();
    let rows = &batch.entries;
    assert_eq!(rows.len(), 5);
    assert_eq!((rows[0].attempts, rows[0].attempt_failures), (1, 1));
    assert_eq!((rows[1].attempts, rows[1].established), (1, 1));
    assert!(
        rows.iter()
            .all(|row| row.at == 1000 && row.failed == 0 && row.abnormal == 0 && row.timeouts == 0)
    );
    assert_eq!(rows[2].node, rows[0].node);
    assert!(rows[2].app && rows[2].service);
    assert_eq!((rows[2].sent_bytes, rows[2].retransmitted_bytes), (300, 5));
    assert_eq!((rows[2].samples, rows[2].rtt_us()), (2, Some(24_000)));
    assert_eq!(rows[2].calibrated(), crate::quality::CALIBRATED);
    assert!(rows[3].shared && !rows[3].app && !rows[3].service && !rows[3].calibrated());
    assert_eq!(rows[3].missing, Missing::Shared);
    assert_eq!(rows[4].missing, Missing::Read(Status::Idle));
    assert_eq!(rows[4].rtt_us(), None);
}

#[test]
fn unpaired_sender_counters_do_not_become_zero_retransmission_rates() {
    let recorder = recorder(8);
    let node = name(&recorder, 1);
    let mut previous = Some(TcpInfo::default());
    let mut live = lock(&recorder.live);
    let mut add = |raw| {
        let reading = Reading::next(&mut previous, raw);
        live.observe(
            Observation::Tcp {
                socket: 1,
                entry: node,
                peer: None,
                ipv6: None,
                owner: Some((1, 1)),
                reading,
            },
            Matches::default(),
            1000,
            8,
        );
    };
    let full = |sent, resent| TcpInfo {
        sent_bytes: Some(sent),
        retransmitted_bytes: Some(resent),
        rtt: Some(Duration::from_millis(16)),
        ..Default::default()
    };
    add(Ok(full(100, 0)));
    add(Ok(full(100, 9)));
    add(Ok(full(200, 10)));
    add(Err(std::io::ErrorKind::Unsupported.into()));
    add(Ok(full(500, 20)));
    add(Ok(full(700, 0)));
    drop(live);
    let batch = recorder.take(100, &Wire, || {}).unwrap();
    let rows = &batch.entries;
    assert_eq!(rows.len(), 6);
    assert_eq!(rows[0].missing, Missing::Read(Status::Partial));
    assert_eq!(rows[1].missing, Missing::Read(Status::Inconsistent));
    assert_eq!((rows[1].sent_bytes, rows[1].retransmitted_bytes), (0, 9));
    assert_eq!(rows[1].rtt_us(), None);
    assert_eq!((rows[2].sent_bytes, rows[2].retransmitted_bytes), (100, 1));
    assert_eq!(rows[2].calibrated(), crate::quality::CALIBRATED);
    assert_eq!(rows[3].missing, Missing::Read(Status::Unsupported));
    assert_eq!(rows[4].missing, Missing::Read(Status::Rebased));
    assert_eq!(rows[5].missing, Missing::Read(Status::Reset));
    for (index, row) in rows.iter().enumerate() {
        if index != 2 {
            assert!(!row.calibrated());
        }
        if index >= 3 {
            assert_eq!(row.rtt_us(), None);
            assert_eq!(row.sent_bytes, 0);
        }
    }
}

#[test]
fn a_partial_tcp_info_read_does_not_repeat_a_stale_rtt_on_every_poll() {
    let recorder = recorder(4);
    let node = name(&recorder, 10);
    let mut live = lock(&recorder.live);
    let mut previous = Some(TcpInfo::default());
    for rtt in [25, 25, 26, 26] {
        let raw = TcpInfo {
            rtt: Some(Duration::from_millis(rtt)),
            ..Default::default()
        };
        let baseline = previous;
        let reading = Reading::next(&mut previous, Ok(raw));
        assert_eq!(reading.status, Status::Partial);
        assert_eq!(reading.raw, Some(raw));
        let event = Observation::Tcp {
            socket: 2,
            entry: node,
            peer: None,
            ipv6: None,
            owner: Some((1, 1)),
            reading: reading.for_recording(baseline),
        };
        live.observe(event, Matches::default(), 1250, 4);
    }
    drop(live);
    let batch = recorder.take(2, &Wire, || {}).unwrap();
    let entry = &batch.entries[0];
    assert_eq!((entry.samples, entry.rtt_us()), (2, Some(25_500)));
    assert_eq!(entry.missing, Missing::Read(Status::Partial));
    assert!(!entry.calibrated());
}

#[test]
fn bounded_collection_replays_pages_without_double_counting_or_accepting_retired_events() {
    let recorder = recorder(3);
    let node = name(&recorder, 1);
    let mut live = lock(&recorder.live);
    for now in [1000, 1001, 2000, 3000, 4000] {
        live.observe(established(node), Matches::default(), now, 3);
    }
    drop(live);
    assert!(recorder.take(1, &Wire, || {}).is_none());
    let first = recorder.take(2, &Wire, || {}).unwrap();
    assert_eq!(first.entries[0].at, 2000);
    assert_eq!(first.dropped, 2);
    assert!(first.more);
    recorder.start_period(2);
    recorder.observe(1, established(node), Matches::default());
    assert!(recorder.take(1, &Wire, || panic!()).is_none());
    assert!(Arc::ptr_eq(
        &first,
        &recorder.take(2, &Wire, || panic!()).unwrap()
    ));
    recorder.ack(first.id);
    let second = recorder.take(4, &Wire, || panic!()).unwrap();
    assert_eq!(second.entries.len(), 2);
    assert_eq!(second.entries[0].at, 3000);
    assert_eq!(second.entries[1].at, 4000);
    assert!(second.more);
    assert_eq!(second.dropped, 0);
    recorder.ack(second.id);
    let new_epoch = recorder.take(4, &Wire, || {}).unwrap();
    assert_eq!(new_epoch.epoch, Some(2));
    assert!(new_epoch.network_at.is_some());
    assert!(new_epoch.entries.is_empty());
    recorder.ack(new_epoch.id);
    let empty = recorder.take(4, &Wire, || {}).unwrap();
    assert_eq!(empty.id, 0);
    assert!(!empty.more);
    assert_eq!(empty.network_at, None);
}

#[test]
fn reconfiguration_revokes_old_measurements_and_keeps_identical_settings_intact() {
    let monitor = Monitor::default();
    let cap = NonZeroUsize::new(4).unwrap();
    monitor.configure(settings(), cap);
    let before = monitor.session.load_full().unwrap();
    let node = before.node(1, &info(), None);
    before.record(established(node), Matches::default());
    monitor.configure(settings(), cap);
    assert!(Arc::ptr_eq(&before, &monitor.session.load_full().unwrap()));
    monitor.configure(
        Settings {
            service: "other.test".into(),
            ..settings()
        },
        cap,
    );
    let current = monitor.session.load_full().unwrap();
    assert_ne!(before.run, current.run);
    assert!(lock(&before.active).retired);
    let batch = current
        .recorder
        .as_ref()
        .unwrap()
        .take(2, &Wire, || {})
        .unwrap();
    assert_eq!(batch.id, 0);
    assert_eq!(batch.network_at, None);
    monitor.stop();
    assert!(monitor.session.load().is_none());
    assert!(lock(&current.active).retired);
}
