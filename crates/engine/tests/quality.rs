#![allow(
    clippy::disallowed_methods,
    reason = "the loopback client and SOCKS peers are outside the engine"
)]

use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use concord_common::sync::lock;
use concord_common::{EndReason, FailureKind, InboundKind, NullSink, OutboundKind};
use concord_engine::quality::{Coverage, Node, Observation, Reading, Snapshot, Status};
use concord_engine::{Engine, EngineConfig, HostProfile, ProfileSource, SetupRequest};
use concord_platform::NativePlatform;
use concord_test_support::{eventually, port_to_bind_later, tcp_echo};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

#[path = "quality/recording.rs"]
mod recording;

const WAIT: Duration = Duration::from_secs(10);
const PAYLOAD: &[u8] = b"private-test-payload";

struct Rig {
    engine: Arc<Engine>,
    port: u16,
    home: tempfile::TempDir,
}

impl Rig {
    async fn new(config: &str) -> Self {
        let engine = Engine::new(EngineConfig {
            sink: Arc::new(NullSink),
            host: HostProfile::native(),
            platform: Arc::new(NativePlatform::new()),
        });
        let home = tempfile::tempdir().unwrap();
        engine
            .init_async(home.path().to_str().unwrap(), 0)
            .await
            .unwrap();
        let rig = Self {
            engine,
            port: port_to_bind_later(),
            home,
        };
        rig.apply(config).await;
        rig.engine.start_listeners().await;
        rig
    }

    async fn apply(&self, config: &str) {
        let text = format!("mixed-port: {}\nallow-lan: false\n{config}", self.port);
        std::fs::write(self.home.path().join("config.yaml"), text).unwrap();
        self.engine
            .setup(SetupRequest {
                source: ProfileSource::Working,
                selected: Default::default(),
                options: Default::default(),
            })
            .await
            .unwrap();
    }

    fn start(&self) {
        assert!(self.engine.quality_snapshot().is_none());
        self.engine.start_quality(NonZeroUsize::new(128).unwrap());
        let snapshot = self.snapshot();
        assert!(snapshot.events.is_empty());
        assert_eq!(snapshot.active, 0);
    }

    fn snapshot(&self) -> Snapshot {
        let snapshot = self.engine.quality_snapshot().unwrap();
        assert_eq!(snapshot.dropped, 0);
        for (i, event) in snapshot.events.iter().enumerate() {
            assert_eq!(event.sequence, i as u64 + 1);
            assert!(event.elapsed <= snapshot.elapsed);
        }
        let report = format!("{snapshot:?}");
        for private in ["127.0.0.1", "private-"] {
            assert!(!report.contains(private), "{report}");
        }
        snapshot
    }

    async fn request(&self, target: SocketAddr) -> (TcpStream, u8) {
        assert_eq!(target.ip(), Ipv4Addr::LOCALHOST);
        timeout(WAIT, async {
            let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, self.port))
                .await
                .unwrap();
            stream.write_all(&[5, 1, 0]).await.unwrap();
            let mut choice = [0; 2];
            stream.read_exact(&mut choice).await.unwrap();
            assert_eq!(choice, [5, 0]);
            let mut request = [5, 1, 0, 1, 127, 0, 0, 1, 0, 0];
            request[8..].copy_from_slice(&target.port().to_be_bytes());
            stream.write_all(&request).await.unwrap();
            let mut reply = [0; 10];
            stream.read_exact(&mut reply).await.unwrap();
            assert_eq!(reply[0], 5);
            (stream, reply[1])
        })
        .await
        .expect("SOCKS handshake timed out")
    }

    async fn connect(&self, target: SocketAddr) -> TcpStream {
        let (mut stream, code) = self.request(target).await;
        assert_eq!(code, 0);
        exchange(&mut stream).await;
        stream
    }

    async fn select(&self, name: &str) {
        let selection = self.engine.select("private-group", name).await.unwrap();
        assert!(selection.changed);
    }
}

async fn exchange(stream: &mut TcpStream) {
    timeout(WAIT, async {
        stream.write_all(PAYLOAD).await.unwrap();
        let mut received = [0; PAYLOAD.len()];
        stream.read_exact(&mut received).await.unwrap();
        assert_eq!(received, PAYLOAD);
    })
    .await
    .expect("loopback echo timed out");
}

struct Proxy {
    port: u16,
    targets: Arc<Mutex<Vec<u16>>>,
}

impl Proxy {
    async fn listen() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let targets = Arc::new(Mutex::new(Vec::new()));
        let log = targets.clone();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let log = log.clone();
                tokio::spawn(async move {
                    let mut hello = [0; 3];
                    stream.read_exact(&mut hello).await.unwrap();
                    assert_eq!(hello, [5, 1, 0]);
                    stream.write_all(&[5, 0]).await.unwrap();
                    let mut request = [0; 10];
                    stream.read_exact(&mut request).await.unwrap();
                    assert_eq!(&request[..8], &[5, 1, 0, 1, 127, 0, 0, 1]);
                    let target = u16::from_be_bytes([request[8], request[9]]);
                    lock(&log).push(target);
                    let mut origin = TcpStream::connect((Ipv4Addr::LOCALHOST, target))
                        .await
                        .unwrap();
                    stream
                        .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                        .await
                        .unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut stream, &mut origin).await;
                });
            }
        });
        Self { port, targets }
    }
}

fn observations(snapshot: &Snapshot) -> impl DoubleEndedIterator<Item = Observation> + '_ {
    snapshot.events.iter().map(|event| event.observation)
}

struct Open {
    flow: u64,
    route: u64,
    socket: u64,
    peer: u64,
    entry: Node,
    exit: Node,
    reading: Reading,
}

fn latest(snapshot: &Snapshot) -> Open {
    let Some(Observation::Established {
        flow,
        exit,
        coverage: Coverage::Tcp,
    }) = observations(snapshot).rfind(|event| matches!(event, Observation::Established { .. }))
    else {
        panic!("no established TCP flow: {snapshot:?}");
    };
    let mut attempts = observations(snapshot)
        .filter(|event| matches!(event, Observation::Attempt { flow: id, .. } if *id == flow));
    let Some(Observation::Attempt {
        number: 1,
        exit: attempted,
        failure: None,
        inbound: InboundKind::Socks5,
        route,
        via,
        ..
    }) = attempts.next()
    else {
        panic!("missing successful SOCKS attempt for {flow}: {snapshot:?}");
    };
    assert_eq!(attempted, exit);
    assert_eq!(attempts.next(), None);
    let Some(Observation::Tcp {
        socket,
        entry,
        peer: Some(peer),
        ipv6: Some(false),
        reading,
        ..
    }) = observations(snapshot).find(|event| {
        matches!(event, Observation::Tcp {
            owner: Some((id, 1)), ..
        } if *id == flow)
    })
    else {
        panic!("no socket for flow {flow}: {snapshot:?}");
    };
    assert!(!reading.final_sample);
    assert_eq!(entry.config, exit.config);
    assert_eq!(via, (entry != exit).then_some(entry));
    let raw = reading.raw.unwrap();
    if let Some(sent) = raw.sent_bytes {
        assert!(sent >= PAYLOAD.len() as u64);
        assert_eq!(reading.status, Status::Measured);
        assert_eq!(reading.delta.sent_bytes, Some(sent));
        assert_eq!(reading.delta.retransmitted_bytes, raw.retransmitted_bytes);
    } else {
        assert_eq!(reading.status, Status::Partial);
        assert!(raw.retransmitted_segments.is_some());
    }
    Open {
        flow,
        route,
        socket,
        peer,
        entry,
        exit,
        reading,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_traffic_is_opt_in_without_an_event_subscriber() {
    let echo = tcp_echo().await;
    let rig = Rig::new("rules:\n  - MATCH,DIRECT\n").await;
    let mut prior = rig.connect(echo).await;
    rig.start();
    exchange(&mut prior).await;
    assert!(rig.snapshot().events.is_empty());

    let mut live = rig.connect(echo).await;
    let snapshot = rig.snapshot();
    assert_eq!(snapshot.active, 1);
    let direct = latest(&snapshot);
    assert_eq!(direct.entry, direct.exit);
    assert_eq!(direct.exit.kind, OutboundKind::Direct);
    rig.engine.stop_quality();
    assert!(rig.engine.quality_snapshot().is_none());
    exchange(&mut live).await;

    rig.start();
    drop((prior, live));
    assert!(eventually(|| rig.engine.connections().is_empty()).await);
    let fresh = rig.snapshot();
    assert_ne!(fresh.run, snapshot.run);
    assert!(fresh.events.is_empty());
    let _current = rig.connect(echo).await;
    let restarted = latest(&rig.snapshot());
    assert_ne!(restarted.exit.config, direct.exit.config);
    assert_ne!(restarted.exit.id, direct.exit.id);
    assert_ne!(restarted.peer, direct.peer);
    rig.engine.shutdown().await;
    assert!(rig.engine.quality_snapshot().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_cannot_rearm_observation_for_the_next_lifetime() {
    let rig = Rig::new("rules:\n  - MATCH,DIRECT\n").await;
    rig.start();
    let capacity = NonZeroUsize::new(8).unwrap();
    let weak = Arc::downgrade(&rig.engine);
    rig.engine.observe_lifecycle(move || {
        weak.upgrade().unwrap().start_quality(capacity);
    });
    rig.engine.shutdown().await;
    assert!(rig.engine.quality_snapshot().is_none());
    rig.engine.observe_lifecycle(|| {});
    rig.engine.start_quality(capacity);
    rig.engine.shutdown().await;
    assert!(rig.engine.quality_snapshot().is_none());
    rig.engine
        .init_async(rig.home.path().to_str().unwrap(), 0)
        .await
        .unwrap();
    rig.start();
    rig.engine.shutdown().await;
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measures process-wide handle counts and memory, run alone"]
async fn quality_churn() {
    use concord_platform::{open_fd_count, resident_memory};

    #[cfg(target_os = "macos")]
    fn handles() -> usize {
        open_fd_count().unwrap()
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn handles() -> usize {
        // Linux retains idle splice pipes in a pool after the sockets have closed.
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
            .filter(|target| {
                target
                    .as_os_str()
                    .as_encoded_bytes()
                    .starts_with(b"socket:[")
            })
            .count()
    }

    let echo = tcp_echo().await;
    let rig = Rig::new("rules:\n  - MATCH,DIRECT\n").await;
    drop(rig.connect(echo).await);
    assert!(eventually(|| rig.engine.connections().is_empty()).await);
    let baseline = handles();
    let batch = 32;
    let capacity = NonZeroUsize::new(batch * 2).unwrap();
    println!(
        "baseline handles={baseline} fds={} rss_bytes={}",
        open_fd_count().unwrap(),
        resident_memory()
    );
    for round in 1..=64 {
        rig.engine.start_quality(capacity);
        let mut live = Vec::with_capacity(batch);
        for _ in 0..batch {
            live.push(rig.connect(echo).await);
        }
        let snapshot = rig.engine.quality_snapshot().unwrap();
        assert_eq!(snapshot.active, batch);
        assert_eq!(snapshot.events.len(), capacity.get());
        assert!(snapshot.dropped >= batch as u64);
        let peak = handles();
        if round % 2 == 0 {
            rig.engine.stop_quality();
            assert_eq!(handles() + batch, peak);
            exchange(&mut live[0]).await;
        }
        drop(live);
        assert!(eventually(|| rig.engine.connections().is_empty() && handles() <= baseline).await);
        if round % 2 != 0 {
            let closed = rig.engine.quality_snapshot().unwrap();
            assert_eq!(closed.active, 0);
            assert!(closed.dropped >= snapshot.dropped + batch as u64);
            assert_eq!(closed.events.len(), capacity.get());
            rig.engine.stop_quality();
        }
        if round == 1 || round % 8 == 0 {
            println!(
                "round={round} live_handles={peak} closed_handles={} fds={} rss_bytes={}",
                handles(),
                open_fd_count().unwrap(),
                resident_memory()
            );
        }
    }
    rig.engine.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_selection_keeps_old_sockets_and_a_chain_measures_only_its_entry() {
    let echo = tcp_echo().await;
    let a = Proxy::listen().await;
    let b = Proxy::listen().await;
    let rig = Rig::new(&format!(
        "proxies:
  - {{name: private-b, type: socks5, server: 127.0.0.1, port: {second}}}
  - {{name: private-exit, type: socks5, server: 127.0.0.1, port: {second}, dialer-proxy: private-carrier}}
proxy-providers:
  private-provider:
    type: inline
    payload:
      - {{name: private-a, type: socks5, server: 127.0.0.1, port: {first}}}
proxy-groups:
  - {{name: private-carrier, type: select, use: [private-provider]}}
  - {{name: private-group, type: select, proxies: [private-carrier, private-b, private-exit]}}
rules:
  - MATCH,private-group
",
        first = a.port,
        second = b.port,
    ))
    .await;
    rig.start();
    let mut old = rig.connect(echo).await;
    let first = latest(&rig.snapshot());
    assert_eq!(first.entry, first.exit);
    assert_eq!(first.exit.kind, OutboundKind::Socks5);
    let old_seq = rig.engine.connections()[0].seq;
    assert_eq!(*lock(&a.targets), [echo.port()]);
    assert!(lock(&b.targets).is_empty());

    rig.select("private-b").await;
    let mut new = rig.connect(echo).await;
    let second = latest(&rig.snapshot());
    assert_eq!(second.entry, second.exit);
    assert_ne!(first.flow, second.flow);
    assert_ne!(first.exit.id, second.exit.id);
    assert_ne!(first.route, second.route);
    assert_ne!(first.peer, second.peer);
    assert_ne!(first.socket, second.socket);
    assert_eq!(*lock(&b.targets), [echo.port()]);

    rig.select("private-exit").await;
    let mut chain = rig.connect(echo).await;
    let snapshot = rig.snapshot();
    assert_eq!(snapshot.active, 3);
    let via = latest(&snapshot);
    assert_eq!(via.entry, first.entry);
    assert!(via.entry.provider.is_some());
    assert!(via.exit.provider.is_none());
    assert_eq!(via.peer, first.peer);
    assert_ne!(via.socket, first.socket);
    assert_ne!(via.exit.id, first.exit.id);
    assert_ne!(via.exit.id, second.exit.id);
    assert_ne!(via.route, first.route);
    assert_ne!(via.route, second.route);
    let records = rig.engine.connections();
    for (stream, name) in [
        (&old, "private-a"),
        (&new, "private-b"),
        (&chain, "private-exit"),
    ] {
        let src = stream.local_addr().unwrap();
        let record = records.iter().find(|r| r.meta.src == src).unwrap();
        assert_eq!(&*record.chains[0], name);
    }
    assert_eq!(*lock(&a.targets), [echo.port(), b.port]);
    assert_eq!(*lock(&b.targets), [echo.port(), echo.port()]);

    exchange(&mut old).await;
    rig.engine.close_connections_by_seq(&[old_seq]);
    assert_eq!(
        timeout(WAIT, old.read(&mut [0]))
            .await
            .unwrap()
            .unwrap_or(0),
        0
    );
    exchange(&mut new).await;
    exchange(&mut chain).await;
    verify_manual_close(&rig, &first).await;
    rig.engine.shutdown().await;
}

async fn verify_manual_close(rig: &Rig, first: &Open) {
    let closed = Observation::Ended {
        flow: first.flow,
        exit: first.exit,
        reason: EndReason::Core,
    };
    assert!(
        eventually(|| {
            let snapshot = rig.snapshot();
            snapshot.active == 2 && observations(&snapshot).any(|event| event == closed)
        })
        .await
    );
    let snapshot = rig.snapshot();
    let mut sent = 0;
    let mut finals = 0;
    for event in observations(&snapshot) {
        if let Observation::Tcp {
            socket,
            entry,
            owner,
            reading,
            ..
        } = event
            && socket == first.socket
        {
            assert_eq!(entry, first.entry);
            assert_eq!(owner, Some((first.flow, 1)));
            sent += reading.delta.sent_bytes.unwrap_or(0);
            if reading.final_sample {
                finals += 1;
                let last = reading.raw.unwrap().sent_bytes;
                if let Some(initial) = first.reading.delta.sent_bytes {
                    assert_eq!(last, Some(sent));
                    assert!(sent >= initial + PAYLOAD.len() as u64);
                }
            }
        }
        assert!(!matches!(event, Observation::Failed { .. }));
    }
    assert_eq!(finals, 1);
    println!("{snapshot:#?}\n{:#?}", snapshot.summaries());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proxy_closing_during_handshake_has_one_failed_attempt_and_one_final_failure() {
    let echo = tcp_echo().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let refusing = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut greeting = [0; 3];
        stream.read_exact(&mut greeting).await.unwrap();
        assert_eq!(greeting, [5, 1, 0]);
    });
    let rig = Rig::new(&format!(
        "proxies:\n  - {{name: private-closed, type: socks5, server: 127.0.0.1, port: {port}}}\n\
         rules:\n  - MATCH,private-closed\n"
    ))
    .await;
    rig.start();
    let (_, reply) = rig.request(echo).await;
    assert_ne!(reply, 0);
    timeout(WAIT, refusing).await.unwrap().unwrap();
    let snapshot = rig.snapshot();
    assert_eq!(snapshot.active, 0);
    let mut outcomes =
        observations(&snapshot).filter(|event| !matches!(event, Observation::Tcp { .. }));
    let Some(Observation::Attempt {
        flow,
        exit,
        number: 1,
        failure: Some(FailureKind::Handshake),
        ..
    }) = outcomes.next()
    else {
        panic!("missing failed attempt: {snapshot:?}");
    };
    assert_eq!(
        outcomes.next(),
        Some(Observation::Failed {
            flow,
            exit: Some(exit),
            reason: FailureKind::Handshake,
        })
    );
    assert_eq!(outcomes.next(), None);
    let mut samples = observations(&snapshot).filter(|e| matches!(e, Observation::Tcp { .. }));
    let Some(Observation::Tcp {
        entry,
        owner,
        reading,
        ..
    }) = samples.next()
    else {
        panic!("missing handshake socket: {snapshot:?}");
    };
    assert_eq!(entry, exit);
    assert_eq!(owner, Some((flow, 1)));
    assert!(reading.final_sample);
    assert_eq!(samples.next(), None);
    rig.engine.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reload_scopes_the_same_node_and_a_network_change_rotates_private_ids() {
    let echo = tcp_echo().await;
    let proxy = Proxy::listen().await;
    let config = format!(
        "proxy-providers:
  private-provider:
    type: inline
    payload:
      - {{name: private-edge, type: socks5, server: 127.0.0.1, port: {}}}
proxy-groups:
  - {{name: private-route, type: select, use: [private-provider]}}
rules:
  - MATCH,private-route
",
        proxy.port,
    );
    let rig = Rig::new(&config).await;
    rig.start();
    let mut old = rig.connect(echo).await;
    let before = rig.snapshot();
    let first = latest(&before);
    let record = &rig.engine.connections()[0];
    assert_eq!(&*record.provider_chains[0], "private-provider");
    assert!(!format!("{before:?}").contains(&record.id));
    assert!(first.exit.provider.is_some());
    rig.apply(&config).await;
    let mut new = rig.connect(echo).await;
    exchange(&mut old).await;
    let after = rig.snapshot();
    let second = latest(&after);
    assert_eq!(after.run, before.run);
    assert_eq!(after.active, 2);
    assert_ne!(first.exit.config, second.exit.config);
    assert_eq!(first.exit.id, second.exit.id);
    assert_eq!(first.exit.provider, second.exit.provider);
    assert_eq!(first.peer, second.peer);
    assert!(after.events.starts_with(&before.events));

    rig.engine.network_changed();
    let fresh = rig.snapshot();
    assert_ne!(fresh.run, before.run);
    assert_eq!(fresh.active, 0);
    assert!(fresh.events.is_empty());
    exchange(&mut new).await;
    drop((old, new));
    assert!(eventually(|| rig.engine.connections().is_empty()).await);
    assert!(rig.snapshot().events.is_empty());
    let _current = rig.connect(echo).await;
    let current = latest(&rig.snapshot());
    assert_ne!(current.exit.config, second.exit.config);
    assert_ne!(current.exit.id, second.exit.id);
    assert_ne!(current.exit.provider, second.exit.provider);
    assert_ne!(current.peer, second.peer);
    assert_ne!(current.route, second.route);
    rig.engine.shutdown().await;
}
