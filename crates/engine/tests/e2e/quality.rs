use concord_common::OutboundKind;
use concord_engine::quality::{Coverage, Observation};

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_rejections_do_not_count_as_success_or_failure() {
    let rig = Rig::new();
    rig.apply("rules: ['MATCH,REJECT']\n").await.unwrap();
    rig.engine.start_quality(32.try_into().unwrap());
    rig.engine.start_listeners().await;
    assert!(refused(rig.mixed, tcp_echo().await).await);
    assert!(rig.engine.quality_snapshot().unwrap().events.is_empty());
    rig.engine.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_grpc_transport_serves_three_flows_and_its_counters_are_never_per_stream() {
    const ID: &str = "b831381d-6324-4d53-ad4f-8cda48b30811";
    let echo = tcp_echo().await;
    let port = port_to_bind_later();
    let server = Rig::new();
    server.apply(&format!("listeners:\n  - {{name: in, type: vless, listen: 127.0.0.1, port: {port}, allow-insecure: true, grpc-service-name: gun, users: [{{uuid: {ID}}}]}}\nrules: ['MATCH,DIRECT']\n")).await.unwrap();
    server.engine.start_listeners().await;
    let bridge = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let forwarded = bridge.local_addr().unwrap().port();
    let dials = Arc::new(AtomicUsize::new(0));
    let accepted = dials.clone();
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = bridge.accept().await {
            accepted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut upstream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
                    .await
                    .unwrap();
                let _ = tokio::io::copy_bidirectional(&mut stream, &mut upstream).await;
            });
        }
    });

    let rig = Rig::new();
    rig.apply(&format!("proxies:\n  - {{name: out, type: vless, server: 127.0.0.1, port: {forwarded}, uuid: {ID}, network: grpc, grpc-opts: {{grpc-service-name: gun}}}}\nrules: ['MATCH,out']\n")).await.unwrap();
    rig.engine.start_quality(64.try_into().unwrap());
    rig.engine.start_listeners().await;
    let mut clients = Vec::new();
    for _ in 0..3 {
        let mut stream = socks_connect(rig.mixed, echo).await.unwrap();
        round_trip(&mut stream).await;
        clients.push(stream);
    }
    assert_eq!(dials.load(Ordering::SeqCst), 1);
    let snapshot = rig.engine.quality_snapshot().unwrap();
    assert_eq!(snapshot.active, 1);
    let mut flows = Vec::new();
    let mut sockets = Vec::new();
    for event in snapshot.events {
        match event.observation {
            Observation::Established { flow, coverage, .. } => {
                assert_eq!(coverage, Coverage::Shared);
                flows.push(flow);
            }
            Observation::Tcp {
                socket,
                owner,
                entry,
                ..
            } => {
                assert_eq!(owner, None);
                assert_eq!(entry.kind, OutboundKind::Vless);
                sockets.push(socket);
            }
            _ => {}
        }
    }
    flows.sort_unstable();
    flows.dedup();
    assert_eq!(flows.len(), 3);
    assert_eq!(sockets.len(), 1);
    rig.engine.stop_quality();
    for stream in &mut clients {
        round_trip(stream).await;
    }
    assert_eq!(dials.load(Ordering::SeqCst), 1);
    drop(clients);
    rig.engine.shutdown().await;
    server.engine.shutdown().await;
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_real_hysteria2_exit_has_no_tcp_measurement_even_alongside_direct_tcp() {
    for via_socks in [false, true] {
        check_quic(via_socks).await;
    }
}

async fn check_quic(via_socks: bool) {
    let proxied = tcp_echo().await;
    let direct = tcp_echo().await;
    let port = port_to_bind_later();
    let server = Rig::new();
    server.apply(&format!("listeners:\n  - {{name: in, type: hysteria2, listen: 127.0.0.1, port: {port}, users: {{alice: secret}}}}\nrules: ['MATCH,DIRECT']\n")).await.unwrap();
    server.engine.start_listeners().await;
    let rig = Rig::new();
    let (carrier, datagrams) = upstream_socks_udp().await;
    let via = if via_socks { ", dialer-proxy: hop" } else { "" };
    rig.apply(&format!("proxies:\n  - {{name: out, type: hysteria2, server: 127.0.0.1, port: {port}, password: secret, skip-cert-verify: true{via}}}\n  - {{name: hop, type: socks5, server: 127.0.0.1, port: {carrier}, udp: true}}\nrules: ['DST-PORT,{},DIRECT', 'MATCH,out']\n", direct.port())).await.unwrap();
    rig.engine.start_quality(32.try_into().unwrap());
    rig.engine.start_listeners().await;
    let mut quic = socks_connect(rig.mixed, proxied).await.unwrap();
    let mut tcp = socks_connect(rig.mixed, direct).await.unwrap();
    round_trip(&mut quic).await;
    round_trip(&mut tcp).await;
    assert_eq!(datagrams.load(Ordering::SeqCst) > 0, via_socks);

    let snapshot = rig.engine.quality_snapshot().unwrap();
    assert_eq!(snapshot.active, 1);
    let mut exits = Vec::new();
    let mut sockets = Vec::new();
    for event in snapshot.events {
        match event.observation {
            Observation::Established { exit, coverage, .. } => exits.push((exit.kind, coverage)),
            Observation::Tcp { entry, .. } => sockets.push(entry.kind),
            _ => {}
        }
    }
    assert_eq!(exits.len(), 2);
    assert!(exits.contains(&(OutboundKind::Hysteria2, Coverage::NonTcp)));
    assert!(exits.contains(&(OutboundKind::Direct, Coverage::Tcp)));
    assert_eq!(sockets, [OutboundKind::Direct]);
    rig.engine.shutdown().await;
    server.engine.shutdown().await;
}
