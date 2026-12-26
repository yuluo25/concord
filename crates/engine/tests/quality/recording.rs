use concord_engine::quality::{Batch, Entry, Measure, Settings};

use super::*;

struct Unbounded;

impl Measure for Unbounded {
    fn batch(&self, _: &Batch) -> usize {
        0
    }
    fn entry(&self, _: &Entry) -> usize {
        0
    }
}

fn enable(rig: &Rig) {
    rig.engine
        .configure_quality(
            Settings {
                key: [23; 32],
                scope: "example".into(),
                app: String::new(),
                service: String::new(),
            },
            NonZeroUsize::new(128).unwrap(),
        )
        .unwrap();
}

fn take(rig: &Rig) -> Arc<Batch> {
    let batch = rig.engine.take_quality(usize::MAX, &Unbounded).unwrap();
    assert_eq!(batch.dropped, 0);
    assert!(batch.epoch.is_some());
    batch
}

fn transport<'a>(batch: &'a Batch, name: &str) -> &'a Entry {
    batch
        .entries
        .iter()
        .find(|entry| entry.label.as_ref() == name && entry.peer.is_some())
        .expect("transport reading")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recording_keeps_distinct_nodes_on_the_same_peer_and_only_measures_the_actual_entry() {
    let echo = tcp_echo().await;
    let a = Proxy::listen().await;
    let b = Proxy::listen().await;
    let rig = Rig::new(&format!(
        "proxies:
  - {{name: first, type: socks5, server: 127.0.0.1, port: {first}}}
  - {{name: alias, type: socks5, server: 127.0.0.1, port: {first}}}
  - {{name: exit, type: socks5, server: 127.0.0.1, port: {second}, dialer-proxy: first}}
proxy-groups:
  - {{name: private-group, type: select, proxies: [first, alias, exit]}}
rules:
  - MATCH,private-group\n",
        first = a.port,
        second = b.port,
    ))
    .await;
    enable(&rig);
    let mut first = rig.connect(echo).await;
    rig.select("alias").await;
    let mut alias = rig.connect(echo).await;
    rig.select("exit").await;
    let mut chained = rig.connect(echo).await;
    let batch = take(&rig);
    assert_ne!(batch.id, 0);
    assert!(!batch.more);
    assert_eq!(batch.entries.iter().map(|e| e.established).sum::<u64>(), 3);
    assert!(
        batch
            .entries
            .iter()
            .any(|e| &*e.label == "exit" && e.established == 1)
    );
    assert!(
        !batch
            .entries
            .iter()
            .any(|e| &*e.label == "exit" && e.peer.is_some())
    );
    let original = transport(&batch, "first");
    let other = transport(&batch, "alias");
    assert_ne!(original.node, other.node);
    assert_eq!(original.peer, other.peer);
    assert_eq!(*lock(&a.targets), [echo.port(), echo.port(), b.port]);
    assert_eq!(*lock(&b.targets), [echo.port()]);

    exchange(&mut first).await;
    exchange(&mut alias).await;
    exchange(&mut chained).await;
    rig.engine.network_changed();
    assert!(Arc::ptr_eq(&batch, &take(&rig)));
    rig.engine.ack_quality(batch.id);
    let final_old = take(&rig);
    assert_eq!(final_old.epoch, batch.epoch);
    assert!(final_old.more);
    assert_eq!(transport(&final_old, "first").node, original.node);
    assert_eq!(transport(&final_old, "alias").node, other.node);
    assert!(
        final_old
            .entries
            .iter()
            .all(|entry| entry.attempts == 0 && entry.established == 0)
    );
    rig.engine.ack_quality(final_old.id);
    let marker = take(&rig);
    assert!(marker.network_at.is_some());
    assert!(marker.entries.is_empty());
    assert_ne!(marker.epoch, batch.epoch);
    rig.engine.ack_quality(marker.id);
    exchange(&mut first).await;
    exchange(&mut chained).await;
    assert_eq!(take(&rig).id, 0);

    rig.select("first").await;
    let fresh = rig.connect(echo).await;
    let current = take(&rig);
    let transport = transport(&current, "first");
    assert_eq!(current.epoch, marker.epoch);
    assert_eq!(transport.node, original.node);
    assert_eq!(transport.peer, original.peer);
    assert!(current.network_at.is_none());
    drop((fresh, alias, first, chained));
    rig.engine.shutdown().await;
    assert!(
        rig.engine
            .take_quality(usize::MAX, &Unbounded)
            .unwrap()
            .epoch
            .is_none()
    );
}
