use super::*;

fn configure() -> Value {
    json!({
        "enabled": true, "key": "12".repeat(32), "scope": "fixture",
        "app": "ExampleApp", "service": "Usage.Test."
    })
}

fn total(batch: &Value, field: &str) -> u64 {
    batch["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry[field].as_u64().unwrap())
        .sum()
}

async fn ack(host: &mut Host, batch: &Value) {
    host.done("quality.ack", json!({"id":batch["id"]})).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_and_network_changes_preserve_the_real_exit_without_exposing_targets() {
    let profile = format!("find-process-mode: off\n{}", through("west"));
    let (core, mut host) = Core::start(limited(), &profile).await;
    let empty = host.done("quality.take", json!({})).await;
    assert_eq!(
        empty,
        json!({
            "enabled": false, "epoch": "", "networkChanged": false, "id": 0,
            "dropped": 0, "more": false, "entries": []
        })
    );

    host.done("quality.configure", configure()).await;
    let start = host.done("quality.take", json!({})).await;
    assert_eq!(start["enabled"], true);
    assert_eq!(start["id"], 0);
    core.ping("node.usage.test").await;
    let batch = host.done("quality.take", json!({})).await;
    let id = batch["id"].as_u64().unwrap();
    assert!((1..(1 << 53)).contains(&id));
    assert_eq!(batch["epoch"], start["epoch"]);
    assert_eq!(total(&batch, "established"), 1);
    assert_eq!(total(&batch, "attempts"), 1);
    assert_eq!(total(&batch, "attemptFailures"), 0);
    assert_eq!(total(&batch, "failed"), 0);
    assert_eq!(total(&batch, "abnormal"), 0);
    assert_eq!(batch["networkChanged"], false);
    let token = &batch["entries"][0]["node"];
    assert_eq!(token.as_str().unwrap().len(), 16);
    for entry in batch["entries"].as_array().unwrap() {
        assert_eq!(entry["node"], *token);
        assert_eq!(entry["lookup"], "d7664bd335c317aa");
        assert_eq!(entry["label"], "west");
        assert_eq!(entry["direct"], true);
        assert_eq!(entry["shared"], false);
        assert_eq!(entry["peer"], "");
        assert_eq!(entry["service"], true);
        assert_eq!(entry["app"], false);
        assert_eq!(entry["at"].as_u64().unwrap() % 1000, 0);
    }
    let text = batch.to_string();
    for forbidden in [
        "usage.test",
        "127.0.0.1",
        "ExampleApp",
        "fixture",
        &"12".repeat(32),
    ] {
        assert!(!text.contains(forbidden));
    }
    core.ping("old.usage.test").await;
    host.done("network.update", json!({})).await;
    core.ping("new.usage.test").await;
    host.close().await;

    let mut other = Host::open(&core.server).await;
    other.done("quality.configure", configure()).await;
    other.done("quality.ack", json!({"id":id + 1})).await;
    assert_eq!(other.done("quality.take", json!({})).await, batch);
    ack(&mut other, &batch).await;
    let old = other.done("quality.take", json!({})).await;
    assert_eq!(old["epoch"], batch["epoch"]);
    assert_eq!(old["networkChanged"], false);
    assert_eq!(old["more"], true);
    assert_eq!(total(&old, "established"), 1);
    ack(&mut other, &old).await;

    let new = other.done("quality.take", json!({})).await;
    assert_ne!(new["epoch"], batch["epoch"]);
    assert_eq!(new["networkChanged"], true);
    assert!(new["networkAt"].as_u64().is_some());
    assert_eq!(new["entries"][0]["node"], *token);
    assert_eq!(new["entries"][0]["lookup"], "d7664bd335c317aa");
    assert_eq!(total(&new, "established"), 1);
    ack(&mut other, &new).await;
    assert_eq!(other.done("quality.take", json!({})).await["id"], 0);
    other.done("network.update", json!({})).await;
    let empty_change = other.done("quality.take", json!({})).await;
    assert_eq!(empty_change["networkChanged"], true);
    assert_ne!(empty_change["id"], 0);
    assert_eq!(empty_change["entries"], json!([]));
    other
        .done("quality.configure", json!({"enabled":false}))
        .await;
    assert_eq!(other.done("quality.take", json!({})).await, empty);
    core.control.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_address_in_a_proxy_name_can_be_looked_up_without_exposing_it() {
    let (core, mut host) = Core::start(limited(), &through("192.0.2.1")).await;
    host.done("quality.configure", configure()).await;
    core.ping("private.usage.test").await;
    let batch = host.done("quality.take", json!({})).await;
    assert_eq!(total(&batch, "established"), 1);
    assert!(!batch.to_string().contains("192.0.2.1"));
    for entry in batch["entries"].as_array().unwrap() {
        assert_eq!(entry["lookup"], "0ee03afeba4935fe");
        assert_ne!(entry["lookup"], entry["node"]);
    }
    ack(&mut host, &batch).await;
    core.control.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn draining_a_busy_period_pages_the_reply_without_discarding_or_repeating_a_node() {
    let mut profile =
        String::from("find-process-mode: off\nhosts:\n  '*.usage.test': 127.0.0.1\nproxies:\n");
    for n in 0..32 {
        profile.push_str(&format!("  - {{name: route-{n}, type: direct}}\n"));
    }
    profile.push_str("rules:\n");
    for n in 0..32 {
        profile.push_str(&format!("  - DOMAIN,n{n}.usage.test,route-{n}\n"));
    }
    let (core, mut host) = Core::start(limited(), &profile).await;
    host.done("quality.configure", configure()).await;
    for n in 0..32 {
        core.ping(&format!("n{n}.usage.test")).await;
    }
    let mut pages = std::collections::HashSet::new();
    let mut names = std::collections::HashSet::new();
    let mut established = 0;
    let mut attempts = 0;
    loop {
        let batch = host.done("quality.take", json!({})).await;
        let id = batch["id"].as_u64().unwrap();
        assert_ne!(id, 0);
        assert!(pages.insert(id));
        assert_eq!(batch["dropped"], 0);
        assert_eq!(host.done("quality.take", json!({})).await, batch);
        established += total(&batch, "established");
        attempts += total(&batch, "attempts");
        for entry in batch["entries"].as_array().unwrap() {
            if entry["established"] == 1 {
                assert!(names.insert(entry["label"].as_str().unwrap().to_owned()));
            }
        }
        ack(&mut host, &batch).await;
        if batch["more"] == false {
            break;
        }
    }
    assert!(pages.len() > 1);
    assert_eq!((names.len(), established, attempts), (32, 32, 32));
    assert_eq!(host.done("quality.take", json!({})).await["id"], 0);
    core.control.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_configuration_and_tiny_replies_do_not_consume_quality_records() {
    let (core, mut host) = Core::start(limited(), &through("west")).await;
    host.done("quality.configure", configure()).await;
    core.ping("a.usage.test").await;
    for bad in [
        json!({"enabled":true}),
        json!({"enabled":true,"key":"🐈".repeat(16)}),
        json!({"enabled":true,"key":"+1".repeat(32)}),
        json!({"enabled":true,"key":"ab".repeat(32),"service":"https://usage.test"}),
        json!({"enabled":true,"key":"ab".repeat(32),"service":"127.0.0.1"}),
    ] {
        let error = host.call("quality.configure", bad).await;
        assert_eq!(error["error"]["data"]["kind"], "invalid_params");
    }
    let id = json!("i".repeat(LIMIT as usize - 210));
    let refused = host.exchange(id.clone(), "quality.take", json!({})).await;
    assert_eq!(refused["error"]["data"]["kind"], "payload_too_large");
    let batch = host.done("quality.take", json!({})).await;
    assert_eq!(total(&batch, "established"), 1);
    let refused = host.exchange(id, "quality.take", json!({})).await;
    assert_eq!(refused["error"]["data"]["kind"], "payload_too_large");
    assert_eq!(host.done("quality.take", json!({})).await, batch);
    ack(&mut host, &batch).await;
    assert_eq!(host.done("quality.take", json!({})).await["id"], 0);
    core.control.shutdown().await;
}
