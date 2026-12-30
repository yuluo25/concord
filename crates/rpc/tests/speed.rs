#![allow(
    clippy::disallowed_methods,
    reason = "the local SOCKS and HTTP test peers are outside the core"
)]

use std::collections::BTreeSet;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use concord_api::{Control, ControlOptions, EventBus};
use concord_engine::{Engine, EngineConfig, HostProfile, ProfileSource, SetupRequest};
use concord_platform::NativePlatform;
use concord_rpc::Server;
use concord_test_support::{port_to_bind_later, tcp_echo};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::timeout;

#[path = "speed/phases.rs"]
mod phases;
mod support;
use support::MemoryChannel;

const WAIT: Duration = Duration::from_secs(10);
const HOST: &str = "http://192.0.2.1:8080/base/";

struct Rig {
    engine: Arc<Engine>,
    _home: tempfile::TempDir,
    host: MemoryChannel,
    server: JoinHandle<()>,
    proxy: TcpListener,
    id: u64,
}

impl Rig {
    async fn new() -> Self {
        Self::with_extra_nodes(0, 0).await
    }

    async fn with_extra_nodes(count: usize, mixed: u16) -> Self {
        let proxy = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let bus = EventBus::new();
        let engine = Engine::new(EngineConfig {
            sink: bus.clone(),
            host: HostProfile::native(),
            platform: Arc::new(NativePlatform::new()),
        });
        let home = tempfile::tempdir().unwrap();
        let control = Control::new(engine.clone(), bus, ControlOptions::default());
        engine
            .init_async(home.path().to_str().unwrap(), 0)
            .await
            .unwrap();
        let port = proxy.local_addr().unwrap().port();
        let extra: String = (0..count)
            .map(|index| {
                format!(" - {{name: test{index}, type: socks5, server: 127.0.0.1, port: {port}}}\n")
            })
            .collect();
        let profile = format!(
            "mixed-port: {mixed}\nipv6: true\nhosts: {{speed.test: [192.0.2.1, '2001:db8::1']}}\n\
            proxies:\n{extra} - {{name: test, type: socks5, server: 127.0.0.1, port: {port}}}\n\
            proxy-groups:\n - {{name: main, type: select, proxies: [DIRECT, test]}}\n\
            rules:\n - IP-CIDR,127.0.0.1/32,DIRECT,no-resolve\n - MATCH,REJECT\n"
        );
        engine
            .setup(SetupRequest {
                source: ProfileSource::Text(profile.into_bytes()),
                selected: Default::default(),
                options: Default::default(),
            })
            .await
            .unwrap();
        engine.start_quality(NonZeroUsize::new(32).unwrap());
        let (host, channel) = MemoryChannel::pair(8);
        let server = tokio::spawn(async move { Server::new(control).serve(channel).await });
        let mut rig = Self {
            engine,
            _home: home,
            host,
            server,
            proxy,
            id: 0,
        };
        rig.call(
            "core.hello",
            json!({
                "protocol":{"min":1,"max":1},"client":{"name":"test","version":"0"}
            }),
        )
        .await;
        rig
    }

    async fn close(self) {
        drop(self.host);
        timeout(WAIT, self.server).await.unwrap().unwrap();
        self.engine.shutdown().await;
    }

    async fn send(&mut self, method: &str, params: Value) -> u64 {
        self.id += 1;
        let msg = json!({"jsonrpc":"2.0","id":self.id,"method":method,"params":params});
        assert!(self.host.send(serde_json::to_vec(&msg).unwrap()).await);
        self.id
    }

    async fn cancel(&self, id: u64) {
        let msg = json!({"jsonrpc":"2.0","method":"$/cancel","params":{"id":id}});
        assert!(self.host.send(serde_json::to_vec(&msg).unwrap()).await);
    }

    async fn reply(&mut self, id: u64) -> Value {
        let frame = timeout(WAIT, self.host.recv()).await.unwrap().unwrap();
        let reply: Value = serde_json::from_slice(&frame).unwrap();
        assert_eq!(reply["id"], id, "{reply}");
        reply
    }

    async fn result(&mut self, id: u64) -> Value {
        let reply = self.reply(id).await;
        assert!(reply.get("error").is_none(), "{reply}");
        reply["result"].clone()
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.send(method, params).await;
        self.result(id).await
    }

    async fn peer(&self, v6: bool) -> BufReader<TcpStream> {
        timeout(WAIT, async {
            let (mut socket, _) = self.proxy.accept().await.unwrap();
            let mut hello = [0; 3];
            socket.read_exact(&mut hello).await.unwrap();
            assert_eq!(hello, [5, 1, 0]);
            socket.write_all(&[5, 0]).await.unwrap();
            let mut request = [0; 4];
            socket.read_exact(&mut request).await.unwrap();
            assert_eq!(request, [5, 1, 0, if v6 { 4 } else { 1 }]);
            if v6 {
                let ip = Ipv6Addr::from(socket.read_u128().await.unwrap());
                assert_eq!(ip, "2001:db8::1".parse::<Ipv6Addr>().unwrap());
            } else {
                let ip = Ipv4Addr::from(socket.read_u32().await.unwrap());
                assert_eq!(ip, Ipv4Addr::new(192, 0, 2, 1));
            }
            assert_eq!(socket.read_u16().await.unwrap(), 8080);
            socket
                .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            BufReader::new(socket)
        })
        .await
        .expect("expected a pinned SOCKS dial")
    }

    async fn next(&self, v6: bool) -> Request {
        Self::read(self.peer(v6).await).await
    }

    async fn read(mut stream: BufReader<TcpStream>) -> Request {
        timeout(WAIT, async {
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            let mut length = 0;
            let mut host = String::new();
            loop {
                let mut header = String::new();
                assert!(stream.read_line(&mut header).await.unwrap() > 0);
                if header == "\r\n" {
                    break;
                }
                let header = header.to_ascii_lowercase();
                if let Some(n) = header.strip_prefix("content-length: ") {
                    length = n.trim().parse().unwrap();
                } else if let Some(name) = header.strip_prefix("host: ") {
                    host = name.trim().to_string();
                }
            }
            Request {
                stream,
                line,
                host,
                length,
            }
        })
        .await
        .unwrap()
    }

    async fn checks(&self, v6: bool, count: u32) {
        for _ in 0..count {
            let request = self.next(v6).await;
            assert_eq!(request.line, "GET /base/__down?bytes=0 HTTP/1.1\r\n");
            request.empty(200).await;
        }
    }

    async fn first_upload(&mut self) -> (u64, Request) {
        let id = self.send("probe.speed", params(true)).await;
        self.checks(false, 10).await;
        let mut request = self.next(false).await;
        request.accept_upload().await;
        (id, request)
    }
}

struct Request {
    stream: BufReader<TcpStream>,
    line: String,
    host: String,
    length: usize,
}

impl Request {
    async fn empty(mut self, status: u16) {
        self.stream
            .write_all(
                format!("HTTP/1.1 {status} test\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
    }

    async fn accept_upload(&mut self) -> usize {
        assert_eq!(self.line, "POST /base/__up HTTP/1.1\r\n");
        assert!(self.length > 0);
        let mut bytes = vec![0; self.length];
        timeout(WAIT, self.stream.read_exact(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        self.length
    }

    async fn send_download(mut self) -> usize {
        let size: usize = self
            .line
            .strip_prefix("GET /base/__down?bytes=")
            .unwrap()
            .strip_suffix(" HTTP/1.1\r\n")
            .unwrap()
            .parse()
            .unwrap();
        self.stream
            .write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {size}\r\n\r\n").as_bytes())
            .await
            .unwrap();
        self.stream.write_all(&vec![5; size]).await.unwrap();
        size
    }

    async fn closed(mut self) {
        let mut buf = [0; 1];
        let got = timeout(WAIT, self.stream.read(&mut buf)).await.unwrap();
        assert!(matches!(got, Ok(0) | Err(_)), "{got:?}");
    }
}

fn params(deep: bool) -> Value {
    json!({
        "proxy":"test", "family":"auto", "mode": if deep {"deep"} else {"quick"},
        "endpoint":HOST, "maxBytes":if deep {3_000_001} else {0}, "timeoutMs":20000
    })
}

fn assert_tcp_readings(result: &Value) {
    let sent = result["tcpSentBytes"].as_u64();
    let resent = result["tcpRetransmittedBytes"].as_u64();
    let ratio = result["retransmission"].as_f64();
    #[cfg(any(target_os = "macos", windows))]
    assert!(sent.is_some() && resent.is_some(), "{result}");
    if let (Some(sent), Some(resent)) = (sent, resent) {
        assert!(sent > 0 && resent <= sent, "{result}");
        if cfg!(any(target_os = "android", target_os = "linux")) {
            let expected = resent as f64 / sent as f64;
            assert!((ratio.unwrap() - expected).abs() <= f64::EPSILON);
            assert!(result.get("retransmissionReason").is_none());
        } else {
            assert_eq!(ratio, None);
            assert_eq!(result["retransmissionReason"], "uncalibrated");
        }
    } else {
        assert!(result.get("tcpSentBytes").is_none());
        assert!(result.get("tcpRetransmittedBytes").is_none());
        assert_eq!(ratio, None);
        assert!(result["retransmissionReason"].is_string());
    }
}

#[test]
fn a_legacy_speed_result_round_trips_without_new_counters() {
    let old = json!({
        "elapsedMs":42, "attempts":5, "samples":5, "usedBytes":0,
        "downloadBytes":0, "uploadBytes":0, "shortSample":false, "epoch":1,
        "version":2, "network":3, "family":"v4", "retransmission":0.0
    });
    let parsed: concord_proto::types::SpeedResult = serde_json::from_value(old.clone()).unwrap();
    assert_eq!(parsed.tcp_sent_bytes, None);
    assert_eq!(parsed.tcp_retransmitted_bytes, None);
    assert_eq!(serde_json::to_value(parsed).unwrap(), old);
}

#[tokio::test]
async fn speed_probes_pin_the_node_without_changing_health_routing_or_passive_samples() {
    let mut rig = Rig::new().await;
    rig.call(
        "quality.configure",
        json!({"enabled": true, "key": "12".repeat(32), "scope": "speed-fixture"}),
    )
    .await;
    let passive = rig.call("quality.take", json!({})).await;
    assert_eq!(passive["enabled"], true);
    assert_eq!(passive["entries"], json!([]));
    let usage = rig.call("usage.take", json!({})).await;
    assert_eq!(usage["entries"], json!([]));
    let traffic = rig.engine.traffic_total(false);
    let groups = rig.call("proxy.groups", json!({})).await;
    let health = rig.call("proxy.states", json!({})).await;
    let stamp = rig.engine.route_view().stamp;
    let mut request = params(true);
    request["serviceUrl"] = json!("http://[2001:db8::1]:8080/service");
    let id = rig.send("probe.speed", request).await;
    rig.checks(false, 10).await;
    let (mut up, mut down) = (0, 0);
    for _ in 0..3 {
        let mut req = rig.next(false).await;
        up += req.accept_upload().await;
        req.empty(204).await;
        down += rig.next(false).await.send_download().await;
    }
    let req = rig.next(true).await;
    assert_eq!(req.line, "HEAD /service HTTP/1.1\r\n");
    assert_eq!(req.host, "[2001:db8::1]:8080");
    req.empty(403).await;
    let result = rig.result(id).await;
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["family"], "v4");
    assert_eq!(result["entryFamily"], "v4");
    assert_eq!(result["attempts"], 10);
    assert_eq!(result["samples"], 10);
    let detail = &result["breakdown"];
    assert_eq!(detail["tcpConnections"], 16);
    assert_eq!(detail["reused"]["attempts"], 0);
    assert_eq!(detail["duringUpload"]["attempts"], 0);
    assert_eq!(detail["duringDownload"]["attempts"], 0);
    assert_eq!(detail["upload"], json!({"attempts":3, "samples":3}));
    assert_eq!(detail["download"], json!({"attempts":3, "samples":3}));
    assert!(detail["slowestMs"].as_f64().unwrap() >= result["latencyMs"].as_f64().unwrap());
    assert_eq!(result["serviceStatus"], 403);
    assert_eq!(result["epoch"], stamp.epoch);
    assert_eq!(result["version"], stamp.version);
    assert_eq!(result["network"], 0);
    assert_eq!(result["uploadBytes"], up);
    assert_eq!(result["downloadBytes"], down);
    assert_eq!(result["usedBytes"], up + down);
    assert_eq!(up + down, 3_000_001);
    for field in [
        "uploadBps",
        "downloadBps",
        "uploadMs",
        "downloadMs",
        "latencyMs",
        "serviceMs",
    ] {
        assert!(result[field].as_f64().unwrap() > 0., "{result}");
    }
    assert!(result["jitterMs"].as_f64().unwrap() >= 0.);
    assert_tcp_readings(&result);
    if let Some(sent) = result["tcpSentBytes"].as_u64() {
        assert!(sent > up as u64);
    }
    assert_eq!(rig.call("quality.take", json!({})).await, passive);
    assert_eq!(rig.call("usage.take", json!({})).await, usage);
    assert_eq!(rig.engine.traffic_total(false), traffic);
    assert_eq!(rig.call("proxy.states", json!({})).await, health);
    assert_eq!(rig.call("proxy.groups", json!({})).await, groups);
    assert_eq!(rig.engine.route_view().stamp, stamp);
    rig.close().await;
}

async fn existing_stream(mixed: u16) -> TcpStream {
    let target = tcp_echo().await;
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, mixed))
        .await
        .unwrap();
    stream.write_all(&[5, 1, 0]).await.unwrap();
    let mut greeting = [0; 2];
    stream.read_exact(&mut greeting).await.unwrap();
    assert_eq!(greeting, [5, 0]);
    stream.write_all(&[5, 1, 0, 1, 127, 0, 0, 1]).await.unwrap();
    stream.write_u16(target.port()).await.unwrap();
    let mut reply = [0; 10];
    stream.read_exact(&mut reply).await.unwrap();
    assert_eq!(reply[1], 0);
    ping(&mut stream).await;
    stream
}

async fn ping(stream: &mut TcpStream) {
    stream.write_all(b"ping").await.unwrap();
    let mut reply = [0; 4];
    timeout(WAIT, stream.read_exact(&mut reply))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply, *b"ping");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hundred_quick_probes_leave_the_active_group_and_regular_traffic_untouched() {
    let mixed = port_to_bind_later();
    let mut rig = Rig::with_extra_nodes(100, mixed).await;
    rig.engine.start_listeners().await;
    let mut stream = timeout(WAIT, existing_stream(mixed)).await.unwrap();
    let original = rig.engine.connections().pop().unwrap();
    let totals = rig.engine.traffic_total(false);
    rig.engine.start_quality(NonZeroUsize::new(32).unwrap());
    let groups = rig.call("proxy.groups", json!({})).await;
    let health = rig.call("proxy.states", json!({})).await;
    let stamp = rig.engine.route_view().stamp;
    for batch in 0..25 {
        let mut pending = BTreeSet::new();
        for slot in 0..4 {
            let mut query = params(false);
            query["proxy"] = json!(format!("test{}", batch * 4 + slot));
            pending.insert(rig.send("probe.speed", query).await);
        }
        for _ in 0..4 {
            rig.checks(false, 5).await;
        }
        while !pending.is_empty() {
            let frame = timeout(WAIT, rig.host.recv()).await.unwrap().unwrap();
            let reply: Value = serde_json::from_slice(&frame).unwrap();
            assert!(pending.remove(&reply["id"].as_u64().unwrap()));
            assert_eq!(reply["result"]["samples"], 5, "{reply}");
            assert_eq!(reply["result"]["usedBytes"], 0);
        }
    }
    assert_eq!(rig.engine.connection_count(), 1);
    assert!(Arc::ptr_eq(
        &original,
        &rig.engine.connections().pop().unwrap()
    ));
    assert_eq!(rig.engine.traffic_total(false), totals);
    assert!(rig.engine.quality_snapshot().unwrap().events.is_empty());
    ping(&mut stream).await;
    assert_eq!(rig.engine.route_view().stamp, stamp);
    assert_eq!(rig.call("proxy.groups", json!({})).await, groups);
    assert_eq!(rig.call("proxy.states", json!({})).await, health);
    drop(stream);
    rig.close().await;
}

#[tokio::test]
async fn closing_the_rpc_channel_drops_the_active_socket() {
    let mut rig = Rig::new().await;
    rig.send("probe.speed", params(true)).await;
    let active = rig.next(false).await;
    drop(rig.host);
    timeout(WAIT, rig.server).await.unwrap().unwrap();
    active.closed().await;
    rig.engine.shutdown().await;
}

#[tokio::test]
async fn quick_is_payload_free_and_never_falls_back_across_families_or_nodes() {
    let mut rig = Rig::new().await;
    let mut query = params(false);
    query["family"] = json!("v6");
    let result = rig.call("probe.speed", query.clone()).await;
    assert_eq!(result["error"], "dns");
    assert_eq!(result["attempts"], 0);
    assert!(result.get("tcpSentBytes").is_none());
    assert!(result.get("tcpRetransmittedBytes").is_none());
    query["endpoint"] = json!("http://[2001:db8::1]:8080/base");
    query["serviceUrl"] = json!(HOST);
    let id = rig.send("probe.speed", query).await;
    rig.checks(true, 5).await;
    let result = rig.result(id).await;
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["family"], "v6");
    assert_eq!(result["entryFamily"], "v4");
    assert_eq!(result["samples"], 5);
    assert_eq!(result["usedBytes"], 0);
    assert_eq!(result["serviceError"], "dns");
    assert!(result.get("uploadBps").is_none());
    assert!(result.get("downloadBps").is_none());
    assert!(result.get("downloadMs").is_none());
    assert!(result.get("uploadMs").is_none());
    for proxy in ["main", "missing", "REJECT"] {
        let mut query = params(false);
        query["proxy"] = json!(proxy);
        let result = rig.call("probe.speed", query).await;
        assert_eq!(result["error"], "route");
        assert_eq!(result["attempts"], 0);
    }
    rig.close().await;
}

#[tokio::test]
async fn the_same_dual_stack_target_is_measured_separately_over_each_requested_family() {
    let mut rig = Rig::new().await;
    for (family, v6) in [("v4", false), ("v6", true)] {
        let mut query = params(false);
        query["family"] = json!(family);
        query["endpoint"] = json!("http://speed.test:8080/base/");
        let id = rig.send("probe.speed", query).await;
        for _ in 0..5 {
            let request = rig.next(v6).await;
            assert_eq!(request.line, "GET /base/__down?bytes=0 HTTP/1.1\r\n");
            assert_eq!(request.host, "speed.test:8080");
            request.empty(200).await;
        }
        let result = rig.result(id).await;
        assert_eq!(result["family"], family);
        assert_eq!(result["entryFamily"], "v4");
        assert_eq!(result["samples"], 5);
        assert_eq!(result["usedBytes"], 0);
        assert_tcp_readings(&result);
    }
    rig.close().await;
}

#[tokio::test]
async fn cancels_a_running_transfer_and_releases_its_slot_without_a_background_driver() {
    let mut rig = Rig::new().await;
    let (id, pending) = rig.first_upload().await;
    rig.cancel(id).await;
    assert_eq!(rig.reply(id).await["error"]["data"]["kind"], "cancelled");
    pending.closed().await;
    let id = rig.send("probe.speed", params(true)).await;
    let next = rig.next(false).await;
    rig.engine.network_changed();
    let result = rig.result(id).await;
    assert_eq!(result["error"], "networkChanged");
    next.closed().await;
    let id = rig.send("probe.speed", params(false)).await;
    let next = rig.next(false).await;
    rig.engine.select("main", "test").await.unwrap();
    assert_eq!(rig.result(id).await["error"], "networkChanged");
    next.closed().await;
    rig.close().await;
}

#[tokio::test]
async fn failed_checks_keep_the_real_denominator_and_refusal_blocks_payload() {
    let mut rig = Rig::new().await;
    let id = rig.send("probe.speed", params(false)).await;
    for status in [502, 200, 502, 200, 502] {
        rig.next(false).await.empty(status).await;
    }
    let result = rig.result(id).await;
    assert_eq!(result["samples"], 2);
    assert_eq!(result["attempts"], 5);
    assert_eq!(result["error"], "status");
    assert_eq!(result["usedBytes"], 0);
    assert!(result["latencyMs"].is_number());
    assert!(result.get("jitterMs").is_none());

    let id = rig.send("probe.speed", params(false)).await;
    rig.next(false).await.empty(200).await;
    rig.next(false).await.empty(429).await;
    let result = rig.result(id).await;
    assert_eq!(result["samples"], 1);
    assert_eq!(result["attempts"], 2);
    assert_eq!(result["error"], "status");
    assert_tcp_readings(&result);

    let id = rig.send("probe.speed", params(true)).await;
    rig.next(false).await.empty(403).await;
    let result = rig.result(id).await;
    assert_eq!(result["attempts"], 1);
    assert_eq!(result["samples"], 0);
    assert_eq!(result["error"], "status");
    assert_eq!(result["usedBytes"], 0);
    assert!(result.get("latencyMs").is_none());
    assert!(result.get("jitterMs").is_none());
    assert_tcp_readings(&result);
    rig.close().await;
}

#[tokio::test]
async fn a_failed_second_round_is_charged_and_the_other_transfers_continue() {
    let mut rig = Rig::new().await;
    let mut query = params(true);
    query["maxBytes"] = json!(65536);
    let id = rig.send("probe.speed", query).await;
    rig.checks(false, 10).await;
    let mut request = rig.next(false).await;
    let up = request.accept_upload().await;
    request.empty(204).await;
    let down = rig.next(false).await.send_download().await;
    let mut request = rig.next(false).await;
    let failed = request.accept_upload().await;
    request.empty(503).await;
    let second = rig.next(false).await.send_download().await;
    let mut request = rig.next(false).await;
    let last = request.accept_upload().await;
    request.empty(200).await;
    let third = rig.next(false).await.send_download().await;
    let result = rig.result(id).await;
    assert_eq!(result["error"], "status");
    assert_eq!(result["usedBytes"], 65536);
    assert_eq!(
        result["usedBytes"],
        up + down + failed + second + last + third
    );
    assert!(up < failed && failed < last);
    assert!(down < second && second < third);
    assert_eq!(result["attempts"], 10);
    assert_eq!(result["samples"], 10);
    assert_eq!(result["shortSample"], true);
    assert_eq!(
        result["breakdown"]["upload"],
        json!({"samples":2,"attempts":3,"error":"status"})
    );
    assert_eq!(result["breakdown"]["download"]["samples"], 3);
    assert!(result["breakdown"].get("requestError").is_none());
    for (direction, size) in [("upload", up + last), ("download", down + second + third)] {
        assert_eq!(result[format!("{direction}Bytes")], size);
        assert!(result[format!("{direction}Ms")].as_f64().unwrap() > 0.);
        assert!(result[format!("{direction}Bps")].as_f64().unwrap() > 0.);
    }
    assert_tcp_readings(&result);
    rig.close().await;
}

#[tokio::test]
async fn unconfirmed_uploads_and_short_downloads_consume_budget_but_yield_no_rate() {
    let mut rig = Rig::new().await;
    let (id, mut upload) = rig.first_upload().await;
    let size = upload.length;
    upload
        .stream
        .write_all(
            b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /again\r\nContent-Length: 0\r\n\r\n",
        )
        .await
        .unwrap();
    let mut downloads = 0;
    for _ in 0..3 {
        downloads += rig.next(false).await.send_download().await;
    }
    let result = rig.result(id).await;
    assert_eq!(result["error"], "status");
    assert_eq!(result["usedBytes"], size + downloads);
    assert_eq!(result["downloadBytes"], downloads);
    assert_eq!(result["breakdown"]["upload"]["attempts"], 1);
    assert_eq!(result["uploadBytes"], 0);
    assert!(result.get("uploadBps").is_none());
    upload.closed().await;

    let (id, upload) = rig.first_upload().await;
    let size = upload.length;
    upload.empty(200).await;
    let mut download = rig.next(false).await;
    download
        .stream
        .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n")
        .await
        .unwrap();
    let mut confirmed = size;
    for _ in 0..2 {
        let mut request = rig.next(false).await;
        confirmed += request.accept_upload().await;
        request.empty(204).await;
        rig.next(false).await.empty(200).await;
    }
    let result = rig.result(id).await;
    assert_eq!(result["error"], "incomplete");
    assert_eq!(result["uploadBytes"], confirmed);
    assert_eq!(result["usedBytes"], confirmed + 5);
    assert_eq!(result["breakdown"]["download"]["samples"], 0);
    assert_eq!(result["breakdown"]["download"]["attempts"], 3);
    assert_eq!(result["downloadBytes"], 0);
    assert!(result.get("downloadBps").is_none());
    download.closed().await;
    rig.close().await;
}

#[tokio::test]
async fn a_second_content_encoding_cannot_hide_a_compressed_reply() {
    let mut rig = Rig::new().await;
    let id = rig.send("probe.speed", params(true)).await;
    let mut request = rig.next(false).await;
    request.stream.write_all(
        b"HTTP/1.1 200 OK\r\nContent-Encoding: identity\r\nContent-Encoding: gzip\r\nContent-Length: 0\r\n\r\n"
    ).await.unwrap();
    let result = rig.result(id).await;
    assert_eq!(result["error"], "http");
    assert_eq!(result["samples"], 0);
    assert_eq!(result["usedBytes"], 0);
    request.closed().await;
    rig.close().await;
}

#[tokio::test]
async fn an_oversize_body_is_refused_at_the_header_and_a_hung_peer_times_out() {
    let mut rig = Rig::new().await;
    let id = rig.send("probe.speed", params(false)).await;
    let mut req = rig.next(false).await;
    req.stream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 999999999\r\n\r\n")
        .await
        .unwrap();
    let result = rig.result(id).await;
    assert_eq!(result["error"], "incomplete");
    assert_eq!(result["usedBytes"], 0);
    assert_eq!(result["samples"], 0);
    req.closed().await;

    let mut query = params(false);
    query["timeoutMs"] = json!(1000);
    let id = rig.send("probe.speed", query).await;
    let req = rig.next(false).await;
    let result = rig.result(id).await;
    assert_eq!(result["error"], "timeout");
    assert_eq!(result["attempts"], 1);
    assert!(result.get("latencyMs").is_none());
    assert_tcp_readings(&result);
    req.closed().await;
    rig.close().await;
}

#[tokio::test]
async fn the_deadline_keeps_completed_checks_without_counting_the_stalled_response() {
    let mut rig = Rig::new().await;
    let mut query = params(true);
    query["timeoutMs"] = json!(1000);
    let id = rig.send("probe.speed", query).await;
    for _ in 0..3 {
        rig.next(false).await.empty(200).await;
    }
    let mut req = rig.next(false).await;
    req.stream
        .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
        .await
        .unwrap();
    let result = rig.result(id).await;
    assert_eq!(result["error"], "timeout");
    assert_eq!(result["attempts"], 4);
    assert_eq!(result["samples"], 3);
    assert!(result["latencyMs"].is_number());
    assert!(result["jitterMs"].is_number());
    assert_eq!(result["usedBytes"], 0);
    assert_tcp_readings(&result);
    req.closed().await;
    rig.close().await;
}

#[tokio::test]
async fn a_second_deep_probe_spends_its_deadline_waiting_for_the_first() {
    let mut rig = Rig::new().await;
    let first = rig.send("probe.speed", params(true)).await;
    let active = rig.next(false).await;
    let mut query = params(true);
    query["timeoutMs"] = json!(1000);
    let second = rig.send("probe.speed", query).await;
    let result = rig.result(second).await;
    assert_eq!(result["error"], "timeout");
    assert_eq!(result["attempts"], 0);
    assert_eq!(result["usedBytes"], 0);
    rig.cancel(first).await;
    assert_eq!(rig.reply(first).await["error"]["data"]["kind"], "cancelled");
    active.closed().await;
    rig.close().await;
}

#[tokio::test]
async fn rejects_dangerous_or_unbounded_settings_without_echoing_the_url() {
    let mut rig = Rig::new().await;
    for (key, value) in [
        ("endpoint", json!("http://secret@example.test")),
        ("endpoint", json!("https://example.test?token=secret")),
        ("endpoint", json!("https:example.test")),
        ("endpoint", json!("https:///example.test")),
        ("endpoint", json!("https://@example.test")),
        ("endpoint", json!("https://example.test/a b")),
        ("endpoint", json!("file:///secret")),
        ("serviceUrl", json!("http://user:secret@example.test")),
        ("serviceUrl", json!("https://example.test?token=secret")),
        ("serviceUrl", json!("https://example.test#secret")),
        ("timeoutMs", json!(120001)),
        ("timeoutMs", json!(0)),
        ("maxBytes", json!(65535)),
        ("maxBytes", json!(67108865)),
        ("family", json!("other")),
        ("mode", json!("other")),
    ] {
        let mut query = params(true);
        query[key] = value;
        let id = rig.send("probe.speed", query).await;
        let reply = rig.reply(id).await;
        assert_eq!(reply["error"]["code"], -32602, "{reply}");
        assert!(!reply.to_string().contains("secret"));
    }
    rig.close().await;
}
