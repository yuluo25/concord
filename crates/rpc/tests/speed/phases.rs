use super::*;

const EMPTY: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";

async fn reused(stream: BufReader<TcpStream>) -> Request {
    let req = Rig::read(stream).await;
    assert_eq!(req.line, "GET /base/__down?bytes=0 HTTP/1.1\r\n");
    assert_eq!(req.host, "192.0.2.1:8080");
    req
}

async fn answer(mut req: Request) -> BufReader<TcpStream> {
    req.stream.write_all(EMPTY).await.unwrap();
    req.stream
}

async fn warm(rig: &Rig) -> BufReader<TcpStream> {
    rig.checks(false, 9).await;
    let mut stream = answer(rig.next(false).await).await;
    for _ in 0..5 {
        stream = answer(reused(stream).await).await;
    }
    stream
}

async fn pair(rig: &Rig) -> usize {
    let mut request = rig.next(false).await;
    let bytes = request.accept_upload().await;
    request.empty(204).await;
    bytes + rig.next(false).await.send_download().await
}

#[tokio::test]
async fn the_first_timeout_does_not_erase_nine_checks_and_six_transfers() {
    let mut rig = Rig::new().await;
    let id = rig.send("probe.speed", params(true)).await;
    let stalled = rig.next(false).await;
    stalled.closed().await;
    rig.checks(false, 9).await;
    for _ in 0..3 {
        pair(&rig).await;
    }
    let result = rig.result(id).await;
    let details = &result["breakdown"];
    assert_eq!(result["attempts"], 10);
    assert_eq!(result["samples"], 9);
    assert!(result["latencyMs"].is_number());
    assert!(result["jitterMs"].is_number());
    assert_eq!(details["requestError"], "timeout");
    assert_eq!(result["error"], "timeout");
    assert_eq!(details["upload"]["samples"], 3);
    assert_eq!(details["download"]["samples"], 3);
    assert_eq!(details["tcpConnections"], 16);
    assert_eq!(result["usedBytes"], 3_000_001);
    rig.close().await;
}

#[tokio::test]
async fn three_stalled_uploads_leave_time_for_every_download() {
    let mut rig = Rig::new().await;
    let mut query = params(true);
    query["timeoutMs"] = json!(6000);
    let id = rig.send("probe.speed", query).await;
    rig.checks(false, 10).await;
    for _ in 0..3 {
        let mut request = rig.next(false).await;
        request.accept_upload().await;
        request.closed().await;
        rig.next(false).await.send_download().await;
    }
    let result = rig.result(id).await;
    assert_eq!(result["error"], "timeout");
    assert_eq!(result["usedBytes"], 3_000_001);
    assert_eq!(result["uploadBytes"], 0);
    assert_eq!(result["downloadBytes"], 1_500_001);
    assert!(result.get("uploadBps").is_none());
    assert!(result["downloadBps"].as_f64().unwrap() > 0.);
    let details = &result["breakdown"];
    assert_eq!(
        details["upload"],
        json!({"samples":0,"attempts":3,"error":"timeout"})
    );
    assert_eq!(details["download"], json!({"samples":3,"attempts":3}));
    assert!(details.get("requestError").is_none());
    rig.close().await;
}

#[tokio::test]
async fn a_warmed_http_stream_observes_both_directions_without_another_dial() {
    let mut rig = Rig::new().await;
    let id = rig.send("probe.speed", params(true)).await;
    let mut stream = warm(&rig).await;
    for _ in 0..3 {
        let mut upload = rig.next(false).await;
        upload.accept_upload().await;
        stream = answer(reused(stream).await).await;
        upload.empty(204).await;
        let mut download = rig.next(false).await;
        let size: usize = download
            .line
            .split_once('=')
            .unwrap()
            .1
            .split(' ')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {size}\r\n\r\nx");
        download.stream.write_all(head.as_bytes()).await.unwrap();
        stream = answer(reused(stream).await).await;
        download.stream.write_all(&vec![0; size - 1]).await.unwrap();
    }
    let result = rig.result(id).await;
    let details = &result["breakdown"];
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["samples"], 10);
    assert_eq!(result["usedBytes"], 3_000_001);
    assert_eq!(details["tcpConnections"], 16);
    assert!(details["idleJitterMs"].is_number());
    for (phase, count) in [("reused", 5), ("duringUpload", 3), ("duringDownload", 3)] {
        assert_eq!(details[phase]["attempts"], count, "{result}");
        assert_eq!(details[phase]["samples"], count);
        assert!(details[phase]["medianMs"].as_f64().unwrap() > 0.);
    }
    drop(stream);
    rig.close().await;
}

#[tokio::test]
async fn no_successful_check_never_spends_the_payload_budget() {
    let mut rig = Rig::new().await;
    let id = rig.send("probe.speed", params(true)).await;
    for _ in 0..10 {
        let req = rig.next(false).await;
        assert_eq!(req.line, "GET /base/__down?bytes=0 HTTP/1.1\r\n");
        req.empty(502).await;
    }
    let result = rig.result(id).await;
    assert_eq!(result["error"], "status");
    assert_eq!(result["attempts"], 10);
    assert_eq!(result["samples"], 0);
    assert_eq!(result["usedBytes"], 0);
    assert_eq!(result["breakdown"]["upload"]["attempts"], 0);
    assert!(!result["shortSample"].as_bool().unwrap());
    rig.close().await;
}

#[tokio::test]
async fn an_idle_socket_closing_during_a_load_check_preserves_the_transfer() {
    let mut rig = Rig::new().await;
    let id = rig.send("probe.speed", params(true)).await;
    let stream = warm(&rig).await;
    let mut upload = rig.next(false).await;
    upload.accept_upload().await;
    drop(reused(stream).await);
    upload.empty(200).await;
    rig.next(false).await.send_download().await;
    pair(&rig).await;
    pair(&rig).await;
    let result = rig.result(id).await;
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["usedBytes"], 3_000_001);
    let detail = &result["breakdown"];
    assert_eq!(detail["tcpConnections"], 16);
    assert_eq!(detail["duringUpload"]["attempts"], 1);
    assert_eq!(detail["duringUpload"]["samples"], 0);
    assert!(detail["duringUpload"]["error"].is_string());
    assert!(detail["duringUpload"].get("medianMs").is_none());
    assert_eq!(detail["duringDownload"]["attempts"], 0);
    rig.close().await;
}

#[tokio::test]
async fn cancelling_under_load_closes_both_in_flight_sockets() {
    let mut rig = Rig::new().await;
    let id = rig.send("probe.speed", params(true)).await;
    let stream = warm(&rig).await;
    let mut upload = rig.next(false).await;
    upload.accept_upload().await;
    let check = reused(stream).await;
    rig.cancel(id).await;
    assert_eq!(rig.reply(id).await["error"]["data"]["kind"], "cancelled");
    tokio::join!(upload.closed(), check.closed());
    rig.close().await;
}

#[tokio::test]
async fn a_rate_limit_stops_future_attempts_in_both_directions() {
    let mut rig = Rig::new().await;
    let (id, request) = rig.first_upload().await;
    let size = request.length;
    request.empty(429).await;
    let result = rig.result(id).await;
    assert_eq!(result["error"], "status");
    assert_eq!(result["breakdown"]["upload"]["attempts"], 1);
    assert_eq!(result["breakdown"]["download"]["attempts"], 0);
    assert_eq!(result["usedBytes"], size);
    assert_eq!(result["uploadBytes"], 0);
    rig.close().await;
}
