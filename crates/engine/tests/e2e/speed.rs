use concord_common::IpVersion;
use concord_engine::probe::speed::{Fault, Request};
use rustls_pki_types::PrivateKeyDer;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio_rustls::TlsAcceptor;

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_explicit_family_keeps_the_original_tls_name_and_http_host() {
    let rig = Rig::new();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let cert = rcgen::generate_simple_self_signed(vec!["speed.test".into()]).unwrap();
    let trust = cert.cert.pem();
    let key = PrivateKeyDer::try_from(cert.signing_key.serialize_der()).unwrap();
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key)
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let profile = format!(
        "hosts:\n  speed.test: 127.0.0.1\n  wrong.test: 127.0.0.1\n\
         tls:\n  custom-certifactes: [{trust:?}]\n\
         rules:\n  - MATCH,REJECT\n"
    );
    rig.apply(&profile).await.unwrap();
    let delay = Duration::from_millis(10);
    let serve = async {
        for _ in 0..5 {
            let socket = listener.accept().await.unwrap().0;
            tokio::time::sleep(delay).await;
            let tls = acceptor.accept(socket).await.unwrap();
            assert_eq!(tls.get_ref().1.server_name(), Some("speed.test"));
            let mut stream = BufReader::new(tls);
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") {
                assert_ne!(stream.read_line(&mut head).await.unwrap(), 0);
            }
            assert!(
                head.starts_with("GET /__down?bytes=0 HTTP/1.1\r\n"),
                "{head}"
            );
            assert!(
                head.to_lowercase()
                    .contains(&format!("host: speed.test:{port}\r\n"))
            );
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
                .await
                .unwrap();
            stream.flush().await.unwrap();
            tokio::time::sleep(delay).await;
            stream.write_all(b"0\r\n\r\n").await.unwrap();
            stream.shutdown().await.unwrap();
        }
    };
    let request = |name: &str| {
        Request::new(
            "DIRECT".into(),
            IpVersion::Ipv4,
            &format!("https://{name}:{port}"),
            None,
            false,
            0,
            5000,
        )
        .unwrap()
    };
    let verify = async {
        let report = rig.engine.probe_speed(request("speed.test")).await;
        assert_eq!(report.error, None);
        assert_eq!(report.samples, 5);
        assert!(report.latency_ms.unwrap() >= (delay * 2).as_secs_f64() * 1000.);
        assert_eq!(report.family, IpVersion::Ipv4);
        assert_eq!(report.used_bytes, 0);
    };
    timeout(PATIENCE, async { tokio::join!(serve, verify) })
        .await
        .unwrap();

    let mismatch = async {
        let socket = listener.accept().await.unwrap().0;
        assert!(acceptor.accept(socket).await.is_err());
    };
    let verify = async {
        let report = rig.engine.probe_speed(request("wrong.test")).await;
        assert_eq!(report.error, Some(Fault::Tls));
        assert_eq!(report.attempts, 1);
        assert_eq!(report.samples, 0);
        assert_eq!(report.latency_ms, None);
        assert_eq!(report.jitter_ms, None);
        assert_eq!(report.entry_family, Some(IpVersion::Ipv4));
    };
    timeout(PATIENCE, async { tokio::join!(mismatch, verify) })
        .await
        .unwrap();
    rig.engine.shutdown().await;
}
