use std::convert::Infallible;
use std::io;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::Bytes;
use concord_common::{Address, BoxStream, IpVersion};
use concord_download::http::Target;
use concord_tls::{TlsConnector, TlsOptions, TrustStore};
use concord_tunnel::quality::{ProbePath, ProbeSample};
use http::{Method, Request, Response, header};
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::Instant;
use url::{Position, Url};

use super::Fault;

const RECORD_BYTES: usize = 16 * 1024;

pub(super) struct Endpoint {
    authority: String,
    target: Target,
}

impl Endpoint {
    pub(super) fn parse(raw: &str) -> Option<Self> {
        let (scheme, rest) = raw.split_once("://")?;
        let url = Url::parse(raw).ok()?;
        if !scheme.eq_ignore_ascii_case(url.scheme())
            || rest.starts_with('/')
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || url.query().is_some()
            || raw.contains(['\\', '@'])
            || raw.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return None;
        }
        let target = Target::from_url(&url).ok()?;
        if target.port == 0 {
            return None;
        }
        let authority = url[Position::BeforeHost..Position::AfterPort].to_string();
        Some(Self { authority, target })
    }

    pub(super) async fn resolve<'a>(
        &'a self,
        path: &'a ProbePath,
        family: IpVersion,
    ) -> Result<Destination<'a>, Fault> {
        let address = path
            .address(self.target.address(), family)
            .await
            .ok_or(Fault::Dns)?;
        Ok(Destination {
            path,
            endpoint: self,
            address,
        })
    }

    fn build(&self, op: Operation) -> Result<Request<Payload>, Fault> {
        let base = self.target.path.trim_end_matches('/');
        let (method, uri) = match op {
            Operation::Latency => (Method::GET, format!("{base}/__down?bytes=0")),
            Operation::Download(n) => (Method::GET, format!("{base}/__down?bytes={n}")),
            Operation::Upload(_) => (Method::POST, format!("{base}/__up")),
            Operation::Service => (Method::HEAD, self.target.path.clone()),
        };
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::HOST, &self.authority)
            .header(header::CONNECTION, "close")
            .header(header::ACCEPT_ENCODING, "identity")
            .header(header::CACHE_CONTROL, "no-cache");
        let size = if let Operation::Upload(n) = op {
            builder = builder
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .header(header::CONTENT_LENGTH, n);
            n as usize
        } else {
            0
        };
        builder.body(Payload::new(size)).map_err(|_| Fault::Http)
    }
}

#[derive(Clone, Copy)]
pub(super) enum Operation {
    Latency,
    Download(u32),
    Upload(u32),
    Service,
}

pub(super) struct Answer {
    pub elapsed: Duration,
    pub transfer: Duration,
    pub status: u16,
    pub sample: ProbeSample,
}

pub(super) struct Destination<'a> {
    endpoint: &'a Endpoint,
    address: Address,
    path: &'a ProbePath,
}

impl Destination<'_> {
    async fn open(&self, trust: &Arc<TrustStore>) -> Result<(BoxStream, ProbeSample), Fault> {
        let (stream, sample) = self
            .path
            .dial(&self.address)
            .await
            .map_err(|error| match error.kind() {
                io::ErrorKind::TimedOut => Fault::Timeout,
                io::ErrorKind::NotFound => Fault::Route,
                _ => Fault::Connect,
            })?;
        let target = &self.endpoint.target;
        if !target.tls {
            return Ok((stream, sample));
        }
        let connector = TlsConnector::new(
            TlsOptions {
                alpn: vec!["http/1.1".to_string()],
                ..TlsOptions::default()
            },
            trust.clone(),
        )
        .map_err(|_| Fault::Tls)?;
        let stream = connector
            .connect(stream, &target.host)
            .await
            .map_err(|_| Fault::Tls)?;
        Ok((Box::new(stream), sample))
    }

    pub(super) async fn send(
        &self,
        op: Operation,
        trust: &Arc<TrustStore>,
        used: &Arc<AtomicU64>,
    ) -> Result<Answer, Fault> {
        let request = self.endpoint.build(op)?;
        let start = Instant::now();
        let (stream, sample) = self.open(trust).await?;
        let before = used.load(Ordering::Relaxed);
        let io = UploadMeter {
            stream,
            delimiter: 0,
            uploaded: matches!(op, Operation::Upload(_)).then(|| used.clone()),
        };
        let (mut sender, driver) = http1::handshake(TokioIo::new(io))
            .await
            .map_err(|_| Fault::Http)?;
        let sending = Instant::now();
        let mut receive = pin!(async {
            let response = sender
                .send_request(request)
                .await
                .map_err(|_| Fault::Http)?;
            let status = response.status();
            if matches!(op, Operation::Service)
                || (matches!(op, Operation::Latency) && status.is_server_error())
            {
                return Ok(status.as_u16());
            }
            if !status.is_success() {
                return Err(Fault::Status);
            }
            match op {
                Operation::Upload(n) if used.load(Ordering::Relaxed) - before != u64::from(n) => {
                    return Err(Fault::Incomplete);
                }
                Operation::Download(n) => download(response, n, used).await?,
                Operation::Latency => download(response, 0, used).await?,
                _ => {}
            }
            Ok(status.as_u16())
        });
        // Drive HTTP inside the RPC future. Dropping it must also drop an in-flight upload.
        let status = tokio::select! {
            response = &mut receive => response,
            _ = driver => receive.await,
        }?;
        Ok(Answer {
            elapsed: start.elapsed(),
            transfer: sending.elapsed(),
            status,
            sample,
        })
    }
}

async fn download(response: Response<Incoming>, size: u32, used: &AtomicU64) -> Result<(), Fault> {
    if response
        .headers()
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .any(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return Err(Fault::Http);
    }
    let mut incoming = response.into_body();
    let mut remaining = u64::from(size);
    if incoming.size_hint().exact().is_some_and(|n| n > remaining) {
        return Err(Fault::Incomplete);
    }
    while let Some(frame) = incoming.frame().await {
        if let Ok(bytes) = frame.map_err(|_| Fault::Incomplete)?.into_data() {
            let n = bytes.len() as u64;
            used.fetch_add(n.min(remaining), Ordering::Relaxed);
            remaining = remaining.checked_sub(n).ok_or(Fault::Incomplete)?;
        }
    }
    match remaining {
        0 => Ok(()),
        n if n == u64::from(size) => Err(Fault::NoData),
        _ => Err(Fault::Incomplete),
    }
}

struct Payload {
    left: usize,
    block: Bytes,
}

impl Payload {
    fn new(left: usize) -> Self {
        let mut block = vec![0; left.min(RECORD_BYTES)];
        rand::fill(block.as_mut_slice());
        Self {
            left,
            block: block.into(),
        }
    }
}

impl Body for Payload {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        if self.left == 0 {
            return Poll::Ready(None);
        }
        let n = self.left.min(self.block.len());
        self.left -= n;
        Poll::Ready(Some(Ok(Frame::data(self.block.slice(..n)))))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left as u64)
    }

    fn is_end_stream(&self) -> bool {
        self.left == 0
    }
}

// Hyper can queue a body before the socket accepts it. Count only successful writes after the head.
struct UploadMeter {
    stream: BoxStream,
    delimiter: usize,
    uploaded: Option<Arc<AtomicU64>>,
}

impl UploadMeter {
    fn charged(&mut self, mut bytes: &[u8]) {
        let Some(uploaded) = &self.uploaded else {
            return;
        };
        let end = b"\r\n\r\n";
        while self.delimiter < end.len() {
            let Some((byte, rest)) = bytes.split_first() else {
                return;
            };
            self.delimiter = if end.get(self.delimiter) == Some(byte) {
                self.delimiter + 1
            } else {
                usize::from(*byte == b'\r')
            };
            bytes = rest;
        }
        uploaded.fetch_add(bytes.len() as u64, Ordering::Relaxed);
    }
}

impl AsyncRead for UploadMeter {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for UploadMeter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = ready!(Pin::new(&mut self.stream).poll_write(cx, buf))?;
        self.charged(buf.get(..written).unwrap_or_default());
        Poll::Ready(Ok(written))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
