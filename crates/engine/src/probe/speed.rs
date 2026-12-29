mod exchange;
mod metrics;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use concord_common::{IpVersion, RouteStamp};
use concord_tls::TrustStore;
use concord_tunnel::Tunnel;
use tokio::time::Instant;

use super::Prober;
use crate::route::RouteCounters;
use exchange::{Endpoint, Operation};
use metrics::Measurements;

const CHECKS: u32 = 5;
const ROUNDS: u32 = 3;
const MAX_PAYLOAD: u32 = 64 * 1024 * 1024;
const MIN_DEEP_PAYLOAD: u32 = 64 * 1024;
const MIN_TIMEOUT_MS: u32 = 1000;
const MAX_TIMEOUT_MS: u32 = 120000;

pub struct Request {
    proxy: String,
    family: IpVersion,
    endpoint: Endpoint,
    service: Option<Endpoint>,
    deep: bool,
    budget: u32,
    timeout: Duration,
}

#[derive(Debug, thiserror::Error)]
#[error("invalid speed probe field: {0}")]
pub struct Invalid(pub &'static str);

impl Request {
    pub fn new(
        proxy: String,
        family: IpVersion,
        endpoint: &str,
        service: Option<&str>,
        deep: bool,
        budget: u32,
        timeout_ms: u32,
    ) -> Result<Self, Invalid> {
        if proxy.is_empty() {
            return Err(Invalid("proxy"));
        }
        if !matches!(family, IpVersion::Dual | IpVersion::Ipv4 | IpVersion::Ipv6) {
            return Err(Invalid("family"));
        }
        if budget > MAX_PAYLOAD || (deep && budget < MIN_DEEP_PAYLOAD) {
            return Err(Invalid("maxBytes"));
        }
        if !(MIN_TIMEOUT_MS..=MAX_TIMEOUT_MS).contains(&timeout_ms) {
            return Err(Invalid("timeoutMs"));
        }
        Ok(Self {
            proxy,
            family,
            endpoint: Endpoint::parse(endpoint).ok_or(Invalid("endpoint"))?,
            service: service
                .map(|url| Endpoint::parse(url).ok_or(Invalid("serviceUrl")))
                .transpose()?,
            deep,
            budget,
            timeout: Duration::from_millis(timeout_ms.into()),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Fault {
    #[error("timeout")]
    Timeout,
    #[error("networkChanged")]
    NetworkChanged,
    #[error("route")]
    Route,
    #[error("dns")]
    Dns,
    #[error("connect")]
    Connect,
    #[error("tls")]
    Tls,
    #[error("http")]
    Http,
    #[error("status")]
    Status,
    #[error("noData")]
    NoData,
    #[error("incomplete")]
    Incomplete,
}

#[derive(Default)]
pub struct Report {
    pub elapsed_ms: u64,
    pub attempts: u32,
    pub samples: u32,
    pub used_bytes: u64,
    pub download_bytes: u64,
    pub upload_bytes: u64,
    pub short_sample: bool,
    pub stamp: RouteStamp,
    pub network: u64,
    pub family: IpVersion,
    pub entry_family: Option<IpVersion>,
    pub download_ms: Option<f64>,
    pub upload_ms: Option<f64>,
    pub latency_ms: Option<f64>,
    pub jitter_ms: Option<f64>,
    pub download_bps: Option<f64>,
    pub upload_bps: Option<f64>,
    pub tcp_sent_bytes: Option<u64>,
    pub tcp_retransmitted_bytes: Option<u64>,
    pub retransmission: Option<f64>,
    pub retransmission_reason: Option<&'static str>,
    pub service_status: Option<u16>,
    pub service_ms: Option<f64>,
    pub service_error: Option<Fault>,
    pub error: Option<Fault>,
}

struct Trial {
    request: Request,
    trust: Arc<TrustStore>,
    used: Arc<AtomicU64>,
    measurements: Measurements,
    report: Report,
    checking_service: bool,
}

impl Prober {
    pub(crate) async fn speed(
        &self,
        tunnel: &Tunnel,
        route: &RouteCounters,
        request: Request,
    ) -> Report {
        let start = Instant::now();
        let tasks = self.env.tasks();
        let mut changes = route.probe_changes();
        let stamp = route.stamp();
        let timeout = request.timeout;
        let mut trial = Trial {
            report: Report {
                stamp,
                family: request.family,
                network: *changes.borrow(),
                ..Default::default()
            },
            request,
            trust: self.env.trust(),
            used: Arc::default(),
            measurements: Measurements::default(),
            checking_service: false,
        };
        let result = tokio::select! {
            biased;
            _ = changes.changed() => Err(Fault::NetworkChanged),
            () = tasks.stopped() => Err(Fault::NetworkChanged),
            () = tokio::time::sleep_until(start + timeout) => Err(Fault::Timeout),
            result = trial.run(self, tunnel) => result,
        };
        let mut report = trial.report;
        if changes.has_changed().unwrap_or(true) || route.stamp() != stamp {
            report.error = Some(Fault::NetworkChanged);
        } else if let Err(fault) = result {
            if trial.checking_service && fault != Fault::NetworkChanged {
                report.service_error = Some(fault);
            } else {
                report.error = Some(fault);
            }
        }
        report.elapsed_ms = start.elapsed().as_millis() as u64;
        report.used_bytes = trial.used.load(Ordering::Relaxed);
        trial.measurements.finish(&mut report, trial.request.deep);
        report
    }
}

impl Trial {
    async fn run(&mut self, prober: &Prober, tunnel: &Tunnel) -> Result<(), Fault> {
        let _bandwidth = if self.request.deep {
            Some(prober.bandwidth.lock().await)
        } else {
            None
        };
        let _slot = prober.slots.acquire().await.map_err(|_| Fault::Route)?;
        let path = tunnel.probe_path(&self.request.proxy).ok_or(Fault::Route)?;
        let endpoint = self
            .request
            .endpoint
            .resolve(&path, self.request.family)
            .await?;
        let mut failure = None;
        for _ in 0..CHECKS {
            self.report.attempts += 1;
            match endpoint
                .send(
                    Operation::Latency,
                    &self.trust,
                    &self.used,
                    &mut self.measurements,
                )
                .await
            {
                Ok(answer) if answer.status >= 500 => failure = Some(Fault::Status),
                Ok(answer) => self.measurements.observe(Operation::Latency, answer),
                Err(Fault::Connect) => failure = Some(Fault::Connect),
                Err(fault) => return Err(fault),
            }
        }
        if let Some(fault) = failure {
            return Err(fault);
        }
        if self.request.deep {
            for round in 0..ROUNDS {
                let slice =
                    self.request.budget / ROUNDS + u32::from(round < self.request.budget % ROUNDS);
                let upload = slice / 2;
                for op in [
                    Operation::Upload(upload),
                    Operation::Download(slice - upload),
                ] {
                    let answer = endpoint
                        .send(op, &self.trust, &self.used, &mut self.measurements)
                        .await?;
                    self.measurements.observe(op, answer);
                }
            }
        }
        if let Some(service) = &self.request.service {
            self.checking_service = true;
            let target = service.resolve(&path, self.request.family).await?;
            let answer = target
                .send(
                    Operation::Service,
                    &self.trust,
                    &self.used,
                    &mut self.measurements,
                )
                .await?;
            self.report.service_status = Some(answer.status);
            self.report.service_ms = Some(answer.elapsed.as_secs_f64() * 1000.);
        }
        Ok(())
    }
}
