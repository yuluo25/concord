mod exchange;
mod metrics;
mod sampling;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use concord_common::{IpVersion, RouteStamp};
use concord_tunnel::Tunnel;
use tokio::time::Instant;

use super::Prober;
use crate::route::RouteCounters;
use exchange::{Client, Endpoint, Operation};
use metrics::Measurements;
pub use metrics::{Breakdown, Phase};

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
    pub breakdown: Breakdown,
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
    client: Client,
    deadline: Instant,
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
            client: Client {
                trust: self.env.trust(),
                used: Arc::default(),
                sockets: Vec::new(),
            },
            deadline: start + timeout,
            measurements: Measurements::default(),
            checking_service: false,
        };
        let result = tokio::select! {
            biased;
            _ = changes.changed() => Err(Fault::NetworkChanged),
            () = tasks.stopped() => Err(Fault::NetworkChanged),
            result = trial.run(self, tunnel, &request) => result,
            () = tokio::time::sleep_until(start + timeout) => Err(Fault::Timeout),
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
        report.used_bytes = trial.client.used.load(Ordering::Relaxed);
        // A reused stream contributes a single final reading, after all drivers have dropped.
        for sample in trial.client.sockets {
            trial.measurements.connected(sample);
        }
        trial.measurements.finish(&mut report, request.deep);
        report
    }
}

impl Trial {
    async fn run(
        &mut self,
        prober: &Prober,
        tunnel: &Tunnel,
        request: &Request,
    ) -> Result<(), Fault> {
        let _bandwidth = if request.deep {
            Some(prober.bandwidth.lock().await)
        } else {
            None
        };
        let _slot = prober.slots.acquire().await.map_err(|_| Fault::Route)?;
        let path = tunnel.probe_path(&request.proxy).ok_or(Fault::Route)?;
        let endpoint = request.endpoint.resolve(&path, request.family).await?;
        let connection = self.fresh(&endpoint, request.deep).await?;
        if self.measurements.latency.is_empty() {
            return Err(self.report.error.unwrap_or(Fault::NoData));
        }
        if request.deep {
            self.transfers(&endpoint, connection, request).await?;
        }
        if let Some(service) = &request.service {
            self.checking_service = true;
            if Instant::now() >= self.deadline {
                return Err(Fault::Timeout);
            }
            let target = service.resolve(&path, request.family).await?;
            let (answer, _) = target
                .send(Operation::Service, &mut self.client, self.deadline)
                .await?;
            self.report.service_status = Some(answer.status);
            self.report.service_ms = Some(answer.elapsed.as_secs_f64() * 1000.);
        }
        Ok(())
    }
}
