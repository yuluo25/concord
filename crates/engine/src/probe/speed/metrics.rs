use std::net::IpAddr;
use std::time::Duration;

use concord_common::IpVersion;
use concord_tunnel::quality::{ProbeSample, Source, Summary};

use super::exchange::{Answer, Operation};
use super::{Fault, Report};

const LARGE_ENOUGH: Duration = Duration::from_secs(1);

#[derive(Default)]
pub struct Breakdown {
    pub request_error: Option<Fault>,
    pub slowest_ms: Option<f64>,
    pub idle_jitter_ms: Option<f64>,
    pub reused: Phase,
    pub during_upload: Phase,
    pub during_download: Phase,
    pub upload: Phase,
    pub download: Phase,
    pub tcp_connections: u32,
    pub tcp_samples: u32,
    pub sampled_sent_bytes: Option<u64>,
    pub sampled_retransmitted_bytes: Option<u64>,
}

#[derive(Default)]
pub struct Phase {
    pub attempts: u32,
    pub samples: u32,
    pub error: Option<Fault>,
    pub median_ms: Option<f64>,
}

#[derive(Default)]
pub(super) struct Timings {
    pub attempts: u32,
    pub error: Option<Fault>,
    pub times: Vec<f64>,
}

impl Timings {
    fn jitter(&self) -> Option<f64> {
        let count = self.times.len();
        (count >= 2).then(|| {
            self.times
                .windows(2)
                .map(|pair| (pair[1] - pair[0]).abs())
                .sum::<f64>()
                / (count - 1) as f64
        })
    }

    fn finish(mut self, error: Option<Fault>) -> Phase {
        Phase {
            attempts: self.attempts,
            samples: self.times.len() as u32,
            median_ms: median(&mut self.times),
            error: self
                .error
                .or(error.filter(|_| self.attempts as usize > self.times.len())),
        }
    }
}

#[derive(Default)]
pub(super) struct Measurements {
    pub reused: Timings,
    pub during_upload: Timings,
    pub during_download: Timings,
    pub latency: Vec<f64>,
    downloads: Transfers,
    uploads: Transfers,
    family: Option<IpVersion>,
    entry: Option<IpVersion>,
    sender: Sender,
}

fn observe_family(previous: &mut Option<IpVersion>, family: IpVersion) {
    *previous = Some(match *previous {
        Some(old) if old != family => IpVersion::Dual,
        _ => family,
    });
}

impl Measurements {
    pub(super) fn connected(&mut self, sample: ProbeSample) {
        let family = match sample.target_ip {
            Some(IpAddr::V4(_)) => IpVersion::Ipv4,
            Some(IpAddr::V6(_)) => IpVersion::Ipv6,
            None => IpVersion::Dual,
        };
        let (entry, summary) = sample.finish();
        observe_family(&mut self.family, family);
        observe_family(&mut self.entry, entry);
        self.sender.add(summary);
    }

    pub(super) fn observe(&mut self, op: Operation, answer: Answer) {
        match op {
            Operation::Latency => self.latency.push(answer.elapsed.as_secs_f64() * 1000.),
            Operation::Upload(bytes) => self.uploads.observe(bytes, answer.transfer),
            Operation::Download(bytes) => self.downloads.observe(bytes, answer.transfer),
            Operation::Service => {}
        }
    }

    pub(super) fn finish(mut self, report: &mut Report, deep: bool) {
        if let Some(family) = self.family {
            report.family = family;
        }
        report.entry_family = self.entry.filter(|entry| *entry != IpVersion::Dual);
        report.download_ms = self.downloads.elapsed_ms();
        report.upload_ms = self.uploads.elapsed_ms();
        report.samples = self.latency.len() as u32;
        report.latency_ms = median(&mut self.latency);
        if let Some(p50) = report.latency_ms
            && self.latency.len() >= 3
        {
            let rank = (self.latency.len() * 9).div_ceil(10);
            report.jitter_ms = self.latency.get(rank - 1).map(|p90| p90 - p50);
        }
        let detail = &mut report.breakdown;
        detail.slowest_ms = self.latency.last().copied();
        if report.attempts > report.samples && detail.request_error.is_none() {
            detail.request_error = report.error;
        }
        detail.idle_jitter_ms = self.reused.jitter();
        detail.reused = self.reused.finish(report.error);
        detail.during_upload = self.during_upload.finish(report.error);
        detail.during_download = self.during_download.finish(report.error);
        for phase in [&mut detail.upload, &mut detail.download] {
            if phase.attempts > phase.samples && phase.error.is_none() {
                phase.error = report.error;
            }
        }
        report.download_bytes = self.downloads.bytes;
        report.upload_bytes = self.uploads.bytes;
        report.download_bps = median(&mut self.downloads.rates);
        report.upload_bps = median(&mut self.uploads.rates);
        report.short_sample = deep && (self.downloads.short() || self.uploads.short());
        self.sender.finish(report);
    }
}

#[derive(Default)]
struct Transfers {
    bytes: u64,
    duration: Duration,
    rates: Vec<f64>,
}

impl Transfers {
    fn short(&self) -> bool {
        self.bytes > 0 && self.duration < LARGE_ENOUGH
    }

    fn elapsed_ms(&self) -> Option<f64> {
        (!self.duration.is_zero()).then_some(self.duration.as_secs_f64() * 1000.)
    }

    fn observe(&mut self, bytes: u32, elapsed: Duration) {
        self.bytes += u64::from(bytes);
        self.duration += elapsed;
        if !elapsed.is_zero() {
            self.rates.push(f64::from(bytes) / elapsed.as_secs_f64());
        }
    }
}

fn median(samples: &mut [f64]) -> Option<f64> {
    samples.sort_unstable_by(f64::total_cmp);
    let middle = samples.len() / 2;
    let right = *samples.get(middle)?;
    if samples.len().is_multiple_of(2) {
        Some((right + samples.get(middle - 1)?) / 2.)
    } else {
        Some(right)
    }
}

#[derive(Default)]
struct Sender {
    connections: u32,
    samples: u32,
    sent: u64,
    resent: u64,
    uncalibrated: bool,
    reason: Option<&'static str>,
}

impl Sender {
    fn add(&mut self, summary: Option<Summary>) {
        self.connections += 1;
        let Some(summary) = summary else {
            self.reason = Some("unavailable");
            return;
        };
        if summary.source == Source::SharedOrMixed {
            self.reason = Some("shared");
        } else if summary.paired_intervals == 0 || summary.sent_bytes == 0 {
            self.reason = Some("noSample");
        } else if summary.paired_intervals > summary.readings
            || summary.retransmitted_bytes > summary.sent_bytes
        {
            self.reason = Some("unavailable");
        } else {
            let add = |total: u64, bytes: u128| total.checked_add(bytes.try_into().ok()?);
            let (Some(sent), Some(resent)) = (
                add(self.sent, summary.sent_bytes),
                add(self.resent, summary.retransmitted_bytes),
            ) else {
                self.reason = Some("unavailable");
                return;
            };
            self.samples += 1;
            self.sent = sent;
            self.resent = resent;
            self.uncalibrated |= summary.retransmitted_fraction().is_none();
        }
    }

    fn finish(self, report: &mut Report) {
        report.breakdown.tcp_connections = self.connections;
        report.breakdown.tcp_samples = self.samples;
        if let Some(reason) = self.reason {
            if self.samples > 0 {
                report.breakdown.sampled_sent_bytes = Some(self.sent);
                report.breakdown.sampled_retransmitted_bytes = Some(self.resent);
            }
            report.retransmission_reason = Some(reason);
        } else if self.sent == 0 {
            report.retransmission_reason = Some("noSample");
        } else {
            report.tcp_sent_bytes = Some(self.sent);
            report.tcp_retransmitted_bytes = Some(self.resent);
            if self.uncalibrated {
                report.retransmission_reason = Some("uncalibrated");
            } else {
                report.retransmission = Some(self.resent as f64 / self.sent as f64);
            }
        }
    }
}

#[cfg(test)]
mod tests;
