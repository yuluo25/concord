use concord_common::IpVersion;
use concord_engine::probe::speed::{Breakdown, Phase, Request};
use concord_proto::ApiError;
use concord_proto::types::{
    SpeedBreakdown, SpeedFamily, SpeedMode, SpeedParams, SpeedPhase, SpeedResult,
};

use super::Control;

impl Control {
    pub(super) async fn probe_speed(&self, params: SpeedParams) -> Result<SpeedResult, ApiError> {
        self.require_configured()?;
        let request = Request::new(
            params.proxy,
            match params.family {
                SpeedFamily::Auto => IpVersion::Dual,
                SpeedFamily::V4 => IpVersion::Ipv4,
                SpeedFamily::V6 => IpVersion::Ipv6,
            },
            &params.endpoint,
            params.service_url.as_deref(),
            params.mode == SpeedMode::Deep,
            params.max_bytes,
            params.timeout_ms,
        )
        .map_err(|invalid| ApiError::invalid_field(invalid.0, "invalid speed probe setting"))?;
        let report = self.engine.probe_speed(request).await;
        Ok(SpeedResult {
            breakdown: Some(breakdown(report.breakdown)),
            elapsed_ms: report.elapsed_ms,
            attempts: report.attempts,
            samples: report.samples,
            used_bytes: report.used_bytes,
            download_bytes: report.download_bytes,
            upload_bytes: report.upload_bytes,
            short_sample: report.short_sample,
            epoch: report.stamp.epoch,
            version: report.stamp.version,
            network: report.network,
            family: family(report.family),
            entry_family: report.entry_family.map(family),
            download_ms: report.download_ms,
            upload_ms: report.upload_ms,
            latency_ms: report.latency_ms,
            jitter_ms: report.jitter_ms,
            download_bps: report.download_bps,
            upload_bps: report.upload_bps,
            tcp_sent_bytes: report.tcp_sent_bytes,
            tcp_retransmitted_bytes: report.tcp_retransmitted_bytes,
            retransmission: report.retransmission,
            retransmission_reason: report.retransmission_reason.map(str::to_owned),
            service_status: report.service_status,
            service_ms: report.service_ms,
            service_error: report.service_error.map(|e| e.to_string()),
            error: report.error.map(|e| e.to_string()),
        })
    }
}

fn breakdown(data: Breakdown) -> SpeedBreakdown {
    let phase = |step: Phase| SpeedPhase {
        attempts: step.attempts,
        samples: step.samples,
        error: step.error.map(|e| e.to_string()),
        median_ms: step.median_ms,
    };
    SpeedBreakdown {
        request_error: data.request_error.map(|e| e.to_string()),
        slowest_ms: data.slowest_ms,
        idle_jitter_ms: data.idle_jitter_ms,
        reused: phase(data.reused),
        during_upload: phase(data.during_upload),
        during_download: phase(data.during_download),
        upload: phase(data.upload),
        download: phase(data.download),
        tcp_connections: data.tcp_connections,
        tcp_samples: data.tcp_samples,
        sampled_sent_bytes: data.sampled_sent_bytes,
        sampled_retransmitted_bytes: data.sampled_retransmitted_bytes,
    }
}

fn family(version: IpVersion) -> SpeedFamily {
    match version {
        IpVersion::Ipv4 => SpeedFamily::V4,
        IpVersion::Ipv6 => SpeedFamily::V6,
        _ => SpeedFamily::Auto,
    }
}
