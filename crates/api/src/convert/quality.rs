use concord_engine::quality::{Batch, Entry, Measure, Missing, Status};
use concord_proto::types::{QualityBatch, QualityEntry, QualityMissing};

use super::encoded_len;

pub struct QualityWire;

impl Measure for QualityWire {
    fn batch(&self, batch: &Batch) -> usize {
        encoded_len(|out| serde_json::to_writer(out, &quality_batch(batch)))
    }

    fn entry(&self, entry: &Entry) -> usize {
        encoded_len(|out| serde_json::to_writer(out, &quality_entry(entry)))
    }
}

fn token(id: u64) -> String {
    format!("{id:016x}")
}

pub fn quality_batch(batch: &Batch) -> QualityBatch {
    QualityBatch {
        enabled: batch.epoch.is_some(),
        id: batch.id,
        epoch: batch.epoch.map(token).unwrap_or_default(),
        network_changed: batch.network_at.is_some(),
        network_at: batch.network_at,
        dropped: batch.dropped,
        more: batch.more,
        entries: batch.entries.iter().map(quality_entry).collect(),
    }
}

fn quality_entry(entry: &Entry) -> QualityEntry {
    QualityEntry {
        at: entry.at,
        node: token(entry.node),
        lookup: token(entry.lookup),
        label: entry.label.to_string(),
        direct: entry.direct,
        shared: entry.shared,
        peer: entry.peer.map(token).unwrap_or_default(),
        app: entry.app,
        service: entry.service,
        attempts: entry.attempts,
        attempt_failures: entry.attempt_failures,
        established: entry.established,
        failed: entry.failed,
        timeouts: entry.timeouts,
        abnormal: entry.abnormal,
        samples: entry.samples,
        rtt_us: entry.rtt_us(),
        sent_bytes: entry.sent_bytes,
        retransmitted_bytes: entry.retransmitted_bytes,
        calibrated: entry.calibrated(),
        missing: match entry.missing {
            Missing::None | Missing::Read(Status::Measured) => QualityMissing::None,
            Missing::Read(Status::Idle) => QualityMissing::Idle,
            Missing::Read(Status::Partial) => QualityMissing::Partial,
            Missing::Read(Status::Unsupported) => QualityMissing::Unsupported,
            Missing::Read(Status::ShortRead) => QualityMissing::ShortRead,
            Missing::Read(Status::Unavailable) => QualityMissing::Unavailable,
            Missing::Read(Status::Limit) => QualityMissing::Limit,
            Missing::Read(Status::Rebased) => QualityMissing::Rebased,
            Missing::Read(Status::Reset) => QualityMissing::Reset,
            Missing::Read(Status::Inconsistent) => QualityMissing::Inconsistent,
            Missing::NonTcp => QualityMissing::NonTcp,
            Missing::Unobserved => QualityMissing::Unobserved,
            Missing::Shared => QualityMissing::Shared,
            Missing::Uncalibrated => QualityMissing::Uncalibrated,
        },
    }
}
