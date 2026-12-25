use std::collections::HashMap;
use std::time::Duration;

use super::{Node, Observation, Reading, Snapshot, Status};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Source {
    User,
    /// A pool may also carry probes. Keep it separate even when a user opened it.
    SharedOrMixed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Summary {
    pub entry: Node,
    pub peer: Option<u64>,
    pub source: Source,
    pub readings: usize,
    pub paired_intervals: usize,
    pub sent_bytes: u128,
    pub retransmitted_bytes: u128,
    pub latest_rtt: Option<Duration>,
}

impl Snapshot {
    /// Counts retained intervals once. Overlapping snapshots must not be added together.
    pub fn summaries(&self) -> Vec<Summary> {
        let mut indexes = HashMap::new();
        let mut summaries = Vec::new();
        for event in &self.events {
            let Observation::Tcp {
                entry,
                peer,
                owner,
                reading,
                ..
            } = event.observation
            else {
                continue;
            };
            let source = if owner.is_some() {
                Source::User
            } else {
                Source::SharedOrMixed
            };
            let index = *indexes.entry((entry, peer, source)).or_insert_with(|| {
                let index = summaries.len();
                summaries.push(Summary {
                    entry,
                    peer,
                    source,
                    readings: 0,
                    paired_intervals: 0,
                    sent_bytes: 0,
                    retransmitted_bytes: 0,
                    latest_rtt: None,
                });
                index
            });
            summaries[index].add(reading);
        }
        summaries
    }
}

impl Summary {
    fn add(&mut self, reading: Reading) {
        self.readings += 1;
        if let Some(rtt) = reading.raw.and_then(|info| info.rtt) {
            self.latest_rtt = Some(rtt);
        }
        if reading.status == Status::Measured
            && let (Some(sent), Some(resent)) =
                (reading.delta.sent_bytes, reading.delta.retransmitted_bytes)
        {
            self.paired_intervals += 1;
            self.sent_bytes += u128::from(sent);
            self.retransmitted_bytes += u128::from(resent);
        }
    }

    /// Fraction of sender bytes reported as retransmitted on kernels calibrated with packet traces.
    pub fn retransmitted_fraction(&self) -> Option<f64> {
        if cfg!(any(target_os = "linux", target_os = "android"))
            && self.source == Source::User
            && self.sent_bytes > 0
        {
            Some(self.retransmitted_bytes as f64 / self.sent_bytes as f64)
        } else {
            None
        }
    }
}
