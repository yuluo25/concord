use std::io;

use concord_platform::TcpInfo;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Status {
    Measured,
    Idle,
    Partial,
    Unsupported,
    ShortRead,
    Unavailable,
    Limit,
    Rebased,
    Reset,
    Inconsistent,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Delta {
    pub sent_bytes: Option<u64>,
    pub retransmitted_bytes: Option<u64>,
    pub retransmitted_segments: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Reading {
    pub status: Status,
    pub raw: Option<TcpInfo>,
    pub delta: Delta,
    pub final_sample: bool,
}

impl Reading {
    pub(super) fn for_recording(mut self, previous: Option<TcpInfo>) -> Self {
        // An older kernel may expose a smoothed RTT but no send count. Polling an
        // unchanged socket must not give one stale value more statistical weight.
        if self.status == Status::Partial && self.delta.sent_bytes.is_none() && self.raw == previous
        {
            self.raw = None;
        }
        self
    }

    pub(super) fn missing(status: Status) -> Self {
        Self {
            status,
            raw: None,
            delta: Delta::default(),
            final_sample: false,
        }
    }

    pub(super) fn next(previous: &mut Option<TcpInfo>, result: io::Result<TcpInfo>) -> Self {
        let info = match result {
            Ok(info) => info,
            Err(error) => {
                *previous = None;
                return Self::missing(match error.kind() {
                    io::ErrorKind::Unsupported => Status::Unsupported,
                    io::ErrorKind::InvalidData => Status::ShortRead,
                    _ => Status::Unavailable,
                });
            }
        };
        let mut reading = Self {
            raw: Some(info),
            ..Self::missing(Status::Rebased)
        };
        let Some(last) = previous.replace(info) else {
            return reading;
        };
        let Some(delta) = Delta::between(last, info) else {
            reading.status = Status::Reset;
            return reading;
        };
        reading.status = match (delta.sent_bytes, delta.retransmitted_bytes) {
            (Some(sent), Some(resent)) if resent > sent => Status::Inconsistent,
            (Some(0), Some(0)) => Status::Idle,
            (Some(_), Some(_)) => Status::Measured,
            _ => Status::Partial,
        };
        reading.delta = delta;
        reading
    }
}

impl Delta {
    fn between(last: TcpInfo, now: TcpInfo) -> Option<Self> {
        fn diff(old: Option<u64>, new: Option<u64>) -> Option<Option<u64>> {
            match (old, new) {
                (Some(a), Some(b)) => b.checked_sub(a).map(Some),
                _ => Some(None),
            }
        }
        Some(Self {
            sent_bytes: diff(last.sent_bytes, now.sent_bytes)?,
            retransmitted_bytes: diff(last.retransmitted_bytes, now.retransmitted_bytes)?,
            retransmitted_segments: diff(last.retransmitted_segments, now.retransmitted_segments)?,
        })
    }
}
