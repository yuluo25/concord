use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct QualityConfigureParams {
    pub enabled: bool,
    /// Host-local random key, 64 hexadecimal characters, required to enable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
}

impl fmt::Debug for QualityConfigureParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QualityConfigureParams")
            .field("enabled", &self.enabled)
            .finish_non_exhaustive()
    }
}

dto! {
    pub struct QualityEntry {
        pub at: i64,
        pub node: String,
        #[serde(default)]
        pub lookup: String,
        /// A display name of at most 255 bytes, falling back to the transport kind.
        pub label: String,
        pub direct: bool,
        pub shared: bool,
        pub peer: String,
        pub app: bool,
        pub service: bool,
        pub attempts: u64,
        pub attempt_failures: u64,
        pub established: u64,
        pub failed: u64,
        pub timeouts: u64,
        pub abnormal: u64,
        pub samples: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub rtt_us: Option<u64>,
        pub sent_bytes: u64,
        pub retransmitted_bytes: u64,
        pub calibrated: bool,
        pub missing: QualityMissing,
    }

    /// Single network epoch. A nonempty batch repeats until quality.ack names its id.
    /// Up to 4096 active sockets and 4096 queued groups per collection buffer.
    pub struct QualityBatch {
        pub enabled: bool,
        pub id: u64,
        pub epoch: String,
        pub network_changed: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub network_at: Option<i64>,
        pub dropped: u64,
        pub more: bool,
        pub entries: Vec<QualityEntry>,
    }

    pub struct QualityAckParams {
        pub id: u64,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum QualityMissing {
    #[serde(rename = "")]
    None,
    Idle,
    Partial,
    Unsupported,
    ShortRead,
    Unavailable,
    Limit,
    Rebased,
    Reset,
    Inconsistent,
    NonTcp,
    Unobserved,
    Shared,
    Uncalibrated,
}
