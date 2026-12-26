use std::num::NonZeroUsize;

use concord_engine::quality::Settings;
use concord_proto::types::{Empty, QualityAckParams, QualityBatch, QualityConfigureParams};
use concord_proto::{ApiError, MAX_BATCH_BYTES};

use super::{Control, core_error};
use crate::convert::{QualityWire, quality_batch};

const CAPACITY: usize = 4096;

impl Control {
    fn require_quality_host(&self, method: &str) -> Result<(), ApiError> {
        self.host_owned()
            .then_some(())
            .ok_or_else(|| ApiError::unsupported_method(method))
    }

    pub(super) async fn quality_configure(
        &self,
        params: QualityConfigureParams,
    ) -> Result<Empty, ApiError> {
        self.require_quality_host("quality.configure")?;
        if params.enabled {
            let settings = settings(params)?;
            self.engine
                .configure_quality(
                    settings,
                    NonZeroUsize::new(CAPACITY).expect("positive capacity"),
                )
                .map_err(core_error)?;
        } else {
            self.engine.stop_quality();
        }
        Ok(Empty {})
    }

    pub(super) async fn quality_take(
        &self,
        _params: Empty,
        room: usize,
    ) -> Result<QualityBatch, ApiError> {
        self.require_quality_host("quality.take")?;
        let room = room.min(MAX_BATCH_BYTES as usize);
        let batch = self
            .engine
            .take_quality(room, &QualityWire)
            .ok_or_else(|| ApiError::payload_too_large(room as u64))?;
        Ok(quality_batch(&batch))
    }

    pub(super) async fn quality_ack(&self, params: QualityAckParams) -> Result<Empty, ApiError> {
        self.require_quality_host("quality.ack")?;
        self.engine.ack_quality(params.id);
        Ok(Empty {})
    }
}

fn settings(params: QualityConfigureParams) -> Result<Settings, ApiError> {
    let raw = params.key.as_deref().unwrap_or_default();
    let invalid_key = || ApiError::invalid_field("key", "expected a local 32-byte hex key");
    if raw.len() != 64 || !raw.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(invalid_key());
    }
    let mut key = [0; 32];
    for (i, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&raw[i * 2..][..2], 16).map_err(|_| invalid_key())?;
    }
    let mut service = params.service.unwrap_or_default();
    if !service.is_empty() {
        if service.ends_with('.') {
            service.pop();
        }
        if service.len() > 253
            || service.parse::<std::net::IpAddr>().is_ok()
            || !service.split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'-')
            })
        {
            return Err(ApiError::invalid_field("service", "expected a DNS name"));
        }
        service.make_ascii_lowercase();
    }
    let app = params.app.unwrap_or_default();
    let scope = params.scope.unwrap_or_default();
    for (name, field) in [("app", &app), ("scope", &scope)] {
        if field.len() > MAX_BATCH_BYTES as usize || field.contains(char::is_control) {
            return Err(ApiError::invalid_field(name, "invalid quality filter"));
        }
    }
    Ok(Settings {
        key,
        scope,
        app,
        service,
    })
}
