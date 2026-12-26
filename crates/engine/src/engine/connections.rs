use std::sync::Arc;

use concord_common::ConnRecord;
use concord_common::sync::lock;

use super::Engine;
use crate::quality;
use crate::usage::{UsageBatch, UsageMeasure};

impl Engine {
    /// `capacity` limits live observations and retained events independently.
    pub fn start_quality(&self, capacity: std::num::NonZeroUsize) {
        let Ok(ticket) = self.life_ticket() else {
            return;
        };
        let _guard = lock(&self.quality_control);
        if self.lifetime.still(ticket).is_ok() {
            self.table.start_quality(capacity);
        }
    }

    pub fn stop_quality(&self) {
        let _guard = lock(&self.quality_control);
        self.table.stop_quality();
    }

    pub fn quality_snapshot(&self) -> Option<crate::quality::Snapshot> {
        self.table.quality_snapshot()
    }

    pub fn configure_quality(
        &self,
        settings: quality::Settings,
        capacity: std::num::NonZeroUsize,
    ) -> Result<(), crate::Failure> {
        let ticket = self.life_ticket()?;
        let _guard = lock(&self.quality_control);
        self.lifetime.still(ticket)?;
        self.table.configure_quality(settings, capacity);
        Ok(())
    }

    pub fn take_quality(
        &self,
        room: usize,
        wire: &dyn quality::Measure,
    ) -> Option<Arc<quality::Batch>> {
        let _guard = lock(&self.quality_control);
        self.table.take_quality(room, wire)
    }

    pub fn ack_quality(&self, id: u64) {
        let _guard = lock(&self.quality_control);
        self.table.ack_quality(id);
    }

    pub fn traffic_now(&self, only_proxy: bool) -> (i64, i64) {
        as_signed(self.table.now(only_proxy))
    }

    pub fn traffic_total(&self, only_proxy: bool) -> (i64, i64) {
        as_signed(self.table.total(only_proxy))
    }

    pub fn traffic_reset(&self) {
        self.table.reset();
    }

    pub fn usage_take(&self, room: usize, wire: &dyn UsageMeasure) -> Option<Arc<UsageBatch>> {
        self.usage.take(&self.table, &self.own, room, wire)
    }

    pub fn usage_ack(&self, id: u64) {
        self.usage.ack(id);
    }

    pub fn usage_stop(&self) {
        self.usage.stop(&self.table);
    }

    pub fn connections(&self) -> Vec<Arc<ConnRecord>> {
        self.table.snapshot()
    }

    pub fn connection_id(&self, seq: u64) -> Option<String> {
        self.table.id_of(seq)
    }

    pub fn close_connections_by_seq(&self, seqs: &[u64]) {
        self.table.close_seqs(seqs);
    }

    pub fn close_all_connections(&self) {
        self.table.close_all();
    }
}

fn as_signed((up, down): (u64, u64)) -> (i64, i64) {
    (
        i64::try_from(up).unwrap_or(i64::MAX),
        i64::try_from(down).unwrap_or(i64::MAX),
    )
}
