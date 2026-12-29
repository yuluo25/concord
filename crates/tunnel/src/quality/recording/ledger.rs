use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use concord_common::sync::lock;
use concord_common::{EndReason, FailureKind};

use super::Matches;
use crate::quality::{CALIBRATED, Coverage, Node, Observation, Status};

pub trait Measure {
    fn batch(&self, batch: &Batch) -> usize;
    fn entry(&self, entry: &Entry) -> usize;
}

#[derive(Default)]
pub struct Batch {
    pub id: u64,
    pub epoch: Option<u64>,
    pub network_at: Option<i64>,
    pub dropped: u64,
    pub more: bool,
    pub entries: Vec<Entry>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Missing {
    None,
    Read(Status),
    NonTcp,
    Unobserved,
    Shared,
    Uncalibrated,
}

pub struct Entry {
    pub at: i64,
    pub node: u64,
    pub lookup: u64,
    pub label: Arc<str>,
    pub direct: bool,
    pub shared: bool,
    pub peer: Option<u64>,
    pub app: bool,
    pub service: bool,
    pub attempts: u64,
    pub attempt_failures: u64,
    pub established: u64,
    pub failed: u64,
    pub timeouts: u64,
    pub abnormal: u64,
    pub samples: u64,
    total_rtt_us: u128,
    pub sent_bytes: u64,
    pub retransmitted_bytes: u64,
    pub missing: Missing,
    observations: u64,
}

impl Entry {
    pub fn rtt_us(&self) -> Option<u64> {
        self.total_rtt_us
            .checked_div(self.samples.into())
            .map(|avg| avg as u64)
    }

    pub fn calibrated(&self) -> bool {
        self.sent_bytes > 0 && self.missing == Missing::None && !self.shared
    }

    fn new(at: i64, group: Group, identity: &Identity) -> Self {
        Self {
            at,
            node: group.node,
            lookup: identity.lookup,
            label: identity.label.clone(),
            direct: group.direct,
            shared: group.shared,
            peer: group.peer,
            app: group.matches.app,
            service: group.matches.service,
            attempts: 0,
            attempt_failures: 0,
            established: 0,
            failed: 0,
            timeouts: 0,
            abnormal: 0,
            samples: 0,
            total_rtt_us: 0,
            sent_bytes: 0,
            retransmitted_bytes: 0,
            missing: group.missing,
            observations: 0,
        }
    }

    fn add(&mut self, event: Observation) {
        self.observations += 1;
        match event {
            Observation::Attempt { failure, .. } => {
                self.attempts += 1;
                self.attempt_failures += u64::from(failure.is_some());
            }
            Observation::Established { .. } => self.established += 1,
            Observation::Failed { reason, .. } => {
                self.failed += 1;
                self.timeouts += u64::from(reason == FailureKind::Timeout);
            }
            Observation::Ended { reason, .. } => {
                self.abnormal += 1;
                self.timeouts += u64::from(reason == EndReason::Timeout);
            }
            Observation::Tcp { reading, .. } => {
                if matches!(
                    reading.status,
                    Status::Measured | Status::Partial | Status::Inconsistent
                ) && reading.delta.sent_bytes != Some(0)
                    && let Some(rtt) = reading.raw.and_then(|raw| raw.rtt)
                {
                    self.samples += 1;
                    self.total_rtt_us += rtt.as_micros();
                }
                if matches!(reading.status, Status::Measured | Status::Inconsistent)
                    && let (Some(sent), Some(resent)) =
                        (reading.delta.sent_bytes, reading.delta.retransmitted_bytes)
                {
                    self.sent_bytes = self.sent_bytes.saturating_add(sent);
                    self.retransmitted_bytes = self.retransmitted_bytes.saturating_add(resent);
                }
            }
            Observation::Aborted { .. } => {}
        }
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct Group {
    node: u64,
    direct: bool,
    shared: bool,
    peer: Option<u64>,
    matches: Matches,
    missing: Missing,
}

impl Group {
    fn of(event: Observation, matches: Matches) -> Option<Self> {
        let (node, missing) = match event {
            Observation::Attempt {
                exit,
                local_exhaustion: false,
                ..
            }
            | Observation::Failed {
                exit: Some(exit), ..
            }
            | Observation::Ended {
                exit,
                reason: EndReason::Timeout | EndReason::Error | EndReason::Reset,
                ..
            } => (exit, Missing::None),
            Observation::Established { exit, coverage, .. } => (
                exit,
                match coverage {
                    Coverage::Tcp => Missing::None,
                    Coverage::NonTcp => Missing::NonTcp,
                    Coverage::Unobserved => Missing::Unobserved,
                    Coverage::Shared => Missing::Shared,
                },
            ),
            Observation::Tcp {
                entry,
                peer,
                owner,
                reading,
                ..
            } => {
                let shared = owner.is_none();
                let missing = match reading.status {
                    Status::Measured if shared => Missing::Shared,
                    Status::Measured if !CALIBRATED => Missing::Uncalibrated,
                    Status::Measured => Missing::None,
                    other => Missing::Read(other),
                };
                return Some(Self {
                    peer,
                    shared,
                    matches: if shared { Matches::default() } else { matches },
                    ..Self::new(entry, matches, missing)
                });
            }
            _ => return None,
        };
        Some(Self::new(node, matches, missing))
    }

    fn new(node: Node, matches: Matches, missing: Missing) -> Self {
        Self {
            node: node.id,
            direct: node.kind.is_direct(),
            shared: false,
            peer: None,
            matches,
            missing,
        }
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct Period {
    epoch: u64,
    network_at: Option<i64>,
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct Key {
    period: Period,
    at: i64,
    group: Option<Group>,
}

#[derive(Default)]
pub(super) struct Live {
    period: Option<Period>,
    identities: HashMap<u64, Identity>,
    identity_order: VecDeque<u64>,
    pub(super) buffer: Queue,
}

struct Identity {
    node: u64,
    lookup: u64,
    label: Arc<str>,
}

impl Live {
    pub(super) fn current(&self, epoch: u64) -> bool {
        self.period.is_some_and(|p| p.epoch == epoch)
    }

    pub(super) fn start(&mut self, epoch: u64, at: i64, capacity: usize) {
        let period = Period {
            epoch,
            network_at: self.period.map(|_| at),
        };
        self.period = Some(period);
        self.identities.clear();
        self.identity_order.clear();
        if period.network_at.is_some() {
            self.buffer.push(
                Key {
                    period,
                    at,
                    group: None,
                },
                capacity,
            );
        }
    }

    pub(super) fn knows(&self, ephemeral: u64) -> bool {
        self.identities.contains_key(&ephemeral)
    }

    pub(super) fn name(
        &mut self,
        ephemeral: u64,
        node: u64,
        lookup: u64,
        label: Arc<str>,
        capacity: usize,
    ) {
        if self.identity_order.len() == capacity
            && let Some(oldest) = self.identity_order.pop_front()
        {
            self.identities.remove(&oldest);
        }
        self.identity_order.push_back(ephemeral);
        self.identities.insert(
            ephemeral,
            Identity {
                node,
                lookup,
                label,
            },
        );
    }

    pub(super) fn observe(
        &mut self,
        event: Observation,
        matches: Matches,
        now: i64,
        capacity: usize,
    ) {
        let Some(mut group) = Group::of(event, matches) else {
            return;
        };
        let Some(period) = self.period else { return };
        let Some(identity) = self.identities.get(&group.node) else {
            self.buffer.dropped += 1;
            return;
        };
        group.node = identity.node;
        let at = now - now.rem_euclid(1000);
        let key = Key {
            period,
            at,
            group: Some(group),
        };
        if let Some(entry) = self.buffer.entries.get_mut(&key) {
            entry.add(event);
            return;
        }
        let mut entry = Entry::new(at, group, identity);
        entry.add(event);
        self.buffer.push(key, capacity);
        self.buffer.entries.insert(key, entry);
    }
}

#[derive(Default)]
pub(super) struct Queue {
    order: VecDeque<Key>,
    entries: HashMap<Key, Entry>,
    dropped: u64,
}

impl Queue {
    pub(super) fn is_empty(&self) -> bool {
        self.order.is_empty() && self.dropped == 0
    }

    fn push(&mut self, key: Key, capacity: usize) {
        if self.order.len() == capacity
            && let Some(old) = self.order.pop_front()
        {
            self.dropped += self
                .entries
                .remove(&old)
                .map_or(1, |entry| entry.observations);
        }
        self.order.push_back(key);
    }
}

#[derive(Default)]
pub(super) struct Delivery {
    pub(super) buffer: Queue,
    pub(super) held: Option<Arc<Batch>>,
    last_epoch: Option<u64>,
}

impl Delivery {
    pub(super) fn next(
        &mut self,
        room: usize,
        wire: &dyn Measure,
        live: &Mutex<Live>,
    ) -> Option<Batch> {
        let backlog = &mut self.buffer;
        let period = backlog
            .order
            .front()
            .map(|key| key.period)
            .or_else(|| lock(live).period)?;
        let mut batch = Batch {
            id: if backlog.is_empty() {
                0
            } else {
                (rand::random::<u64>() >> 11).max(1)
            },
            epoch: Some(period.epoch),
            network_at: period
                .network_at
                .filter(|_| self.last_epoch != Some(period.epoch)),
            dropped: backlog.dropped,
            ..Batch::default()
        };
        let mut available = room.checked_sub(wire.batch(&batch))?;
        let mut consumed = false;
        while let Some(&key) = backlog.order.front() {
            if key.period != period {
                break;
            }
            if let Some(row) = backlog.entries.get(&key) {
                let needed = wire
                    .entry(row)
                    .saturating_add(usize::from(!batch.entries.is_empty()));
                if needed > available {
                    if !consumed {
                        return None;
                    }
                    break;
                }
                available -= needed;
                batch.entries.push(backlog.entries.remove(&key)?);
            }
            consumed = true;
            backlog.order.pop_front();
        }
        backlog.dropped = 0;
        batch.more = !backlog.is_empty() || !lock(live).buffer.is_empty();
        self.last_epoch = Some(period.epoch);
        Some(batch)
    }
}
