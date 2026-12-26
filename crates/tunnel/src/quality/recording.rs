use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use aws_lc_rs::hmac;
use concord_common::OutboundInfo;
use concord_common::sync::lock;

use super::{Node, Observation};
use crate::flow::FlowState;

mod ledger;
pub use ledger::{Batch, Entry, Measure, Missing};
use ledger::{Delivery, Live};

#[cfg(test)]
mod tests;

#[derive(PartialEq, Eq)]
pub struct Settings {
    pub key: [u8; 32],
    pub scope: String,
    pub app: String,
    pub service: String,
}

#[derive(Clone, Copy, Debug, Default, Hash, PartialEq, Eq)]
pub(super) struct Matches {
    app: bool,
    service: bool,
}

impl Settings {
    pub(super) fn matches(&self, flow: &FlowState) -> Matches {
        let app = !self.app.is_empty()
            && flow.process.as_ref().is_some_and(|p| {
                p.name.eq_ignore_ascii_case(&self.app)
                    || p.path.eq_ignore_ascii_case(&self.app)
                    || p.path
                        .rsplit(['/', '\\'])
                        .next()
                        .is_some_and(|n| n.eq_ignore_ascii_case(&self.app))
            });
        let service = !self.service.is_empty()
            && flow
                .sniff_host
                .as_ref()
                .or(flow.host.as_ref())
                .is_some_and(|host| {
                    let host = host.trim_end_matches('.');
                    host.len()
                        .checked_sub(self.service.len())
                        .is_some_and(|at| {
                            (at == 0 || host.as_bytes()[at - 1] == b'.')
                                && host.get(at..).is_some_and(|suffix| {
                                    suffix.eq_ignore_ascii_case(&self.service)
                                })
                        })
                });
        Matches { app, service }
    }
}

pub(super) struct Recorder {
    pub settings: Settings,
    key: hmac::Key,
    capacity: usize,
    live: Mutex<Live>,
    delivery: Mutex<Delivery>,
}

impl Recorder {
    pub fn new(settings: Settings, capacity: NonZeroUsize) -> Self {
        let key = hmac::Key::new(hmac::HMAC_SHA256, &settings.key);
        let scope = hmac::sign(&key, settings.scope.as_bytes());
        Self {
            settings,
            key: hmac::Key::new(hmac::HMAC_SHA256, scope.as_ref()),
            capacity: capacity.get(),
            live: Mutex::default(),
            delivery: Mutex::default(),
        }
    }

    pub fn start_period(&self, epoch: u64) {
        lock(&self.live).start(epoch, millis(), self.capacity);
    }

    pub fn identify(&self, epoch: u64, node: Node, info: &OutboundInfo, provider: Option<&str>) {
        let mut live = lock(&self.live);
        if !live.current(epoch) || live.knows(node.id) {
            return;
        }
        let id = self.token(&[
            b"node",
            provider.unwrap_or_default().as_bytes(),
            info.name.as_bytes(),
            info.addr.as_bytes(),
            info.kind.wire_name().as_bytes(),
        ]);
        let lookup = self.token(&[b"lookup", info.name.as_bytes()]);
        live.name(node.id, id, lookup, safe_label(info), self.capacity);
    }

    pub fn peer(&self, entry: Node, addr: SocketAddr) -> Option<u64> {
        if entry.kind.is_direct() {
            return None;
        }
        let ip = addr.ip().to_canonical();
        let port = addr.port().to_be_bytes();
        Some(match ip {
            std::net::IpAddr::V4(ip) => self.token(&[b"peer", &ip.octets(), &port]),
            std::net::IpAddr::V6(ip) => self.token(&[b"peer", &ip.octets(), &port]),
        })
    }

    fn token(&self, parts: &[&[u8]]) -> u64 {
        let mut ctx = hmac::Context::with_key(&self.key);
        for field in parts {
            ctx.update(&(field.len() as u64).to_be_bytes());
            ctx.update(field);
        }
        let tag = ctx.sign();
        u64::from_be_bytes(tag.as_ref()[..8].try_into().expect("SHA256 tag"))
    }

    pub fn observe(&self, epoch: u64, event: Observation, matches: Matches) {
        let mut live = lock(&self.live);
        if live.current(epoch) {
            live.observe(event, matches, millis(), self.capacity);
        }
    }

    pub fn take(
        &self,
        room: usize,
        wire: &dyn Measure,
        sample: impl FnOnce(),
    ) -> Option<Arc<Batch>> {
        let mut delivery = lock(&self.delivery);
        if let Some(held) = &delivery.held {
            return (wire.batch(held) <= room).then(|| held.clone());
        }
        if delivery.buffer.is_empty() {
            sample();
            // Move the queue out before measuring JSON. Dial and close never wait on serialization.
            let mut live = lock(&self.live);
            std::mem::swap(&mut delivery.buffer, &mut live.buffer);
        }
        let batch = delivery.next(room, wire, &self.live)?;
        let batch = Arc::new(batch);
        if batch.id != 0 {
            delivery.held = Some(batch.clone());
        }
        Some(batch)
    }

    pub fn ack(&self, id: u64) {
        let mut delivery = lock(&self.delivery);
        if delivery.held.as_ref().is_some_and(|b| b.id == id) {
            delivery.held = None;
        }
    }
}

fn millis() -> i64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

fn safe_label(info: &OutboundInfo) -> Arc<str> {
    let name = info.name.trim();
    if name.is_empty()
        || name.len() > 255
        || name.contains(char::is_control)
        || name.contains(['@', '/', '\\', ':', '=', '?', '。', '．', '｡'])
        || name
            .split(|c: char| !(c.is_alphanumeric() || c == '.'))
            .any(|part| {
                let word = part.trim_matches('.');
                word.split_once('.').is_some_and(|(whole, fraction)| {
                    // Retain common rate multipliers, never an endpoint embedded in a label.
                    let fraction = fraction.strip_suffix(['x', 'X', '倍']).unwrap_or(fraction);
                    fraction.is_empty()
                        || !whole.bytes().all(|c| c.is_ascii_digit())
                        || !fraction.bytes().all(|c| c.is_ascii_digit())
                })
            })
    {
        return Arc::from(info.kind.wire_name());
    }
    if name.len() == info.name.len() {
        info.name.clone()
    } else {
        Arc::from(name)
    }
}
