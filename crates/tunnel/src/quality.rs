use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime};

use arc_swap::ArcSwapOption;
use concord_common::outbound::TcpObserver;
use concord_common::sync::lock;
use concord_common::{
    EndReason, FailureKind, InboundInfo, InboundKind, OutboundInfo, OutboundKind,
};
use concord_platform::{Platform, TcpInfo, tcp_info};
use tokio::net::TcpStream;

use crate::runtime::Runtime;

mod flow;
pub(crate) use flow::{Flow, start_attempt};
mod recording;
pub use recording::{Batch, Entry, Measure, Missing, Settings};
use recording::{Matches, Recorder};
mod probe;
pub use probe::{ProbePath, ProbeSample};
mod sample;
mod summary;
pub use sample::{Delta, Reading, Status};
pub use summary::{Source, Summary};

const CALIBRATED: bool = cfg!(any(target_os = "linux", target_os = "android"));

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Node {
    pub config: u64,
    pub provider: Option<u64>,
    pub id: u64,
    pub kind: OutboundKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Coverage {
    Tcp,
    Shared,
    NonTcp,
    Unobserved,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Observation {
    Attempt {
        flow: u64,
        number: u32,
        inbound: InboundKind,
        route: u64,
        via: Option<Node>,
        exit: Node,
        elapsed: Duration,
        failure: Option<FailureKind>,
        local_exhaustion: bool,
    },
    Aborted {
        flow: u64,
        number: u32,
        exit: Option<Node>,
        via: Option<Node>,
        reason: EndReason,
    },
    Established {
        flow: u64,
        exit: Node,
        coverage: Coverage,
    },
    Failed {
        flow: u64,
        exit: Option<Node>,
        reason: FailureKind,
    },
    Ended {
        flow: u64,
        exit: Node,
        reason: EndReason,
    },
    Tcp {
        socket: u64,
        entry: Node,
        peer: Option<u64>,
        ipv6: Option<bool>,
        /// A pooled transport belongs to its entry, never to the stream that opened it.
        owner: Option<(u64, u32)>,
        reading: Reading,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Event {
    pub sequence: u64,
    pub elapsed: Duration,
    pub observation: Observation,
}

#[derive(Clone, Debug)]
pub struct Snapshot {
    pub run: u64,
    pub started: SystemTime,
    pub elapsed: Duration,
    pub active: usize,
    pub dropped: u64,
    pub events: Vec<Event>,
}

#[derive(Default)]
pub(crate) struct Monitor {
    session: ArcSwapOption<Session>,
}

impl crate::ConnTable {
    pub fn start_quality(&self, capacity: NonZeroUsize) {
        self.quality.start(capacity);
    }

    pub fn stop_quality(&self) {
        self.quality.stop();
    }

    pub fn quality_snapshot(&self) -> Option<Snapshot> {
        self.quality.snapshot()
    }

    pub fn quality_network_changed(&self) {
        self.quality.network_changed();
    }

    pub fn configure_quality(&self, settings: Settings, capacity: NonZeroUsize) {
        self.quality.configure(settings, capacity);
    }

    pub fn take_quality(&self, room: usize, wire: &dyn Measure) -> Option<Arc<Batch>> {
        if let Some(session) = self.quality.session.load_full()
            && let Some(recorder) = &session.recorder
        {
            return recorder.take(room, wire, || session.sample());
        }
        let empty = Batch::default();
        (wire.batch(&empty) <= room).then(|| Arc::new(empty))
    }

    pub fn ack_quality(&self, id: u64) {
        if let Some(session) = self.quality.session.load().as_ref()
            && let Some(recorder) = &session.recorder
        {
            recorder.ack(id);
        }
    }
}

impl Monitor {
    pub(crate) fn start(&self, capacity: NonZeroUsize) {
        self.replace(Some(Session::new(capacity)));
    }

    pub(crate) fn stop(&self) {
        self.replace(None);
    }

    fn configure(&self, settings: Settings, capacity: NonZeroUsize) {
        if let Some(session) = self.session.load().as_ref()
            && let Some(recorder) = &session.recorder
            && recorder.settings == settings
            && session.capacity == capacity
        {
            return;
        }
        let recorder = Recorder::new(settings, capacity);
        let next = Session::with_recorder(capacity, Some(Arc::new(recorder)));
        self.replace(Some(next));
    }

    pub(crate) fn network_changed(&self) {
        self.session.rcu(|active| {
            active.as_ref().map(|s| {
                s.retire(s.recorder.is_some());
                Session::with_recorder(s.capacity, s.recorder.clone())
            })
        });
    }

    fn replace(&self, next: Option<Arc<Session>>) {
        if let Some(previous) = self.session.swap(next) {
            previous.retire(false);
        }
    }

    pub(crate) fn snapshot(&self) -> Option<Snapshot> {
        let session = self.session.load_full()?;
        let snapshot = session.snapshot();
        self.session
            .load()
            .as_ref()
            .filter(|current| Arc::ptr_eq(current, &session))
            .map(|_| snapshot)
    }

    pub(crate) fn flow(
        &self,
        runtime: &Runtime,
        inbound: &InboundInfo,
        source: Source,
    ) -> Option<Arc<Flow>> {
        if inbound.kind == InboundKind::Inner || inbound.host {
            return None;
        }
        let active = self.session.load();
        let session = active.as_ref()?;
        let config = session
            .hash
            .hash_one(runtime.quality_id.get_or_init(rand::random));
        Some(Flow::new(session, config, inbound.kind, source))
    }
}

#[derive(Default)]
struct Journal {
    dropped: u64,
    events: VecDeque<Event>,
}

type Slot = Mutex<Option<Open>>;

#[derive(Default)]
struct Registry {
    retired: bool,
    sockets: HashMap<u64, Arc<Slot>>,
}

struct Session {
    run: u64,
    started: SystemTime,
    origin: Instant,
    hash: RandomState,
    capacity: NonZeroUsize,
    fd_ceiling: Option<u64>,
    ids: AtomicU64,
    active: Mutex<Registry>,
    journal: Mutex<Journal>,
    recorder: Option<Arc<Recorder>>,
}

impl Session {
    fn new(capacity: NonZeroUsize) -> Arc<Self> {
        Self::with_recorder(capacity, None)
    }

    fn with_recorder(capacity: NonZeroUsize, recorder: Option<Arc<Recorder>>) -> Arc<Self> {
        let run = rand::random();
        if let Some(sink) = &recorder {
            sink.start_period(run);
        }
        Arc::new(Self {
            run,
            started: SystemTime::now(),
            origin: Instant::now(),
            hash: RandomState::new(),
            capacity,
            fd_ceiling: concord_platform::fd_pressure_ceiling(),
            ids: AtomicU64::new(1),
            active: Mutex::default(),
            journal: Mutex::default(),
            recorder,
        })
    }

    fn next_id(&self) -> u64 {
        self.ids.fetch_add(1, Ordering::Relaxed)
    }

    fn node(&self, config: u64, info: &OutboundInfo, provider: Option<&str>) -> Node {
        let provider = provider
            .filter(|p| !p.is_empty())
            .or(info.provider.as_deref());
        let node = Node {
            config,
            provider: provider.map(|p| self.hash.hash_one(p)),
            id: self
                .hash
                .hash_one((provider, &info.name, &info.addr, info.kind)),
            kind: info.kind,
        };
        if let Some(recorder) = &self.recorder {
            recorder.identify(self.run, node, info, provider);
        }
        node
    }

    fn record(&self, observation: Observation, matches: Matches) {
        if let Some(recorder) = &self.recorder {
            recorder.observe(self.run, observation, matches);
            return;
        }
        let mut journal = lock(&self.journal);
        if journal.events.len() == self.capacity.get() {
            journal.events.pop_front();
            journal.dropped += 1;
        }
        let sequence = journal.dropped + journal.events.len() as u64 + 1;
        journal.events.push_back(Event {
            sequence,
            elapsed: self.origin.elapsed(),
            observation,
        });
    }

    fn retire(&self, final_sample: bool) {
        let sockets = {
            let mut active = lock(&self.active);
            active.retired = true;
            std::mem::take(&mut active.sockets)
        };
        // The last stream guard and a network change must claim the same slot.
        for slot in sockets.into_values() {
            if let Some(open) = lock(&slot).take()
                && final_sample
            {
                open.finish(self);
            }
        }
    }

    fn sample(&self) {
        let slots: Vec<_> = lock(&self.active).sockets.values().cloned().collect();
        for slot in &slots {
            if let Some(open) = lock(slot).as_mut()
                && open.due()
            {
                let reading = open.read(self, false);
                open.endpoint.report(self, reading);
            }
        }
    }

    fn snapshot(&self) -> Snapshot {
        self.sample();
        let journal = lock(&self.journal);
        let active = lock(&self.active).sockets.len();
        Snapshot {
            run: self.run,
            started: self.started,
            elapsed: self.origin.elapsed(),
            active,
            dropped: journal.dropped,
            events: journal.events.iter().copied().collect(),
        }
    }
}

#[derive(Clone)]
struct Observer {
    session: Weak<Session>,
    platform: Weak<dyn Platform>,
    entry: Node,
    owner: Option<(u64, u32)>,
    flow: Weak<Flow>,
    number: u32,
}

impl Observer {
    fn for_node(self) -> Option<Arc<dyn TcpObserver>> {
        match self.entry.kind {
            OutboundKind::Hysteria
            | OutboundKind::Hysteria2
            | OutboundKind::Tuic
            | OutboundKind::ShadowQuic
            | OutboundKind::WireGuard => {
                self.set_coverage(Coverage::NonTcp);
                None
            }
            OutboundKind::AnyTls
            | OutboundKind::Ssh
            | OutboundKind::Naive
            | OutboundKind::Mieru
            | OutboundKind::Masque
            | OutboundKind::OpenVpn
            | OutboundKind::EasyTier
            | OutboundKind::Tailscale => Some(self.shared()),
            _ => Some(Arc::new(self)),
        }
    }
}

impl TcpObserver for Observer {
    fn via(&self, info: &OutboundInfo, provider: Option<&str>) -> Option<Arc<dyn TcpObserver>> {
        let session = self.session.upgrade()?;
        if info.kind.is_direct() && !self.entry.kind.is_direct() {
            return Some(Arc::new(self.clone()));
        }
        let mut next = self.clone();
        next.entry = session.node(next.entry.config, info, provider);
        next.set_via();
        next.for_node()
    }

    fn shared(&self) -> Arc<dyn TcpObserver> {
        self.set_coverage(Coverage::Shared);
        Arc::new(Self {
            owner: None,
            ..self.clone()
        })
    }

    fn connected(
        &self,
        stream: &TcpStream,
        peer: Option<std::net::SocketAddr>,
    ) -> Option<Arc<dyn Send + Sync>> {
        let session = self.session.upgrade()?;
        if self.owner.is_none() && session.recorder.is_some() {
            return None;
        }
        let socket = session.next_id();
        let endpoint = Endpoint {
            socket,
            entry: self.entry,
            owner: self.owner,
            peer: peer.and_then(|addr| match &session.recorder {
                Some(recorder) => recorder.peer(self.entry, addr),
                None => Some(session.hash.hash_one(addr)),
            }),
            matches: self
                .owner
                .and_then(|_| self.flow.upgrade())
                .map_or_else(Matches::default, |flow| flow.matches()),
            ipv6: peer.map(|addr| addr.is_ipv6()),
        };
        let pressure = self.platform.upgrade()?.fd_pressure();
        let mut active = lock(&session.active);
        if active.retired {
            return None;
        }
        if active.sockets.len() >= session.capacity.get() || pressure {
            drop(active);
            endpoint.report(&session, Reading::missing(Status::Limit));
            return None;
        }
        let Ok(socket_copy) = concord_net::duplicate_tcp_std(stream) else {
            drop(active);
            endpoint.report(&session, Reading::missing(Status::Unavailable));
            return None;
        };
        // dup returns the lowest free descriptor. Leave the host's emergency reserve alone.
        if let Some(ceiling) = session.fd_ceiling
            && concord_platform::raw_socket_of(&socket_copy).0 as u64 >= ceiling
        {
            drop(socket_copy);
            drop(active);
            endpoint.report(&session, Reading::missing(Status::Limit));
            return None;
        }
        let open = Open {
            endpoint,
            socket: socket_copy,
            last: None,
            previous: Some(TcpInfo {
                sent_bytes: Some(0),
                retransmitted_bytes: Some(0),
                retransmitted_segments: Some(0),
                rtt: None,
            }),
        };
        let slot = Arc::new(Mutex::new(Some(open)));
        let ticket = Ticket {
            session: self.session.clone(),
            socket,
            slot: Arc::downgrade(&slot),
        };
        active.sockets.insert(socket, slot);
        drop(active);
        if self.owner.is_some() {
            self.set_coverage(Coverage::Tcp);
        }
        Some(Arc::new(ticket))
    }
}

struct Ticket {
    session: Weak<Session>,
    socket: u64,
    slot: Weak<Slot>,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let Some(session) = self.session.upgrade() else {
            return;
        };
        if let Some(slot) = self.slot.upgrade()
            && let Some(open) = lock(&slot).take()
        {
            open.finish(&session);
        }
        lock(&session.active).sockets.remove(&self.socket);
    }
}

struct Endpoint {
    socket: u64,
    entry: Node,
    peer: Option<u64>,
    ipv6: Option<bool>,
    owner: Option<(u64, u32)>,
    matches: Matches,
}

impl Endpoint {
    fn report(&self, session: &Session, reading: Reading) {
        session.record(
            Observation::Tcp {
                socket: self.socket,
                entry: self.entry,
                peer: self.peer,
                ipv6: self.ipv6,
                owner: self.owner,
                reading,
            },
            self.matches,
        );
    }
}

struct Open {
    endpoint: Endpoint,
    socket: std::net::TcpStream,
    last: Option<Instant>,
    previous: Option<TcpInfo>,
}

impl Open {
    fn finish(mut self, session: &Session) {
        let reading = self.read(session, true);
        drop(self.socket);
        self.endpoint.report(session, reading);
    }

    fn due(&self) -> bool {
        self.last
            .is_none_or(|t| t.elapsed() >= crate::table::REPORT_INTERVAL)
    }

    fn read(&mut self, session: &Session, final_sample: bool) -> Reading {
        let now = Instant::now();
        let previous = self.previous;
        let mut reading = Reading::next(&mut self.previous, tcp_info(&self.socket));
        reading.final_sample = final_sample;
        self.last = Some(now);
        if session.recorder.is_some() {
            reading.for_recording(previous)
        } else {
            reading
        }
    }
}

#[cfg(test)]
mod tests;
