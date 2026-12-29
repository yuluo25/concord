use super::*;
use crate::flow::FlowState;
use crate::route::Decision;

#[derive(Debug)]
pub(crate) struct Flow {
    session: Weak<Session>,
    config: u64,
    inbound: InboundKind,
    source: Source,
    matches: std::sync::OnceLock<Matches>,
    pub(super) id: u64,
    progress: Mutex<Progress>,
}

#[derive(Default, Debug, PartialEq, Eq)]
enum Stage {
    #[default]
    Idle,
    Dialing,
    Answering,
    Relaying,
}

#[derive(Default, Debug)]
struct Progress {
    number: u32,
    stage: Stage,
    exit: Option<Node>,
    via: Option<Node>,
    coverage: Option<Coverage>,
}

pub(crate) fn start_attempt(state: &mut FlowState, decision: &Decision) -> Option<Instant> {
    let flow = state.quality.as_ref()?;
    match decision.leaf.info().kind {
        OutboundKind::Reject
        | OutboundKind::RejectDrop
        | OutboundKind::Dns
        | OutboundKind::Pass
        | OutboundKind::PassRule
        | OutboundKind::Rematch => {
            state.quality = None;
            None
        }
        _ => {
            flow.matches.get_or_init(|| {
                flow.session
                    .upgrade()
                    .and_then(|session| {
                        session.recorder.as_ref().map(|r| r.settings.matches(state))
                    })
                    .unwrap_or_default()
            });
            Some(flow.attempt())
        }
    }
}

impl Flow {
    pub(super) fn new(
        session: &Arc<Session>,
        config: u64,
        inbound: InboundKind,
        source: Source,
    ) -> Arc<Self> {
        Arc::new(Self {
            session: Arc::downgrade(session),
            config,
            inbound,
            source,
            matches: std::sync::OnceLock::new(),
            id: session.next_id(),
            progress: Mutex::default(),
        })
    }

    pub(super) fn matches(&self) -> Matches {
        self.matches.get().copied().unwrap_or_default()
    }

    pub(super) fn attempt(&self) -> Instant {
        let mut progress = lock(&self.progress);
        *progress = Progress {
            number: progress.number + 1,
            stage: Stage::Dialing,
            ..Default::default()
        };
        Instant::now()
    }

    pub(crate) fn observer(
        self: &Arc<Self>,
        info: &OutboundInfo,
        provider: Option<&str>,
        platform: &Arc<dyn Platform>,
    ) -> Option<Arc<dyn TcpObserver>> {
        let session = self.session.upgrade()?;
        let entry = session.node(self.config, info, provider);
        let number = {
            let mut progress = lock(&self.progress);
            progress.exit = Some(entry);
            progress.number
        };
        let observer = Observer {
            session: self.session.clone(),
            platform: Arc::downgrade(platform),
            entry,
            owner: Some((self.id, number)),
            flow: Arc::downgrade(self),
            number,
        }
        .for_node()?;
        Some(match self.source {
            Source::User => observer,
            Source::SharedOrMixed => observer.shared(),
        })
    }

    pub(crate) fn attempted(
        &self,
        decision: &Decision,
        started: Instant,
        failure: Option<&io::Error>,
    ) {
        let Some(session) = self.session.upgrade() else {
            return;
        };
        let mut progress = lock(&self.progress);
        let exit = *progress.exit.get_or_insert_with(|| {
            session.node(
                self.config,
                decision.leaf.info(),
                decision.provider_chain.first().map(AsRef::as_ref),
            )
        });
        progress.stage = if failure.is_some() {
            Stage::Idle
        } else {
            Stage::Answering
        };
        session.record(
            Observation::Attempt {
                flow: self.id,
                number: progress.number,
                inbound: self.inbound,
                route: session
                    .hash
                    .hash_one((&decision.chain, &decision.provider_chain)),
                via: progress.via,
                exit,
                elapsed: started.elapsed(),
                failure: failure.map(FailureKind::of),
                local_exhaustion: failure.is_some_and(concord_platform::is_local_exhaustion),
            },
            self.matches(),
        );
    }

    pub(crate) fn established(&self) {
        let Some(session) = self.session.upgrade() else {
            return;
        };
        let mut progress = lock(&self.progress);
        if let Some(exit) = progress.exit {
            progress.stage = Stage::Relaying;
            session.record(
                Observation::Established {
                    flow: self.id,
                    exit,
                    coverage: progress.coverage.unwrap_or(Coverage::Unobserved),
                },
                self.matches(),
            );
        }
    }

    pub(crate) fn failed(&self, error: &io::Error) {
        let Some(session) = self.session.upgrade() else {
            return;
        };
        let mut progress = lock(&self.progress);
        // The outbound succeeded. Only flushing the answer to the local client could fail here.
        let event = if progress.stage == Stage::Answering {
            progress.aborted(self.id, EndReason::Local)
        } else {
            Observation::Failed {
                flow: self.id,
                exit: progress
                    .exit
                    .filter(|_| !concord_platform::is_local_exhaustion(error)),
                reason: FailureKind::of(error),
            }
        };
        progress.stage = Stage::Idle;
        session.record(event, self.matches());
    }

    pub(crate) fn ended(&self, reason: EndReason) {
        let Some(session) = self.session.upgrade() else {
            return;
        };
        let mut progress = lock(&self.progress);
        progress.stage = Stage::Idle;
        if let Some(exit) = progress.exit {
            session.record(
                Observation::Ended {
                    flow: self.id,
                    exit,
                    reason,
                },
                self.matches(),
            );
        }
    }
}

impl Progress {
    fn aborted(&self, flow: u64, reason: EndReason) -> Observation {
        Observation::Aborted {
            flow,
            number: self.number,
            exit: self.exit,
            via: self.via,
            reason,
        }
    }
}

impl Drop for Flow {
    fn drop(&mut self) {
        let Some(session) = self.session.upgrade() else {
            return;
        };
        let progress = lock(&self.progress);
        match (&progress.stage, progress.exit) {
            (Stage::Idle, _) => {}
            (Stage::Relaying, Some(exit)) => session.record(
                Observation::Ended {
                    flow: self.id,
                    exit,
                    reason: EndReason::Core,
                },
                self.matches(),
            ),
            _ => session.record(progress.aborted(self.id, EndReason::Core), self.matches()),
        }
    }
}

impl Observer {
    fn update(&self, change: impl FnOnce(&mut Progress)) {
        if let Some(flow) = self.flow.upgrade() {
            let mut progress = lock(&flow.progress);
            if progress.number == self.number {
                change(&mut progress);
            }
        }
    }

    pub(super) fn set_coverage(&self, coverage: Coverage) {
        self.update(|progress| progress.coverage = Some(coverage));
    }

    pub(super) fn set_via(&self) {
        self.update(|progress| {
            if progress.exit.is_some_and(|exit| exit.kind.is_direct()) {
                progress.exit = Some(self.entry);
            } else {
                progress.via = Some(self.entry);
            }
        });
    }
}
