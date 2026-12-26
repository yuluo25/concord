use std::io;
use std::net::IpAddr;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock, Weak};

use concord_common::{Address, BoxStream, Initiator, IpVersion, Network, OutboundKind, Underlay};
use concord_group::{Leaf, Node, Touch};
use tokio::time::{Instant, timeout_at};

use super::{Observation, Observer, Session, Summary};
use crate::route::route;
use crate::runtime::Runtime;
use crate::target::{prepare, stream_target};
use crate::tcp::{DIAL_TIMEOUT, inner_flow};

pub struct ProbePath {
    runtime: Arc<Runtime>,
    leaf: Arc<Leaf>,
}

pub struct ProbeSample {
    session: Arc<Session>,
    pub target_ip: Option<IpAddr>,
}

impl ProbeSample {
    pub fn finish(self) -> (IpVersion, Option<Summary>) {
        let snapshot = self.session.snapshot();
        if snapshot.dropped != 0 {
            return (IpVersion::Dual, None);
        }
        let entry = match snapshot.events.first().map(|event| event.observation) {
            Some(Observation::Tcp {
                ipv6: Some(true), ..
            }) => IpVersion::Ipv6,
            Some(Observation::Tcp {
                ipv6: Some(false), ..
            }) => IpVersion::Ipv4,
            _ => IpVersion::Dual,
        };
        (entry, snapshot.summaries().pop())
    }
}

impl ProbePath {
    pub(crate) fn pinned(runtime: Arc<Runtime>, name: &str) -> Option<Self> {
        let Node::Leaf(leaf) = runtime.outbounds.node(name)? else {
            return None;
        };
        // A dialer policy could select a different carrier on every request.
        if matches!(
            leaf.outbound().underlay(),
            Underlay::Dialer | Underlay::Policy(_)
        ) || matches!(
            leaf.info().kind,
            OutboundKind::Reject
                | OutboundKind::RejectDrop
                | OutboundKind::Pass
                | OutboundKind::PassRule
                | OutboundKind::Dns
                | OutboundKind::Rematch
        ) {
            return None;
        }
        Some(Self { runtime, leaf })
    }

    pub async fn address(&self, address: Address, family: IpVersion) -> Option<Address> {
        let ip = match &address {
            Address::Socket(addr) => addr.ip().to_canonical(),
            Address::Domain(_, _) if family == IpVersion::Dual => return Some(address),
            Address::Domain(host, _) => {
                let flow = inner_flow(&address, Network::Tcp, Some(self.leaf.name()));
                self.runtime
                    .dns_lookup(&flow, host, family, Initiator::Other)
                    .await
                    .ok()?
                    .first(family)?
                    .to_canonical()
            }
        };
        if self.runtime.dns.is_fake_ip(ip)
            || (family == IpVersion::Ipv4 && !ip.is_ipv4())
            || (family == IpVersion::Ipv6 && !ip.is_ipv6())
        {
            return None;
        }
        Some(Address::Socket((ip, address.port()).into()))
    }

    pub async fn dial(&self, address: &Address) -> io::Result<(BoxStream, ProbeSample)> {
        let runtime = &self.runtime;
        let mut flow = inner_flow(address, Network::Tcp, Some(self.leaf.name()));
        let mut decision = route(&mut flow, runtime, &runtime.live(), Touch::No).await?;
        let dst = stream_target(runtime, &mut flow, &decision);
        let prepared = prepare(runtime, &flow, &mut decision, dst).await?;
        if !Arc::ptr_eq(&decision.leaf, self.leaf.outbound()) {
            return Err(io::Error::from(io::ErrorKind::NotFound));
        }
        let deadline = Instant::now() + DIAL_TIMEOUT;
        let reached = OnceLock::new();
        let mut cx = prepared.dial_cx(&flow, &decision, deadline)?;
        // A probe holds a private observation for one fresh socket, read once at the end.
        let session = Session::new(NonZeroUsize::MIN);
        cx.tcp_observer = Observer {
            session: Arc::downgrade(&session),
            platform: Arc::downgrade(&runtime.platform),
            entry: session.node(0, self.leaf.info(), self.leaf.provider().map(AsRef::as_ref)),
            owner: Some((0, 0)),
            flow: Weak::new(),
            number: 0,
        }
        .for_node();
        cx.reached = Some(&reached);
        let stream = timeout_at(deadline, decision.leaf.connect(&cx, prepared.dst())).await??;
        let target_ip = prepared.dst().ip().or_else(|| {
            self.leaf
                .info()
                .kind
                .is_direct()
                .then(|| reached.get().copied())
                .flatten()
        });
        Ok((stream, ProbeSample { session, target_ip }))
    }
}
