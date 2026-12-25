use std::io;
use std::net::IpAddr;
use std::sync::Arc;

use concord_common::{BoxStream, ConnEnd, ConnFailure, ConnMeta, ConnRecord, EndReason};
use concord_net::{Direction, RelayEnd, RelayOutcome};

use crate::flow::FlowState;
use crate::route::Decision;

pub(crate) fn end_of(outcome: &RelayOutcome) -> ConnEnd {
    match &outcome.end {
        RelayEnd::Eof => ConnEnd::new(match outcome.first_finished {
            Some(Direction::Upload) => EndReason::Local,
            Some(Direction::Download) => EndReason::Remote,
            None => EndReason::Finished,
        }),
        RelayEnd::Cancelled => ConnEnd::new(EndReason::Core),
        RelayEnd::Error(err) | RelayEnd::SecondFailed(err) => ConnEnd::of_error(err),
    }
}

pub(crate) struct FailedDial {
    pub error: io::Error,
    /// Absent when no route was found.
    pub decision: Option<Box<Decision>>,
}

impl FailedDial {
    pub(crate) fn logged(flow: &FlowState, decision: Decision, error: io::Error) -> Self {
        tracing::warn!(
            "[{}] dial {} {} --> {} error: {error}",
            flow.network_name(),
            decision.dial_label(),
            flow.source_detail(),
            flow.remote_text()
        );
        FailedDial {
            error,
            decision: Some(Box::new(decision)),
        }
    }
}

impl From<io::Error> for FailedDial {
    fn from(error: io::Error) -> Self {
        FailedDial {
            error,
            decision: None,
        }
    }
}

pub(crate) fn record_of(
    flow: &FlowState,
    decision: &Decision,
    remote: &BoxStream,
) -> Arc<ConnRecord> {
    let info = decision.leaf.info();
    let destination = match remote.peer_addr() {
        Some(addr) => addr.ip().to_string(),
        None => server_host(&info.addr),
    };
    new_record(flow, decision, destination, None)
}

/// A connection that never carried traffic, listed to say why its dial failed.
pub(crate) fn failed_record(
    flow: &FlowState,
    decision: &Decision,
    error: &io::Error,
) -> Arc<ConnRecord> {
    let destination = server_host(&decision.leaf.info().addr);
    let record = new_record(flow, decision, destination, None);
    let _ = record.failure.set(ConnFailure::of(error));
    record
}

pub(crate) fn new_record(
    flow: &FlowState,
    decision: &Decision,
    remote_destination: String,
    dst_ip: Option<IpAddr>,
) -> Arc<ConnRecord> {
    let (rule, payload) = match &decision.rule {
        Some(rule) => (rule.type_name.clone(), rule.payload.clone()),
        None => (Arc::from(""), Arc::from("")),
    };
    let meta = ConnMeta {
        dst_ip: dst_ip.or(decision.claimed_ip()).or(flow.dst_ip),
        ..flow.conn_meta(remote_destination)
    };
    let mut record = ConnRecord::new(
        meta,
        decision.chain.clone(),
        decision.provider_chain.clone(),
        rule,
        payload,
        decision.counts_direct(),
        0,
    );
    record.rule_index = decision.rule.as_ref().and_then(|rule| rule.index);
    record.timing = flow.timing.clone();
    record.dns_queries = flow.dns_queries.clone().into();
    Arc::new(record)
}

pub(crate) fn server_host(addr: &str) -> String {
    concord_common::addr::split_host_port(addr)
        .map(|(host, _)| host.to_string())
        .unwrap_or_default()
}
