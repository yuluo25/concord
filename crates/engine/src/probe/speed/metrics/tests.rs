use concord_common::OutboundKind;
use concord_tunnel::quality::Node;

use super::*;

#[test]
fn medians_use_complete_rounds_and_jitter_is_the_p90_minus_the_median() {
    let mut measurements = Measurements {
        latency: vec![12., 15., 100., 1., 3.],
        ..Default::default()
    };
    for bytes in [400, 100, 20_000] {
        measurements
            .downloads
            .observe(bytes, Duration::from_millis(500));
        measurements
            .uploads
            .observe(bytes, Duration::from_millis(250));
    }
    let mut report = Report::default();
    measurements.finish(&mut report, true);
    assert_eq!(report.samples, 5);
    assert_eq!(report.latency_ms, Some(12.));
    assert_eq!(report.jitter_ms, Some(88.));
    assert_eq!(report.download_ms, Some(1500.));
    assert_eq!(report.upload_ms, Some(750.));
    assert_eq!(report.download_bps, Some(800.));
    assert_eq!(report.upload_bps, Some(1600.));
    assert_eq!(report.download_bytes, 20500);
    assert!(report.short_sample);
    assert_eq!(median(&mut [11., 2.]), Some(6.5));
    assert_eq!(median(&mut []), None);
}

#[test]
fn mixed_families_and_missing_measurements_stay_unknown() {
    let mut measurements = Measurements::default();
    for family in [IpVersion::Ipv4, IpVersion::Ipv6, IpVersion::Ipv6] {
        observe_family(&mut measurements.family, family);
        observe_family(&mut measurements.entry, family);
    }
    let mut report = Report::default();
    measurements.finish(&mut report, false);
    assert_eq!(report.family, IpVersion::Dual);
    assert_eq!(report.entry_family, None);
    assert_eq!(report.jitter_ms, None);
    assert_eq!(report.download_bps, None);
    assert_eq!(report.upload_bps, None);
    assert_eq!(report.retransmission, None);
    assert_eq!(report.retransmission_reason, Some("noSample"));
    assert!(!report.short_sample);
}

#[test]
fn only_calibrated_unshared_tcp_counters_are_weighted_by_bytes() {
    let observation = |sent_bytes, retransmitted_bytes, source| Summary {
        entry: Node {
            config: 0,
            provider: None,
            id: 1,
            kind: OutboundKind::Direct,
        },
        peer: None,
        source,
        readings: 1,
        paired_intervals: 1,
        sent_bytes,
        retransmitted_bytes,
        latest_rtt: None,
    };
    let mut sender = Sender::default();
    sender.add(Some(observation(50, 5, Source::User)));
    sender.add(Some(observation(950, 0, Source::User)));
    if cfg!(any(target_os = "linux", target_os = "android")) {
        assert_eq!(sender.ratio(), Ok(0.005));
    } else {
        assert_eq!(sender.ratio(), Err("uncalibrated"));
    }
    sender.add(Some(observation(100, 0, Source::SharedOrMixed)));
    assert_eq!(sender.ratio(), Err("shared"));
    sender.add(None);
    assert_eq!(sender.ratio(), Err("unavailable"));
}
