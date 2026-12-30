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
fn only_completed_requests_count_toward_the_jitter_threshold() {
    for (latency, p50, jitter) in [
        (vec![8.], 8., None),
        (vec![8., 3.], 5.5, None),
        (vec![8., 3., 30.], 8., Some(22.)),
        (vec![8., 3., 30., 20.], 14., Some(16.)),
        (vec![7., 7., 7.], 7., Some(0.)),
    ] {
        let samples = latency.len() as u32;
        let mut report = Report {
            attempts: 5,
            error: Some(crate::probe::speed::Fault::Status),
            ..Default::default()
        };
        Measurements {
            latency,
            ..Default::default()
        }
        .finish(&mut report, false);
        assert_eq!(report.samples, samples);
        assert_eq!(report.latency_ms, Some(p50));
        assert_eq!(report.jitter_ms, jitter);
    }
}

#[test]
fn partial_rounds_keep_each_direction_on_its_own_transfer_clock() {
    let mut measurements = Measurements::default();
    for (op, elapsed, transfer) in [
        (Operation::Latency, 17, 3),
        (Operation::Upload(400), 1000, 200),
        (Operation::Download(1600), 3000, 1000),
        (Operation::Upload(800), 2500, 1600),
    ] {
        measurements.observe(
            op,
            Answer {
                status: 200,
                elapsed: Duration::from_millis(elapsed),
                transfer: Duration::from_millis(transfer),
            },
        );
    }
    let mut report = Report::default();
    measurements.finish(&mut report, true);
    assert_eq!(report.latency_ms, Some(17.));
    assert_eq!(report.download_bytes, 1600);
    assert_eq!(report.download_ms, Some(1000.));
    assert_eq!(report.download_bps, Some(1600.));
    assert_eq!(report.upload_bytes, 1200);
    assert_eq!(report.upload_ms, Some(1800.));
    assert_eq!(report.upload_bps, Some(1250.));
    assert!(!report.short_sample);
}

fn observation(sent_bytes: u128, retransmitted_bytes: u128) -> Summary {
    Summary {
        entry: Node {
            config: 0,
            provider: None,
            id: 1,
            kind: OutboundKind::Direct,
        },
        peer: None,
        source: Source::User,
        readings: 1,
        paired_intervals: 1,
        sent_bytes,
        retransmitted_bytes,
        latest_rtt: None,
    }
}

fn readings(summaries: impl IntoIterator<Item = Option<Summary>>) -> Report {
    let mut sender = Sender::default();
    for summary in summaries {
        sender.add(summary);
    }
    let mut report = Report::default();
    sender.finish(&mut report);
    report
}

#[test]
fn unshared_pairs_give_raw_bytes_and_only_calibrated_pairs_give_a_fraction() {
    let report = readings([Some(observation(50, 5)), Some(observation(950, 0))]);
    assert_eq!(report.tcp_sent_bytes, Some(1000));
    assert_eq!(report.tcp_retransmitted_bytes, Some(5));
    if cfg!(any(target_os = "linux", target_os = "android")) {
        assert_eq!(report.retransmission, Some(0.005));
        assert_eq!(report.retransmission_reason, None);
    } else {
        assert_eq!(report.retransmission, None);
        assert_eq!(report.retransmission_reason, Some("uncalibrated"));
    }
    let zero = readings([Some(observation(1 << 33, 0))]);
    assert_eq!(zero.tcp_sent_bytes, Some(1 << 33));
    assert_eq!(zero.tcp_retransmitted_bytes, Some(0));
}

#[test]
fn mixed_missing_or_inconsistent_counters_never_report_a_partial_pair() {
    let shared = Summary {
        source: Source::SharedOrMixed,
        ..observation(400, 8)
    };
    let unpaired = Summary {
        paired_intervals: 0,
        ..observation(300, 0)
    };
    for (summary, reason) in [
        (None, "unavailable"),
        (Some(shared), "shared"),
        (Some(unpaired), "noSample"),
        (Some(observation(0, 0)), "noSample"),
        (Some(observation(5, 6)), "unavailable"),
        (Some(observation(u64::MAX.into(), 0)), "unavailable"),
    ] {
        let report = readings([Some(observation(50, 1)), summary, Some(observation(100, 0))]);
        assert_eq!(report.tcp_sent_bytes, None);
        assert_eq!(report.tcp_retransmitted_bytes, None);
        assert_eq!(report.retransmission, None);
        assert_eq!(report.retransmission_reason, Some(reason));
    }
}

#[test]
fn fresh_tail_and_reused_jitter_measure_different_things() {
    let measurements = Measurements {
        latency: vec![1., 3., 2., 5., 6., 8., 7., 4., 70., 5000.],
        reused: Timings {
            attempts: 5,
            times: vec![20., 150., 10., 40.],
            error: Some(Fault::Timeout),
        },
        during_upload: Timings {
            attempts: 1,
            times: vec![200.],
            ..Default::default()
        },
        during_download: Timings {
            attempts: 1,
            error: Some(Fault::Connect),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut report = Report {
        attempts: 10,
        ..Default::default()
    };
    measurements.finish(&mut report, true);
    assert_eq!(report.latency_ms, Some(5.5));
    assert_eq!(report.jitter_ms, Some(64.5));
    let detail = report.breakdown;
    assert_eq!(detail.slowest_ms, Some(5000.));
    assert_eq!(detail.reused.samples, 4);
    assert_eq!(detail.reused.attempts, 5);
    assert_eq!(detail.reused.median_ms, Some(30.));
    assert_eq!(detail.reused.error, Some(Fault::Timeout));
    assert_eq!(detail.idle_jitter_ms, Some(100.));
    assert_eq!(detail.during_upload.median_ms, Some(200.));
    assert_eq!(detail.during_download.median_ms, None);
    assert_eq!(detail.during_download.error, Some(Fault::Connect));
    assert_eq!(detail.request_error, None);
    assert!(!report.short_sample);
}

#[test]
fn missing_socket_counts_preserve_only_paired_subtotals_and_their_coverage() {
    let report = readings([Some(observation(1000, 0)), None, Some(observation(500, 12))]);
    assert_eq!(report.retransmission, None);
    assert_eq!(report.tcp_sent_bytes, None);
    assert_eq!(report.tcp_retransmitted_bytes, None);
    assert_eq!(report.breakdown.tcp_connections, 3);
    assert_eq!(report.breakdown.tcp_samples, 2);
    assert_eq!(report.breakdown.sampled_sent_bytes, Some(1500));
    assert_eq!(report.breakdown.sampled_retransmitted_bytes, Some(12));
    let none = readings([None]).breakdown;
    assert_eq!(none.tcp_connections, 1);
    assert_eq!(none.tcp_samples, 0);
    assert_eq!(none.sampled_retransmitted_bytes, None);
}

#[test]
fn no_success_in_one_direction_is_not_a_short_sample_in_the_other() {
    let mut report = Report {
        error: Some(Fault::Timeout),
        ..Default::default()
    };
    report.breakdown.upload.attempts = 1;
    let mut measurements = Measurements::default();
    measurements.downloads.observe(512, Duration::from_secs(2));
    measurements.finish(&mut report, true);
    assert_eq!(report.breakdown.upload.error, Some(Fault::Timeout));
    assert_eq!(report.download_bps, Some(256.));
    assert_eq!(report.upload_bps, None);
    assert!(!report.short_sample);
}
