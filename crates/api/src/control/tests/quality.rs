use super::*;

#[tokio::test]
async fn quality_recording_is_private_to_an_embedded_host() {
    let params = QualityConfigureParams {
        enabled: true,
        key: Some("34".repeat(32)),
        scope: Some("sensitive".into()),
        app: Some("private-app".into()),
        service: Some("service.test".into()),
    };
    let details = format!("{params:?}");
    assert!(details.contains("true"));
    for private in ["34", "sensitive", "private-app", "service.test"] {
        assert!(!details.contains(private));
    }
    let control = control_with(ControlOptions {
        profile_controller: true,
        ..ControlOptions::default()
    });
    assert!(control.quality_configure(params).await.is_err());
    assert!(control.quality_take(Empty {}, usize::MAX).await.is_err());
    assert!(
        control
            .quality_ack(QualityAckParams { id: 1 })
            .await
            .is_err()
    );
    control.shutdown().await;
}
