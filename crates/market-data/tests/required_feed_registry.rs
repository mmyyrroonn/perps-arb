//! Exact required-feed registry semantics (V8 integrity Task 2).

use market_data::{
    evidence_hash, AuditHealth, ClockQuality, FeedKey, RequiredFeedTrustRegistry,
    SemanticTrustDecision, SemanticTrustDecisionKind,
};
use venue_api::ConnectionRole;

const VENUES: [&str; 3] = ["hyperliquid_xyz", "lighter_standard", "grvt"];
const TICKERS: [&str; 6] = ["NVDA", "TSLA", "CRCL", "HOOD", "MU", "SNDK"];
const ROLES: [ConnectionRole; 2] = [ConnectionRole::Primary, ConnectionRole::Shadow];

fn decision(
    kind: SemanticTrustDecisionKind,
    venue: &str,
    instrument: &str,
    role: ConnectionRole,
    generation: u64,
) -> SemanticTrustDecision {
    SemanticTrustDecision {
        kind,
        venue: venue.into(),
        instrument: instrument.into(),
        role,
        generation,
        peer_generation: None,
        clock_quality: (kind == SemanticTrustDecisionKind::ClockQualityChanged)
            .then_some(ClockQuality::Valid),
        evidence_hash: evidence_hash(
            format!(
                "{}:{venue}:{instrument}:{role:?}:{generation}",
                kind.as_str()
            )
            .as_bytes(),
        ),
    }
}

fn shadow_decision(
    kind: SemanticTrustDecisionKind,
    venue: &str,
    instrument: &str,
    primary_generation: u64,
    shadow_generation: u64,
) -> SemanticTrustDecision {
    SemanticTrustDecision {
        peer_generation: Some(shadow_generation),
        ..decision(
            kind,
            venue,
            instrument,
            ConnectionRole::Shadow,
            primary_generation,
        )
    }
}

fn registry() -> RequiredFeedTrustRegistry {
    RequiredFeedTrustRegistry::new(&VENUES, &TICKERS, &ROLES)
}

fn global_ready(registry: &mut RequiredFeedTrustRegistry) {
    registry.apply_durable(&decision(
        SemanticTrustDecisionKind::AuditBackpressureCleared,
        "monitor",
        "",
        ConnectionRole::Primary,
        0,
    ));
    registry.apply_durable(&decision(
        SemanticTrustDecisionKind::ClockQualityChanged,
        "monitor",
        "",
        ConnectionRole::Primary,
        0,
    ));
}

fn feed_ready(
    registry: &mut RequiredFeedTrustRegistry,
    venue: &str,
    ticker: &str,
    role: ConnectionRole,
    generation: u64,
) {
    for kind in [
        SemanticTrustDecisionKind::ConnectionRestored,
        SemanticTrustDecisionKind::SubscriptionAccepted,
        SemanticTrustDecisionKind::FirstSnapshotAccepted,
        SemanticTrustDecisionKind::FeedBecameFresh,
    ] {
        registry.apply_durable(&decision(kind, venue, ticker, role, generation));
    }
}

fn all_ready_except(registry: &mut RequiredFeedTrustRegistry, skipped: Option<&FeedKey>) {
    global_ready(registry);
    for venue in VENUES {
        registry.apply_durable(&decision(
            SemanticTrustDecisionKind::DiscoverySucceeded,
            venue,
            "",
            ConnectionRole::Primary,
            0,
        ));
        for ticker in TICKERS {
            let primary = FeedKey::new(venue, ticker, ConnectionRole::Primary);
            let shadow = FeedKey::new(venue, ticker, ConnectionRole::Shadow);
            let primary_generation = u64::from(skipped != Some(&primary));
            let shadow_generation = u64::from(skipped != Some(&shadow));
            registry.apply_durable(&shadow_decision(
                SemanticTrustDecisionKind::ShadowMatched,
                venue,
                ticker,
                primary_generation,
                shadow_generation,
            ));
            for role in ROLES {
                let key = FeedKey::new(venue, ticker, role);
                if skipped != Some(&key) {
                    feed_ready(registry, venue, ticker, role, 1);
                }
            }
        }
    }
}

#[test]
fn required_feed_registry_starts_with_exact_36_unready_keys() {
    let registry = registry();
    assert_eq!(registry.required_ready_count(), (0, 36));
    assert!(!registry.all_required_strict_usable());
    for venue in VENUES {
        for ticker in TICKERS {
            for role in ROLES {
                assert!(registry
                    .feed_lifecycle(&FeedKey::new(venue, ticker, role))
                    .is_some());
            }
        }
    }
    assert!(registry
        .feed_lifecycle(&FeedKey::new(
            "extended_direct",
            "NVDA",
            ConnectionRole::Primary,
        ))
        .is_none());
}

#[test]
fn required_feed_registry_fanout_generation_and_shadow_are_exact() {
    let mut registry = registry();
    registry.apply_durable(&decision(
        SemanticTrustDecisionKind::DiscoverySucceeded,
        "hyperliquid_xyz",
        "",
        ConnectionRole::Primary,
        0,
    ));
    registry.apply_durable(&decision(
        SemanticTrustDecisionKind::ConnectionRestored,
        "hyperliquid_xyz",
        "",
        ConnectionRole::Primary,
        1,
    ));
    for ticker in TICKERS {
        assert!(
            registry
                .feed_lifecycle(&FeedKey::new(
                    "hyperliquid_xyz",
                    ticker,
                    ConnectionRole::Primary,
                ))
                .unwrap()
                .trust
                .websocket_connected
        );
        assert!(
            !registry
                .feed_lifecycle(&FeedKey::new(
                    "hyperliquid_xyz",
                    ticker,
                    ConnectionRole::Shadow,
                ))
                .unwrap()
                .trust
                .websocket_connected
        );
        assert!(
            !registry
                .feed_lifecycle(&FeedKey::new("grvt", ticker, ConnectionRole::Primary))
                .unwrap()
                .trust
                .websocket_connected
        );
    }

    let nvda = FeedKey::new("hyperliquid_xyz", "NVDA", ConnectionRole::Primary);
    feed_ready(
        &mut registry,
        "hyperliquid_xyz",
        "NVDA",
        ConnectionRole::Primary,
        1,
    );
    registry.apply_durable(&decision(
        SemanticTrustDecisionKind::ConnectionRestored,
        "hyperliquid_xyz",
        "NVDA",
        ConnectionRole::Primary,
        2,
    ));
    let reset = registry.feed_lifecycle(&nvda).unwrap();
    assert!(reset.trust.websocket_connected);
    assert!(!reset.trust.subscription_ack);
    assert!(!reset.trust.first_snapshot);
    assert!(!reset.trust.fresh);
    registry.apply_durable(&decision(
        SemanticTrustDecisionKind::FeedBecameFresh,
        "hyperliquid_xyz",
        "NVDA",
        ConnectionRole::Primary,
        1,
    ));
    assert!(!registry.feed_lifecycle(&nvda).unwrap().trust.fresh);

    feed_ready(
        &mut registry,
        "hyperliquid_xyz",
        "NVDA",
        ConnectionRole::Shadow,
        2,
    );
    registry.apply_durable(&shadow_decision(
        SemanticTrustDecisionKind::ShadowMatched,
        "hyperliquid_xyz",
        "NVDA",
        2,
        2,
    ));
    registry.apply_durable(&shadow_decision(
        SemanticTrustDecisionKind::ShadowConflict,
        "hyperliquid_xyz",
        "TSLA",
        2,
        2,
    ));
    assert!(registry.shadow_healthy("hyperliquid_xyz", "NVDA"));
    assert!(!registry.shadow_healthy("hyperliquid_xyz", "TSLA"));
    registry.apply_durable(&shadow_decision(
        SemanticTrustDecisionKind::ShadowMatched,
        "hyperliquid_xyz",
        "TSLA",
        1,
        1,
    ));
    assert!(!registry.shadow_healthy("hyperliquid_xyz", "TSLA"));
}

#[test]
fn required_feed_registry_requires_36_and_exact_legs_ignore_unrelated_failure() {
    let skipped = FeedKey::new("grvt", "CRCL", ConnectionRole::Shadow);
    let mut registry = registry();
    all_ready_except(&mut registry, Some(&skipped));
    assert_eq!(registry.required_ready_count(), (35, 36));
    assert!(!registry.all_required_strict_usable());

    feed_ready(&mut registry, "grvt", "CRCL", ConnectionRole::Shadow, 1);
    assert_eq!(registry.required_ready_count(), (34, 36));
    registry.apply_durable(&shadow_decision(
        SemanticTrustDecisionKind::ShadowMatched,
        "grvt",
        "CRCL",
        1,
        1,
    ));
    assert_eq!(registry.required_ready_count(), (36, 36));
    assert!(registry.all_required_strict_usable());
    assert!(registry.leg_strict_usable("hyperliquid_xyz", "NVDA"));
    assert!(registry.leg_strict_usable("grvt", "NVDA"));

    registry.apply_durable(&decision(
        SemanticTrustDecisionKind::ContinuityBroken,
        "lighter_standard",
        "TSLA",
        ConnectionRole::Primary,
        1,
    ));
    assert!(!registry.all_required_strict_usable());
    assert!(registry.leg_strict_usable("hyperliquid_xyz", "NVDA"));
    assert!(registry.leg_strict_usable("grvt", "NVDA"));

    registry.apply_durable(&decision(
        SemanticTrustDecisionKind::ConnectionLost,
        "hyperliquid_xyz",
        "NVDA",
        ConnectionRole::Primary,
        1,
    ));
    assert!(!registry.leg_strict_usable("hyperliquid_xyz", "NVDA"));

    registry.apply_durable(&decision(
        SemanticTrustDecisionKind::AuditBackpressureStarted,
        "monitor",
        "",
        ConnectionRole::Primary,
        0,
    ));
    assert_eq!(registry.audit_health(), AuditHealth::Degraded);
    registry.apply_durable(&SemanticTrustDecision {
        clock_quality: Some(ClockQuality::Invalid),
        ..decision(
            SemanticTrustDecisionKind::ClockQualityChanged,
            "monitor",
            "",
            ConnectionRole::Primary,
            0,
        )
    });
    assert_eq!(registry.clock_quality(), ClockQuality::Invalid);
}

#[test]
fn required_feed_registry_replay_sequence_has_identical_snapshot_and_readiness() {
    let decisions = [
        decision(
            SemanticTrustDecisionKind::DiscoverySucceeded,
            "grvt",
            "",
            ConnectionRole::Primary,
            0,
        ),
        decision(
            SemanticTrustDecisionKind::ConnectionRestored,
            "grvt",
            "NVDA",
            ConnectionRole::Primary,
            7,
        ),
        decision(
            SemanticTrustDecisionKind::SubscriptionAccepted,
            "grvt",
            "NVDA",
            ConnectionRole::Primary,
            7,
        ),
        decision(
            SemanticTrustDecisionKind::ContinuityBroken,
            "grvt",
            "NVDA",
            ConnectionRole::Primary,
            7,
        ),
        decision(
            SemanticTrustDecisionKind::RebuildCompleted,
            "grvt",
            "NVDA",
            ConnectionRole::Primary,
            8,
        ),
    ];
    let mut live = registry();
    let mut replay = registry();
    for item in &decisions {
        live.apply_durable(item);
    }
    for item in &decisions {
        replay.apply_durable(item);
    }
    assert_eq!(live, replay);
    assert_eq!(
        live.all_required_strict_usable(),
        replay.all_required_strict_usable(),
    );
}

#[test]
fn required_feed_registry_discovery_tags_roundtrip_on_existing_wire_schema() {
    for kind in [
        SemanticTrustDecisionKind::DiscoverySucceeded,
        SemanticTrustDecisionKind::DiscoveryFailed,
    ] {
        let item = decision(kind, "grvt", "", ConnectionRole::Primary, 0);
        let encoded = market_data::encode_semantic_decision(&item);
        assert_eq!(
            market_data::decode_semantic_decision(&encoded).unwrap(),
            item,
        );
    }
}

#[test]
fn shadow_match_must_cover_both_current_feed_generations() {
    let mut registry = registry();
    global_ready(&mut registry);
    registry.apply_durable(&decision(
        SemanticTrustDecisionKind::DiscoverySucceeded,
        "hyperliquid_xyz",
        "",
        ConnectionRole::Primary,
        0,
    ));
    for role in ROLES {
        feed_ready(&mut registry, "hyperliquid_xyz", "NVDA", role, 1);
    }
    registry.apply_durable(&shadow_decision(
        SemanticTrustDecisionKind::ShadowMatched,
        "hyperliquid_xyz",
        "NVDA",
        1,
        1,
    ));
    assert!(registry.leg_strict_usable("hyperliquid_xyz", "NVDA"));

    for role in ROLES {
        feed_ready(&mut registry, "hyperliquid_xyz", "NVDA", role, 2);
    }
    assert!(
        !registry.leg_strict_usable("hyperliquid_xyz", "NVDA"),
        "gen1/gen1 evidence must not authorize gen2/gen2 feeds"
    );
    registry.apply_durable(&shadow_decision(
        SemanticTrustDecisionKind::ShadowMatched,
        "hyperliquid_xyz",
        "NVDA",
        2,
        2,
    ));
    assert!(registry.leg_strict_usable("hyperliquid_xyz", "NVDA"));

    feed_ready(
        &mut registry,
        "hyperliquid_xyz",
        "NVDA",
        ConnectionRole::Primary,
        3,
    );
    assert!(
        !registry.leg_strict_usable("hyperliquid_xyz", "NVDA"),
        "advancing only one role must invalidate the prior pair evidence"
    );
}

#[test]
fn shadow_generation_pair_roundtrips_and_old_payload_decodes_without_peer() {
    let item = shadow_decision(
        SemanticTrustDecisionKind::ShadowMatched,
        "grvt",
        "NVDA",
        7,
        11,
    );
    let encoded = market_data::encode_semantic_decision(&item);
    assert_eq!(
        market_data::decode_semantic_decision(&encoded).unwrap(),
        item
    );
    let mut trailing = encoded.clone();
    trailing.push(0xAA);
    assert_eq!(
        market_data::decode_semantic_decision(&trailing).unwrap_err(),
        market_data::transport_audit::SemanticDecodeError::TrailingBytes(1)
    );

    let legacy = decision(
        SemanticTrustDecisionKind::ConnectionRestored,
        "grvt",
        "NVDA",
        ConnectionRole::Primary,
        7,
    );
    let mut old_payload = market_data::encode_semantic_decision(&legacy);
    old_payload.pop().expect("new optional-peer flag");
    let decoded = market_data::decode_semantic_decision(&old_payload).unwrap();
    assert_eq!(decoded.peer_generation, None);
    assert_eq!(decoded, legacy);
}
