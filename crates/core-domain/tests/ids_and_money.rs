use core_domain::ids::*;
use core_domain::money::TargetBucketUsd;
use core_domain::Direction;

#[test]
fn pair_id_is_venue_order_independent() {
    let a = VenueId::from_static("hyperliquid_xyz");
    let b = VenueId::from_static("grvt");
    let inst = CanonicalInstrumentId::from_static("equity:US:NVDA");
    assert_eq!(PairId::new(inst, a, b), PairId::new(inst, b, a));
}

#[test]
fn direction_sort_key_sell_a_before_sell_b() {
    assert!(Direction::SellABuyB.sort_key() < Direction::SellBBuyA.sort_key());
}

#[test]
fn target_bucket_sort_order() {
    let mut v = vec![
        TargetBucketUsd::U50k,
        TargetBucketUsd::U1k,
        TargetBucketUsd::U10k,
        TargetBucketUsd::U5k,
    ];
    v.sort();
    assert_eq!(
        v,
        vec![
            TargetBucketUsd::U1k,
            TargetBucketUsd::U5k,
            TargetBucketUsd::U10k,
            TargetBucketUsd::U50k
        ]
    );
}

#[test]
fn data_cohort_includes_direction() {
    let base = DataCohortParts {
        code_version: "0.1.0",
        structural_config_version: "s1",
        instrument_metadata_version: "i1",
        fx_provider_version: "f1",
        fee_version: "fee1",
        adapter_schema_versions: "a1",
        pair_id: PairId::from_bytes([1; 32]),
        direction: Direction::SellABuyB,
        target_bucket_usd: TargetBucketUsd::U1k,
        session_class: SessionClass::Regular,
    };
    let mut other = base.clone();
    other.direction = Direction::SellBBuyA;
    assert_ne!(DataCohortId::compute(&base), DataCohortId::compute(&other));
}
