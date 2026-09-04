//! Exact formula regression for unique cost_observation_bps (v5).

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use simulation::{
    cost_components, cost_observation_bps, observe_cost, CostComponents, IncompleteReason, PathPnL,
    SimulationOutcome,
};

/// Hand-computed fixture:
///
/// risk = 10_000 USD
///
/// zero_latency:
///   fees = 12 USD, slippage = 8 USD → exec cost = 10000 × 20 / 10000 = 20 bps
///   pnl  = 50 USD
///
/// delayed:
///   pnl  = 30 USD → adverse = 10000 × (50-30)/10000 = 20 bps
///
/// failures:
///   f1 pnl = 10 → 10000 × (30-10)/10000 = 20 bps
///   f2 pnl = 5  → 10000 × (30-5)/10000  = 25 bps  ← max
///
/// total = 20 + 20 + 25 = 65 bps
fn fixture_paths() -> (PathPnL, PathPnL, Vec<PathPnL>, Decimal) {
    let risk = dec!(10_000);
    let z = PathPnL {
        pnl_usd: dec!(50),
        fees_usd: dec!(12),
        slippage_usd: dec!(8),
        flat: true,
    };
    let d = PathPnL {
        pnl_usd: dec!(30),
        fees_usd: dec!(12),
        slippage_usd: dec!(8),
        flat: true,
    };
    let failures = vec![
        PathPnL {
            pnl_usd: dec!(10),
            fees_usd: dec!(20),
            slippage_usd: dec!(8),
            flat: true,
        },
        PathPnL {
            pnl_usd: dec!(5),
            fees_usd: dec!(25),
            slippage_usd: dec!(8),
            flat: true,
        },
    ];
    (z, d, failures, risk)
}

#[test]
fn cost_observation_matches_hand_computed_fixture() {
    let (z, d, failures, risk) = fixture_paths();

    let components = cost_components(&z, &d, &failures, risk);
    assert_eq!(components.zero_latency_execution_cost_bps, dec!(20));
    assert_eq!(components.latency_adverse_bps, dec!(20));
    assert_eq!(components.failure_recovery_bps, dec!(25));
    assert_eq!(components.total(), dec!(65));

    let total = cost_observation_bps(&z, &d, &failures, risk);
    assert_eq!(total, dec!(65));

    match observe_cost(&z, &d, &failures, risk) {
        SimulationOutcome::Completed {
            cost_observation_bps,
            components: c,
        } => {
            assert_eq!(cost_observation_bps, dec!(65));
            assert_eq!(
                c,
                CostComponents {
                    zero_latency_execution_cost_bps: dec!(20),
                    latency_adverse_bps: dec!(20),
                    failure_recovery_bps: dec!(25),
                }
            );
        }
        other => panic!("expected Completed, got {other:?}"),
    }
}

#[test]
fn negative_fee_and_price_improvement_floor_at_zero_in_exec_cost() {
    // fees negative → 0; slippage negative → 0 → exec cost 0
    let z = PathPnL {
        pnl_usd: dec!(10),
        fees_usd: dec!(-3),
        slippage_usd: dec!(-1),
        flat: true,
    };
    let d = PathPnL {
        pnl_usd: dec!(10),
        fees_usd: Decimal::ZERO,
        slippage_usd: Decimal::ZERO,
        flat: true,
    };
    let failures = vec![PathPnL {
        pnl_usd: dec!(10),
        fees_usd: Decimal::ZERO,
        slippage_usd: Decimal::ZERO,
        flat: true,
    }];
    let c = cost_components(&z, &d, &failures, dec!(1000));
    assert_eq!(c.zero_latency_execution_cost_bps, Decimal::ZERO);
    assert_eq!(c.latency_adverse_bps, Decimal::ZERO);
    assert_eq!(c.failure_recovery_bps, Decimal::ZERO);
}

#[test]
fn latency_and_failure_never_negative() {
    // delayed better than zero → adverse 0; failure better than delayed → recovery 0
    let z = PathPnL {
        pnl_usd: dec!(10),
        fees_usd: dec!(1),
        slippage_usd: Decimal::ZERO,
        flat: true,
    };
    let d = PathPnL {
        pnl_usd: dec!(20),
        fees_usd: dec!(1),
        slippage_usd: Decimal::ZERO,
        flat: true,
    };
    let failures = vec![PathPnL {
        pnl_usd: dec!(30),
        fees_usd: dec!(1),
        slippage_usd: Decimal::ZERO,
        flat: true,
    }];
    let c = cost_components(&z, &d, &failures, dec!(1000));
    assert_eq!(c.latency_adverse_bps, Decimal::ZERO);
    assert_eq!(c.failure_recovery_bps, Decimal::ZERO);
}

#[test]
fn not_flat_path_is_incomplete() {
    let (mut z, d, failures, risk) = fixture_paths();
    z.flat = false;
    match observe_cost(&z, &d, &failures, risk) {
        SimulationOutcome::Incomplete {
            reason: IncompleteReason::NotFlat,
        } => {}
        other => panic!("expected NotFlat incomplete, got {other:?}"),
    }
}
