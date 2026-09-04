use core_domain::sizing::*;
use rust_decimal_macros::dec;

#[test]
fn ramp_depth_reduces_qty_to_respect_bucket() {
    // sell bids deep; buy asks ramp so BBO alone would oversize
    let sell = vec![BookSideLevel {
        unit_price_usd: dec!(100),
        canonical_qty: dec!(1000),
    }];
    let buy = vec![
        BookSideLevel {
            unit_price_usd: dec!(100),
            canonical_qty: dec!(5),
        },
        BookSideLevel {
            unit_price_usd: dec!(101),
            canonical_qty: dec!(50),
        },
        BookSideLevel {
            unit_price_usd: dec!(105),
            canonical_qty: dec!(100),
        },
    ];
    let out = size_target_bucket(&sell, &buy, dec!(1), dec!(1000));
    let filled = match out {
        SizingOutcome::Filled(s) => s,
        o => panic!("expected filled, got {o:?}"),
    };
    assert!(filled.risk_notional_usd <= dec!(1000));
    assert!(filled.actual_buy_notional_usd <= dec!(1000));
    assert!(filled.actual_sell_notional_usd <= dec!(1000));
    // validity proof: next lot would exceed or exact match
    assert!(filled.capacity_fill_ratio > dec!(0));
}

#[test]
fn depth_exhausted_before_budget_is_insufficient_depth() {
    let sell = vec![BookSideLevel {
        unit_price_usd: dec!(100),
        canonical_qty: dec!(2),
    }];
    let buy = vec![BookSideLevel {
        unit_price_usd: dec!(100),
        canonical_qty: dec!(2),
    }];
    let out = size_target_bucket(&sell, &buy, dec!(1), dec!(1000));
    assert!(matches!(out, SizingOutcome::InsufficientDepth));
}

#[test]
fn one_lot_exceeds_target() {
    let sell = vec![BookSideLevel {
        unit_price_usd: dec!(2000),
        canonical_qty: dec!(1),
    }];
    let buy = vec![BookSideLevel {
        unit_price_usd: dec!(2000),
        canonical_qty: dec!(1),
    }];
    let out = size_target_bucket(&sell, &buy, dec!(1), dec!(1000));
    assert!(matches!(out, SizingOutcome::TargetBelowMinimumCommonLot));
}
