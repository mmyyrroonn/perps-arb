use reference_fx::{parse_kraken_ws_text, FxPair, KrakenWsEvent};
use serde_json::json;

/// Kraken's documented subscribe response confirms channel/snapshot/symbol but
/// does not always echo the requested `event_trigger`. The outbound request is
/// fixed to `bbo`; absence in the ack must not reject an otherwise exact ack.
#[test]
fn documented_ack_without_event_trigger_is_accepted() {
    let raw = json!({
        "method": "subscribe",
        "result": {
            "channel": "ticker",
            "snapshot": true,
            "symbol": "USDT/USD"
        },
        "success": true,
        "time_in": "2023-09-25T09:04:31.742599Z",
        "time_out": "2023-09-25T09:04:31.742648Z"
    })
    .to_string();

    assert_eq!(
        parse_kraken_ws_text(&raw, 1_695_632_671_742_648_000).unwrap(),
        KrakenWsEvent::SubscriptionAck {
            pair: FxPair::UsdtUsd
        }
    );
}
