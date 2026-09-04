//! Resolve live adapter endpoints from the venue registry.
//!
//! `config/venues/*.toml` declares `rest_base_url` / `ws_url` per venue. The
//! live paths construct adapters through these helpers so a config edit is
//! honored at the next start without recompiling. Empty or missing fields
//! fall back to each adapter's compiled default (which the drift-guard test
//! below keeps equal to the checked-in config).

use instrument_registry::InstrumentRegistry;

/// Endpoint overrides for one venue; `None` means "use the adapter default".
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VenueEndpoints {
    pub rest_base_url: Option<String>,
    pub ws_url: Option<String>,
}

/// Read non-empty endpoint fields for `venue_code` from the registry.
pub fn venue_endpoints(registry: &InstrumentRegistry, venue_code: &str) -> VenueEndpoints {
    let non_empty = |value: &str| {
        let trimmed = value.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    };
    registry
        .venues()
        .iter()
        .find(|venue| venue.venue_code == venue_code)
        .map(|venue| VenueEndpoints {
            rest_base_url: non_empty(&venue.rest_base_url),
            ws_url: non_empty(&venue.ws_url),
        })
        .unwrap_or_default()
}

fn hyperliquid_info_url(registry: &InstrumentRegistry) -> String {
    venue_endpoints(registry, adapter_hyperliquid::VENUE_CODE)
        .rest_base_url
        .unwrap_or_else(|| adapter_hyperliquid::rest::DEFAULT_INFO_URL.to_string())
}

pub(crate) fn hyperliquid_rest_source(
    registry: &InstrumentRegistry,
) -> adapter_hyperliquid::rest::RestSource {
    adapter_hyperliquid::rest::RestSource::Live {
        info_url: hyperliquid_info_url(registry),
        dex: adapter_hyperliquid::rest::DEFAULT_HIP3_DEX.to_string(),
    }
}

/// Live Hyperliquid adapter honoring registry endpoint overrides.
pub fn live_hyperliquid(registry: &InstrumentRegistry) -> adapter_hyperliquid::HyperliquidAdapter {
    let endpoints = venue_endpoints(registry, adapter_hyperliquid::VENUE_CODE);
    let adapter = adapter_hyperliquid::HyperliquidAdapter::live_with_url(
        hyperliquid_info_url(registry),
        adapter_hyperliquid::rest::DEFAULT_HIP3_DEX,
    );
    match endpoints.ws_url {
        Some(ws) => adapter.with_ws_url(ws),
        None => adapter,
    }
}

/// Live Lighter adapter honoring registry endpoint overrides.
pub fn live_lighter(registry: &InstrumentRegistry) -> adapter_lighter::LighterAdapter {
    let endpoints = venue_endpoints(registry, adapter_lighter::VENUE_CODE);
    let adapter = match endpoints.rest_base_url {
        Some(rest) => adapter_lighter::LighterAdapter::live_with_base(
            rest,
            adapter_lighter::rest::DEFAULT_BOOK_LIMIT,
        ),
        None => adapter_lighter::LighterAdapter::live(),
    };
    match endpoints.ws_url {
        Some(ws) => adapter.with_ws_url(ws),
        None => adapter,
    }
}

/// Live GRVT adapter honoring registry endpoint overrides.
pub fn live_grvt(registry: &InstrumentRegistry) -> adapter_grvt::GrvtAdapter {
    let endpoints = venue_endpoints(registry, adapter_grvt::VENUE_CODE);
    let adapter = match endpoints.rest_base_url {
        Some(rest) => {
            adapter_grvt::GrvtAdapter::live_with_base(rest, adapter_grvt::rest::DEFAULT_BOOK_DEPTH)
        }
        None => adapter_grvt::GrvtAdapter::live(),
    };
    match endpoints.ws_url {
        Some(ws) => adapter.with_ws_url(ws),
        None => adapter,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use instrument_registry::load_registry_from_dir;
    use std::path::PathBuf;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::{timeout, Duration};

    fn checked_in_registry() -> InstrumentRegistry {
        let config = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config");
        load_registry_from_dir(&config).expect("load checked-in config")
    }

    fn registry_with_hl_rest_url(rest_base_url: String) -> InstrumentRegistry {
        let registry = checked_in_registry();
        let venues = registry
            .venues()
            .iter()
            .cloned()
            .map(|mut venue| {
                if venue.venue_code == adapter_hyperliquid::VENUE_CODE {
                    venue.rest_base_url = rest_base_url.clone();
                }
                venue
            })
            .collect();
        InstrumentRegistry::from_parts(
            registry.instruments().to_vec(),
            registry.listings().to_vec(),
            registry.pairs().to_vec(),
            registry.fees().clone(),
            venues,
        )
        .expect("rebuild registry with Hyperliquid REST override")
    }

    #[tokio::test]
    async fn hyperliquid_rest_source_honors_registry_override() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind Hyperliquid mock");
        let address = listener.local_addr().expect("Hyperliquid mock address");
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept Hyperliquid request");
            let mut request = vec![0; 4096];
            let read = socket.read(&mut request).await.expect("read request");
            let request = String::from_utf8_lossy(&request[..read]);
            assert!(request.starts_with("POST /info "));
            let body = include_str!(
                "../../../crates/adapter-hyperliquid/tests/fixtures/l2book_xyz_nvda.json"
            );
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            socket
                .write_all(response.as_bytes())
                .await
                .expect("write Hyperliquid response");
        });
        let registry = registry_with_hl_rest_url(format!("http://{address}/info"));
        let client =
            adapter_hyperliquid::rest::HlRestClient::new(hyperliquid_rest_source(&registry));

        let book = timeout(Duration::from_secs(1), client.fetch_l2_book("xyz:NVDA"))
            .await
            .expect("configured endpoint must respond")
            .expect("configured endpoint payload must parse");
        assert_eq!(book.coin, "xyz:NVDA");
        server.await.expect("Hyperliquid mock task");
    }

    /// Drift guard: the checked-in venue configs and the adapter compiled
    /// defaults must stay in lockstep, so wiring config through the live
    /// constructors never silently changes endpoints.
    #[test]
    fn checked_in_config_matches_adapter_defaults() {
        let registry = checked_in_registry();

        let hl = venue_endpoints(&registry, adapter_hyperliquid::VENUE_CODE);
        assert_eq!(
            hl.rest_base_url.as_deref(),
            Some(adapter_hyperliquid::rest::DEFAULT_INFO_URL)
        );
        assert_eq!(
            hl.ws_url.as_deref(),
            Some(adapter_hyperliquid::ws::DEFAULT_WS_URL)
        );

        let lighter = venue_endpoints(&registry, adapter_lighter::VENUE_CODE);
        assert_eq!(
            lighter.rest_base_url.as_deref(),
            Some(adapter_lighter::rest::DEFAULT_REST_BASE)
        );
        assert_eq!(
            lighter.ws_url.as_deref(),
            Some(adapter_lighter::ws::DEFAULT_WS_URL)
        );

        let grvt = venue_endpoints(&registry, adapter_grvt::VENUE_CODE);
        assert_eq!(
            grvt.rest_base_url.as_deref(),
            Some(adapter_grvt::rest::DEFAULT_REST_BASE)
        );
        assert_eq!(
            grvt.ws_url.as_deref(),
            Some(adapter_grvt::ws::DEFAULT_WS_URL)
        );
    }

    #[test]
    fn unknown_or_blank_venue_falls_back_to_defaults() {
        let registry = checked_in_registry();
        assert_eq!(
            venue_endpoints(&registry, "no_such_venue"),
            VenueEndpoints::default()
        );
    }

    #[test]
    fn live_constructors_resolve_from_registry() {
        let registry = checked_in_registry();
        // Construction must succeed and keep WS enabled (URL present).
        assert!(live_hyperliquid(&registry).ws_enabled());
        assert!(live_lighter(&registry).ws_enabled());
        assert!(live_grvt(&registry).ws_enabled());
    }
}
