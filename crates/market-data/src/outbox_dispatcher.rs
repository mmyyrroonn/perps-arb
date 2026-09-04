//! Activation outbox dispatcher: single-flight delivery of Pending rows to ingress.
//!
//! Startup path: `IngressCoordinator::open` rebuilds `ingress_idempotency` from the
//! RawEventLog **before** this dispatcher runs, so crash recovery never double-appends.

use tokio::sync::Mutex;

use storage::sqlite::{idempotency, outbox};
use storage::{DerivedStore, OutboxState, StorageError};

use crate::ingress::{
    ActivationCrashPoint, ActivationRawInput, AssignedMeta, IngressCoordinator, IngressError,
};

/// Outbox dispatcher errors.
#[derive(Debug, thiserror::Error)]
pub enum DispatcherError {
    #[error("storage error: {0}")]
    Storage(#[from] StorageError),

    #[error("ingress error: {0}")]
    Ingress(#[from] IngressError),

    #[error("dispatcher mutex poisoned")]
    Poisoned,

    #[error("injected crash at {0:?}")]
    CrashInjected(ActivationCrashPoint),
}

pub type DispatcherResult<T> = Result<T, DispatcherError>;

/// Single-flight worker that drains `activation_outbox` Pending rows through ingress.
///
/// Concurrent `drain_pending` calls serialize on an internal mutex so only one
/// delivery flight runs at a time against the shared ingress coordinator.
pub struct OutboxDispatcher {
    flight: Mutex<()>,
}

impl OutboxDispatcher {
    pub fn new() -> Self {
        Self {
            flight: Mutex::new(()),
        }
    }

    /// Deliver all Pending outbox rows (happy path, no crash injection).
    pub async fn drain_pending(
        &self,
        derived: &DerivedStore,
        ingress: &IngressCoordinator,
    ) -> DispatcherResult<Vec<AssignedMeta>> {
        self.drain_pending_with_crash(derived, ingress, ActivationCrashPoint::None)
            .await
    }

    /// Drain Pending rows with an optional crash injection point (crash-matrix tests).
    ///
    /// On `CrashInjected`, any rows already fully delivered in this flight stay Delivered;
    /// the failing row remains Pending (or partially advanced per crash point).
    pub async fn drain_pending_with_crash(
        &self,
        derived: &DerivedStore,
        ingress: &IngressCoordinator,
        crash: ActivationCrashPoint,
    ) -> DispatcherResult<Vec<AssignedMeta>> {
        let _guard = self.flight.lock().await;

        let pending_ids = derived.with_conn(outbox::list_pending_ids)?;
        let mut metas = Vec::new();

        for request_id in pending_ids {
            let row = derived
                .with_conn(|conn| outbox::get_outbox(conn, &request_id))?
                .ok_or_else(|| {
                    StorageError::Path("pending outbox row disappeared mid-drain".into())
                })?;

            if row.state != OutboxState::Pending {
                continue;
            }

            let req = ActivationRawInput {
                request_id: row.activation_request_id.clone(),
                schema_version: 1,
                payload: row.cost_model_payload.clone(),
            };

            // Crash points BeforeFsync / AfterFsyncBeforeMapping are handled inside ingress.
            // AfterMappingBeforeDelivered is handled here after a successful map.
            let crash_for_ingest = match crash {
                ActivationCrashPoint::AfterMappingBeforeDelivered => ActivationCrashPoint::None,
                other => other,
            };

            let meta = match ingress
                .ingest_activation_with_crash(req, crash_for_ingest)
                .await
            {
                Ok(m) => m,
                Err(IngressError::CrashInjected(point)) => {
                    return Err(DispatcherError::CrashInjected(point));
                }
                Err(e) => return Err(DispatcherError::Ingress(e)),
            };

            if crash == ActivationCrashPoint::AfterMappingBeforeDelivered {
                // Mapping durable; outbox still Pending.
                return Err(DispatcherError::CrashInjected(
                    ActivationCrashPoint::AfterMappingBeforeDelivered,
                ));
            }

            derived.with_conn(|conn| {
                let _ = outbox::mark_delivered(conn, &row.activation_request_id);
                Ok(())
            })?;

            metas.push(meta);
        }

        Ok(metas)
    }

    /// Inspect idempotency mapping for tests / recovery asserts.
    pub fn lookup_idempotency(
        derived: &DerivedStore,
        request_id: &[u8],
    ) -> DispatcherResult<Option<storage::IngressIdempotencyRow>> {
        Ok(derived.with_conn(|conn| idempotency::get(conn, request_id))?)
    }
}

impl Default for OutboxDispatcher {
    fn default() -> Self {
        Self::new()
    }
}
