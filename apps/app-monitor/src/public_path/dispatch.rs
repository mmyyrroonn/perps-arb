//! Trust decision dispatch tasks and durable-ack pumps.
//! Extracted verbatim from the former monolithic public_path.rs (T7).

use super::*;

#[derive(Clone)]
pub(crate) struct FreshnessDispatchTasks {
    inner: Arc<Mutex<FreshnessDispatchState>>,
}

pub(super) struct FreshnessDispatchState {
    accepting: bool,
    tasks: tokio::task::JoinSet<()>,
}

impl Default for FreshnessDispatchTasks {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(FreshnessDispatchState {
                accepting: true,
                tasks: tokio::task::JoinSet::new(),
            })),
        }
    }
}

impl FreshnessDispatchTasks {
    fn dispatch(
        &self,
        supervisor: Arc<Mutex<FreshnessSupervisor>>,
        tx: SemanticTrustSender,
        fatal: Arc<PublicFatalState>,
        decision: SemanticTrustDecision,
    ) {
        let mut state = match self.inner.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        while let Some(result) = state.tasks.try_join_next() {
            if let Err(error) = result {
                fatal.fail(format!("freshness dispatch task join failed: {error}"));
            }
        }
        if !state.accepting {
            fatal.fail("freshness dispatch attempted after shutdown began");
            return;
        }
        let Some(request) = start_freshness_request(&tx, &fatal, decision) else {
            return;
        };
        state.tasks.spawn(async move {
            let _ = await_freshness_ack(supervisor, &tx, fatal, request).await;
        });
    }

    fn dispatch_clock_quality(
        &self,
        supervisor: Arc<Mutex<ClockQualitySupervisor>>,
        tx: SemanticTrustSender,
        fatal: Arc<PublicFatalState>,
        decision: SemanticTrustDecision,
    ) {
        let mut state = match self.inner.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        while let Some(result) = state.tasks.try_join_next() {
            if let Err(error) = result {
                fatal.fail(format!("clock-quality dispatch task join failed: {error}"));
            }
        }
        if !state.accepting {
            fatal.fail("clock-quality dispatch attempted after shutdown began");
            return;
        }
        let Some(request) = start_clock_quality_request(&tx, &fatal, decision) else {
            return;
        };
        state.tasks.spawn(async move {
            let _ = await_clock_quality_ack(supervisor, &tx, fatal, request).await;
        });
    }

    pub(super) fn dispatch_shadow_audit(
        &self,
        hub: ShadowMatchHub,
        tx: SemanticTrustSender,
        fatal: Arc<PublicFatalState>,
        decision: SemanticTrustDecision,
        row: ShadowMatchRow,
    ) {
        let mut state = match self.inner.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        while let Some(result) = state.tasks.try_join_next() {
            if let Err(error) = result {
                fatal.fail(format!("shadow-audit dispatch task join failed: {error}"));
            }
        }
        if !state.accepting {
            fatal.fail("shadow-audit dispatch attempted after shutdown began");
            return;
        }
        let Some(request) = start_shadow_audit_request(&tx, &fatal, decision) else {
            return;
        };
        state.tasks.spawn(async move {
            await_shadow_audit_ack(hub, fatal, row, request).await;
        });
    }
    pub(super) fn close_and_take(&self) -> tokio::task::JoinSet<()> {
        let mut state = match self.inner.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        state.accepting = false;
        std::mem::take(&mut state.tasks)
    }
}

pub(super) fn send_non_freshness_decision(
    tx: &SemanticTrustSender,
    fatal: &PublicFatalState,
    decision: SemanticTrustDecision,
) -> bool {
    if tx
        .send(SemanticTrustRequest {
            decision,
            ack: None,
        })
        .is_err()
    {
        fatal.fail("semantic trust channel terminated while sending lifecycle decision");
        false
    } else {
        true
    }
}

pub(super) fn start_shadow_audit_request(
    tx: &SemanticTrustSender,
    fatal: &PublicFatalState,
    decision: SemanticTrustDecision,
) -> Option<(
    SemanticTrustDecisionKind,
    oneshot::Receiver<Result<AssignedMeta, market_data::IngressError>>,
)> {
    let kind = decision.kind;
    let (ack_tx, ack_rx) = oneshot::channel();
    if tx
        .send(SemanticTrustRequest {
            decision,
            ack: Some(ack_tx),
        })
        .is_err()
    {
        fatal.fail(format!(
            "semantic trust channel terminated with shadow edge pending: {}",
            kind.as_str()
        ));
        None
    } else {
        Some((kind, ack_rx))
    }
}

pub(super) async fn await_shadow_audit_ack(
    hub: ShadowMatchHub,
    fatal: Arc<PublicFatalState>,
    mut row: ShadowMatchRow,
    request: (
        SemanticTrustDecisionKind,
        oneshot::Receiver<Result<AssignedMeta, market_data::IngressError>>,
    ),
) {
    let (kind, ack_rx) = request;
    match ack_rx.await {
        Ok(Ok(meta)) if meta.ingest_seq.0 > 0 => {
            row.semantic_ingest_seq = Some(meta.ingest_seq.0);
            if !hub.enqueue_shadow_audit(row) {
                fatal.fail("authoritative shadow audit row could not be durably enqueued");
            }
        }
        Ok(Ok(_)) => fatal.fail(format!(
            "semantic shadow ingress returned zero ingest seq for {}",
            kind.as_str()
        )),
        Ok(Err(error)) => fatal.fail(format!(
            "semantic shadow ingress failed with edge pending: {error}"
        )),
        Err(_) => fatal.fail(format!(
            "semantic shadow ack cancelled with edge pending: {}",
            kind.as_str()
        )),
    }
}
pub(super) fn start_freshness_request(
    tx: &SemanticTrustSender,
    fatal: &PublicFatalState,
    decision: SemanticTrustDecision,
) -> Option<(
    SemanticTrustDecision,
    oneshot::Receiver<Result<AssignedMeta, market_data::IngressError>>,
)> {
    let (ack_tx, ack_rx) = oneshot::channel();
    if tx
        .send(SemanticTrustRequest {
            decision: decision.clone(),
            ack: Some(ack_tx),
        })
        .is_err()
    {
        fatal.fail(format!(
            "semantic trust channel terminated with freshness edge pending: {}",
            decision.kind.as_str()
        ));
        None
    } else {
        Some((decision, ack_rx))
    }
}

pub(super) async fn await_freshness_ack(
    supervisor: Arc<Mutex<FreshnessSupervisor>>,
    tx: &SemanticTrustSender,
    fatal: Arc<PublicFatalState>,
    first: (
        SemanticTrustDecision,
        oneshot::Receiver<Result<AssignedMeta, market_data::IngressError>>,
    ),
) -> bool {
    let mut pending = Some(first);
    while let Some((decision, ack_rx)) = pending.take() {
        match ack_rx.await {
            Ok(Ok(_)) => {
                let followups = match supervisor.lock() {
                    Ok(mut s) => s.acknowledge_durable(&decision),
                    Err(e) => e.into_inner().acknowledge_durable(&decision),
                };
                if let Some(next) = followups.into_iter().next() {
                    pending = start_freshness_request(tx, &fatal, next);
                    if pending.is_none() {
                        return false;
                    }
                }
            }
            Ok(Err(error)) => {
                fatal.fail(format!(
                    "semantic freshness ingress failed with edge pending: {error}"
                ));
                return false;
            }
            Err(_) => {
                fatal.fail(format!(
                    "semantic freshness ack cancelled with edge pending: {}",
                    decision.kind.as_str()
                ));
                return false;
            }
        }
    }
    true
}

#[cfg(test)]
pub(super) async fn submit_freshness_transition(
    supervisor: Arc<Mutex<FreshnessSupervisor>>,
    tx: &SemanticTrustSender,
    fatal: Arc<PublicFatalState>,
    decision: SemanticTrustDecision,
) -> bool {
    let Some(request) = start_freshness_request(tx, &fatal, decision) else {
        return false;
    };
    await_freshness_ack(supervisor, tx, fatal, request).await
}

pub(super) fn dispatch_freshness_transition(
    tasks: &FreshnessDispatchTasks,
    supervisor: Arc<Mutex<FreshnessSupervisor>>,
    tx: SemanticTrustSender,
    fatal: Arc<PublicFatalState>,
    decision: SemanticTrustDecision,
) {
    tasks.dispatch(supervisor, tx, fatal, decision);
}

pub(super) fn start_clock_quality_request(
    tx: &SemanticTrustSender,
    fatal: &PublicFatalState,
    decision: SemanticTrustDecision,
) -> Option<(
    SemanticTrustDecision,
    oneshot::Receiver<Result<AssignedMeta, market_data::IngressError>>,
)> {
    let (ack_tx, ack_rx) = oneshot::channel();
    if tx
        .send(SemanticTrustRequest {
            decision: decision.clone(),
            ack: Some(ack_tx),
        })
        .is_err()
    {
        fatal.fail("semantic trust channel terminated with clock-quality edge pending");
        None
    } else {
        Some((decision, ack_rx))
    }
}

pub(super) async fn await_clock_quality_ack(
    supervisor: Arc<Mutex<ClockQualitySupervisor>>,
    tx: &SemanticTrustSender,
    fatal: Arc<PublicFatalState>,
    first: (
        SemanticTrustDecision,
        oneshot::Receiver<Result<AssignedMeta, market_data::IngressError>>,
    ),
) -> bool {
    let mut pending = Some(first);
    while let Some((decision, ack_rx)) = pending.take() {
        match ack_rx.await {
            Ok(Ok(_)) => {
                let followup = match supervisor.lock() {
                    Ok(mut state) => state.acknowledge_durable(&decision),
                    Err(poisoned) => poisoned.into_inner().acknowledge_durable(&decision),
                };
                if let Some(next) = followup {
                    pending = start_clock_quality_request(tx, &fatal, next);
                    if pending.is_none() {
                        return false;
                    }
                }
            }
            Ok(Err(error)) => {
                fatal.fail(format!(
                    "semantic clock-quality ingress failed with edge pending: {error}"
                ));
                return false;
            }
            Err(_) => {
                fatal.fail("semantic clock-quality ack cancelled with edge pending");
                return false;
            }
        }
    }
    true
}

pub(super) fn dispatch_clock_quality_transition(
    tasks: &FreshnessDispatchTasks,
    supervisor: Arc<Mutex<ClockQualitySupervisor>>,
    tx: SemanticTrustSender,
    fatal: Arc<PublicFatalState>,
    decision: SemanticTrustDecision,
) {
    tasks.dispatch_clock_quality(supervisor, tx, fatal, decision);
}

pub(super) fn spawn_semantic_trust_ingress(
    ingress: Arc<IngressCoordinator>,
    mut rx: mpsc::UnboundedReceiver<SemanticTrustRequest>,
    fatal: Arc<PublicFatalState>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(request) = rx.recv().await {
            let decision = request.decision;
            let wire = encode_semantic_decision(&decision);
            let source = EventSourceMeta {
                venue: decision.venue.clone(),
                instrument: decision.instrument.clone(),
                stream: SEMANTIC_TRUST_STREAM.into(),
                source_event_time_ns: None,
                venue_cursor: format!(
                    "{}:{}",
                    match decision.role {
                        ConnectionRole::Primary => "Primary",
                        ConnectionRole::Shadow => "Shadow",
                    },
                    decision.generation
                ),
                adapter_schema_version: SEMANTIC_TRUST_SCHEMA,
                socket_receive: None,
                parse_done_monotonic_ns: None,
                generation: Some(decision.generation),
                raw_blake3: Some(decision.evidence_hash),
            };
            // Generic ingress has no idempotent request ID: submit once, no timeout/retry.
            let result = ingress
                .ingest(RawInput {
                    schema_version: SEMANTIC_TRUST_SCHEMA,
                    payload: wire,
                    source,
                })
                .await;
            let failed = result.as_ref().err().map(ToString::to_string);
            match result.as_ref() {
                Ok(meta) => tracing::debug!(kind=decision.kind.as_str(),venue=%decision.venue,
                    instrument=%decision.instrument,seq=meta.ingest_seq.0,
                    "semantic trust decision durable"),
                Err(error) => {
                    warn!(kind=decision.kind.as_str(),venue=%decision.venue,error=%error,
                        "semantic trust ingress failed");
                    fatal.fail(format!("semantic trust ingress failed: {error}"));
                }
            }
            if let Some(ack) = request.ack {
                if ack.send(result).is_err() {
                    fatal.fail(format!(
                        "semantic trust ack receiver cancelled for {}",
                        decision.kind.as_str()
                    ));
                    return;
                }
            }
            if failed.is_some() {
                return;
            }
        }
    })
}

pub(super) fn spawn_freshness_maintenance(
    supervisor: Arc<Mutex<FreshnessSupervisor>>,
    trust_tx: SemanticTrustSender,
    dispatch_tasks: FreshnessDispatchTasks,
    fatal: Arc<PublicFatalState>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(25));
        loop {
            if fatal.is_failed() {
                return;
            }
            interval.tick().await;
            let decisions = match supervisor.lock() {
                Ok(mut s) => s.collect_stale_at(tokio::time::Instant::now()),
                Err(e) => e.into_inner().collect_stale_at(tokio::time::Instant::now()),
            };
            for decision in decisions {
                dispatch_freshness_transition(
                    &dispatch_tasks,
                    Arc::clone(&supervisor),
                    trust_tx.clone(),
                    Arc::clone(&fatal),
                    decision,
                );
            }
            if fatal.is_failed() {
                return;
            }
        }
    })
}
