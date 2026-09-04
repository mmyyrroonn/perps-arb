//! Transport observation normalization and audit recording.
//! Extracted verbatim from the former monolithic public_path.rs (T7).

use super::*;

pub(super) fn normalize_transport_observation(
    aliases: &Mutex<CanonicalInstrumentAliases>,
    obs: &TransportObservation,
) -> Option<TransportObservation> {
    if obs.instrument.is_none() {
        return Some(obs.clone());
    }
    match aliases.lock() {
        Ok(registry) => registry.canonicalize_observation(obs),
        Err(_) => None,
    }
}

pub(super) fn handle_audit_enqueue_error(
    error: AuditEnqueueError,
    trust_state: &Arc<Mutex<TrustEmitState>>,
    trust_tx: &SemanticTrustSender,
    fatal: &Arc<PublicFatalState>,
    context: &str,
) {
    match error {
        AuditEnqueueError::QueueBlocked => {
            let mut state = match lock_trust_state(trust_state, fatal, context) {
                Ok(state) => state,
                Err(_) => return,
            };
            if let Some(decision) = state.mark_audit_blocked() {
                send_non_freshness_decision(trust_tx, fatal, decision);
            }
        }
        AuditEnqueueError::Disconnected => {
            fatal.fail(format!(
                "audit writer disconnected while enqueueing {context}"
            ));
        }
    }
}

pub(super) fn record_exact_queue_blocked_side_channel(
    accumulator: &Arc<Mutex<AuditWindowAccumulator>>,
    obs: &TransportObservation,
    mono_ns: u128,
    fatal: &Arc<PublicFatalState>,
) {
    let retained = match accumulator.lock() {
        Ok(mut state) => state.record_queue_blocked(obs, mono_ns),
        Err(poisoned) => poisoned.into_inner().record_queue_blocked(obs, mono_ns),
    };
    if !retained {
        fatal.fail("bounded exact QueueBlocked side channel exhausted");
    }
}

pub(super) fn clock_quality_from_name(value: &str) -> Option<market_data::ClockQuality> {
    match value {
        "Valid" => Some(market_data::ClockQuality::Valid),
        "UnknownUncertainty" => Some(market_data::ClockQuality::UnknownUncertainty),
        "Invalid" => Some(market_data::ClockQuality::Invalid),
        _ => None,
    }
}

/// Shared handles for the transport-observation → audit/trust pipeline.
///
/// Grouping them removes the 9/10-argument plumbing that previously threaded
/// each Arc individually from startup into every adapter audit sink.
#[derive(Clone)]
pub(super) struct TrustPipeline {
    pub(super) producer: Arc<AuditProducer>,
    pub(super) accumulator: Arc<Mutex<AuditWindowAccumulator>>,
    pub(super) clock_quality: Arc<Mutex<ClockQualitySupervisor>>,
    pub(super) trust_tx: SemanticTrustSender,
    pub(super) trust_state: Arc<Mutex<TrustEmitState>>,
    pub(super) freshness: Arc<Mutex<FreshnessSupervisor>>,
    pub(super) dispatch_tasks: FreshnessDispatchTasks,
    pub(super) fatal: Arc<PublicFatalState>,
    pub(super) start: Instant,
}

pub(super) fn record_normalized_transport_observation(
    pipeline: &TrustPipeline,
    obs: TransportObservation,
) {
    let TrustPipeline {
        producer,
        accumulator,
        clock_quality: clock_supervisor,
        trust_tx,
        trust_state,
        freshness,
        dispatch_tasks,
        fatal,
        start,
    } = pipeline;
    let start = *start;
    let wall = chrono::Utc::now()
        .timestamp_nanos_opt()
        .map(i128::from)
        .unwrap_or_else(|| {
            fatal.fail("wall clock unavailable while recording transport observation");
            0
        });
    if fatal.is_failed() {
        return;
    }
    let mono = start.elapsed().as_nanos();
    let parsed_data_frame = obs.kind != TransportEventKind::DataFrameReceived
        || obs.detail_code.as_deref() == Some("parsed_canonical_book");

    if let Err(error) = producer.try_enqueue_observation(&obs, wall, mono, None, Some(mono), None) {
        if error == AuditEnqueueError::QueueBlocked {
            record_exact_queue_blocked_side_channel(accumulator, &obs, mono, fatal);
        }
        handle_audit_enqueue_error(error, trust_state, trust_tx, fatal, "observation");
        return;
    }

    if parsed_data_frame {
        let decisions =
            match lock_trust_state(trust_state, fatal, "mapping a transport observation") {
                Ok(mut state) => state.map_observation(&obs),
                Err(_) => return,
            };
        for decision in decisions {
            send_non_freshness_decision(trust_tx, fatal, decision);
        }
        let freshness_decisions = match freshness.lock() {
            Ok(mut supervisor) => supervisor.observe_at(&obs, tokio::time::Instant::now()),
            Err(poisoned) => poisoned
                .into_inner()
                .observe_at(&obs, tokio::time::Instant::now()),
        };
        for decision in freshness_decisions {
            dispatch_freshness_transition(
                dispatch_tasks,
                Arc::clone(freshness),
                trust_tx.clone(),
                Arc::clone(fatal),
                decision,
            );
        }
    }

    let clock_lifecycle = if parsed_data_frame {
        match clock_supervisor.lock() {
            Ok(mut supervisor) => supervisor.observe_lifecycle(&obs),
            Err(poisoned) => poisoned.into_inner().observe_lifecycle(&obs),
        }
    } else {
        None
    };
    if let Some(decision) = clock_lifecycle {
        dispatch_clock_quality_transition(
            dispatch_tasks,
            Arc::clone(clock_supervisor),
            trust_tx.clone(),
            Arc::clone(fatal),
            decision,
        );
    }

    let generated = if parsed_data_frame {
        match accumulator.lock() {
            Ok(mut state) => state.observe(&obs, wall, mono),
            Err(poisoned) => poisoned.into_inner().observe(&obs, wall, mono),
        }
    } else {
        Vec::new()
    };
    for message in generated {
        let clock_evidence = match &message {
            AuditChannelMessage::ClockSample(row) => {
                clock_quality_from_name(&row.quality).map(|quality| {
                    (
                        quality,
                        row.detail
                            .as_deref()
                            .unwrap_or(row.sample_kind.as_str())
                            .as_bytes()
                            .to_vec(),
                    )
                })
            }
            _ => None,
        };
        if let Err(error) = producer.try_enqueue_for_feed(message, &obs, mono) {
            if error == AuditEnqueueError::QueueBlocked {
                record_exact_queue_blocked_side_channel(accumulator, &obs, mono, fatal);
                fatal.fail("generated audit row could not be retained by the full audit queue");
            }
            handle_audit_enqueue_error(error, trust_state, trust_tx, fatal, "generated audit row");
            break;
        }
        if let Some((quality, evidence)) = clock_evidence {
            let Some(instrument) = obs.instrument.as_deref() else {
                continue;
            };
            let key = FeedKey::new(&obs.venue_code, instrument, obs.role);
            let decision = match clock_supervisor.lock() {
                Ok(mut supervisor) => {
                    supervisor.observe_quality(&key, obs.generation, quality, &evidence)
                }
                Err(poisoned) => {
                    poisoned
                        .into_inner()
                        .observe_quality(&key, obs.generation, quality, &evidence)
                }
            };
            if let Some(decision) = decision {
                dispatch_clock_quality_transition(
                    dispatch_tasks,
                    Arc::clone(clock_supervisor),
                    trust_tx.clone(),
                    Arc::clone(fatal),
                    decision,
                );
            }
        }
    }
}

pub(super) fn flush_audit_accumulator(
    producer: &Arc<AuditProducer>,
    accumulator: &Arc<Mutex<AuditWindowAccumulator>>,
    trust_state: &Arc<Mutex<TrustEmitState>>,
    trust_tx: &SemanticTrustSender,
    fatal: &Arc<PublicFatalState>,
    wall_utc_ns: i128,
    mono_ns: u128,
) -> std::result::Result<(), AuditEnqueueError> {
    let generated = match accumulator.lock() {
        Ok(mut state) => state.flush(wall_utc_ns, mono_ns),
        Err(poisoned) => poisoned.into_inner().flush(wall_utc_ns, mono_ns),
    };
    for message in generated {
        if let Err(error) = producer.try_enqueue(message) {
            handle_audit_enqueue_error(error, trust_state, trust_tx, fatal, "partial audit rollup");
            return Err(error);
        }
    }
    Ok(())
}
