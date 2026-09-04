//! Ordered public-path shutdown helpers.
//! Extracted verbatim from the former monolithic public_path.rs (T7).

use super::*;

pub(super) async fn abort_and_join_task(
    handle: &mut Option<tokio::task::JoinHandle<()>>,
    label: &str,
    fatal: &PublicFatalState,
) {
    let Some(handle) = handle.take() else {
        return;
    };
    handle.abort();
    match handle.await {
        Ok(()) => {}
        Err(error) if error.is_cancelled() => {}
        Err(error) => fatal.fail(format!("{label} task join failed: {error}")),
    }
}

pub(super) async fn await_adapter_session_barrier<F>(
    label: &str,
    shutdown: F,
    fatal: Arc<PublicFatalState>,
    join_timeout: Duration,
) where
    F: std::future::Future<Output = std::result::Result<(), venue_api::AdapterError>>,
{
    tokio::pin!(shutdown);
    let deadline = tokio::time::sleep(join_timeout);
    tokio::pin!(deadline);
    tokio::select! {
        result = &mut shutdown => {
            if let Err(error) = result {
                fatal.fail(format!("{label} session shutdown failed: {error}"));
            }
        }
        _ = &mut deadline => {
            // Latch fail-closed state before dropping the shutdown future.
            fatal.fail(format!(
                "{label} session shutdown timed out after {}ms",
                join_timeout.as_millis()
            ));
        }
    }
}

pub(super) async fn shutdown_producer_bridges(
    producer_bridges: &mut Vec<tokio::task::JoinHandle<()>>,
    fatal: &PublicFatalState,
) {
    for handle in producer_bridges.iter() {
        handle.abort();
    }
    for handle in producer_bridges.drain(..) {
        match handle.await {
            Ok(()) => {}
            Err(error) if error.is_cancelled() => {}
            Err(error) => fatal.fail(format!("producer bridge task join failed: {error}")),
        }
    }
}

pub(super) async fn shutdown_public_task_handles(
    freshness_maintenance: &mut Option<tokio::task::JoinHandle<()>>,
    freshness_dispatch: &FreshnessDispatchTasks,
    semantic_ingress: &mut Option<tokio::task::JoinHandle<()>>,
    fatal: Arc<PublicFatalState>,
    dispatch_join_timeout: Duration,
) {
    abort_and_join_task(freshness_maintenance, "freshness maintenance", &fatal).await;

    let mut dispatch_tasks = freshness_dispatch.close_and_take();
    if !dispatch_tasks.is_empty() {
        let deadline = tokio::time::sleep(dispatch_join_timeout);
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                joined = dispatch_tasks.join_next(), if !dispatch_tasks.is_empty() => {
                    if let Some(Err(error)) = joined {
                        fatal.fail(format!("freshness dispatch task join failed: {error}"));
                    }
                    if dispatch_tasks.is_empty() {
                        break;
                    }
                }
                _ = &mut deadline => {
                    fatal.fail(format!(
                        "freshness dispatch join timed out after {}ms",
                        dispatch_join_timeout.as_millis()
                    ));
                    // Fatal is latched before the still-pending tasks are cancelled.
                    dispatch_tasks.shutdown().await;
                    break;
                }
            }
        }
    }

    abort_and_join_task(semantic_ingress, "semantic ingress", &fatal).await;
}

/// Merge a late runtime fatal immediately before deciding manifest planned status.
pub fn resolve_final_planned_stop(
    requested: bool,
    fatal_diagnostic: &mut Option<String>,
    late_fatal: Option<String>,
    stop_reason: &mut &'static str,
) -> bool {
    if fatal_diagnostic.is_none() {
        *fatal_diagnostic = late_fatal;
    }
    if fatal_diagnostic.is_some() {
        *stop_reason = "fatal-semantic-trust";
        false
    } else {
        requested
    }
}
