use crate::idempotency::{EventRecord, MemoryStore, StoreError};
use crate::telemetry::{Metrics, TraceContext, Tracer};
use rand::Rng;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

#[derive(Debug, Clone)]
pub struct PoolConfig {
    pub worker_count: usize,
    pub queue_capacity: usize,
    pub max_attempts: u32,
    pub base_backoff: Duration,
    pub max_backoff: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PoolError {
    QueueFull,
    Draining,
    Store(StoreError),
}

struct Job {
    idempotency_key: String,
    trace: TraceContext,
}

pub struct WorkerPool {
    tx: Mutex<Option<mpsc::Sender<Job>>>,
    store: MemoryStore,
    metrics: Metrics,
    queue_capacity: usize,
    queue_depth: Arc<AtomicUsize>,
    draining: Arc<AtomicBool>,
    handles: Mutex<Vec<JoinHandle<()>>>,
}

impl WorkerPool {
    pub fn start(
        cfg: PoolConfig,
        store: MemoryStore,
        metrics: Metrics,
        tracer: Tracer,
    ) -> Arc<Self> {
        let (tx, rx) = mpsc::channel::<Job>(cfg.queue_capacity);
        let shared_rx = Arc::new(Mutex::new(rx));
        let queue_depth = Arc::new(AtomicUsize::new(0));
        let draining = Arc::new(AtomicBool::new(false));

        let mut handles = Vec::with_capacity(cfg.worker_count);
        for worker_id in 0..cfg.worker_count {
            let rx_clone = Arc::clone(&shared_rx);
            let store_clone = store.clone();
            let metrics_clone = metrics.clone();
            let tracer_clone = tracer.clone();
            let depth_clone = Arc::clone(&queue_depth);
            let max_attempts = cfg.max_attempts;
            let base_backoff = cfg.base_backoff;
            let max_backoff = cfg.max_backoff;

            handles.push(tokio::spawn(async move {
                loop {
                    let maybe_job = {
                        let mut guard = rx_clone.lock().await;
                        guard.recv().await
                    };
                    let Some(job) = maybe_job else {
                        break;
                    };
                    let current = depth_clone.fetch_sub(1, Ordering::SeqCst).saturating_sub(1);
                    metrics_clone.set_queue_depth(current);
                    process_job(
                        worker_id,
                        job,
                        &store_clone,
                        &metrics_clone,
                        &tracer_clone,
                        max_attempts,
                        base_backoff,
                        max_backoff,
                    )
                    .await;
                }
            }));
        }

        Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            store,
            metrics,
            queue_capacity: cfg.queue_capacity,
            queue_depth,
            draining,
            handles: Mutex::new(handles),
        })
    }

    pub async fn enqueue(
        &self,
        idempotency_key: String,
        trace: TraceContext,
    ) -> Result<(), PoolError> {
        if self.draining.load(Ordering::SeqCst) {
            return Err(PoolError::Draining);
        }
        let guard = self.tx.lock().await;
        let Some(tx) = guard.as_ref() else {
            return Err(PoolError::Draining);
        };
        match tx.try_send(Job {
            idempotency_key,
            trace,
        }) {
            Ok(()) => {
                let current = self.queue_depth.fetch_add(1, Ordering::SeqCst) + 1;
                self.metrics.set_queue_depth(current);
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(_)) => Err(PoolError::QueueFull),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(PoolError::Draining),
        }
    }

    pub async fn replay(
        &self,
        idempotency_key: &str,
        trace: TraceContext,
    ) -> Result<EventRecord, PoolError> {
        if self.draining.load(Ordering::SeqCst) {
            return Err(PoolError::Draining);
        }
        let rec = self
            .store
            .replay_from_dlq(idempotency_key)
            .map_err(PoolError::Store)?;
        self.metrics.set_dlq_depth(self.store.dlq_count());
        self.metrics.inc_processed("replayed");
        if let Err(err) = self.enqueue(idempotency_key.to_string(), trace).await {
            let _ = self.store.mark_processing(idempotency_key);
            let _ = self
                .store
                .mark_dead_lettered(idempotency_key, format!("replay enqueue failed: {err:?}"));
            self.metrics.set_dlq_depth(self.store.dlq_count());
            return Err(err);
        }
        Ok(rec)
    }

    pub fn is_ready(&self) -> bool {
        !self.draining.load(Ordering::SeqCst)
    }

    pub fn queue_depth(&self) -> usize {
        self.queue_depth.load(Ordering::SeqCst)
    }

    pub fn queue_capacity(&self) -> usize {
        self.queue_capacity
    }

    pub async fn shutdown(&self) {
        self.draining.store(true, Ordering::SeqCst);
        {
            let mut guard = self.tx.lock().await;
            guard.take();
        }
        let mut handles = self.handles.lock().await;
        for h in handles.drain(..) {
            let _ = h.await;
        }
        self.metrics.set_queue_depth(0);
    }
}

#[allow(clippy::too_many_arguments)]
async fn process_job(
    worker_id: usize,
    job: Job,
    store: &MemoryStore,
    metrics: &Metrics,
    tracer: &Tracer,
    max_attempts: u32,
    base_backoff: Duration,
    max_backoff: Duration,
) {
    loop {
        let rec = match store.mark_processing(&job.idempotency_key) {
            Ok(r) => r,
            Err(err) => {
                metrics.inc_store_error("transition");
                error!(
                    worker_id,
                    trace_id = %job.trace.trace_id,
                    span_id = %job.trace.span_id,
                    idempotency_key = %job.idempotency_key,
                    error = ?err,
                    "failed to mark event processing"
                );
                return;
            }
        };

        let mut attrs = BTreeMap::new();
        attrs.insert("event.id".to_string(), rec.event_id.clone());
        attrs.insert("idempotency.key".to_string(), rec.idempotency_key.clone());
        attrs.insert("attempt".to_string(), rec.attempts.to_string());
        let (span_tc, span_guard) = tracer.start_span(&job.trace, "webhook.process", attrs);

        let start = Instant::now();
        let outcome = execute_default_handler(&rec);
        let elapsed = start.elapsed().as_secs_f64();
        metrics.observe_duration(elapsed);
        span_guard.finish(outcome.as_ref().err().cloned());

        match outcome {
            Ok(()) => {
                if let Err(err) = store.mark_succeeded(&rec.idempotency_key) {
                    metrics.inc_store_error("transition");
                    error!(trace_id = %span_tc.trace_id, span_id = %span_tc.span_id, event_id = %rec.event_id, idempotency_key = %rec.idempotency_key, error = ?err, "failed to mark succeeded");
                    return;
                }
                metrics.inc_processed("succeeded");
                info!(
                    trace_id = %span_tc.trace_id,
                    span_id = %span_tc.span_id,
                    event_id = %rec.event_id,
                    idempotency_key = %rec.idempotency_key,
                    attempts = rec.attempts,
                    duration_seconds = elapsed,
                    "webhook event processed"
                );
                return;
            }
            Err(err_msg) if rec.attempts < max_attempts => {
                if let Err(err) = store.mark_retry(&rec.idempotency_key, err_msg.clone()) {
                    metrics.inc_store_error("transition");
                    error!(trace_id = %span_tc.trace_id, span_id = %span_tc.span_id, event_id = %rec.event_id, idempotency_key = %rec.idempotency_key, error = ?err, "failed to mark retry");
                    return;
                }
                metrics.inc_processed("retried");
                let delay = backoff_delay(rec.attempts, base_backoff, max_backoff);
                warn!(
                    trace_id = %span_tc.trace_id,
                    span_id = %span_tc.span_id,
                    event_id = %rec.event_id,
                    idempotency_key = %rec.idempotency_key,
                    attempts = rec.attempts,
                    backoff_ms = delay.as_millis() as u64,
                    error = %err_msg,
                    "webhook event failed; retrying after backoff"
                );
                tokio::time::sleep(delay).await;
            }
            Err(err_msg) => {
                if let Err(err) = store.mark_dead_lettered(&rec.idempotency_key, err_msg.clone()) {
                    metrics.inc_store_error("transition");
                    error!(trace_id = %span_tc.trace_id, span_id = %span_tc.span_id, event_id = %rec.event_id, idempotency_key = %rec.idempotency_key, error = ?err, "failed to mark dead-lettered");
                    return;
                }
                metrics.inc_processed("dead_lettered");
                metrics.set_dlq_depth(store.dlq_count());
                error!(
                    trace_id = %span_tc.trace_id,
                    span_id = %span_tc.span_id,
                    event_id = %rec.event_id,
                    idempotency_key = %rec.idempotency_key,
                    attempts = rec.attempts,
                    error = %err_msg,
                    "webhook event dead-lettered after exhausting retries"
                );
                return;
            }
        }
    }
}

fn execute_default_handler(rec: &EventRecord) -> Result<(), String> {
    if let Some(mode) = rec
        .raw_payload
        .get("simulate_failure")
        .and_then(|v| v.as_str())
    {
        if mode == "permanent" {
            return Err("simulated permanent downstream failure".to_string());
        }
        if mode == "transient_once" && rec.attempts == 1 {
            return Err("simulated transient downstream failure".to_string());
        }
    }
    Ok(())
}

pub fn backoff_delay(attempt: u32, base: Duration, max: Duration) -> Duration {
    let exp = attempt.saturating_sub(1).min(10);
    let factor = 1u32 << exp;
    let capped = base.saturating_mul(factor).min(max);
    let max_ms = capped.as_millis() as u64;
    if max_ms == 0 {
        return Duration::from_millis(0);
    }
    let jitter_ms = rand::rng().random_range(0..=max_ms);
    Duration::from_millis(jitter_ms)
}
