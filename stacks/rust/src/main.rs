use std::time::Instant;
use tokio::net::TcpListener;
use tokio::signal;
use tracing::{error, info};
use webhook_ingestor::config::Config;
use webhook_ingestor::httpapi::{AppState, build_router};
use webhook_ingestor::idempotency::MemoryStore;
use webhook_ingestor::security::Verifier;
use webhook_ingestor::telemetry::{Metrics, Tracer};
use webhook_ingestor::worker::{PoolConfig, WorkerPool};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("info".parse().expect("valid directive")),
        )
        .init();

    let cfg = match Config::from_env() {
        Ok(c) => c,
        Err(err) => {
            error!(error = %err, "configuration error");
            std::process::exit(1);
        }
    };

    let store = MemoryStore::new();
    let metrics = Metrics::new(cfg.queue_capacity);
    let tracer = Tracer::new(cfg.service_name.clone(), cfg.otlp_endpoint.clone());
    let pool = WorkerPool::start(
        PoolConfig {
            worker_count: cfg.worker_count,
            queue_capacity: cfg.queue_capacity,
            max_attempts: cfg.max_attempts,
            base_backoff: cfg.base_backoff,
            max_backoff: cfg.max_backoff,
        },
        store.clone(),
        metrics.clone(),
        tracer.clone(),
    );

    let state = AppState {
        service_name: cfg.service_name.clone(),
        git_sha: cfg.git_sha.clone(),
        build_id: cfg.build_id.clone(),
        started_at: Instant::now(),
        verifier: Verifier::new(
            cfg.hmac_secret.clone().into_bytes(),
            cfg.hmac_secret_secondary.clone().map(String::into_bytes),
            cfg.replay_window.as_secs() as i64,
        ),
        store,
        pool: pool.clone(),
        metrics,
        tracer: tracer.clone(),
    };

    let app = build_router(state);
    let listener = TcpListener::bind(&cfg.listen_addr)
        .await
        .expect("bind listen address");
    info!(listen_addr = %cfg.listen_addr, git_sha = %cfg.git_sha, build_id = %cfg.build_id, "webhook-ingestor started");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server exited abnormally");

    info!("draining bounded worker pool");
    let _ = tokio::time::timeout(cfg.shutdown_timeout, pool.shutdown()).await;
    tracer.shutdown().await;
    info!("graceful shutdown complete");
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) = signal::unix::signal(signal::unix::SignalKind::terminate()) {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}
