
mod db;
mod auth;
mod queries;

use std::env;
use std::net::SocketAddr;
use axum::response::Html;
use std::time::Duration;

use axum::{
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    middleware,
    routing::{get, post},
    Json, Router,
};

use axum_server::tls_rustls::RustlsConfig;

use chrono::DateTime;
use common::{Batch, Event};
use sqlx::PgPool;

async fn health_check() -> &'static str {
    "Receiver is healthy"
}

async fn ingest(
    State(pool): State<PgPool>,
    Json(batch): Json<Batch>,
) -> (StatusCode, &'static str) {

    // Validate batch metadata
    if batch.agent_id.trim().is_empty()
        || batch.hostname.trim().is_empty()
        || batch.events.is_empty()
        || batch.events.len() > 1000
    {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid batch",
        );
    }

    // Validate individual events
    for event in &batch.events {
        match event {
            Event::Log {
                file_path,
                timestamp,
                ..
            } => {
                if file_path.trim().is_empty()
                    || DateTime::parse_from_rfc3339(
                        timestamp
                    ).is_err()
                {
                    return (
                        StatusCode::BAD_REQUEST,
                        "Invalid log event",
                    );
                }
            }

            Event::Metric {
                name,
                value,
                timestamp,
                ..
            } => {
                if name.trim().is_empty()
                    || !value.is_finite()
                    || DateTime::parse_from_rfc3339(
                        timestamp
                    ).is_err()
                {
                    return (
                        StatusCode::BAD_REQUEST,
                        "Invalid metric event",
                    );
                }
            }
        }
    }

    // Transactional database storage
    match db::store_batch(&pool, &batch).await {
        Ok(true) => (
            StatusCode::OK,
            "Batch stored successfully",
        ),

        Ok(false) => (
            StatusCode::OK,
            "Batch already stored",
        ),

        Err(error) => {
            eprintln!(
                "Database ingestion failed: {}",
                error
            );

            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Database unavailable",
            )
        }
    }
}

#[tokio::main]
async fn main() -> Result<
    (),
    Box<dyn std::error::Error>
> {
    dotenvy::dotenv().ok();

    // Initialize TLS cryptographic provider
    rustls::crypto::ring::default_provider()
        .install_default()
        .map_err(|_| {
            "Failed to install TLS provider"
        })?;

    let database_url =
        env::var("DATABASE_URL")?;

    let agent_token =
        env::var("AGENT_TOKEN")?;

    if agent_token.trim().is_empty() {
        return Err(
            "AGENT_TOKEN cannot be empty".into()
        );
    }

    // Connect to PostgreSQL
    let pool = db::connect(&database_url).await?;

    println!("PostgreSQL connection successful");

    // Run database migrations
    db::migrate(&pool).await?;

    println!("Database migrations completed");

    // Authenticated routes
    let protected_routes = Router::new()
        .route("/ingest", post(ingest))
        .route("/logs", get(queries::get_logs))
        .route(
            "/metrics/latest",
            get(queries::get_latest_metrics),
        )
        .route_layer(
            middleware::from_fn_with_state(
                agent_token,
                auth::authenticate,
            )
        );

    // Public health endpoint
    let app = Router::new()
    .route("/health", get(health_check))
    .route("/dashboard", get(dashboard))
    .merge(protected_routes)
    .layer(DefaultBodyLimit::max(2 * 1024 * 1024))
    .with_state(pool);

    // Load TLS certificate and private key
    let tls_config = RustlsConfig::from_pem_file(
        "certs/server.crt",
        "certs/server.key",
    ).await?;

    // Configurable receiver bind address
    let address: SocketAddr =
        env::var("RECEIVER_BIND")
            .unwrap_or_else(|_| {
                "127.0.0.1:3000".to_owned()
            })
            .parse()?;

    // Graceful shutdown handle
    let handle = axum_server::Handle::new();

    let shutdown_handle = handle.clone();

    tokio::spawn(async move {
        shutdown_signal().await;

        println!("Receiver shutdown requested");

        shutdown_handle.graceful_shutdown(
            Some(Duration::from_secs(15))
        );
    });

    println!("==============================");
    println!("Mini Observability Receiver");
    println!("==============================");
    println!("HTTPS enabled");
    println!("Listening on {}", address);

    // Start HTTPS server
    axum_server::bind_rustls(
        address,
        tls_config,
    )
    .handle(handle)
    .serve(app.into_make_service())
    .await?;

    Ok(())
}

// Cross-platform shutdown handling
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("Ctrl+C handler failed");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(
            tokio::signal::unix::SignalKind::terminate()
        )
        .expect("SIGTERM handler failed")
        .recv()
        .await;
    };

    #[cfg(not(unix))]
    let terminate =
        std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

async fn dashboard() -> Html<&'static str> {
    Html(include_str!("../static/dashboard.html"))
}