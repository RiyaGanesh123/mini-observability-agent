
use axum::{
    extract::{Query, State},
    http::StatusCode,
    Json,
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};

// Query parameters for log search
#[derive(Deserialize)]
pub struct LogQuery {
    hostname: Option<String>,
    keyword: Option<String>,
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    limit: Option<i64>,
}

// Structure returned by the logs API
#[derive(Serialize, FromRow)]
pub struct LogRecord {
    hostname: String,
    agent_id: String,
    file_path: String,
    message: String,
    timestamp: DateTime<Utc>,
}

// Retrieve logs with optional filters
pub async fn get_logs(
    State(pool): State<PgPool>,
    Query(params): Query<LogQuery>,
) -> Result<Json<Vec<LogRecord>>, (StatusCode, &'static str)> {

    let limit = params.limit.unwrap_or(100).clamp(1, 1000);

    if let (Some(from), Some(to)) = (&params.from, &params.to) {
        if from > to {
            return Err((
                StatusCode::BAD_REQUEST,
                "Invalid time range",
            ));
        }
    }

    let logs = sqlx::query_as::<_, LogRecord>(
        "SELECT
            b.hostname,
            b.agent_id,
            l.file_path,
            l.message,
            l.timestamp
         FROM logs l
         JOIN batches b ON l.batch_id = b.batch_id
         WHERE ($1::text IS NULL OR b.hostname = $1)
           AND ($2::text IS NULL OR
                STRPOS(LOWER(l.message), LOWER($2)) > 0)
           AND ($3::timestamptz IS NULL OR l.timestamp >= $3)
           AND ($4::timestamptz IS NULL OR l.timestamp <= $4)
         ORDER BY l.timestamp DESC, l.id DESC
         LIMIT $5"
    )
    .bind(params.hostname)
    .bind(params.keyword)
    .bind(params.from)
    .bind(params.to)
    .bind(limit)
    .fetch_all(&pool)
    .await
    .map_err(|error| {
        eprintln!("Log query failed: {}", error);
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Database query failed",
        )
    })?;

    Ok(Json(logs))
}

// Query parameters for latest metrics
#[derive(Deserialize)]
pub struct MetricQuery {
    hostname: String,
}

// Structure returned by the metrics API
#[derive(Serialize, FromRow)]
pub struct MetricRecord {
    hostname: String,
    name: String,
    value: f64,
    timestamp: DateTime<Utc>,
    dimensions: serde_json::Value,
}

// Retrieve the latest value of each metric
pub async fn get_latest_metrics(
    State(pool): State<PgPool>,
    Query(params): Query<MetricQuery>,
) -> Result<Json<Vec<MetricRecord>>, (StatusCode, &'static str)> {

    if params.hostname.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "Hostname cannot be empty",
        ));
    }

    let metrics = sqlx::query_as::<_, MetricRecord>(
        "SELECT DISTINCT ON (m.name, m.dimensions)
            b.hostname,
            m.name,
            m.value,
            m.timestamp,
            m.dimensions
         FROM metrics m
         JOIN batches b ON m.batch_id = b.batch_id
         WHERE b.hostname = $1
         ORDER BY m.name, m.dimensions,
                  m.timestamp DESC, m.id DESC"
    )
    .bind(params.hostname)
    .fetch_all(&pool)
    .await
    .map_err(|error| {
        eprintln!("Metric query failed: {}", error);
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "Database query failed",
        )
    })?;

    Ok(Json(metrics))
}
