
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::time::Duration;
use common::{Batch, Event};

pub async fn connect(
    database_url: &str
) -> Result<PgPool, sqlx::Error> {
    PgPoolOptions::new()
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(5))
        .connect(database_url)
        .await
}

pub async fn migrate(
    pool: &PgPool
) -> Result<(), sqlx::migrate::MigrateError> {
    sqlx::migrate!("./migrations")
        .run(pool)
        .await
}


pub async fn store_batch(
    pool: &PgPool,
    batch: &Batch,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;

    let result = sqlx::query(
        "INSERT INTO batches (batch_id, agent_id, hostname)
         VALUES ($1, $2, $3)
         ON CONFLICT (batch_id) DO NOTHING"
    )
    .bind(batch.batch_id)
    .bind(&batch.agent_id)
    .bind(&batch.hostname)
    .execute(&mut *tx)
    .await?;

    if result.rows_affected() == 0 {
        tx.commit().await?;
        return Ok(false);
    }

    for event in &batch.events {
        match event {
            Event::Log {
                file_path,
                message,
                timestamp,
                ..
            } => {
                sqlx::query(
                    "INSERT INTO logs
                     (batch_id, file_path, message, timestamp)
                     VALUES ($1, $2, $3, $4::text::timestamptz)"
                )
                .bind(batch.batch_id)
                .bind(file_path)
                .bind(message)
                .bind(timestamp)
                .execute(&mut *tx)
                .await?;
            }

            Event::Metric {
    name,
    value,
    timestamp,
    dimensions,
} => {
    sqlx::query(
        "INSERT INTO metrics
         (batch_id, name, value, timestamp, dimensions)
         VALUES ($1, $2, $3, $4::text::timestamptz, $5)"
    )
    .bind(batch.batch_id)
    .bind(name)
    .bind(*value)
    .bind(timestamp)
    .bind(sqlx::types::Json(dimensions))
    .execute(&mut *tx)
    .await?;
}
        }
    }

    tx.commit().await?;

    Ok(true)
}



