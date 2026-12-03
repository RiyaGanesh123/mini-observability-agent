
CREATE TABLE batches (
    batch_id UUID PRIMARY KEY,
    agent_id TEXT NOT NULL,
    hostname TEXT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE logs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id UUID NOT NULL REFERENCES batches(batch_id),
    file_path TEXT NOT NULL,
    message TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL
);

CREATE TABLE metrics (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id UUID NOT NULL REFERENCES batches(batch_id),
    name TEXT NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    dimensions JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX idx_batches_hostname
ON batches(hostname);

CREATE INDEX idx_logs_batch_timestamp
ON logs(batch_id, timestamp DESC);

CREATE INDEX idx_logs_timestamp
ON logs(timestamp DESC);

CREATE INDEX idx_metrics_batch_timestamp
ON metrics(batch_id, timestamp DESC);

CREATE INDEX idx_metrics_name_timestamp
ON metrics(name, timestamp DESC);
