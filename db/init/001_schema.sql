-- Tick aggregator schema. Applied by the postgres container on first start (docker-entrypoint-initdb.d)
-- and by the integration tests (Testcontainers) with the very same file.

CREATE SCHEMA IF NOT EXISTS ticks;

-- Stored Ticks. The natural key is also the deduplication key across batches and concurrent writers.
CREATE TABLE IF NOT EXISTS ticks.ticks (
  provider_id      text         NOT NULL,
  trade_id          text         NOT NULL,
  ticker           text         NOT NULL,
  price            numeric      NOT NULL CHECK (price > 0),
  volume           numeric      NOT NULL CHECK (volume > 0),
  traded_at       timestamptz  NOT NULL,
  received_at      timestamptz  NOT NULL,
  content_hash     bigint       NOT NULL,
  PRIMARY KEY (provider_id, trade_id)
);

CREATE INDEX IF NOT EXISTS ix_ticks_started ON ticks.ticks (traded_at, provider_id, trade_id);
CREATE INDEX IF NOT EXISTS ix_ticks_ticker  ON ticks.ticks (ticker, traded_at);

-- Quarantine: malformed messages, rule violations, conflicting redeliveries, poison records.
-- Idempotent: re-inserting the same payload with the same reason is a no-op (ON CONFLICT DO NOTHING).
CREATE TABLE IF NOT EXISTS ticks.rejected_ticks (
  provider_id  text        NOT NULL,
  payload_hash bigint      NOT NULL,
  reason_code  text        NOT NULL,
  reason       text        NOT NULL,
  raw_payload  text        NOT NULL,
  received_at  timestamptz NOT NULL,
  PRIMARY KEY (provider_id, payload_hash, reason_code)
);

-- Last durable stream position per provider; written in the same transaction as the data.
-- A newer epoch (provider restarted) replaces the position; within one epoch seq only grows.
CREATE TABLE IF NOT EXISTS ticks.provider_checkpoints (
  provider_id text        PRIMARY KEY,
  epoch       bigint      NOT NULL,
  seq         bigint      NOT NULL,
  updated_at  timestamptz NOT NULL DEFAULT now()
);
