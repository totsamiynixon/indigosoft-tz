BEGIN;

CREATE SCHEMA IF NOT EXISTS ticks_results;
CREATE TABLE IF NOT EXISTS ticks_results.ingest_results (
  provider_id text NOT NULL,
  received_at timestamptz NOT NULL,
  trade_id text, ticker text, price numeric, volume numeric, traded_at timestamptz, content_hash bigint,
  observation_no bigint, exchange_time numeric, side text, order_type text, misc text,
  payload_hash bigint, reason_code text, reason text, raw_payload text,
  status text GENERATED ALWAYS AS (CASE WHEN reason_code IS NULL THEN 'valid' ELSE 'rejected' END) STORED,
  CHECK (
    (status = 'valid' AND trade_id IS NOT NULL AND ticker IS NOT NULL
      AND price IS NOT NULL AND price > 0 AND volume IS NOT NULL AND volume > 0
      AND traded_at IS NOT NULL AND content_hash IS NOT NULL
      AND payload_hash IS NULL AND reason IS NULL AND raw_payload IS NULL)
    OR
    (status = 'rejected' AND payload_hash IS NOT NULL AND reason_code IS NOT NULL
      AND reason IS NOT NULL AND raw_payload IS NOT NULL AND trade_id IS NULL AND ticker IS NULL
      AND price IS NULL AND volume IS NULL AND traded_at IS NULL AND content_hash IS NULL AND observation_no IS NULL)
  ),
  CHECK ((observation_no IS NULL AND exchange_time IS NULL AND side IS NULL AND order_type IS NULL AND misc IS NULL)
      OR (observation_no IS NOT NULL AND exchange_time IS NOT NULL AND side IS NOT NULL AND order_type IS NOT NULL AND misc IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS valid_trade_key ON ticks_results.ingest_results (provider_id, trade_id) WHERE status = 'valid';
CREATE UNIQUE INDEX IF NOT EXISTS rejection_key ON ticks_results.ingest_results (provider_id, payload_hash, reason_code) WHERE status = 'rejected';
CREATE UNIQUE INDEX IF NOT EXISTS observation_position ON ticks_results.ingest_results (provider_id, observation_no) WHERE observation_no IS NOT NULL;
CREATE INDEX IF NOT EXISTS results_trade_time ON ticks_results.ingest_results (traded_at, provider_id, trade_id) WHERE status = 'valid';
CREATE INDEX IF NOT EXISTS results_observation_tail ON ticks_results.ingest_results (provider_id, ticker, observation_no DESC) WHERE exchange_time IS NOT NULL;
CREATE OR REPLACE VIEW ticks_results.ticks AS
  SELECT provider_id, trade_id, ticker, price, volume, traded_at, received_at, content_hash,
         observation_no, exchange_time, side, order_type, misc
  FROM ticks_results.ingest_results WHERE status = 'valid';
CREATE TABLE IF NOT EXISTS ticks_results.provider_checkpoints (LIKE ticks.provider_checkpoints INCLUDING ALL);

CREATE SCHEMA IF NOT EXISTS ticks_staged;
CREATE TABLE IF NOT EXISTS ticks_staged.ticks (LIKE ticks.ticks INCLUDING ALL);
CREATE TABLE IF NOT EXISTS ticks_staged.rejected_ticks (LIKE ticks.rejected_ticks INCLUDING ALL);
CREATE TABLE IF NOT EXISTS ticks_staged.provider_checkpoints (LIKE ticks.provider_checkpoints INCLUDING ALL);
-- Coordination metadata. Claimed with the ticks, released with the checkpoint.
CREATE TABLE IF NOT EXISTS ticks_staged.pending_stream_batches (
  provider_id text PRIMARY KEY,
  batch_id uuid NOT NULL
);
CREATE INDEX IF NOT EXISTS pending_batch_id ON ticks_staged.pending_stream_batches (batch_id);

COMMIT;
