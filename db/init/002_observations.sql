-- Preserve exchange precision and per-pair acceptance order for Kraken v1.
ALTER TABLE ticks.ticks
  ADD COLUMN IF NOT EXISTS observation_no bigint,
  ADD COLUMN IF NOT EXISTS exchange_time numeric,
  ADD COLUMN IF NOT EXISTS side text,
  ADD COLUMN IF NOT EXISTS order_type text,
  ADD COLUMN IF NOT EXISTS misc text;
CREATE UNIQUE INDEX IF NOT EXISTS ix_ticks_observation_no
  ON ticks.ticks (provider_id, observation_no) WHERE observation_no IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_ticks_observation_tail
  ON ticks.ticks (provider_id, ticker, observation_no DESC) WHERE exchange_time IS NOT NULL;
