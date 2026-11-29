BEGIN;

-- Unioning actual receipts preserves holes even when concurrent writers finish out of order.
CREATE OR REPLACE FUNCTION ticks.confirmed_prefix(covered int8multirange)
RETURNS bigint LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT coalesce((SELECT upper(span) - 1 FROM unnest(covered) AS span WHERE span @> 1::bigint), 0);
$$;

ALTER TABLE ticks.provider_checkpoints ADD COLUMN IF NOT EXISTS confirmed_ranges int8multirange NOT NULL DEFAULT '{}';
ALTER TABLE ticks_results.provider_checkpoints ADD COLUMN IF NOT EXISTS confirmed_ranges int8multirange NOT NULL DEFAULT '{}';
ALTER TABLE ticks_staged.provider_checkpoints ADD COLUMN IF NOT EXISTS confirmed_ranges int8multirange NOT NULL DEFAULT '{}';
ALTER TABLE ticks.ticks ADD COLUMN IF NOT EXISTS trade_seq bigint CHECK (trade_seq > 0);
ALTER TABLE ticks.rejected_ticks ADD COLUMN IF NOT EXISTS trade_seq bigint CHECK (trade_seq > 0);
ALTER TABLE ticks_results.ingest_results ADD COLUMN IF NOT EXISTS trade_seq bigint CHECK (trade_seq > 0);
ALTER TABLE ticks_staged.ticks ADD COLUMN IF NOT EXISTS trade_seq bigint CHECK (trade_seq > 0);
ALTER TABLE ticks_staged.rejected_ticks ADD COLUMN IF NOT EXISTS trade_seq bigint CHECK (trade_seq > 0);

-- A max-sequence checkpoint submitted by another caller must never skip a Deribit gap.
DO $constraint$
DECLARE ns text;
BEGIN
  FOREACH ns IN ARRAY ARRAY['ticks', 'ticks_results', 'ticks_staged'] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'deribit_confirmed_position'
      AND conrelid = format('%I.provider_checkpoints', ns)::regclass) THEN
      EXECUTE format('ALTER TABLE %I.provider_checkpoints ADD CONSTRAINT deribit_confirmed_position
        CHECK (provider_id <> ''deribit-btc-perpetual'' OR (epoch = 0 AND seq = ticks.confirmed_prefix(confirmed_ranges)))', ns);
    END IF;
  END LOOP;
END $constraint$;

CREATE OR REPLACE VIEW ticks_results.ticks AS
 SELECT provider_id, trade_id, ticker, price, volume, traded_at, received_at, content_hash,
        observation_no, exchange_time, side, order_type, misc, trade_seq
 FROM ticks_results.ingest_results WHERE status = 'valid';

COMMIT;
