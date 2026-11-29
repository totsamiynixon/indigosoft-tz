BEGIN;
CREATE FUNCTION ticks.confirmed_prefix(covered int8multirange, first_seq bigint)
RETURNS bigint LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $prefix$
    SELECT coalesce((SELECT upper(span)-1 FROM unnest(covered) span WHERE span @> first_seq), first_seq-1);
$prefix$;

-- These functions run with the storage variant's search_path, like the batch SQL.
CREATE FUNCTION ticks.start_trade_collection(source text, pair text, candidate bigint)
RETURNS void LANGUAGE plpgsql AS $start$
BEGIN
    INSERT INTO trade_collection_starts(provider_id, instrument, first_seq) VALUES (source, pair, candidate)
    ON CONFLICT (provider_id) DO NOTHING;
    IF FOUND THEN
        -- This first observation may still be in RAM when the process stops.
        INSERT INTO trade_recovery_gaps(provider_id, span) VALUES (source, int8range(candidate,candidate,'[]'));
    END IF;
END
$start$;

CREATE FUNCTION ticks.update_trade_gaps() RETURNS trigger LANGUAGE plpgsql AS $gaps$
DECLARE
    prior int8multirange := '{}';
    added int8multirange;
    previous_end bigint;
    latest_end bigint;
    old_gap record;
BEGIN
    IF TG_OP = 'UPDATE' THEN prior := OLD.confirmed_ranges; END IF;
    added := NEW.confirmed_ranges - prior;
    IF isempty(added) THEN RETURN NULL; END IF;

    -- Replace touched rows only. A late HTTP completion references the old id and cannot overwrite its children.
    FOR old_gap IN DELETE FROM trade_recovery_gaps
        WHERE provider_id = NEW.provider_id AND span && added RETURNING *
    LOOP
        INSERT INTO trade_recovery_gaps(provider_id, span, first_seen, status, next_attempt,
            attempts, empty_attempts, first_empty_at, last_attempt_at, last_progress_at)
        SELECT NEW.provider_id, part, old_gap.first_seen,
            CASE WHEN old_gap.status = 'suspended' THEN 'suspended' ELSE 'progress' END,
            CASE WHEN old_gap.status <> 'suspended' THEN now() END,
            old_gap.attempts, old_gap.empty_attempts, old_gap.first_empty_at, old_gap.last_attempt_at, now()
        FROM unnest(int8multirange(old_gap.span) - added) AS part;
    END LOOP;

    -- The start transaction already scheduled the first number. Previously known gaps keep their own clocks.
    previous_end := greatest(NEW.collection_start + 1, upper(range_merge(prior)));
    latest_end := upper(range_merge(NEW.confirmed_ranges));
    IF latest_end > previous_end THEN
        INSERT INTO trade_recovery_gaps(provider_id, span)
        SELECT NEW.provider_id, part FROM unnest(
            int8multirange(int8range(previous_end, latest_end)) - NEW.confirmed_ranges) AS part;
    END IF;
    RETURN NULL;
END
$gaps$;

-- Install identical objects in each isolated variant without copying its data into another schema.
DO $install$
DECLARE ns text;
BEGIN
    FOREACH ns IN ARRAY ARRAY['ticks','ticks_results','ticks_staged'] LOOP
        PERFORM set_config('search_path', quote_ident(ns), true);
        EXECUTE $ddl$
CREATE TABLE trade_collection_starts (
    provider_id text PRIMARY KEY, instrument text NOT NULL CHECK (instrument = 'BTC-PERPETUAL'),
    first_seq bigint NOT NULL CHECK (first_seq > 0 AND first_seq < 9223372036854775807),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE trade_recovery_gaps (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL REFERENCES trade_collection_starts,
    span int8range NOT NULL CHECK (NOT isempty(span) AND NOT lower_inf(span) AND lower(span) > 0 AND NOT upper_inf(span)),
    first_seen timestamptz NOT NULL DEFAULT now(), next_attempt timestamptz DEFAULT now(),
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','empty','progress','unavailable','suspended')),
    attempts integer NOT NULL DEFAULT 0, empty_attempts integer NOT NULL DEFAULT 0,
    first_empty_at timestamptz, last_attempt_at timestamptz, last_progress_at timestamptz,
    lease uuid, CHECK ((status = 'suspended') = (next_attempt IS NULL))
);
CREATE INDEX trade_gap_due ON trade_recovery_gaps(provider_id, next_attempt, id) WHERE next_attempt IS NOT NULL;
CREATE INDEX trade_gap_span ON trade_recovery_gaps USING gist(span);

ALTER TABLE provider_checkpoints ADD COLUMN collection_start bigint;
ALTER TABLE provider_checkpoints DROP CONSTRAINT deribit_confirmed_position;
-- Version 004 promised coverage from 1. In particular seq=0 can mean an outstanding gap.
INSERT INTO trade_collection_starts(provider_id, instrument, first_seq)
SELECT provider_id, 'BTC-PERPETUAL', 1 FROM provider_checkpoints WHERE provider_id = 'deribit-btc-perpetual';
UPDATE provider_checkpoints SET collection_start = 1 WHERE provider_id = 'deribit-btc-perpetual';
ALTER TABLE provider_checkpoints ADD CONSTRAINT deribit_confirmed_position CHECK (
    provider_id <> 'deribit-btc-perpetual' OR
    (collection_start IS NOT NULL AND epoch = 0 AND seq = ticks.confirmed_prefix(confirmed_ranges, collection_start)));
INSERT INTO trade_recovery_gaps(provider_id, span)
SELECT provider_id, gap FROM provider_checkpoints
CROSS JOIN LATERAL unnest(int8multirange(int8range(collection_start,
    coalesce(upper(range_merge(confirmed_ranges)), collection_start + 1))) - confirmed_ranges) gap
WHERE provider_id = 'deribit-btc-perpetual';

CREATE TRIGGER maintain_trade_gaps AFTER INSERT OR UPDATE OF confirmed_ranges ON provider_checkpoints
FOR EACH ROW WHEN (NEW.collection_start IS NOT NULL) EXECUTE FUNCTION ticks.update_trade_gaps();
$ddl$;
        IF ns = 'ticks_staged' AND EXISTS (
            SELECT 1 FROM ticks_staged.pending_stream_batches WHERE provider_id = 'deribit-btc-perpetual'
        ) THEN
            -- COMMIT 1 may have survived with no checkpoint yet under the old contract.
            PERFORM ticks.start_trade_collection('deribit-btc-perpetual','BTC-PERPETUAL',1);
        END IF;
    END LOOP;
END
$install$;
COMMIT;
