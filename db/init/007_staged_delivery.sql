BEGIN;
-- Stop the old writer before upgrading. Its journal fills in the receipt for an
-- unfinished legacy batch on replay. Such a row remains ahead of newer work.
ALTER TABLE ticks_staged.pending_stream_batches RENAME TO legacy_pending_stream_batches;
CREATE TABLE ticks_staged.pending_stream_batches (
    ticket bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id uuid NOT NULL UNIQUE,
    receipt bytea,
    rejected_stored boolean NOT NULL DEFAULT false
);
INSERT INTO ticks_staged.pending_stream_batches(batch_id)
SELECT DISTINCT batch_id FROM ticks_staged.legacy_pending_stream_batches ORDER BY batch_id;
DROP TABLE ticks_staged.legacy_pending_stream_batches;
COMMIT;
