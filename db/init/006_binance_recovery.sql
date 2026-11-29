BEGIN;
CREATE TABLE ticks.binance_recovery (
    provider_id text NOT NULL,
    instrument text NOT NULL,
    from_id bigint NOT NULL CHECK (from_id >= 0),
    until_id bigint,
    generation uuid NOT NULL,
    PRIMARY KEY (provider_id, instrument)
);
CREATE TABLE ticks_results.binance_recovery (LIKE ticks.binance_recovery INCLUDING ALL);
CREATE TABLE ticks_staged.binance_recovery (LIKE ticks.binance_recovery INCLUDING ALL);
COMMIT;
