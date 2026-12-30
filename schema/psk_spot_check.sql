-- psk.spot_check
--
-- What pskreporter_forwarder's plausibility check (psk_plausibility.py)
-- decided about a spot.  Only spots it questioned appear here; psk.spots
-- itself is never changed.  The forwarder runs this file at start when
-- PSKREPORTER_FORWARDER_CHECK=report.
--
--   outcome  released    questioned, then confirmed after `waited_s`
--            withheld    never confirmed: would NOT have been posted
--            unresolved  still waiting when the forwarder stopped
--            flagged     would be posted; the callsign deserves a note
--   reason   not_a_call, contradicted, first_hearing, grid_jump,
--            grid_country, two_places
--
-- `mode_run` is 'report' while the check only reports (the spot WAS posted).
-- Local to the server that leads; ch-sync-peers does not copy it.

CREATE TABLE IF NOT EXISTS psk.spot_check
(
    `time`       DateTime                CODEC(Delta(4), ZSTD(3)),
    `checked_at` DateTime                CODEC(Delta(4), ZSTD(3)),
    `mode`       LowCardinality(String)  CODEC(ZSTD(3)),
    `rx_sign`    LowCardinality(String)  CODEC(ZSTD(3)),
    `tx_call`    String                  CODEC(ZSTD(3)),
    `grid`       String                  CODEC(ZSTD(3)),
    `frequency`  UInt64                  CODEC(ZSTD(3)),
    `snr_db`     Nullable(Int16)         CODEC(ZSTD(3)),
    `message`    String                  CODEC(ZSTD(3)),
    `outcome`    LowCardinality(String)  CODEC(ZSTD(3)),
    `reason`     LowCardinality(String)  CODEC(ZSTD(3)),
    `detail`     String                  CODEC(ZSTD(3)),
    `waited_s`   UInt32                  CODEC(ZSTD(3)),
    `mode_run`   LowCardinality(String)  CODEC(ZSTD(3)),
    `version`    LowCardinality(String)  CODEC(ZSTD(3))
)
ENGINE = ReplacingMergeTree(checked_at)
ORDER BY (mode, rx_sign, time, frequency, tx_call, reason, detail)
TTL checked_at + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;
