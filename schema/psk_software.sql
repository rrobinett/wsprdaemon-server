-- psk.software
--
-- The decoding software a receiver's station DECLARED, which
-- `pskreporter_forwarder.py` reports to PSKReporter for that receiver's
-- forwarded spots (e.g. `SigMonD 3.99`).  Ledger item
-- spot-software-name-sigmond.
--
-- Written at ingest from the tar's uploads_config.txt
-- (`CLIENT_SOFTWARE` + `CLIENT_SOFTWARE_VERSION`, both required); mirrored
-- inline in `setup_psk_software_table()` so a fresh wd self-bootstraps.
--
-- `key` is the bare `rx_sign`, as in `psk.reporter`.  A receiver with no
-- row keeps the forwarder's PSKREPORTER_FORWARD_SOFTWARE (default
-- `WD_4.0`), so wsprdaemon classic stations see no change.
--
-- Ordered by (key, software) so a station's move to a new release is a
-- NEW row that ch-sync-peers replicates; an identical repeat collapses.

CREATE TABLE IF NOT EXISTS psk.software
(
    -- keep: one small row per station per declared release; the forwarder reads the newest
    `key`        String    CODEC(ZSTD(3)),
    `software`   String    CODEC(ZSTD(3)),
    `updated_at` DateTime  CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (`key`, software)
SETTINGS index_granularity = 8192;
