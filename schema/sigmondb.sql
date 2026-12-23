-- sigmondb: registry of chirp (CODAR) and HFDL receptions.
--
-- Provenance: /home/mjh/hamsci/tasks/chirp-registry/2026-11-09-chirp-registry-design.md
-- (Tables section); plan 2026-11-09-sigmondb-first-build, Task 1.
-- Mirrors sigmondb/ddl.py; tests/test_sigmondb_ddl.py keeps the two equal.
-- Regenerate: python3 -m sigmondb.ddl > schema/sigmondb.sql
--
-- Dedup keys: ReplacingMergeTree(ingested_at) collapses a re-ingested row
-- onto its key.  arrival keys on delay to the microsecond (intDiv(delay_ns, 1000)),
-- so a re-run of the detector at the same version replaces rather than doubles
-- only while each delay lands in the same 1 us bin; a delay that moves across a
-- bin edge between runs leaves two rows.
-- `heard` is a materialized view into heard_state; read it with
-- maxMerge(last_time) and argMaxMerge(last_level_db).

CREATE DATABASE IF NOT EXISTS sigmondb;

CREATE TABLE IF NOT EXISTS sigmondb.transmitter
(
    `tx_id` String CODEC(ZSTD(3)),
    `kind` LowCardinality(String) CODEC(ZSTD(3)),
    `network` LowCardinality(String) CODEC(ZSTD(3)),
    `name` String CODEC(ZSTD(3)),
    `status` LowCardinality(String) CODEC(ZSTD(3)),
    `lat` Nullable(Float64) CODEC(ZSTD(3)),
    `lon` Nullable(Float64) CODEC(ZSTD(3)),
    `pos_source` LowCardinality(String) CODEC(ZSTD(3)),
    `pos_sigma_m` Nullable(Float32) CODEC(ZSTD(3)),
    `valid_from` DateTime CODEC(Delta(4), ZSTD(3)),
    `version` UInt32 CODEC(ZSTD(3)),
    `source` String CODEC(ZSTD(3)),
    `note` String CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(valid_from)
ORDER BY (tx_id, valid_from, version);

CREATE TABLE IF NOT EXISTS sigmondb.waveform
(
    `tx_id` String CODEC(ZSTD(3)),
    `valid_from` DateTime CODEC(Delta(4), ZSTD(3)),
    `centre_hz` Float64 CODEC(ZSTD(3)),
    `rate_hz_per_s` Float64 CODEC(ZSTD(3)),
    `period_s` Nullable(Float64) CODEC(ZSTD(3)),
    `duration_s` Nullable(Float64) CODEC(ZSTD(3)),
    `bandwidth_hz` Nullable(Float64) CODEC(ZSTD(3)),
    `gate_period_s` Nullable(Float64) CODEC(ZSTD(3)),
    `gate_duty` Nullable(Float64) CODEC(ZSTD(3)),
    `gate_phase_s` Nullable(Float64) CODEC(ZSTD(3)),
    `frame_s` Nullable(Float64) CODEC(ZSTD(3)),
    `keying_step_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `keying_modulus_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `source` String CODEC(ZSTD(3)),
    `measured_by` String CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY (tx_id, centre_hz, valid_from);

CREATE TABLE IF NOT EXISTS sigmondb.receiver
(
    `reporter_id` String CODEC(ZSTD(3)),
    `host_id` String CODEC(ZSTD(3)),
    `radiod_id` String CODEC(ZSTD(3)),
    `lat` Nullable(Float64) CODEC(ZSTD(3)),
    `lon` Nullable(Float64) CODEC(ZSTD(3)),
    `alt_m` Nullable(Float64) CODEC(ZSTD(3)),
    `pos_source` LowCardinality(String) CODEC(ZSTD(3)),
    `pos_sigma_m` Nullable(Float32) CODEC(ZSTD(3)),
    `antenna` String CODEC(ZSTD(3)),
    `receiver_chain` String CODEC(ZSTD(3)),
    `coherence_group` String CODEC(ZSTD(3)),
    `a_level` LowCardinality(String) CODEC(ZSTD(3)),
    `valid_from` DateTime CODEC(Delta(4), ZSTD(3)),
    `version` UInt32 CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY (reporter_id, valid_from, version);

CREATE TABLE IF NOT EXISTS sigmondb.capture
(
    `time` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `centre_hz` Float64 CODEC(ZSTD(3)),
    `rate_hz_per_s` Float64 CODEC(ZSTD(3)),
    `duration_s` Float32 CODEC(ZSTD(3)),
    `n_sweeps` Nullable(UInt32) CODEC(ZSTD(3)),
    `expected` Map(String, Float32),
    `null_max_db` Nullable(Float32) CODEC(ZSTD(3)),
    `null_median_db` Nullable(Float32) CODEC(ZSTD(3)),
    `n_expected` Nullable(UInt32) CODEC(ZSTD(3)),
    `n_found` Nullable(UInt32) CODEC(ZSTD(3)),
    `detector_version` LowCardinality(String) CODEC(ZSTD(3)),
    `ring_ref` String CODEC(ZSTD(3)),
    `schema_version` UInt16 CODEC(ZSTD(3)),
    `u_epoch_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `k` Nullable(Float32) CODEC(ZSTD(3)),
    `p` Nullable(Float32) CODEC(ZSTD(3)),
    `a_level` LowCardinality(String) CODEC(ZSTD(3)),
    `a_level_provenance` LowCardinality(String) CODEC(ZSTD(3)),
    `counter_epoch_id` String CODEC(ZSTD(3)),
    `origin` LowCardinality(String) CODEC(ZSTD(3)),
    `engineering` Map(String, String),
    `received_at` Nullable(DateTime) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(time)
ORDER BY (reporter_id, centre_hz, rate_hz_per_s, time, detector_version);

CREATE TABLE IF NOT EXISTS sigmondb.arrival
(
    `time` DateTime64(9) CODEC(Delta(8), ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `tx_id` String CODEC(ZSTD(3)),
    `group_key` LowCardinality(String) CODEC(ZSTD(3)),
    `centre_hz` Float64 CODEC(ZSTD(3)),
    `rate_hz_per_s` Float64 CODEC(ZSTD(3)),
    `delay_ns` Int64 CODEC(ZSTD(3)),
    `delay_sigma_ns` Nullable(Float32) CODEC(ZSTD(3)),
    `freq_hz` Nullable(Float64) CODEC(ZSTD(3)),
    `level_db` Float32 CODEC(ZSTD(3)),
    `margin_db` Nullable(Float32) CODEC(ZSTD(3)),
    `half_band_db` Nullable(Float32) CODEC(ZSTD(3)),
    `clean_tag` LowCardinality(String) CODEC(ZSTD(3)),
    `doppler_hz` Nullable(Float32) CODEC(ZSTD(3)),
    `phase_rate` Nullable(Float32) CODEC(ZSTD(3)),
    `carrier_phase_rad` Nullable(Float32) CODEC(ZSTD(3)),
    `s4` Nullable(Float32) CODEC(ZSTD(3)),
    `sigma_phi_rad` Nullable(Float32) CODEC(ZSTD(3)),
    `detector_version` LowCardinality(String) CODEC(ZSTD(3)),
    `schema_version` UInt16 CODEC(ZSTD(3)),
    `u_epoch_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `k` Nullable(Float32) CODEC(ZSTD(3)),
    `p` Nullable(Float32) CODEC(ZSTD(3)),
    `a_level` LowCardinality(String) CODEC(ZSTD(3)),
    `a_level_provenance` LowCardinality(String) CODEC(ZSTD(3)),
    `counter_epoch_id` String CODEC(ZSTD(3)),
    `origin` LowCardinality(String) CODEC(ZSTD(3)),
    `engineering` Map(String, String),
    `received_at` Nullable(DateTime) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(time)
ORDER BY (reporter_id, centre_hz, rate_hz_per_s, time, detector_version, intDiv(delay_ns, 1000));

CREATE TABLE IF NOT EXISTS sigmondb.solution
(
    `tx_id` String CODEC(ZSTD(3)),
    `cluster_key` String CODEC(ZSTD(3)),
    `solve_id` String CODEC(ZSTD(3)),
    `window_from` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `window_to` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `reporter_ids` Array(String),
    `fixed_delay_ns` Int64 CODEC(ZSTD(3)),
    `delay_sd_ns` Float64 CODEC(ZSTD(3)),
    `offset_ns` Nullable(Int64) CODEC(ZSTD(3)),
    `offset_sigma_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `lat` Nullable(Float64) CODEC(ZSTD(3)),
    `lon` Nullable(Float64) CODEC(ZSTD(3)),
    `pos_sigma_m` Nullable(Float32) CODEC(ZSTD(3)),
    `method` LowCardinality(String) CODEC(ZSTD(3)),
    `n_stations` UInt16 CODEC(ZSTD(3)),
    `n_arrivals` UInt32 CODEC(ZSTD(3)),
    `set_aside` Map(String, String),
    `solver_version` LowCardinality(String) CODEC(ZSTD(3)),
    `inputs_digest` FixedString(64) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(window_from)
ORDER BY (cluster_key, solve_id);

CREATE TABLE IF NOT EXISTS sigmondb.attribution
(
    `run_at` DateTime CODEC(Delta(4), ZSTD(3)),
    `run_id` String CODEC(ZSTD(3)),
    `window_from` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `window_to` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `group_key` LowCardinality(String) CODEC(ZSTD(3)),
    `period_ns` Int64 CODEC(ZSTD(3)),
    `mode_policy` LowCardinality(String) CODEC(ZSTD(3)),
    `tx_id` String CODEC(ZSTD(3)),
    `alias_tx_ids` Array(String),
    `status` LowCardinality(String) CODEC(ZSTD(3)),
    `n_stations` UInt16 CODEC(ZSTD(3)),
    `reporter_ids` Array(String),
    `modes` Array(String),
    `cluster_delays_ns` Array(Int64),
    `cluster_mad_ns` Array(Float64),
    `offset_ns` Nullable(Int64) CODEC(ZSTD(3)),
    `offset_from` LowCardinality(String) CODEC(ZSTD(3)),
    `spread_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `p_null` Nullable(Float64) CODEC(ZSTD(3)),
    `n_fake` UInt32 CODEC(ZSTD(3)),
    `runner_up_tx_id` String CODEC(ZSTD(3)),
    `runner_up_spread_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `runner_up_fits` UInt8 CODEC(ZSTD(3)),
    `flags` Array(String),
    `set_aside` Map(String, String),
    `solver_version` LowCardinality(String) CODEC(ZSTD(3)),
    `inputs_digest` FixedString(64) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(run_at)
ORDER BY (group_key, mode_policy, tx_id, run_id)
TTL run_at + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS sigmondb.path
(
    `time` DateTime CODEC(Delta(4), ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `group_key` LowCardinality(String) CODEC(ZSTD(3)),
    `centre_hz` Float64 CODEC(ZSTD(3)),
    `rate_hz_per_s` Float64 CODEC(ZSTD(3)),
    `period_ns` Int64 CODEC(ZSTD(3)),
    `delay_ns` Int64 CODEC(ZSTD(3)),
    `delay_mad_ns` Float32 CODEC(ZSTD(3)),
    `delay_p10_90_ns` Float32 CODEC(ZSTD(3)),
    `delay_rate_ns_per_s` Nullable(Float32) CODEC(ZSTD(3)),
    `doppler_hz` Nullable(Float32) CODEC(ZSTD(3)),
    `s4` Nullable(Float32) CODEC(ZSTD(3)),
    `sigma_phi_rad` Nullable(Float32) CODEC(ZSTD(3)),
    `level_db` Float32 CODEC(ZSTD(3)),
    `n_arrivals` UInt32 CODEC(ZSTD(3)),
    `n_captures` UInt32 CODEC(ZSTD(3)),
    `u_epoch_max_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `time_origin` LowCardinality(String) CODEC(ZSTD(3)),
    `tx_id` String CODEC(ZSTD(3)),
    `attribution_status` LowCardinality(String) CODEC(ZSTD(3)),
    `attribution_run_id` String CODEC(ZSTD(3)),
    `mode` LowCardinality(String) CODEC(ZSTD(3)),
    `offset_ns` Nullable(Int64) CODEC(ZSTD(3)),
    `offset_from` LowCardinality(String) CODEC(ZSTD(3)),
    `offset_spread_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `distance_km` Nullable(Float64) CODEC(ZSTD(3)),
    `mid_lat` Nullable(Float64) CODEC(ZSTD(3)),
    `mid_lon` Nullable(Float64) CODEC(ZSTD(3)),
    `group_delay_ns` Nullable(Int64) CODEC(ZSTD(3)),
    `group_delay_sigma_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `group_path_km` Nullable(Float64) CODEC(ZSTD(3)),
    `virtual_height_km` Nullable(Float32) CODEC(ZSTD(3)),
    `virtual_height_sigma_km` Nullable(Float32) CODEC(ZSTD(3)),
    `equiv_vertical_freq_hz` Nullable(Float64) CODEC(ZSTD(3)),
    `absolute_reason` String CODEC(ZSTD(3)),
    `model_version` LowCardinality(String) CODEC(ZSTD(3)),
    `inputs_digest` FixedString(64) CODEC(ZSTD(3)),
    `schema_version` UInt16 CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(time)
ORDER BY (reporter_id, group_key, time, delay_ns);

CREATE TABLE IF NOT EXISTS sigmondb.station_drift
(
    `time` DateTime CODEC(Delta(4), ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `host_key` String CODEC(ZSTD(3)),
    `hostname` String CODEC(ZSTD(3)),
    `receivers_json` String CODEC(ZSTD(3)),
    `release` String CODEC(ZSTD(3)),
    `baseline` String CODEC(ZSTD(3)),
    `n_fault` UInt32 CODEC(ZSTD(3)),
    `n_drift` UInt32 CODEC(ZSTD(3)),
    `n_accepted` UInt32 CODEC(ZSTD(3)),
    `counts_json` String CODEC(ZSTD(3)),
    `faults_json` String CODEC(ZSTD(3)),
    `reminders_json` String CODEC(ZSTD(3)),
    `schema_version` UInt16 CODEC(ZSTD(3)),
    `sender` String CODEC(ZSTD(3)),
    `station` String CODEC(ZSTD(3)),
    `site_name` String CODEC(ZSTD(3)),
    `role` String CODEC(ZSTD(3)),
    `rx_call` String CODEC(ZSTD(3)),
    `rx_grid` String CODEC(ZSTD(3)),
    `following_json` String CODEC(ZSTD(3)),
    `versions_json` String CODEC(ZSTD(3)),
    `instruments_json` String CODEC(ZSTD(3)),
    `clients_json` String CODEC(ZSTD(3)),
    `actions_json` String CODEC(ZSTD(3)),
    `received_at` Nullable(DateTime) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(time)
ORDER BY (reporter_id, time)
TTL time + INTERVAL 400 DAY;

CREATE TABLE IF NOT EXISTS sigmondb.station_status
(
    `time` DateTime CODEC(Delta(4), ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `station` String CODEC(ZSTD(3)),
    `host_key` String CODEC(ZSTD(3)),
    `role` LowCardinality(String) CODEC(ZSTD(3)),
    `rx_call` String CODEC(ZSTD(3)),
    `rx_grid` String CODEC(ZSTD(3)),
    `uptime_s` UInt32 CODEC(ZSTD(3)),
    `interval_sec` UInt16 CODEC(ZSTD(3)),
    `verdict` LowCardinality(String) CODEC(ZSTD(3)),
    `reason` String CODEC(ZSTD(3)),
    `blocks_json` String CODEC(ZSTD(3)),
    `services_json` String CODEC(ZSTD(3)),
    `devices_json` String CODEC(ZSTD(3)),
    `clients_json` String CODEC(ZSTD(3)),
    `timing_json` String CODEC(ZSTD(3)),
    `uploads_json` String CODEC(ZSTD(3)),
    `schema_version` UInt16 CODEC(ZSTD(3)),
    `sender` String CODEC(ZSTD(3)),
    `received_at` Nullable(DateTime) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(time)
ORDER BY (reporter_id, time)
TTL time + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS sigmondb.sweep
(
    `time` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `view` LowCardinality(String) CODEC(ZSTD(3)),
    `centre_hz` Float64 CODEC(ZSTD(3)),
    `span_hz` Float64 CODEC(ZSTD(3)),
    `rate_hz_per_s` Float64 CODEC(ZSTD(3)),
    `period_s` Float64 CODEC(ZSTD(3)),
    `duration_s` Nullable(Float64) CODEC(ZSTD(3)),
    `snr_db` Float32 CODEC(ZSTD(3)),
    `n_sweeps` UInt32 CODEC(ZSTD(3)),
    `fit_score` Nullable(Float32) CODEC(ZSTD(3)),
    `clipped` UInt8 CODEC(ZSTD(3)),
    `matched_key` String CODEC(ZSTD(3)),
    `bin_hz` Float32 CODEC(ZSTD(3)),
    `frame_s` Float32 CODEC(ZSTD(3)),
    `detector_version` LowCardinality(String) CODEC(ZSTD(3)),
    `schema_version` UInt16 CODEC(ZSTD(3)),
    `engineering` Map(String, String),
    `received_at` Nullable(DateTime) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(time)
ORDER BY (reporter_id, centre_hz, rate_hz_per_s, time, detector_version);

CREATE TABLE IF NOT EXISTS sigmondb.scout_dwell
(
    `time` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `view` LowCardinality(String) CODEC(ZSTD(3)),
    `centre_hz` Float64 CODEC(ZSTD(3)),
    `span_hz` Float64 CODEC(ZSTD(3)),
    `bin_hz` Float32 CODEC(ZSTD(3)),
    `frame_s` Float32 CODEC(ZSTD(3)),
    `duration_s` Float32 CODEC(ZSTD(3)),
    `n_frames` UInt32 CODEC(ZSTD(3)),
    `noise_db` Nullable(Float32) CODEC(ZSTD(3)),
    `n_streaks` UInt16 CODEC(ZSTD(3)),
    `detector_version` LowCardinality(String) CODEC(ZSTD(3)),
    `schema_version` UInt16 CODEC(ZSTD(3)),
    `engineering` Map(String, String),
    `received_at` Nullable(DateTime) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(time)
ORDER BY (reporter_id, view, centre_hz, time, detector_version);

CREATE TABLE IF NOT EXISTS sigmondb.hfdl_frame
(
    `time` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `band` LowCardinality(String) CODEC(ZSTD(3)),
    `freq_hz` Float64 CODEC(ZSTD(3)),
    `direction` LowCardinality(String) CODEC(ZSTD(3)),
    `gs_id` UInt16 CODEC(ZSTD(3)),
    `ac_icao` String CODEC(ZSTD(3)),
    `lpdu_seq` UInt8 CODEC(ZSTD(3)),
    `pdu_type` LowCardinality(String) CODEC(ZSTD(3)),
    `slot` LowCardinality(String) CODEC(ZSTD(3)),
    `bit_rate` UInt16 CODEC(ZSTD(3)),
    `sig_level_db` Float32 CODEC(ZSTD(3)),
    `noise_level_db` Float32 CODEC(ZSTD(3)),
    `freq_skew_hz` Float32 CODEC(ZSTD(3)),
    `lat` Nullable(Float64) CODEC(ZSTD(3)),
    `lon` Nullable(Float64) CODEC(ZSTD(3)),
    `alt_ft` Nullable(Float32) CODEC(ZSTD(3)),
    `pos_time` Nullable(DateTime64(3)) CODEC(ZSTD(3)),
    `detector_version` LowCardinality(String) CODEC(ZSTD(3)),
    `schema_version` UInt16 CODEC(ZSTD(3)),
    `engineering` Map(String, String),
    `received_at` Nullable(DateTime) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(time)
ORDER BY (reporter_id, gs_id, freq_hz, time, lpdu_seq);

CREATE TABLE IF NOT EXISTS sigmondb.hfdl_heard
(
    `time` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `ac_icao` String CODEC(ZSTD(3)),
    `lat` Nullable(Float64) CODEC(ZSTD(3)),
    `lon` Nullable(Float64) CODEC(ZSTD(3)),
    `pos_time` Nullable(DateTime64(3)) CODEC(ZSTD(3)),
    `gs_id` UInt16 CODEC(ZSTD(3)),
    `freq_hz` Float64 CODEC(ZSTD(3)),
    `heard` UInt8 CODEC(ZSTD(3)),
    `report_freq_hz` Float64 CODEC(ZSTD(3)),
    `detector_version` LowCardinality(String) CODEC(ZSTD(3)),
    `schema_version` UInt16 CODEC(ZSTD(3)),
    `engineering` Map(String, String),
    `received_at` Nullable(DateTime) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(time)
ORDER BY (ac_icao, time, gs_id, freq_hz, reporter_id);

CREATE TABLE IF NOT EXISTS sigmondb.hfdl_listen
(
    `time` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `band` LowCardinality(String) CODEC(ZSTD(3)),
    `span_s` UInt16 CODEC(ZSTD(3)),
    `covered_s` Float32 CODEC(ZSTD(3)),
    `frames` UInt32 CODEC(ZSTD(3)),
    `squitters` UInt32 CODEC(ZSTD(3)),
    `aircraft_frames` UInt32 CODEC(ZSTD(3)),
    `detector_version` LowCardinality(String) CODEC(ZSTD(3)),
    `schema_version` UInt16 CODEC(ZSTD(3)),
    `engineering` Map(String, String),
    `received_at` Nullable(DateTime) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(time)
ORDER BY (reporter_id, band, time);

CREATE TABLE IF NOT EXISTS sigmondb.hfdl_squitter
(
    `time` DateTime64(9) CODEC(Delta(8), ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `tx_id` String CODEC(ZSTD(3)),
    `centre_hz` Float64 CODEC(ZSTD(3)),
    `detector_version` LowCardinality(String) CODEC(ZSTD(3)),
    `schema_version` UInt16 CODEC(ZSTD(3)),
    `radiod_id` String CODEC(ZSTD(3)),
    `window_file` String CODEC(ZSTD(3)),
    `found` UInt8 CODEC(ZSTD(3)),
    `reason` LowCardinality(String) CODEC(ZSTD(3)),
    `excluded` String CODEC(ZSTD(3)),
    `flags` String CODEC(ZSTD(3)),
    `t0_utc` Nullable(Float64) CODEC(ZSTD(3)),
    `nominal_utc` Float64 CODEC(ZSTD(3)),
    `arrival_utc` Nullable(Float64) CODEC(ZSTD(3)),
    `a1_utc` Nullable(Float64) CODEC(ZSTD(3)),
    `delay_s` Nullable(Float64) CODEC(ZSTD(3)),
    `delay_counter_s` Nullable(Float64) CODEC(ZSTD(3)),
    `label_diff_s` Nullable(Float64) CODEC(ZSTD(3)),
    `arrival_offset_s` Nullable(Float64) CODEC(ZSTD(3)),
    `arrival_input_index` Nullable(Float64) CODEC(ZSTD(3)),
    `snr_db` Nullable(Float32) CODEC(ZSTD(3)),
    `peak_width_s` Nullable(Float64) CODEC(ZSTD(3)),
    `second_peak_ratio` Nullable(Float32) CODEC(ZSTD(3)),
    `second_peak_delay_s` Nullable(Float64) CODEC(ZSTD(3)),
    `doppler_hz` Nullable(Float32) CODEC(ZSTD(3)),
    `lobe_distortion` Nullable(Float32) CODEC(ZSTD(3)),
    `prekey_lead_s` Nullable(Float64) CODEC(ZSTD(3)),
    `m1_shift` Nullable(Int32) CODEC(ZSTD(3)),
    `frame_index` Nullable(Int64) CODEC(ZSTD(3)),
    `frame_offset` Nullable(Int32) CODEC(ZSTD(3)),
    `t_level_active` LowCardinality(String) CODEC(ZSTD(3)),
    `utc_sync` Nullable(UInt8) CODEC(ZSTD(3)),
    `offset_ns` Nullable(Int64) CODEC(ZSTD(3)),
    `anchor_source` LowCardinality(String) CODEC(ZSTD(3)),
    `anchor_age_s` Nullable(Float64) CODEC(ZSTD(3)),
    `label_origin` LowCardinality(String) CODEC(ZSTD(3)),
    `label_sigma_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `label_tier_utc` String CODEC(ZSTD(3)),
    `engineering` Map(String, String),
    `received_at` Nullable(DateTime) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(time)
ORDER BY (reporter_id, radiod_id, centre_hz, time, tx_id, detector_version);

CREATE TABLE IF NOT EXISTS sigmondb.chirp
(
    `chirp_id` String CODEC(ZSTD(3)),
    `group_key` LowCardinality(String) CODEC(ZSTD(3)),
    `kind` LowCardinality(String) CODEC(ZSTD(3)),
    `state` LowCardinality(String) CODEC(ZSTD(3)),
    `state_since` DateTime CODEC(Delta(4), ZSTD(3)),
    `centre_hz` Float64 CODEC(ZSTD(3)),
    `span_hz` Nullable(Float64) CODEC(ZSTD(3)),
    `rate_hz_per_s` Float64 CODEC(ZSTD(3)),
    `period_s` Nullable(Float64) CODEC(ZSTD(3)),
    `duration_s` Nullable(Float64) CODEC(ZSTD(3)),
    `gate_period_s` Nullable(Float64) CODEC(ZSTD(3)),
    `lat` Nullable(Float64) CODEC(ZSTD(3)),
    `lon` Nullable(Float64) CODEC(ZSTD(3)),
    `pos_sigma_m` Nullable(Float32) CODEC(ZSTD(3)),
    `pos_source` LowCardinality(String) CODEC(ZSTD(3)),
    `offset_ns` Nullable(Int64) CODEC(ZSTD(3)),
    `offset_sigma_ns` Nullable(Float64) CODEC(ZSTD(3)),
    `first_heard` DateTime CODEC(Delta(4), ZSTD(3)),
    `last_heard` Nullable(DateTime) CODEC(ZSTD(3)),
    `reporter_ids` Array(String),
    `n_stations` UInt16 CODEC(ZSTD(3)),
    `heard_hours` UInt32 CODEC(ZSTD(3)),
    `tx_id` String CODEC(ZSTD(3)),
    `prior_ids` Array(String),
    `suggested_name` String CODEC(ZSTD(3)),
    `pin` LowCardinality(String) CODEC(ZSTD(3)),
    `pin_by` String CODEC(ZSTD(3)),
    `pin_why` String CODEC(ZSTD(3)),
    `rules_version` LowCardinality(String) CODEC(ZSTD(3)),
    `updated_at` DateTime CODEC(Delta(4), ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (chirp_id);

CREATE TABLE IF NOT EXISTS sigmondb.chirp_log
(
    `at` DateTime CODEC(Delta(4), ZSTD(3)),
    `chirp_id` String CODEC(ZSTD(3)),
    `from_state` LowCardinality(String) CODEC(ZSTD(3)),
    `to_state` LowCardinality(String) CODEC(ZSTD(3)),
    `actor` String CODEC(ZSTD(3)),
    `why` String CODEC(ZSTD(3)),
    `evidence` Map(String, String),
    `reporter_ids` Array(String),
    `rules_version` LowCardinality(String) CODEC(ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(at)
ORDER BY (chirp_id, at, to_state, actor);

CREATE TABLE IF NOT EXISTS sigmondb.reach_prediction_monthly
(
    `month` Date CODEC(ZSTD(3)),
    `station` String CODEC(ZSTD(3)),
    `model` LowCardinality(String) CODEC(ZSTD(3)),
    `kind` LowCardinality(String) CODEC(ZSTD(3)),
    `utc_hour` UInt8 CODEC(ZSTD(3)),
    `band` UInt8 CODEC(ZSTD(3)),
    `bearing_bin` UInt8 CODEC(ZSTD(3)),
    `dist_bin` UInt8 CODEC(ZSTD(3)),
    `muf_mhz` Nullable(Float32) CODEC(ZSTD(3)),
    `reliability` Nullable(Float32) CODEC(ZSTD(3)),
    `luf_mhz` Nullable(Float32) CODEC(ZSTD(3)),
    `ssn` UInt16 CODEC(ZSTD(3)),
    `params` String CODEC(ZSTD(3)),
    `built_at_utc` DateTime CODEC(Delta(4), ZSTD(3)),
    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3))
)
ENGINE = ReplacingMergeTree(built_at_utc)
PARTITION BY toYYYYMM(month)
ORDER BY (month, station, model, kind, utc_hour, band, bearing_bin, dist_bin)
TTL month + INTERVAL 13 MONTH;

CREATE TABLE IF NOT EXISTS sigmondb.set_aside
(
    `scope` LowCardinality(String) CODEC(ZSTD(3)),
    `reporter_id` String CODEC(ZSTD(3)),
    `from_time` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `to_time` DateTime64(3) CODEC(Delta(8), ZSTD(3)),
    `reason` String CODEC(ZSTD(3)),
    `set_by` String CODEC(ZSTD(3)),
    `set_at` DateTime CODEC(Delta(4), ZSTD(3)),
    `active` UInt8 DEFAULT 1
)
ENGINE = ReplacingMergeTree(set_at)
ORDER BY (scope, reporter_id, from_time);

CREATE TABLE IF NOT EXISTS sigmondb.chirp_reject_local
(
    `reporter_id` String CODEC(ZSTD(3)),
    `centre_hz` Float64 CODEC(ZSTD(3)),
    `rate_hz_per_s` Float64 CODEC(ZSTD(3)),
    `period_s` Float64 CODEC(ZSTD(3)),
    `span_hz` Nullable(Float64) CODEC(ZSTD(3)),
    `chirp_id` String CODEC(ZSTD(3)),
    `reason` String CODEC(ZSTD(3)),
    `set_by` String CODEC(ZSTD(3)),
    `set_at` DateTime CODEC(Delta(4), ZSTD(3)),
    `active` UInt8 DEFAULT 1
)
ENGINE = ReplacingMergeTree(set_at)
ORDER BY (reporter_id, centre_hz, rate_hz_per_s, period_s);

CREATE TABLE IF NOT EXISTS sigmondb.heard_state
(
    `reporter_id` String,
    `tx_id` String,
    `group_key` LowCardinality(String),
    `last_time` AggregateFunction(max, DateTime64(9)),
    `last_level_db` AggregateFunction(argMax, Float32, DateTime64(9))
)
ENGINE = AggregatingMergeTree
ORDER BY (reporter_id, tx_id, group_key);

CREATE MATERIALIZED VIEW IF NOT EXISTS sigmondb.heard
TO sigmondb.heard_state
AS SELECT
    reporter_id,
    tx_id,
    group_key,
    maxState(time) AS last_time,
    argMaxState(level_db, time) AS last_level_db
FROM sigmondb.arrival
GROUP BY reporter_id, tx_id, group_key;

ALTER TABLE sigmondb.capture ADD COLUMN IF NOT EXISTS received_at Nullable(DateTime) CODEC(ZSTD(3)) AFTER engineering;

ALTER TABLE sigmondb.arrival ADD COLUMN IF NOT EXISTS received_at Nullable(DateTime) CODEC(ZSTD(3)) AFTER engineering;

ALTER TABLE sigmondb.arrival ADD COLUMN IF NOT EXISTS freq_hz Nullable(Float64) CODEC(ZSTD(3)) AFTER delay_sigma_ns;

ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS sender String CODEC(ZSTD(3)) AFTER schema_version;

ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS station String CODEC(ZSTD(3)) AFTER sender;

ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS site_name String CODEC(ZSTD(3)) AFTER station;

ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS role String CODEC(ZSTD(3)) AFTER site_name;

ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS rx_call String CODEC(ZSTD(3)) AFTER role;

ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS rx_grid String CODEC(ZSTD(3)) AFTER rx_call;

ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS following_json String CODEC(ZSTD(3)) AFTER rx_grid;

ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS versions_json String CODEC(ZSTD(3)) AFTER following_json;

ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS instruments_json String CODEC(ZSTD(3)) AFTER versions_json;

ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS clients_json String CODEC(ZSTD(3)) AFTER instruments_json;

ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS actions_json String CODEC(ZSTD(3)) AFTER clients_json;
