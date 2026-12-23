"""DDL for the sigmondb registry.

Spec:  /home/mjh/hamsci/tasks/chirp-registry/2026-11-09-chirp-registry-design.md
       (Tables section).
Plan:  .superpowers/sdd/2026-11-09-sigmondb-first-build/ (Task 1).
Mirror: schema/sigmondb.sql holds the same statements; a test keeps them equal.
        Regenerate it with `python3 -m sigmondb.ddl > schema/sigmondb.sql`.

COLUMNS is the contract for row readers and the loader: the insertable
columns per table, in DDL order, without `ingested_at`.

This module imports no ClickHouse code.  ensure_schema() takes a client
object with a `command(sql)` method.
"""
from sigmondb import SCHEMA_VERSION  # noqa: F401  (re-exported for callers)

DATABASE = "sigmondb"

_Z = "ZSTD(3)"

# attribution.status: named, named_two_stations, ambiguous, unattributable; the
# gw_only_900km pass writes fits_gw900 and fits_gw900_two_stations in place of the named
# pair, since its fits never attach names (Michael, 11-13).
# attribution.offset_from: ground_wave, skywave_model, ''.


def _codec(typ):
    if typ.startswith("DateTime64"):
        return "CODEC(Delta(8), %s)" % _Z
    if typ.startswith("DateTime"):
        return "CODEC(Delta(4), %s)" % _Z
    if typ.startswith(("Map", "Array")):
        return ""
    return "CODEC(%s)" % _Z


def _cols(pairs):
    return [(n, t) for n, t in pairs]


LC = "LowCardinality(String)"
NF64 = "Nullable(Float64)"
NF32 = "Nullable(Float32)"

# Provenance block, on capture and arrival.
PROVENANCE = [
    ("u_epoch_ns", NF64),
    ("k", NF32),
    ("p", NF32),
    ("a_level", LC),
    ("a_level_provenance", LC),
    ("counter_epoch_id", "String"),
    ("origin", LC),
]
ENGINEERING = [("engineering", "Map(String, String)")]
# When the ingester received the line, from the upload tar; never a station clock value.
RECEIVED = [("received_at", "Nullable(DateTime)")]

# station_drift schema 2 (2026-12-08): the station's own report, in this order.
STATION_DRIFT_V2 = ("station", "site_name", "role", "rx_call", "rx_grid", "following_json",
                    "versions_json", "instruments_json", "clients_json", "actions_json")

_SPEC = {
    "transmitter": dict(
        cols=[
            ("tx_id", "String"), ("kind", LC), ("network", LC), ("name", "String"),
            ("status", LC), ("lat", NF64), ("lon", NF64), ("pos_source", LC),
            ("pos_sigma_m", NF32), ("valid_from", "DateTime"), ("version", "UInt32"),
            ("source", "String"), ("note", "String"),
        ],
        part="toYYYYMM(valid_from)",
        order="tx_id, valid_from, version",
    ),
    "waveform": dict(
        cols=[
            ("tx_id", "String"), ("valid_from", "DateTime"),
            ("centre_hz", "Float64"), ("rate_hz_per_s", "Float64"),
            ("period_s", NF64), ("duration_s", NF64), ("bandwidth_hz", NF64),
            ("gate_period_s", NF64), ("gate_duty", NF64), ("gate_phase_s", NF64),
            ("frame_s", NF64), ("keying_step_ns", NF64), ("keying_modulus_ns", NF64),
            ("source", "String"), ("measured_by", "String"),
        ],
        part=None,
        order="tx_id, centre_hz, valid_from",
    ),
    "receiver": dict(
        cols=[
            ("reporter_id", "String"), ("host_id", "String"), ("radiod_id", "String"),
            ("lat", NF64), ("lon", NF64), ("alt_m", NF64), ("pos_source", LC),
            ("pos_sigma_m", NF32), ("antenna", "String"), ("receiver_chain", "String"),
            ("coherence_group", "String"), ("a_level", LC),
            ("valid_from", "DateTime"), ("version", "UInt32"),
        ],
        part=None,
        order="reporter_id, valid_from, version",
    ),
    "capture": dict(
        cols=[
            ("time", "DateTime64(3)"), ("reporter_id", "String"),
            ("centre_hz", "Float64"), ("rate_hz_per_s", "Float64"),
            ("duration_s", "Float32"), ("n_sweeps", "Nullable(UInt32)"),
            ("expected", "Map(String, Float32)"),
            ("null_max_db", NF32), ("null_median_db", NF32),
            ("n_expected", "Nullable(UInt32)"), ("n_found", "Nullable(UInt32)"),
            ("detector_version", LC), ("ring_ref", "String"),
            ("schema_version", "UInt16"),
        ] + PROVENANCE + ENGINEERING + RECEIVED,
        part="toYYYYMM(time)",
        order="reporter_id, centre_hz, rate_hz_per_s, time, detector_version",
    ),
    "arrival": dict(
        cols=[
            ("time", "DateTime64(9)"), ("reporter_id", "String"), ("tx_id", "String"),
            ("group_key", LC), ("centre_hz", "Float64"), ("rate_hz_per_s", "Float64"),
            ("delay_ns", "Int64"), ("delay_sigma_ns", NF32), ("freq_hz", NF64),
            ("level_db", "Float32"), ("margin_db", NF32), ("half_band_db", NF32),
            ("clean_tag", LC),
            ("doppler_hz", NF32), ("phase_rate", NF32), ("carrier_phase_rad", NF32),
            ("s4", NF32), ("sigma_phi_rad", NF32),
            ("detector_version", LC), ("schema_version", "UInt16"),
        ] + PROVENANCE + ENGINEERING + RECEIVED,
        part="toYYYYMM(time)",
        order=("reporter_id, centre_hz, rate_hz_per_s, time, detector_version, "
               "intDiv(delay_ns, 1000)"),
    ),
    "solution": dict(
        cols=[
            ("tx_id", "String"), ("cluster_key", "String"), ("solve_id", "String"),
            ("window_from", "DateTime64(3)"), ("window_to", "DateTime64(3)"),
            ("reporter_ids", "Array(String)"),
            ("fixed_delay_ns", "Int64"), ("delay_sd_ns", "Float64"),
            ("offset_ns", "Nullable(Int64)"), ("offset_sigma_ns", NF64),
            ("lat", NF64), ("lon", NF64), ("pos_sigma_m", NF32),
            ("method", LC), ("n_stations", "UInt16"), ("n_arrivals", "UInt32"),
            ("set_aside", "Map(String, String)"),
            ("solver_version", LC), ("inputs_digest", "FixedString(64)"),
        ],
        part="toYYYYMM(window_from)",
        order="cluster_key, solve_id",
    ),
    "attribution": dict(
        cols=[
            ("run_at", "DateTime"), ("run_id", "String"),
            ("window_from", "DateTime64(3)"), ("window_to", "DateTime64(3)"),
            ("group_key", LC), ("period_ns", "Int64"), ("mode_policy", LC),
            ("tx_id", "String"), ("alias_tx_ids", "Array(String)"),
            ("status", LC), ("n_stations", "UInt16"),
            ("reporter_ids", "Array(String)"), ("modes", "Array(String)"),
            ("cluster_delays_ns", "Array(Int64)"), ("cluster_mad_ns", "Array(Float64)"),
            ("offset_ns", "Nullable(Int64)"), ("offset_from", LC),
            ("spread_ns", NF64), ("p_null", NF64), ("n_fake", "UInt32"),
            ("runner_up_tx_id", "String"), ("runner_up_spread_ns", NF64),
            ("runner_up_fits", "UInt8"), ("flags", "Array(String)"),
            ("set_aside", "Map(String, String)"),
            ("solver_version", LC), ("inputs_digest", "FixedString(64)"),
        ],
        part="toYYYYMM(run_at)",
        order="group_key, mode_policy, tx_id, run_id",
        ttl="run_at + INTERVAL 30 DAY",
    ),
    # Path physics, draft (path_physics.py; plan tab "Reviewing each client", 2026-12-09).
    # One row per receiver, sweep group, UTC hour and delay cluster.  The measurement columns
    # need no radar offset; the absolute columns (group_delay_ns .. equiv_vertical_freq_hz)
    # fill only for a named radar whose offset came from ground wave, and absolute_reason says
    # why they stay empty otherwise.  Private; the path job deletes and rewrites its hours.
    "path": dict(
        cols=[
            ("time", "DateTime"), ("reporter_id", "String"), ("group_key", LC),
            ("centre_hz", "Float64"), ("rate_hz_per_s", "Float64"), ("period_ns", "Int64"),
            ("delay_ns", "Int64"), ("delay_mad_ns", "Float32"), ("delay_p10_90_ns", "Float32"),
            ("delay_rate_ns_per_s", NF32), ("doppler_hz", NF32), ("s4", NF32),
            ("sigma_phi_rad", NF32), ("level_db", "Float32"),
            ("n_arrivals", "UInt32"), ("n_captures", "UInt32"),
            ("u_epoch_max_ns", NF64), ("time_origin", LC),
            ("tx_id", "String"), ("attribution_status", LC), ("attribution_run_id", "String"),
            ("mode", LC), ("offset_ns", "Nullable(Int64)"), ("offset_from", LC),
            ("offset_spread_ns", NF64),
            ("distance_km", NF64), ("mid_lat", NF64), ("mid_lon", NF64),
            ("group_delay_ns", "Nullable(Int64)"), ("group_delay_sigma_ns", NF64),
            ("group_path_km", NF64), ("virtual_height_km", NF32),
            ("virtual_height_sigma_km", NF32), ("equiv_vertical_freq_hz", NF64),
            ("absolute_reason", "String"),
            ("model_version", LC), ("inputs_digest", "FixedString(64)"),
            ("schema_version", "UInt16"),
        ],
        part="toYYYYMM(time)",
        order="reporter_id, group_key, time, delay_ns",
    ),
    # One row a day per station, from `smd align --report` (sigmond drift report).
    "station_drift": dict(
        cols=[
            ("time", "DateTime"), ("reporter_id", "String"),
            ("host_key", "String"), ("hostname", "String"),
            ("receivers_json", "String"),
            ("release", "String"), ("baseline", "String"),
            ("n_fault", "UInt32"), ("n_drift", "UInt32"), ("n_accepted", "UInt32"),
            ("counts_json", "String"), ("faults_json", "String"),
            ("reminders_json", "String"),
            ("schema_version", "UInt16"),
            ("sender", "String"),
        ] + [(c, "String") for c in STATION_DRIFT_V2] + RECEIVED,
        part="toYYYYMM(time)",
        order="reporter_id, time",
        ttl="time + INTERVAL 400 DAY",
    ),
    # One row per station per tick (design 2026-12-23), from sigmond's station heartbeat,
    # carried in the station's own upload tar.  Liveness reads received_at, never time.
    "station_status": dict(
        cols=[
            ("time", "DateTime"), ("reporter_id", "String"), ("station", "String"),
            ("host_key", "String"), ("role", LC),
            ("rx_call", "String"), ("rx_grid", "String"),
            ("uptime_s", "UInt32"), ("interval_sec", "UInt16"),
            ("verdict", LC), ("reason", "String"),
            ("blocks_json", "String"), ("services_json", "String"),
            ("devices_json", "String"), ("clients_json", "String"),
            ("timing_json", "String"), ("uploads_json", "String"),
            ("schema_version", "UInt16"),
            ("sender", "String"),
        ] + RECEIVED,
        part="toYYYYMM(time)",
        order="reporter_id, time",
        ttl="time + INTERVAL 90 DAY",
    ),
    # The scout's rows (a station's own spectrum view): one row per streak, one per dwell.
    "sweep": dict(
        cols=[
            ("time", "DateTime64(3)"), ("reporter_id", "String"), ("view", LC),
            ("centre_hz", "Float64"), ("span_hz", "Float64"),
            ("rate_hz_per_s", "Float64"), ("period_s", "Float64"),
            ("duration_s", NF64), ("snr_db", "Float32"), ("n_sweeps", "UInt32"),
            ("fit_score", NF32), ("clipped", "UInt8"), ("matched_key", "String"),
            ("bin_hz", "Float32"), ("frame_s", "Float32"),
            ("detector_version", LC), ("schema_version", "UInt16"),
        ] + ENGINEERING + RECEIVED,
        part="toYYYYMM(time)",
        order="reporter_id, centre_hz, rate_hz_per_s, time, detector_version",
    ),
    "scout_dwell": dict(
        cols=[
            ("time", "DateTime64(3)"), ("reporter_id", "String"), ("view", LC),
            ("centre_hz", "Float64"), ("span_hz", "Float64"),
            ("bin_hz", "Float32"), ("frame_s", "Float32"), ("duration_s", "Float32"),
            ("n_frames", "UInt32"), ("noise_db", NF32), ("n_streaks", "UInt16"),
            ("detector_version", LC), ("schema_version", "UInt16"),
        ] + ENGINEERING + RECEIVED,
        part="toYYYYMM(time)",
        order="reporter_id, view, centre_hz, time, detector_version",
    ),
    # HFDL propagation rows from a station's hfdl-recorder probe: one row per frame,
    # one per (aircraft report, listed frequency), one per 10-minute listening span.
    "hfdl_frame": dict(
        cols=[
            ("time", "DateTime64(3)"), ("reporter_id", "String"), ("band", LC),
            ("freq_hz", "Float64"), ("direction", LC), ("gs_id", "UInt16"),
            ("ac_icao", "String"), ("lpdu_seq", "UInt8"), ("pdu_type", LC), ("slot", LC),
            ("bit_rate", "UInt16"), ("sig_level_db", "Float32"),
            ("noise_level_db", "Float32"), ("freq_skew_hz", "Float32"),
            ("lat", NF64), ("lon", NF64), ("alt_ft", NF32),
            ("pos_time", "Nullable(DateTime64(3))"),
            ("detector_version", LC), ("schema_version", "UInt16"),
        ] + ENGINEERING + RECEIVED,
        part="toYYYYMM(time)",
        order="reporter_id, gs_id, freq_hz, time, lpdu_seq",
    ),
    "hfdl_heard": dict(
        cols=[
            ("time", "DateTime64(3)"), ("reporter_id", "String"), ("ac_icao", "String"),
            ("lat", NF64), ("lon", NF64), ("pos_time", "Nullable(DateTime64(3))"),
            ("gs_id", "UInt16"), ("freq_hz", "Float64"), ("heard", "UInt8"),
            ("report_freq_hz", "Float64"),
            ("detector_version", LC), ("schema_version", "UInt16"),
        ] + ENGINEERING + RECEIVED,
        part="toYYYYMM(time)",
        order="ac_icao, time, gs_id, freq_hz, reporter_id",
    ),
    "hfdl_listen": dict(
        cols=[
            ("time", "DateTime64(3)"), ("reporter_id", "String"), ("band", LC),
            ("span_s", "UInt16"), ("covered_s", "Float32"), ("frames", "UInt32"),
            ("squitters", "UInt32"), ("aircraft_frames", "UInt32"),
            ("detector_version", LC), ("schema_version", "UInt16"),
        ] + ENGINEERING + RECEIVED,
        part="toYYYYMM(time)",
        order="reporter_id, band, time",
    ),
    # One row per squitter window hfdl-recorder's batch analysed (found or not): the station
    # keeps its own copy 7 days (local squitter_timing); this is the fleet's.  Typed columns
    # hold the timing fields; the rest of the window's metadata rides in engineering.
    "hfdl_squitter": dict(
        cols=[
            ("time", "DateTime64(9)"), ("reporter_id", "String"), ("tx_id", "String"),
            ("centre_hz", "Float64"), ("detector_version", LC), ("schema_version", "UInt16"),
            ("radiod_id", "String"), ("window_file", "String"), ("found", "UInt8"),
            ("reason", LC), ("excluded", "String"), ("flags", "String"),
            ("t0_utc", NF64), ("nominal_utc", "Float64"), ("arrival_utc", NF64),
            ("a1_utc", NF64), ("delay_s", NF64), ("delay_counter_s", NF64),
            ("label_diff_s", NF64), ("arrival_offset_s", NF64), ("arrival_input_index", NF64),
            ("snr_db", NF32), ("peak_width_s", NF64), ("second_peak_ratio", NF32),
            ("second_peak_delay_s", NF64), ("doppler_hz", NF32), ("lobe_distortion", NF32),
            ("prekey_lead_s", NF64), ("m1_shift", "Nullable(Int32)"),
            ("frame_index", "Nullable(Int64)"), ("frame_offset", "Nullable(Int32)"),
            ("t_level_active", LC), ("utc_sync", "Nullable(UInt8)"),
            ("offset_ns", "Nullable(Int64)"), ("anchor_source", LC), ("anchor_age_s", NF64),
            ("label_origin", LC), ("label_sigma_ns", NF64), ("label_tier_utc", "String"),
        ] + ENGINEERING + RECEIVED,
        part="toYYYYMM(time)",
        order="reporter_id, radiod_id, centre_hz, time, tx_id, detector_version",
    ),
    # Chirp lifecycle.  Written by seeding and the chirp-state job, never by `load`.
    "chirp": dict(
        cols=[
            ("chirp_id", "String"), ("group_key", LC), ("kind", LC), ("state", LC),
            ("state_since", "DateTime"), ("centre_hz", "Float64"), ("span_hz", NF64),
            ("rate_hz_per_s", "Float64"), ("period_s", NF64), ("duration_s", NF64),
            ("gate_period_s", NF64), ("lat", NF64), ("lon", NF64),
            ("pos_sigma_m", NF32), ("pos_source", LC),
            ("offset_ns", "Nullable(Int64)"), ("offset_sigma_ns", NF64),
            ("first_heard", "DateTime"), ("last_heard", "Nullable(DateTime)"),
            ("reporter_ids", "Array(String)"), ("n_stations", "UInt16"),
            ("heard_hours", "UInt32"), ("tx_id", "String"),
            ("prior_ids", "Array(String)"), ("suggested_name", "String"),
            ("pin", LC), ("pin_by", "String"), ("pin_why", "String"),
            ("rules_version", LC), ("updated_at", "DateTime"),
        ],
        part=None,
        order="chirp_id",
        engine="ReplacingMergeTree(updated_at)",
        bulk=False,
    ),
    "chirp_log": dict(
        cols=[
            ("at", "DateTime"), ("chirp_id", "String"), ("from_state", LC),
            ("to_state", LC), ("actor", "String"), ("why", "String"),
            ("evidence", "Map(String, String)"), ("reporter_ids", "Array(String)"),
            ("rules_version", LC),
        ],
        part="toYYYYMM(at)",
        order="chirp_id, at, to_state, actor",
        bulk=False,
    ),
    # The view from here, plan 2: VOACAP and P.533 per station, month, hour, kind, band and
    # bin (sigmondb/reach_predict_job.py).  Private; a refill replaces a key, the latest
    # built_at_utc wins.  luf_mhz stays null (neither program gives one per path).  params:
    # JSON of the kind's power and required SNR, the antenna, the program and the reference
    # set the run used.  Written by view-from-here-predict, never by `load`; the same job
    # publishes each whole set to sigmondb_public.reach_prediction_monthly.  Kept 13 months.
    "reach_prediction_monthly": dict(
        cols=[
            ("month", "Date"), ("station", "String"), ("model", LC), ("kind", LC),
            ("utc_hour", "UInt8"), ("band", "UInt8"), ("bearing_bin", "UInt8"),
            ("dist_bin", "UInt8"), ("muf_mhz", NF32), ("reliability", NF32),
            ("luf_mhz", NF32), ("ssn", "UInt16"), ("params", "String"),
            ("built_at_utc", "DateTime"),
        ],
        part="toYYYYMM(month)",
        order="month, station, model, kind, utc_hour, band, bearing_bin, dist_bin",
        engine="ReplacingMergeTree(built_at_utc)",
        ttl="month + INTERVAL 13 MONTH",
        bulk=False,
    ),
}


def _create_table(name, cols, part, order, engine=None, ttl=None):
    lines = ["    `%s` %s %s" % (n, t, _codec(t)) for n, t in cols]
    lines = [ln.rstrip() for ln in lines]
    lines.append("    `ingested_at` DateTime DEFAULT now() CODEC(Delta(4), %s)" % _Z)
    sql = "CREATE TABLE IF NOT EXISTS %s.%s\n(\n%s\n)\n" % (
        DATABASE, name, ",\n".join(lines))
    sql += "ENGINE = %s\n" % (engine or "ReplacingMergeTree(ingested_at)")
    if part:
        sql += "PARTITION BY %s\n" % part
    sql += "ORDER BY (%s)" % order
    if ttl:
        sql += "\nTTL %s" % ttl
    return sql


TABLES = {}
COLUMNS = {}
COLUMN_TYPES = {}  # table -> {column: ClickHouse type}, insertable columns only
TABLE_ORDER = tuple(n for n, _s in _SPEC.items() if _s.get("bulk", True))  # insert order for `load`
for _name, _s in _SPEC.items():
    COLUMN_TYPES[_name] = dict(_s["cols"])
    TABLES[_name] = _create_table(_name, _s["cols"], _s["part"], _s["order"],
                              engine=_s.get("engine"), ttl=_s.get("ttl"))
    COLUMNS[_name] = tuple(n for n, _ in _s["cols"])

# set_aside: windows of rows that must never feed a product (sigmondb/set_aside.py).
# [from_time, to_time) in UTC.  Withdrawing a window inserts the same key with active = 0
# and a later set_at; ReplacingMergeTree(set_at) keeps the latest.  No ingested_at:
# set_at is the version.  Not in TABLE_ORDER: `load` never bulk-loads it, `set-aside` writes it.
_SET_ASIDE_COLS = [
    ("scope", LC), ("reporter_id", "String"),
    ("from_time", "DateTime64(3)"), ("to_time", "DateTime64(3)"),
    ("reason", "String"), ("set_by", "String"), ("set_at", "DateTime"),
]
TABLES["set_aside"] = (
    "CREATE TABLE IF NOT EXISTS %s.set_aside\n(\n%s,\n    `active` UInt8 DEFAULT 1\n)\n"
    "ENGINE = ReplacingMergeTree(set_at)\nORDER BY (scope, reporter_id, from_time)" % (
        DATABASE, ",\n".join(("    `%s` %s %s" % (n, t, _codec(t))).rstrip()
                             for n, t in _SET_ASIDE_COLS)))
COLUMN_TYPES["set_aside"] = dict(_SET_ASIDE_COLS + [("active", "UInt8")])
COLUMNS["set_aside"] = tuple(COLUMN_TYPES["set_aside"])

# chirp_reject_local: a station's own refusal of a streak, as set_aside is a refusal of rows.
# Same pattern: no ingested_at, set_at is the version, active = 0 withdraws.  Not in TABLE_ORDER.
_CHIRP_REJECT_LOCAL_COLS = [
    ("reporter_id", "String"), ("centre_hz", "Float64"),
    ("rate_hz_per_s", "Float64"), ("period_s", "Float64"), ("span_hz", NF64),
    ("chirp_id", "String"), ("reason", "String"), ("set_by", "String"),
    ("set_at", "DateTime"),
]
TABLES["chirp_reject_local"] = (
    "CREATE TABLE IF NOT EXISTS %s.chirp_reject_local\n(\n%s,\n    `active` UInt8 DEFAULT 1\n)\n"
    "ENGINE = ReplacingMergeTree(set_at)\n"
    "ORDER BY (reporter_id, centre_hz, rate_hz_per_s, period_s)" % (
        DATABASE, ",\n".join(("    `%s` %s %s" % (n, t, _codec(t))).rstrip()
                             for n, t in _CHIRP_REJECT_LOCAL_COLS)))
COLUMN_TYPES["chirp_reject_local"] = dict(_CHIRP_REJECT_LOCAL_COLS + [("active", "UInt8")])
COLUMNS["chirp_reject_local"] = tuple(COLUMN_TYPES["chirp_reject_local"])

# heard: last arrival time and level per (receiver, transmitter, group).
# The target table keeps aggregate states; the materialized view feeds it
# from arrival.  Read with maxMerge / argMaxMerge.
TABLES["heard_state"] = """CREATE TABLE IF NOT EXISTS sigmondb.heard_state
(
    `reporter_id` String,
    `tx_id` String,
    `group_key` LowCardinality(String),
    `last_time` AggregateFunction(max, DateTime64(9)),
    `last_level_db` AggregateFunction(argMax, Float32, DateTime64(9))
)
ENGINE = AggregatingMergeTree
ORDER BY (reporter_id, tx_id, group_key)"""

TABLES["heard"] = """CREATE MATERIALIZED VIEW IF NOT EXISTS sigmondb.heard
TO sigmondb.heard_state
AS SELECT
    reporter_id,
    tx_id,
    group_key,
    maxState(time) AS last_time,
    argMaxState(level_db, time) AS last_level_db
FROM sigmondb.arrival
GROUP BY reporter_id, tx_id, group_key"""

COLUMNS["heard_state"] = ("reporter_id", "tx_id", "group_key", "last_time", "last_level_db")


# Adds columns to tables created before they existed.  Run after ddl_statements().
# freq_hz (2026-11-12): the frequency an arrival's delay belongs to -- the centre
# for a narrow sweep, the reflection's instantaneous frequency for a wideband
# one (an ionogram trace), so the tables serve any chirp, not CODAR alone.
MIGRATIONS = tuple(
    "ALTER TABLE sigmondb.%s ADD COLUMN IF NOT EXISTS received_at Nullable(DateTime) "
    "CODEC(ZSTD(3)) AFTER engineering" % t
    for t in ("capture", "arrival")) + (
    "ALTER TABLE sigmondb.arrival ADD COLUMN IF NOT EXISTS freq_hz Nullable(Float64) "
    "CODEC(ZSTD(3)) AFTER delay_sigma_ns",
    "ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS sender String "
    "CODEC(ZSTD(3)) AFTER schema_version",) + tuple(
    # station_drift schema 2 (2026-12-08): each column after the one before it.
    "ALTER TABLE sigmondb.station_drift ADD COLUMN IF NOT EXISTS %s String "
    "CODEC(ZSTD(3)) AFTER %s" % (c, prev)
    for prev, c in zip(("sender",) + STATION_DRIFT_V2[:-1], STATION_DRIFT_V2))


def is_nullable(typ):
    return typ.startswith("Nullable(")


def is_string(typ):
    """True for String and LowCardinality(String); false for Nullable and the rest."""
    return typ in ("String", LC)


def ddl_statements():
    """CREATE DATABASE first, then each table in TABLES order (heard last)."""
    return ["CREATE DATABASE IF NOT EXISTS %s" % DATABASE] + list(TABLES.values())


def ensure_schema(client):
    """Create the database and every table.  Idempotent."""
    for stmt in ddl_statements() + list(MIGRATIONS):
        client.command(stmt)


_HEADER = """-- sigmondb: registry of chirp (CODAR) and HFDL receptions.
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
"""


def sql_text():
    return _HEADER + "\n" + ";\n\n".join(ddl_statements() + list(MIGRATIONS)) + ";\n"


if __name__ == "__main__":
    print(sql_text(), end="")
