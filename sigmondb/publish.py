"""Build the sigmondb_public tables and replace each one WHOLE on every public host.

wd30 runs this hourly (sigmondb-publish.timer).  It reads wd30's own sigmondb, builds the
small tables, and swaps each into sigmondb_public on WD10 and WD20, where stations read them
anonymously.  A station never sees half an update: each table is built under <t>__new and
then exchanged with <t> in one step.  hf-timestd's T3 Phase B consumes them
(hf-timestd/docs/superpowers/plans/2026-11-13-t3-automatic-admission.md, Tasks B1, B4, B5).

Every row carries built_at_utc, unix seconds, one value for the whole build.

transmitter_offsets: the latest solution per tx_id (by window_to) that has an offset.
  confirming_reporters is that solution's reporter_ids, sorted and deduplicated, so a
  consumer can join trust to the stations that confirmed the offset.
  SIGN.  The solver (groundwave.ground_wave_solutions) writes
  offset_ns = fixed_delay_ns - distance/c, and an arrival's delay_ns is its phase AFTER
  the sweep start on UTC.  So offset_ns is the time the transmitter emitted minus the UTC
  instant it should have: a transmitter keying 2.5 ms late gives +2_500_000.  The published
  offset_ms keeps that sign: EMISSION MINUS UTC, positive when the transmitter runs late.
  RANGE.  An offset is a phase modulo the sweep period P: a transmitter 41 ms early and one
  959 ms late look alike on a 1 s sweep.  The solver gives the value nearest zero, in
  [-P/2, P/2) (groundwave-4 on; earlier solver versions gave [-d/c, P - d/c)).  period_s
  carries P, read from the solution's group key (half_sweep.period_and_sweep); it is NULL
  when the key gives no period, and that offset is unfolded.  THE FOLD a consumer must apply:
  pick the sweep start nearest the arrival, i.e. fold its residual modulo P into [-P/2, P/2).
  A consumer that instead labels each arrival with the sweep start before it (the floor, as a
  recorder counts delay_ns) misplaces it by exactly P whenever the offset is negative.

trust: one row per reporter, from its latest receiver version.
  RULE.  trusted = 1 when a_level is "A1", else 0.  a_level names the state of the
  station's ruler (hf-timestd MEASUREMENT_MODEL.md section 2; gpsdo_probe.poll()):
  "A1" means a GPSDO governs the ADC's sample rate, "A0" means it runs free.  Only a
  governed ruler holds a registration to the microsecond between anchors, so only an A1
  station can confirm a transmitter offset.  An empty a_level (the seed writes "") is an
  unstated ruler, and the model counts an unstated ruler as undisciplined: 0.
  A1 is necessary, not sufficient: the solver still admits only arrivals whose
  u_epoch_ns <= 1000 (groundwave.U_MAX_NS).

receivers: PRIVACY.  Stations sit at operators' homes.  Position goes out only as the
  6-character Maidenhead square and that square's centre, never the stored lat/lon.
  A receiver with no position is left out.

transmitters: the latest version per tx_id, at full precision (public infrastructure),
  except a row the chirp-state job discovered (source = 'discovered'): its position goes out
  only as the centre of its 4-character grid square, as for an unnamed chirp, so this table
  cannot leak what chirps hides.  groups, heard and ionosphere_hourly place such a
  transmitter at that same centre.

ionosphere_hourly: per (reporter, target, UTC hour), skywave paths only, the medians and
  quartile spreads of four arrival measurements and the path's midpoints (from the station's
  grid6 centre).  A HISTORY table since 2026-12-01; see HISTORY TABLES below.

hfdl_heard: the live HFDL map's arrivals, one row per (reporter, HFDL ground station) over the
  last 24 h of sigmondb.arrival (tx_id "hfdl:<gs_id>"): count, distinct hours, first and last
  arrival and the mean level, rounded to 0.1 dB.  Rows inside an active 'hfdl' or 'all'
  set-aside window stay out.  No position: the page places a reporter through station_names
  or web.receiver_grid, and a ground station through transmitters.

hfdl_aircraft: the aircraft each station decoded over the last 24 h of sigmondb.hfdl_frame
  (air_to_ground), one row per (reporter, aircraft): frame count, first and last decode, and
  the position its newest positioned frame carried, rounded to 0.1 degree, with that frame's
  decode time (pos_utc); every time floored to 10 minutes.  PRIVACY: as heard_path_hourly, no
  ICAO address, flight, registration or message text leaves wd30; an aircraft goes out as a
  label ("a1", "a2", ...) numbered by first decode in this build, shared by every station
  that heard it; the next build numbers afresh.  Rows inside an active 'hfdl' or 'all' set-aside window stay
  out.  The live HFDL page's "Aircraft heard" layer reads it.

station_names: each reporter's station name and grid6 square from fleet.station_map, for
  the sources a public page reads (STATION_NAME_SOURCES).  PRIVACY: grid6 only, as in
  receivers; a value that is not a 6-character Maidenhead square stays out.  A name must
  match STATION_NAME_RE (a callsign-like label, as every name on wd30 did on 2026-12-01); a
  row whose name does not is dropped and logged, so free text never reaches the page.  The
  map's alias and expectation columns stay on wd30.

station_status_latest: one row per sigmond station, its newest status row by received_at
  (station_status_latest_sql()), for the RAC dashboard and the fleet board to read in place of
  probing stations.  Only the verdict, reason (shape-filtered, sigmondb.status_shape), devices and clients
  leave wd30; services, interval, blocks, timing and uploads stay.  Rows older than 7 days, and rows stamped over 600 s after
  they arrived, stay out.  Not exported (sigmondb.export.NOT_EXPORTED).

chirps: the established and dormant chirps, never HFDL.  A named chirp (tx_id present and not
  starting "cand:") publishes its position at full precision, pos_precision "full".  An
  unnamed one publishes the centre of its 4-character grid square, pos_precision "grid4", and
  a pos_sigma_m no smaller than that square's half-diagonal.  offset_ms keeps the sign of
  transmitter_offsets: emission minus UTC.

chirp_reject_local: the active local rejects; who set one stays on wd30.

chirp_menu: each receiver's channel menu (chirp_menu.channel_menu) for every UTC hour 0-23,
  built from the receiver's grid6 centre, never its stored position.  The rows carry no
  position and no distance.

The three chirp tables build through _optional: a failure leaves the public hosts' last copy
in place and never stops the core tables.

t3_calibration: no source yet; published EMPTY with its schema so clients see a valid table.

iri_indices: IRI-2020's apf107.dat and ig_rz.dat, one row each, body verbatim, from the copies
  `sigmondb iri-fetch` keeps on wd30 (sigmondb/iri_indices.py).  hf-timestd's
  update-iri-indices.sh reads it when CHAIN fails.  Each copy passes iri_indices.check() again
  at build time, so a copy gone stale since its fetch drops out.  With no copy passing, the
  table is not built, and the public hosts keep their last one.  covers_to is apf107.dat's
  last day (YYYY-MM-DD) or ig_rz.dat's last month (YYYY-MM); created is ig_rz.dat's creation
  date.  sha256 is the body's, so a reader can tell a whole body from a cut one.

HISTORY TABLES.  heard_path_hourly, heard_listen_hourly and ionosphere_hourly differ from
  every other table: they keep history.  A modeller trains on months, and the whole-table
  swap above keeps only what one build reads (the last 24 h or 7 d).  So the publisher never
  swaps these three whole.
  Each run rebuilds a window of COMPLETED UTC hours, from the start of the UTC day that holds
  (now - lookback) to the start of the current hour, and puts each UTC day of that window in
  place with one ALTER TABLE ... REPLACE PARTITION (the tables partition by UTC day): the rows
  go first into <t>__stage, then each day of the window swaps in whole.  A day of the window
  with no rows has its partition dropped.  So a re-run for an hour replaces that hour's rows and
  never doubles them, late uploads land on the next run inside the lookback, and a reader never
  sees a half-replaced day.  Days outside the window stay as they were.  After the swap the
  publisher drops every day older than the retention (default 365 days).  CREATE TABLE IF NOT
  EXISTS makes the table on first use; a later schema change needs a hand migration (the stage
  takes the code's schema, so REPLACE PARTITION refuses a mismatch loudly).  Backfill with a
  wider window (cli publish --history-from).
  LOOKBACK, per table (LOOKBACK_H).  The HFDL tables keep 6 h.  ionosphere_hourly takes 24 h:
  its source, sigmondb.arrival, lands late (received_at - time over 30 days to 2026-12-01:
  p90 0.6 h, p99 8.3 h, p99.9 13.9 h, max 144 h).  A 6 h lookback would have left 1.4 % of
  the CODAR arrivals out of their hour for good; 24 h leaves 0.001 %.  The export (export.py)
  calls a day final at lookback + 1 h after its end, per table.
  MIGRATION.  A table that exists on a host as a replace-whole table (no partition key; so
  ionosphere_hourly before 2026-12-01) cannot take REPLACE PARTITION.  Every run checks first
  and renames such a table to <t>__pre_history (migrate_history), then builds the history
  table; it refuses when <t>__pre_history already exists.  So the deploy is a fast-forward:
  the first hourly run migrates, and a later run finds the partitioned table and leaves it.
  The backfill stays a separate by-hand run (cli publish --history-from).
  TODAY'S TARGETS.  A rebuild or backfill resolves every hour's rows against the registry as it
  stands at the run (receivers, transmitters, waveforms, groups, set-aside windows), not as it
  stood in that hour.  A backfilled day can therefore differ from what the hourly runs of that
  day published: a station without a position today, or a transmitter since renamed, drops or
  moves its rows.
  ONE RUN AT A TIME.  cli publish holds a lock for the whole run (cli.PUBLISH_LOCK_NAME): two
  runs would share each <t>__stage.  replace_days also checks that the stage holds every day it
  swaps in, and refuses a day whose stage partition is missing rather than empty it.
  PART OF A DAY.  A job that rebuilds only some hours of a day (reach_job) passes them as
  replace_days(rebuilt=...): ClickHouse copies the day's other stored hours from the live
  table into the stage, so the job never reads them back, and the day still swaps in whole.

heard_path_hourly: HFDL paths heard, one row per (hour, kind, transmitter end, receiver end,
  frequency); n counts the paths that hour.  Three kinds:
  air_to_station  hfdl_frame air_to_ground rows with a position: aircraft -> our station.
  gs_to_station   hfdl_frame squitter and ground_to_air rows: ground station -> our station.
  gs_to_air       hfdl_heard rows with heard = 1 (an aircraft's Frequency data report says it
                  hears that ground station on that frequency): ground station -> aircraft.
                  DEDUPLICATED: several stations decode one report, and it counts once, on the
                  key (ac_icao, pos_time or else time, gs_id, freq_hz); a row without an ICAO
                  address dedupes only within its reporter.
  PRIVACY.  Our stations appear only at their grid6 centre (build_index), with reporter_id and
  grid6 as in receivers.  An aircraft appears only as a position rounded to 0.1 degree; no ICAO
  address, flight, registration or message text leaves wd30 (the raw tables keep the ICAO).
  A ground station sits at its published transmitter position, tx_id "hfdl:<gs_id>".
  snr_med (dB, signal minus noise level) exists only for frames our stations decoded.
  distance_km and the midpoint follow the published (rounded) ends.

heard_listen_hourly: per reporter (grid6), HFDL band and hour, from hfdl_listen: covered
  seconds and frame counts, so a reader can tell "not listening" from "listened, heard
  nothing".  Join it to heard_path_hourly on (rx_id, band, hour_utc).

iono_model_hourly: IRI's foF2 and hmF2 per 5-degree cell and UTC hour.  A history table built
  by its own job (sigmondb/iono_model.py, cli iono-model), not by this module's publish(); it
  reuses replace_days and the HISTORY layout (hour_utc there is DateTime('UTC')).

iono_driver: the ionosphere's drivers (space weather) as one row per (measure, time): F10.7,
  Kp, ap, GOES X-rays, flares and Dst.  A history table built by its own job
  (sigmondb/iono_driver.py, cli iono-driver), not by publish().  It reuses replace_days with
  its own layout: column `time`, PARTITION BY toDate(time), ORDER BY (measure, time)
  (HISTORY_TIME_COLUMN, HISTORY_PARTITION_BY, HISTORY_ORDER).

meteor_spot: PSK Reporter's meteor-scatter spots, one row per spot.  Built by
  sigmondb/meteor.py inside cli publish, after publish(), not by publish() itself.  It reuses
  replace_days with its own layout: column `time`, PARTITION BY toDate(time), ORDER BY (time)
  (HISTORY_TIME_COLUMN, HISTORY_PARTITION_BY, HISTORY_ORDER).

iono_cell_hourly, iono_source_hourly: hourly foF2 floors per 5-degree cell from WSPRnet and
  PSK Reporter spots and from the CODAR radars our stations hear (sigmondb.arrival), ceilings
  from WSPR misses, and per hour and source what was kept and dropped.  History tables built
  by their own job (sigmondb/iono_cells.py, cli iono-cells), not by publish().  They reuse
  replace_days with PARTITION BY toDate(hour_utc), ORDER BY (source, hour_utc, ...)
  (HISTORY_PARTITION_BY, HISTORY_ORDER).

iono_bandclock_hourly: band clocks, per hour, source, region and band: paths heard over the
  region, their SNR against each path's own usual level, and WSPR's proof of listening.  Built
  by the same job (sigmondb/iono_bandclock.py, called from iono_cells.run), same layout.

The publisher's credentials come from the environment (CH_PUB_USER, CH_PUB_PASSWORD,
CH_PUB_HOSTS); the password goes only into the Basic auth header and is scrubbed from
every message this module prints or returns.
"""
import base64
import hashlib
import json
import math
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from sigmondb import iri_indices
from sigmondb.groundwave import _latest, great_circle_m
from sigmondb.half_sweep import period_and_sweep
from sigmondb.paths import gc_midpoint, match_group, path_kind
from sigmondb.receivers import grid_pos_sigma_m, grid_to_latlon
from sigmondb.status_shape import public_reason, public_verdict
from sigmondb.set_aside import not_set_aside, solution_not_set_aside

DATABASE = "sigmondb_public"
TABLES = ("transmitter_offsets", "trust", "receivers", "transmitters", "groups", "heard",
          "t3_calibration", "chirps", "chirp_reject_local", "chirp_menu", "hfdl_heard",
          "station_names", "hfdl_aircraft", "iri_indices", "station_status_latest")
# Kept by UTC day, never swapped whole: replace_days(), and the module docstring.
HFDL_HISTORY_TABLES = ("heard_path_hourly", "heard_listen_hourly")
HISTORY_TABLES = HFDL_HISTORY_TABLES + ("ionosphere_hourly",)
ALL_TABLES = TABLES + HISTORY_TABLES
HISTORY_LOOKBACK_H = 6            # the HFDL tables
IONOSPHERE_LOOKBACK_H = 24        # the module docstring, LOOKBACK
LOOKBACK_H = {"heard_path_hourly": HISTORY_LOOKBACK_H,
              "heard_listen_hourly": HISTORY_LOOKBACK_H,
              "ionosphere_hourly": IONOSPHERE_LOOKBACK_H}
PRE_HISTORY_SUFFIX = "__pre_history"
# fleet.station_map sources whose names and squares a public page reads (station_names).
STATION_NAME_SOURCES = ("hfdl",)
HISTORY_RETENTION_DAYS = 365
NF64 = "Nullable(Float64)"
SCHEMAS = {
    "iri_indices": [
        ("name", "String"), ("body", "String"), ("sha256", "String"),
        ("fetched_utc", "Float64"), ("source", "String"), ("covers_to", "String"),
        ("created", "String"), ("built_at_utc", "Float64")],
    "transmitter_offsets": [
        ("tx_id", "String"), ("kind", "String"), ("offset_ms", "Float64"),
        ("sigma_ms", "Float64"), ("last_confirmed_utc", "Float64"),
        ("n_confirming", "UInt16"), ("confirming_reporters", "Array(String)"),
        ("period_s", NF64), ("built_at_utc", "Float64")],
    "trust": [
        ("reporter_id", "String"), ("a_level", "String"), ("trusted", "UInt8"),
        ("built_at_utc", "Float64")],
    "receivers": [
        ("reporter_id", "String"), ("grid6", "String"), ("lat", "Float64"),
        ("lon", "Float64"), ("a_level", "String"), ("built_at_utc", "Float64")],
    "transmitters": [
        ("tx_id", "String"), ("kind", "String"), ("network", "String"), ("name", "String"),
        ("status", "String"), ("lat", NF64), ("lon", NF64), ("pos_sigma_m", NF64),
        ("class", "String"), ("family", "String"), ("centre_mhz", NF64),
        ("rate_khz_s", NF64), ("built_at_utc", "Float64")],
    "groups": [
        ("group_id", "String"), ("class", "String"), ("family", "String"),
        ("name", "String"), ("centre_mhz", "Float64"), ("rate_khz_s", "Float64"),
        ("coast", "String"), ("both_coasts", "UInt8"), ("members", "Array(String)"),
        ("built_at_utc", "Float64")],
    "heard": [
        ("reporter_id", "String"), ("target_id", "String"), ("target_type", "String"),
        ("path", "String"), ("distance_km", "Float64"), ("centre_mhz", "Float64"),
        ("n_24h", "UInt32"), ("t6_24h", "UInt32"), ("n_7d", "UInt32"), ("t6_7d", "UInt32"),
        ("first_utc", "Float64"), ("last_utc", "Float64"), ("built_at_utc", "Float64")],
    "t3_calibration": [
        ("station", "String"), ("reference", "String"), ("hour_utc", "UInt8"),
        ("n", "UInt32"), ("rms_z", "Float64"), ("floor_fraction", "Float64"),
        ("honest", "UInt8"), ("built_at_utc", "Float64")],
    "ionosphere_hourly": [
        ("reporter_id", "String"), ("target_id", "String"), ("target_type", "String"),
        ("hour_utc", "Float64"), ("n", "UInt32"),
        ("midpoints", "Array(Tuple(Float64, Float64))"),
        ("doppler_med", NF64), ("doppler_iqr", NF64), ("s4_med", NF64), ("s4_iqr", NF64),
        ("sphi_med", NF64), ("sphi_iqr", NF64), ("level_med", NF64), ("level_iqr", NF64),
        ("built_at_utc", "Float64")],
    "chirps": [
        ("chirp_id", "String"), ("group_key", "String"), ("kind", "String"),
        ("class", "String"), ("family", "String"), ("state", "String"),
        ("centre_mhz", "Float64"), ("span_khz", NF64), ("rate_khz_s", "Float64"),
        ("period_s", NF64), ("duration_s", NF64), ("lat", NF64), ("lon", NF64),
        ("pos_sigma_m", NF64), ("pos_source", "String"), ("pos_precision", "String"),
        ("offset_ms", NF64), ("sigma_ms", NF64), ("last_heard_utc", NF64),
        ("n_stations", "UInt16"), ("heard_hours", "UInt32"), ("tx_id", "String"),
        ("built_at_utc", "Float64")],
    "chirp_reject_local": [
        ("reporter_id", "String"), ("centre_mhz", "Float64"), ("rate_khz_s", "Float64"),
        ("period_s", "Float64"), ("span_khz", NF64), ("chirp_id", "String"),
        ("reason", "String"), ("built_at_utc", "Float64")],
    "chirp_menu": [
        ("reporter_id", "String"), ("hour_utc", "UInt8"), ("channel_key", "String"),
        ("centre_mhz", "Float64"), ("rate_khz_s", "Float64"), ("period_s", NF64),
        ("chirp_ids", "Array(String)"), ("states", "Array(String)"),
        ("timing_value", "Float64"), ("exploration_value", "Float64"), ("cost", "Float64"),
        ("shared_t6", "UInt16"), ("expected_snr_db", NF64), ("path", "Nullable(String)"),
        ("rank_timing", "UInt16"), ("rank_explore", "UInt16"), ("built_at_utc", "Float64")],
    "hfdl_heard": [
        ("reporter_id", "String"), ("tx_id", "String"), ("n", "UInt32"), ("hours", "UInt8"),
        ("first_utc", "Float64"), ("last_utc", "Float64"), ("level_db", NF64),
        ("built_at_utc", "Float64")],
    "station_names": [
        ("source", "String"), ("reporter_id", "String"), ("name", "String"),
        ("grid6", "String"), ("built_at_utc", "Float64")],
    "station_status_latest": [
        ("reporter_id", "String"), ("station", "String"), ("time_utc", "Float64"),
        ("received_at_utc", "Float64"), ("verdict", "String"),
        ("reason", "String"), ("devices_json", "String"),
        ("clients_json", "String"), ("built_at_utc", "Float64")],
    "hfdl_aircraft": [
        ("reporter_id", "String"), ("aircraft", "String"), ("n", "UInt32"),
        ("first_utc", "Float64"), ("last_utc", "Float64"), ("lat", NF64), ("lon", NF64),
        ("pos_utc", NF64), ("built_at_utc", "Float64")],
    "heard_path_hourly": [
        ("hour_utc", "Float64"), ("source", "String"), ("kind", "String"),
        ("tx_id", "String"), ("tx_lat", "Float64"), ("tx_lon", "Float64"),
        ("rx_id", "String"), ("rx_grid6", "String"), ("rx_lat", "Float64"),
        ("rx_lon", "Float64"), ("band", "String"), ("freq_hz", "Float64"), ("n", "UInt32"),
        ("snr_med", NF64), ("distance_km", "Float64"), ("mid_lat", "Float64"),
        ("mid_lon", "Float64"), ("built_at_utc", "Float64")],
    "heard_listen_hourly": [
        ("hour_utc", "Float64"), ("source", "String"), ("rx_id", "String"),
        ("rx_grid6", "String"), ("rx_lat", "Float64"), ("rx_lon", "Float64"),
        ("band", "String"), ("spans", "UInt32"), ("span_s", "UInt32"),
        ("covered_s", "Float64"), ("frames", "UInt32"), ("squitters", "UInt32"),
        ("aircraft_frames", "UInt32"), ("built_at_utc", "Float64")],
    # Built by sigmondb/iono_model.py (cli iono-model, its own venv and timer), never by
    # publish(); it shares replace_days and this layout.  Not in ALL_TABLES.
    "iono_model_hourly": [
        ("hour_utc", "DateTime('UTC')"), ("cell_lat", "Float32"), ("cell_lon", "Float32"),
        ("fof2_mhz", "Float32"), ("hmf2_km", "Float32"), ("f107", "Float32"),
        ("f107_date", "Date"), ("model", "LowCardinality(String)"),
        ("built_at_utc", "Float64")],
    # Built by sigmondb/iono_driver.py (cli iono-driver, its own timer), never by publish();
    # it shares replace_days with its own time column and partition key.  Not in ALL_TABLES.
    "iono_driver": [
        ("time", "DateTime('UTC')"), ("measure", "LowCardinality(String)"),
        ("value", "Float64"), ("label", "String"), ("provisional", "UInt8"),
        ("source", "LowCardinality(String)"), ("built_at_utc", "DateTime('UTC')")],
    # Built by sigmondb/iono_cells.py (cli iono-cells, its own venv and timer), never by
    # publish(); they share replace_days, partitioned by toDate(hour_utc).  Not in ALL_TABLES.
    # source: 'wspr' | 'psk' | 'codar' (later 'hfdl').  No callsign, locator, station or end
    # position.
    # floor_mhz: the two-independent-path floor, NULL without such a pair; floor_max_mhz
    # NULL only where every path is held back as sporadic E (paths = 0); floor_p90_mhz, the
    # page's lead value, NULL under 5 kept paths.
    "iono_cell_hourly": [
        ("hour_utc", "DateTime('UTC')"), ("source", "LowCardinality(String)"),
        ("cell_lat", "Float32"), ("cell_lon", "Float32"), ("floor_mhz", "Nullable(Float32)"),
        ("floor_max_mhz", "Nullable(Float32)"), ("floor_p90_mhz", "Nullable(Float32)"),
        ("f_mhz", "Float32"), ("hop_km", "Float32"), ("paths", "UInt32"), ("spots", "UInt32"),
        ("clamped", "UInt32"), ("es_paths", "UInt32"), ("lat", "Float32"), ("lon", "Float32"),
        ("built_at_utc", "DateTime('UTC')"),
        # Ceilings, WSPR only (iono_cells.py, CEILINGS); added 2026-12-01 by ALTER TABLE ADD
        # COLUMN (iono_cells.migrate), so they sit last.  ceiling_mhz: the strict ceiling,
        # NULL without 3 distinct transmitters and receivers among the misses;
        # ceiling_p10_mhz, the page's lead ceiling, NULL under 20 misses; NULL and 0 where
        # the cell has no kept miss (every psk row).
        ("ceiling_mhz", "Nullable(Float32)"), ("ceiling_min_mhz", "Nullable(Float32)"),
        ("ceiling_p10_mhz", "Nullable(Float32)"), ("ceil_f_mhz", "Float32"),
        ("ceil_hop_km", "Float32"), ("misses", "UInt32")],
    # spots, spots_bad count spots; paths_* count deduplicated paths.
    "iono_source_hourly": [
        ("hour_utc", "DateTime('UTC')"), ("source", "LowCardinality(String)"),
        ("spots", "UInt32"), ("spots_bad", "UInt32"), ("paths", "UInt32"),
        ("paths_kept", "UInt32"), ("paths_short", "UInt32"), ("paths_long", "UInt32"),
        ("paths_es", "UInt32"), ("built_at_utc", "DateTime('UTC')"),
        # miss_pairs: proven single-hop misses; miss_kept: those behind the ceilings (added
        # 2026-12-01 with the ceilings; 0 for psk).
        ("miss_pairs", "UInt32"), ("miss_kept", "UInt32")],
    # Built by sigmondb/iono_bandclock.py inside the iono-cells job, never by publish(); it
    # shares replace_days, partitioned by toDate(hour_utc).  Not in ALL_TABLES.  One row per
    # (hour, source, region, band) with a path, a held-back path or a proven listener over the
    # region.  region: iono_bandclock.REGIONS' ids; band: MHz rounded down, as wspr.rx's.
    # state: 1 open, 0 no evidence, -1 listened and heard nothing (wspr only).  anom_db: the
    # median of the paths' SNR against their own trailing 24-hour median, dB; level_anom_db
    # the same on snr + noise from wsprdaemon receivers.  No callsign, locator or position.
    "iono_bandclock_hourly": [
        ("hour_utc", "DateTime('UTC')"), ("source", "LowCardinality(String)"),
        ("region", "LowCardinality(String)"), ("band", "UInt8"), ("state", "Int8"),
        ("paths", "UInt32"), ("es_paths", "UInt32"), ("tx", "UInt32"), ("rx", "UInt32"),
        ("snr_med", "Nullable(Float32)"), ("anom_db", "Nullable(Float32)"),
        ("anom_paths", "UInt32"), ("level_anom_db", "Nullable(Float32)"),
        ("level_paths", "UInt32"), ("listened", "UInt32"), ("heard", "UInt32"),
        ("missed", "UInt32"), ("listen_rx", "UInt32"), ("built_at_utc", "DateTime('UTC')"),
        # Added 2026-12-02 by ALTER TABLE ADD COLUMN (iono_cells.migrate), so they sit last.
        # usual_paths: the region-band's paths heard in at least 3 of the 24 hours ending with
        # this one (the paths with a baseline); usual_share: the part of them heard this hour,
        # NULL where usual_paths is 0 (iono_bandclock.py, USUAL PATHS).
        ("usual_paths", "UInt32"), ("usual_share", "Nullable(Float32)")],
    # Built by sigmondb/reach_job.py (cli view-from-here, its own timer), never by publish();
    # they share replace_days, partitioned by toDate(hour_utc).  Not in ALL_TABLES.  One row
    # per (station, source, band, bearing bin, distance bin) with evidence: far ends heard,
    # and provably missed (wspr, psk, and hfdl ground stations); *_scored count those that
    # pass reach.scorable.  Bins: 36 bearing sectors of 10 degrees, 32 distance rings
    # (reach.DIST_EDGES_KM).
    "reach_evidence_hourly": [
        ("hour_utc", "DateTime('UTC')"), ("station", "LowCardinality(String)"),
        ("source", "LowCardinality(String)"), ("band", "UInt8"), ("bearing_bin", "UInt8"),
        ("dist_bin", "UInt8"), ("heard", "UInt32"), ("missed", "UInt32"),
        ("heard_scored", "UInt32"), ("missed_scored", "UInt32"),
        ("snr_best", "Nullable(Int16)"), ("snr_med", "Nullable(Float32)"),
        ("built_at_utc", "DateTime('UTC')")],
    # IRI's MUF over the same bins, per model ('iri', 'iri_corrected'), band 0 = MUF only.
    "reach_model_hourly": [
        ("hour_utc", "DateTime('UTC')"), ("station", "LowCardinality(String)"),
        ("model", "LowCardinality(String)"), ("kind", "LowCardinality(String)"),
        ("band", "UInt8"), ("bearing_bin", "UInt8"), ("dist_bin", "UInt8"),
        ("muf_mhz", "Nullable(Float32)"), ("reliability", "Nullable(Float32)"),
        ("luf_mhz", "Nullable(Float32)"), ("open", "Nullable(UInt8)"),
        ("built_at_utc", "DateTime('UTC')")],
    # The daily scorecard (sigmondb/reach_score.py), built by reach_job (cli view-from-here)
    # for yesterday at the first run at or after 06:00 UTC, never by publish(); replace_days by
    # `day`.  Not in ALL_TABLES.  One row per (day, station, band, model, source); source
    # 'all' sums the sources.  open_threshold: the reliability at which VOACAP and P.533 call
    # a band open (reach_predict.OPEN_RELIABILITY).
    "reach_score_daily": [
        ("day", "Date"), ("station", "LowCardinality(String)"), ("band", "UInt8"),
        ("model", "LowCardinality(String)"), ("source", "LowCardinality(String)"),
        ("agreed", "UInt32"), ("too_pessimistic", "UInt32"), ("too_optimistic", "UInt32"),
        ("both_heard_and_missed", "UInt32"), ("bins_with_evidence", "UInt32"),
        ("no_model", "UInt32"), ("open_threshold", "Float32"),
        ("built_at_utc", "DateTime('UTC')")],
    # The monthly VOACAP and P.533 predictions (sigmondb/reach_predict_job.py, cli
    # view-from-here-predict), never by publish(); published from the private
    # sigmondb.reach_prediction_monthly, a month whole (replace_month), partitioned by month,
    # kept 13 months (MONTH_RETENTION).  Not in ALL_TABLES.  One row per (month, station, model,
    # kind, UTC hour, band, bearing bin, distance bin): the private cache's columns, plus `open`
    # (1 at reliability >= reach_predict.OPEN_RELIABILITY, 0 below, NULL where reliability is
    # NULL: missing is never closed).  params: JSON of the kind's power and required SNR, the
    # antenna and program; ssn: SWPC's predicted sunspot number for the month.
    "reach_prediction_monthly": [
        ("month", "Date"), ("station", "LowCardinality(String)"),
        ("model", "LowCardinality(String)"), ("kind", "LowCardinality(String)"),
        ("utc_hour", "UInt8"), ("band", "UInt8"), ("bearing_bin", "UInt8"),
        ("dist_bin", "UInt8"), ("muf_mhz", "Nullable(Float32)"),
        ("reliability", "Nullable(Float32)"), ("luf_mhz", "Nullable(Float32)"),
        ("open", "Nullable(UInt8)"), ("ssn", "UInt16"), ("params", "LowCardinality(String)"),
        ("built_at_utc", "DateTime('UTC')")],
    # Built by sigmondb/meteor.py inside cli publish, never by publish(); it shares
    # replace_days with its own time column and partition key.  Not in ALL_TABLES.
    # mode: 'MSK144' | 'FSK441' | 'JT6M' | 'JTMS' | 'FSK315' (meteor.MODES).
    "meteor_spot": [
        ("time", "DateTime('UTC')"), ("mode", "LowCardinality(String)"),
        ("band", "LowCardinality(String)"), ("freq_hz", "UInt32"), ("mid_lat", "Float32"),
        ("mid_lon", "Float32"), ("distance_km", "UInt16"), ("snr", "Int16"),
        ("source", "LowCardinality(String)"), ("built_at_utc", "DateTime('UTC')")],
}
# The history tables' layout on the public hosts (replace_days).  A table's partition key
# must give the partition id partition_id() computes from its time column: YYYYMMDD of the
# UTC day (toDate(time) on a DateTime('UTC') column does).
HISTORY_PARTITION = "toYYYYMMDD(toDateTime(toUInt32(hour_utc), 'UTC'))"
HISTORY_PARTITION_BY = {"iono_driver": "toDate(time)", "meteor_spot": "toDate(time)",
                        "iono_cell_hourly": "toDate(hour_utc)",
                        "iono_source_hourly": "toDate(hour_utc)",
                        "iono_bandclock_hourly": "toDate(hour_utc)",
                        "reach_evidence_hourly": "toDate(hour_utc)",
                        "reach_model_hourly": "toDate(hour_utc)",
                        "reach_score_daily": "day"}
# A Date time column (reach_score_daily.day) holds "YYYY-MM-DD" in the rows; replace_days and
# partition_id read it as the unix seconds of that UTC day.
HISTORY_TIME_COLUMN = {"iono_driver": "time", "meteor_spot": "time", "reach_score_daily": "day"}
HISTORY_ORDER = {
    "heard_path_hourly": "hour_utc, kind, tx_id, rx_id, freq_hz, tx_lat, tx_lon, rx_lat, rx_lon",
    "heard_listen_hourly": "hour_utc, rx_id, band",
    "ionosphere_hourly": "hour_utc, reporter_id, target_id",
    "iono_model_hourly": "hour_utc, cell_lat, cell_lon",
    "iono_driver": "measure, time",
    "meteor_spot": "time",
    "iono_cell_hourly": "source, hour_utc, cell_lat, cell_lon",
    "iono_source_hourly": "source, hour_utc",
    "iono_bandclock_hourly": "source, region, hour_utc, band",
    "reach_evidence_hourly": "station, hour_utc, source, band, bearing_bin, dist_bin",
    "reach_model_hourly": "station, hour_utc, model, kind, band, bearing_bin, dist_bin",
    "reach_score_daily": "day, station, model, source, band",
}

# Monthly tables (replace_month): partitioned by month, a month put in place whole.
MONTH_PARTITION_BY = {"reach_prediction_monthly": "toYYYYMM(month)"}
MONTH_ORDER = {"reach_prediction_monthly":
               "station, model, kind, month, utc_hour, band, bearing_bin, dist_bin"}
MONTH_RETENTION = 13      # months kept before the current one

# What read_source() takes from wd30's sigmondb, each table read FINAL.
SOURCE_COLUMNS = {
    "solution": ("tx_id", "solve_id", "window_to", "offset_ns", "offset_sigma_ns",
                 "n_stations", "reporter_ids", "cluster_key"),
    "transmitter": ("tx_id", "kind", "network", "name", "status", "lat", "lon",
                    "pos_sigma_m", "source", "valid_from", "version"),
    "receiver": ("reporter_id", "lat", "lon", "a_level", "radiod_id", "coherence_group",
                 "valid_from", "version"),
    "waveform": ("tx_id", "centre_hz", "rate_hz_per_s", "valid_from"),
    "chirp": ("chirp_id", "group_key", "kind", "state", "centre_hz", "span_hz",
              "rate_hz_per_s", "period_s", "duration_s", "gate_period_s", "lat", "lon",
              "pos_sigma_m", "pos_source", "offset_ns", "offset_sigma_ns", "last_heard",
              "n_stations", "heard_hours", "tx_id"),
    "chirp_reject_local": ("reporter_id", "centre_hz", "rate_hz_per_s", "period_s", "span_hz",
                           "chirp_id", "reason", "active"),
}
# A failed read of one of these leaves only the chirp tables out of the run.
OPTIONAL_SOURCES = ("chirp", "chirp_reject_local")
# A solution any of whose reporters holds an active 'codar' or 'all' set-aside window over the
# solution's span never reaches transmitter_offsets (sigmondb/set_aside.py).
SOURCE_WHERE = {"solution": "WHERE offset_ns IS NOT NULL AND tx_id != '' AND "
                            + solution_not_set_aside("codar"),
                "chirp": "WHERE state IN ('candidate', 'probing', 'established', 'dormant') "
                         "AND kind != 'hfdl' AND NOT startsWith(group_key, 'hfdl') "
                         "AND tx_id NOT LIKE 'hfdl:%'",
                "chirp_reject_local": "WHERE active = 1 AND chirp_id NOT LIKE 'hfdl:%'"}

# Aggregates read_source runs on wd30: name -> (columns, SQL).  HFDL stays out of every one,
# and so does every arrival inside an active 'codar' or 'all' set-aside window.
_CODAR_KEPT = ("NOT startsWith(group_key, 'hfdl') AND tx_id NOT LIKE 'hfdl:%' AND "
             + not_set_aside("codar"))
AGG_QUERIES = {
    "heard": (
        ("reporter_id", "tx_id", "group_key", "centre_hz", "rate_hz_per_s",
         "n_24h", "t6_24h", "n_7d", "t6_7d", "first_t", "last_t"),
        "/* agg:heard */ SELECT reporter_id, tx_id, group_key, "
        "any(centre_hz) AS centre_hz, any(rate_hz_per_s) AS rate_hz_per_s, "
        "countIf(time > now() - INTERVAL 24 HOUR) AS n_24h, "
        "countIf(time > now() - INTERVAL 24 HOUR AND origin = 't6_anchor') AS t6_24h, "
        "count() AS n_7d, countIf(origin = 't6_anchor') AS t6_7d, "
        "min(time) AS first_t, max(time) AS last_t "
        "FROM sigmondb.arrival FINAL WHERE time > now() - INTERVAL 7 DAY AND " + _CODAR_KEPT +
        " GROUP BY reporter_id, tx_id, group_key"),
}

# ionosphere_hourly's aggregate, read only for a window (history_window()) over [since, until),
# {since:UInt32} and {until:UInt32} unix seconds: completed hours, as the HFDL history tables.
IONO_AGG_QUERIES = {
    "ionosphere": (
        ("reporter_id", "tx_id", "group_key", "centre_hz", "rate_hz_per_s", "hour", "n",
         "dq", "sq", "pq", "lq"),
        "/* agg:ionosphere */ SELECT reporter_id, tx_id, group_key, "
        "any(centre_hz) AS centre_hz, any(rate_hz_per_s) AS rate_hz_per_s, "
        "toStartOfHour(time) AS hour, count() AS n, "
        "quantilesIf(0.25, 0.5, 0.75)(doppler_hz, isNotNull(doppler_hz)) AS dq, "
        "quantilesIf(0.25, 0.5, 0.75)(s4, isNotNull(s4)) AS sq, "
        "quantilesIf(0.25, 0.5, 0.75)(sigma_phi_rad, isNotNull(sigma_phi_rad)) AS pq, "
        "quantilesIf(0.25, 0.5, 0.75)(level_db, isNotNull(level_db)) AS lq "
        "FROM sigmondb.arrival FINAL WHERE time >= toDateTime({since:UInt32}) AND "
        "time < toDateTime({until:UInt32}) AND " + _CODAR_KEPT +
        " GROUP BY reporter_id, tx_id, group_key, hour"),
}

def station_status_latest_sql() -> str:
    """The newest sigmond status row of each station: one per reporter_id, newest by
    received_at (the server's clock; a station's own `time` is never trusted for
    "newest").  A row stamped more than 600 s after it arrived carries a wrong station
    clock and stays out.  Rows of one tar share received_at (the tar's mtime), so `time DESC`
    breaks the tie: the newest status wins.  The last 7 days only: a longer silence is no
    status."""
    return ("/* agg:station_status_latest */ SELECT reporter_id, station, time, received_at, "
            "verdict, reason, devices_json, clients_json "
            "FROM sigmondb.station_status "
            "WHERE received_at >= now() - INTERVAL 7 DAY AND time <= received_at + 600 "
            "ORDER BY reporter_id, received_at DESC, time DESC LIMIT 1 BY reporter_id")


# What the public pages read that no other table carries (hfdl_heard, station_names); read
# with the core aggregates, a failure leaving only its table out.
PAGE_AGG_QUERIES = {
    "hfdl_heard": (
        ("reporter_id", "tx_id", "n", "hours", "first_t", "last_t", "level_db"),
        "/* agg:hfdl_heard */ SELECT reporter_id, tx_id, count() AS n, "
        "least(uniqExact(toStartOfHour(time)), 24) AS hours, min(time) AS first_t, "
        "max(time) AS last_t, round(avg(level_db), 1) AS level_db "
        "FROM sigmondb.arrival FINAL WHERE tx_id LIKE 'hfdl:%' AND "
        "time >= now() - INTERVAL 24 HOUR AND " + not_set_aside("hfdl") +
        " GROUP BY reporter_id, tx_id"),
    "station_status_latest": (
        ("reporter_id", "station", "time", "received_at", "verdict", "reason",
         "devices_json", "clients_json"),
        station_status_latest_sql()),
    "station_names": (
        ("source", "reporter", "name", "grid6"),
        "/* agg:station_names */ SELECT source, reporter, name, grid6 FROM fleet.station_map "
        "WHERE grid6 != '' AND source IN (" +
        ", ".join("'%s'" % x for x in STATION_NAME_SOURCES) + ")"),
    # The ICAO address only labels an aircraft inside one build (build_hfdl_aircraft) and
    # never leaves the publisher.  pos_t: when we decoded its newest position.  Not the
    # aircraft's own position time, which runs hours into the future on some aircraft.
    "hfdl_aircraft": (
        ("reporter_id", "ac_icao", "n", "first_t", "last_t", "lat", "lon", "npos", "pos_t"),
        "/* agg:hfdl_aircraft */ SELECT reporter_id, ac_icao, count() AS n, "
        "min(time) AS first_t, max(time) AS last_t, "
        "round(argMaxIf(assumeNotNull(lat), time, "
        "lat IS NOT NULL AND lon IS NOT NULL), 1) AS rlat, "
        "round(argMaxIf(assumeNotNull(lon), time, "
        "lat IS NOT NULL AND lon IS NOT NULL), 1) AS rlon, "
        "countIf(lat IS NOT NULL AND lon IS NOT NULL) AS npos, "
        "maxIf(time, lat IS NOT NULL AND lon IS NOT NULL) AS pos_t "
        "FROM sigmondb.hfdl_frame FINAL WHERE direction = 'air_to_ground' AND ac_icao != '' "
        "AND time >= now() - INTERVAL 24 HOUR AND " + not_set_aside("hfdl") +
        " GROUP BY reporter_id, ac_icao"),
}


# The HFDL aggregates for the history tables, read only for a window (history_window()):
# name -> (columns, SQL), {since:UInt32} and {until:UInt32} unix seconds, [since, until).
# Every row inside an active 'hfdl' or 'all' set-aside window stays out.  The ICAO address
# serves only as the gs_to_air dedupe key and never leaves the query.
_HFDL_WIN = ("time >= toDateTime({since:UInt32}) AND time < toDateTime({until:UInt32}) AND "
             + not_set_aside("hfdl"))
_HOUR = "toUInt32(toUnixTimestamp(toStartOfHour(time)))"
HFDL_AGG_QUERIES = {
    "hfdl_air": (
        ("hour", "reporter_id", "band", "freq_hz", "lat", "lon", "n", "snr_med"),
        "/* hfdl:hfdl_air */ SELECT " + _HOUR + " AS hour, reporter_id, toString(band) AS band, "
        "freq_hz, round(assumeNotNull(lat), 1) AS rlat, round(assumeNotNull(lon), 1) AS rlon, "
        "count() AS n, median(sig_level_db - noise_level_db) AS snr_med "
        "FROM sigmondb.hfdl_frame FINAL WHERE direction = 'air_to_ground' "
        "AND lat IS NOT NULL AND lon IS NOT NULL AND " + _HFDL_WIN +
        " GROUP BY hour, reporter_id, band, freq_hz, rlat, rlon"),
    "hfdl_gs_station": (
        ("hour", "reporter_id", "band", "freq_hz", "gs_id", "n", "snr_med"),
        "/* hfdl:hfdl_gs_station */ SELECT " + _HOUR + " AS hour, reporter_id, "
        "toString(band) AS band, freq_hz, gs_id, count() AS n, "
        "median(sig_level_db - noise_level_db) AS snr_med "
        "FROM sigmondb.hfdl_frame FINAL WHERE direction IN ('squitter', 'ground_to_air') AND "
        + _HFDL_WIN + " GROUP BY hour, reporter_id, band, freq_hz, gs_id"),
    # Inner: one row per report (the dedupe key), at its earliest decode; its hour decides.
    # The inner window opens an hour early so a report decoded on both sides of `since`
    # still dedupes; the outer one keeps only reports first decoded inside [since, until).
    "hfdl_gs_air": (
        ("hour", "gs_id", "freq_hz", "lat", "lon", "n"),
        "/* hfdl:hfdl_gs_air */ SELECT toUInt32(toUnixTimestamp(toStartOfHour(t))) AS hour, "
        "gs_id, freq_hz, round(lat0, 1) AS rlat, round(lon0, 1) AS rlon, count() AS n FROM ("
        "SELECT ac_icao, coalesce(pos_time, time) AS pt, gs_id, freq_hz, "
        "if(ac_icao = '', reporter_id, '') AS anon, min(time) AS t, "
        "argMin(assumeNotNull(lat), time) AS lat0, argMin(assumeNotNull(lon), time) AS lon0 "
        "FROM sigmondb.hfdl_heard FINAL WHERE heard = 1 AND lat IS NOT NULL AND "
        "lon IS NOT NULL AND time >= toDateTime({since:UInt32}) - INTERVAL 1 HOUR AND "
        "time < toDateTime({until:UInt32}) AND " + not_set_aside("hfdl") +
        " GROUP BY ac_icao, pt, gs_id, freq_hz, anon) "
        "WHERE t >= toDateTime({since:UInt32}) AND t < toDateTime({until:UInt32}) "
        "GROUP BY hour, gs_id, freq_hz, rlat, rlon"),
    "hfdl_listen": (
        ("hour", "reporter_id", "band", "spans", "span_s", "covered_s", "frames",
         "squitters", "aircraft_frames"),
        "/* hfdl:hfdl_listen */ SELECT " + _HOUR + " AS hour, reporter_id, "
        "toString(band) AS band, count() AS spans, sum(span_s) AS span_s, "
        "sum(covered_s) AS covered_s, sum(frames) AS frames, sum(squitters) AS squitters, "
        "sum(aircraft_frames) AS aircraft_frames FROM sigmondb.hfdl_listen FINAL WHERE "
        + _HFDL_WIN + " GROUP BY hour, reporter_id, band"),
}


def history_window(now, lookback_h=HISTORY_LOOKBACK_H, since=None):
    """The completed hours one run rebuilds: {"since", "until", "days"}, unix seconds.
    until is the start of the current UTC hour; since the start of the UTC day holding
    until - lookback_h (or `since`, unix, when it is earlier: a backfill); days the start of
    every UTC day in [since, until), each of which replace_days() puts in place whole."""
    until = int(now // 3600) * 3600
    start = until - int(lookback_h * 3600)
    if since is not None:
        start = min(start, int(since))
    start = start // 86400 * 86400
    return {"since": start, "until": until, "days": list(range(start, until, 86400))}


# The channel menu's aggregates, read in the same loop with chirp_evidence.agg_params(rules)
# as their {hours:UInt32}: the sweep and capture aggregates the chirp-state job reads, and the
# T6 arrivals it reads (cli._ATTR_WHERE), HFDL kept out.  The T6 arrivals take only
# menu.t6_recent_days, the window the menu reads them over.  Built by chirp_agg_queries(), which
# imports the chirp modules only when called: a fault there can cost the chirp tables, never
# the core ones.
CHIRP_AGG_NAMES = ("sweep_hourly", "capture_recent", "t6_arrival")


def chirp_agg_queries():
    """{name: (columns, SQL)} for CHIRP_AGG_NAMES."""
    from sigmondb import chirp_evidence as ce
    from sigmondb.cli import _ATTR_ARRIVAL_COLS, _ATTR_WHERE
    return {
        "sweep_hourly": ce.AGG_SQL["sweep_hourly"],
        "capture_recent": ce.AGG_SQL["capture_recent"],
        "t6_arrival": (
            _ATTR_ARRIVAL_COLS,
            "/* agg:t6_arrival */ SELECT %s FROM sigmondb.arrival FINAL %s AND "
            "NOT startsWith(group_key, 'hfdl') AND tx_id NOT LIKE 'hfdl:%%'"
            % (", ".join(_ATTR_ARRIVAL_COLS), _ATTR_WHERE)),
    }


# --- conversions ----------------------------------------------------------------------------

def emission_minus_utc_ms(offset_ns):
    """solution.offset_ns (emission minus UTC, ns) in ms, sign kept."""
    return offset_ns / 1e6


def sweep_period_s(cluster_key):
    """The sweep period, in s, of a solution's cluster_key "<reporter>|<group key>|<us>"
    (groundwave.fixed_clusters), or None when the key gives none."""
    parts = str(cluster_key or "").rsplit("|", 2)
    if len(parts) != 3:
        return None
    ps = period_and_sweep(parts[1])
    return ps[0] if ps else None


def _unix(t):
    """A datetime as unix seconds; a naive one counts as UTC (the registry stores UTC)."""
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return t.timestamp()


def latlon_to_grid6(lat, lon):
    """The 6-character Maidenhead square holding (lat, lon)."""
    lat = min(max(lat, -90.0), 90.0 - 1e-9)
    lon = ((lon + 180.0) % 360.0) - 180.0 if lon != 180.0 else 180.0 - 1e-9
    x, y = lon + 180.0, lat + 90.0
    fx, fy = int(x // 20), int(y // 10)
    sx, sy = int((x % 20) // 2), int(y % 10)
    ux, uy = int((x % 2) * 12), int((y % 1) * 24)
    return "%s%s%d%d%s%s" % (chr(65 + fx), chr(65 + fy), sx, sy, chr(97 + ux), chr(97 + uy))


def latlon_to_grid4(lat, lon):
    """The 4-character Maidenhead square holding (lat, lon)."""
    return latlon_to_grid6(lat, lon)[:4]


def named(tx_id):
    """A chirp or transmitter is named when its tx_id exists and does not start "cand:".
    The one definition: an unnamed chirp's position leaves wd30 only as its grid4 centre."""
    return bool(tx_id) and not str(tx_id).startswith("cand:")


def is_hfdl_chirp(c):
    """An HFDL chirp row, by kind, group_key or tx_id.  The one definition."""
    return (c.get("kind") == "hfdl" or str(c.get("group_key") or "").startswith("hfdl")
            or str(c.get("tx_id") or "").startswith("hfdl:"))


def grid4_position(lat, lon, pos_sigma_m):
    """(lat, lon, pos_sigma_m) as an unnamed position leaves wd30: the centre of its grid4
    square, and a sigma no smaller than that square's half-diagonal at its centre latitude."""
    g = latlon_to_grid4(lat, lon)
    clat, clon = grid_to_latlon(g)
    return clat, clon, max(float(pos_sigma_m or 0.0), grid_pos_sigma_m(g))


# --- builders -----------------------------------------------------------------------------

# A solution counts only when its window_to lies within this many hours before the build
# (ruling A11).  A withdrawn or aged-out name therefore leaves transmitter_offsets within 3 h.
# A transmitter that nothing has confirmed for 3 h drops out of the table: nothing vouches for
# its offset any more.
PUBLISH_MAX_AGE_H = 3


def build_transmitter_offsets(solutions, transmitters, built_at):
    txs = _latest(transmitters or [], "tx_id")
    oldest = built_at - PUBLISH_MAX_AGE_H * 3600.0
    best = {}
    for s in solutions:
        if not s.get("tx_id") or s.get("offset_ns") is None or s.get("offset_sigma_ns") is None:
            continue
        if _unix(s["window_to"]) < oldest:
            continue
        k = (_unix(s["window_to"]), s.get("solve_id") or "")
        if s["tx_id"] not in best or k > best[s["tx_id"]][0]:
            best[s["tx_id"]] = (k, s)
    out = []
    for tx_id, (k, s) in sorted(best.items()):
        out.append(dict(
            tx_id=tx_id, kind=(txs.get(tx_id) or {}).get("kind") or "unknown",
            offset_ms=emission_minus_utc_ms(s["offset_ns"]),
            sigma_ms=s["offset_sigma_ns"] / 1e6, last_confirmed_utc=k[0],
            n_confirming=int(s.get("n_stations") or 0),
            confirming_reporters=sorted(set(s.get("reporter_ids") or [])),
            period_s=sweep_period_s(s.get("cluster_key")), built_at_utc=built_at))
    return out


def is_trusted(a_level):
    return 1 if (a_level or "").strip().upper() == "A1" else 0


def build_trust(receivers, built_at):
    return [dict(reporter_id=rid, a_level=r.get("a_level") or "",
                 trusted=is_trusted(r.get("a_level")), built_at_utc=built_at)
            for rid, r in sorted(_latest(receivers or [], "reporter_id").items())]


def build_receivers(receivers, built_at):
    out = []
    for rid, r in sorted(_latest(receivers or [], "reporter_id").items()):
        if r.get("lat") is None or r.get("lon") is None:
            continue
        g = latlon_to_grid6(r["lat"], r["lon"])
        lat, lon = grid_to_latlon(g)
        out.append(dict(reporter_id=rid, grid6=g, lat=lat, lon=lon,
                        a_level=r.get("a_level") or "", built_at_utc=built_at))
    return out


CLASS_OF = {"codar": "ocean radar", "oth": "over-the-horizon radar",
            "ionosonde": "chirp ionosonde", "unknown": "unknown",
            "hfdl": "HFDL ground station"}


def class_family(kind, network):
    """(class, family) for a transmitter kind.  Every codar row in sigmondb comes from a
    SeaSonde line, so that family is named; other kinds stay unspecified."""
    if kind not in CLASS_OF:
        return "unknown", "unspecified"
    if kind == "codar":
        return CLASS_OF[kind], "CODAR SeaSonde"
    return CLASS_OF[kind], "unspecified"


def _latest_waveforms(waveforms):
    latest_wf = {}
    for w in waveforms or ():
        cur = latest_wf.get(w["tx_id"])
        if cur is None or w["valid_from"] > cur["valid_from"]:
            latest_wf[w["tx_id"]] = w
    return latest_wf


def public_position(t):
    """A transmitter row's (lat, lon, pos_sigma_m) as published: a discovered row's at its
    grid4 centre (grid4_position), any other at full precision."""
    lat, lon, sig = t.get("lat"), t.get("lon"), t.get("pos_sigma_m")
    if t.get("source") == "discovered" and lat is not None and lon is not None:
        return grid4_position(lat, lon, sig)
    return lat, lon, sig


def build_transmitters(transmitters, built_at, waveforms=()):
    latest_wf = _latest_waveforms(waveforms)
    out = []
    for tx_id, t in sorted(_latest(transmitters or [], "tx_id").items()):
        lat, lon, sig = public_position(t)
        kind = t.get("kind") or ""
        cls, family = class_family(kind, t.get("network") or "")
        wf = latest_wf.get(tx_id) or {}
        centre, rate = wf.get("centre_hz"), wf.get("rate_hz_per_s")
        out.append({"tx_id": tx_id, "kind": kind, "network": t.get("network") or "",
                    "name": t.get("name") or "", "status": t.get("status") or "",
                    "lat": lat, "lon": lon,
                    "pos_sigma_m": None if sig is None else float(sig),
                    "class": cls, "family": family,
                    "centre_mhz": None if centre is None else float(centre) / 1e6,
                    "rate_khz_s": None if rate is None else float(rate) / 1e3,
                    "built_at_utc": built_at})
    return out


COAST_NAME = {"E": "east coast", "W": "west coast"}


def build_index(source):
    """What resolve_target needs: station grid6 centres by reporter, codar transmitters joined
    to their latest waveform, and every transmitter by id."""
    stations = {}
    for rid, r in _latest(source.get("receiver") or [], "reporter_id").items():
        if r.get("lat") is None or r.get("lon") is None:
            continue
        stations[rid] = grid_to_latlon(latlon_to_grid6(r["lat"], r["lon"]))
    txs = {}
    for tx_id, t in _latest(source.get("transmitter") or [], "tx_id").items():
        lat, lon, _sig = public_position(t)
        txs[tx_id] = dict(t, lat=lat, lon=lon)
    wfs = _latest_waveforms(source.get("waveform"))
    codar = []
    for tx_id, t in sorted(txs.items()):
        w = wfs.get(tx_id)
        if t.get("kind") != "codar" or w is None or t.get("lat") is None or t.get("lon") is None:
            continue
        codar.append({"tx_id": tx_id, "network": t.get("network") or "",
                      "lat": t["lat"], "lon": t["lon"],
                      "centre_hz": float(w["centre_hz"]),
                      "rate_hz_per_s": float(w["rate_hz_per_s"])})
    return {"stations": stations, "codar": codar, "txs": txs}


def resolve_target(row, index):
    """Where one aggregate row points, or None to skip it.  A named tx_id targets that tx;
    an empty one goes through match_group and targets a group, never a site.  The station
    position is its grid6 centre.  Extra key "group" holds the match_group result (or None)."""
    station = index["stations"].get(row.get("reporter_id"))
    if station is None:
        return None
    centre = row.get("centre_hz")
    if row.get("tx_id"):
        t = index["txs"].get(row["tx_id"])
        if t is None or t.get("lat") is None or t.get("lon") is None:
            return None
        pos = (t["lat"], t["lon"])
        return {"target_id": row["tx_id"], "target_type": "tx",
                "distance_km": great_circle_m(station[0], station[1], *pos) / 1000.0,
                "centre_hz": centre, "station": station, "member_positions": [pos],
                "group": None}
    rate = row.get("rate_hz_per_s")
    if centre is None or rate is None:
        return None
    m = match_group(row.get("group_key") or "", centre, rate, station, index["codar"])
    if m is None:
        return None
    by_id = {s["tx_id"]: s for s in index["codar"]}
    return {"target_id": m["group_id"], "target_type": "group",
            "distance_km": m["nearest_km"], "centre_hz": centre, "station": station,
            "member_positions": [(by_id[i]["lat"], by_id[i]["lon"]) for i in m["members"]],
            "group": m}


def build_groups_heard(source, built_at, out=print):
    """(groups rows, heard rows) from the heard aggregate."""
    index = build_index(source)
    by_id = {s["tx_id"]: s for s in index["codar"]}
    groups, heard, skipped = {}, {}, 0
    for row in source.get("agg:heard") or []:
        tgt = resolve_target(row, index)
        if tgt is None:
            skipped += 1
            continue
        m = tgt["group"]
        if m is not None and tgt["target_id"] not in groups:
            rate = float(row["rate_hz_per_s"])
            cls, family = class_family("codar", by_id[m["members"][0]]["network"])
            groups[tgt["target_id"]] = {
                "group_id": tgt["target_id"], "class": cls, "family": family,
                "name": "%.4f MHz, %+.2f kHz/s (%s)" % (
                    row["centre_hz"] / 1e6, rate / 1e3, COAST_NAME[m["coast"]]),
                "centre_mhz": row["centre_hz"] / 1e6, "rate_khz_s": rate / 1e3,
                "coast": m["coast"], "both_coasts": 1 if m["both_coasts"] else 0,
                "members": list(m["members"]), "built_at_utc": built_at}
        first, last = _unix(row["first_t"]), _unix(row["last_t"])
        key = (row["reporter_id"], tgt["target_id"])
        h = heard.get(key)
        if h is None:
            heard[key] = {
                "reporter_id": key[0], "target_id": key[1],
                "target_type": tgt["target_type"],
                "path": path_kind(tgt["distance_km"], tgt["centre_hz"]),
                "distance_km": tgt["distance_km"], "centre_mhz": tgt["centre_hz"] / 1e6,
                "n_24h": int(row["n_24h"]), "t6_24h": int(row["t6_24h"]),
                "n_7d": int(row["n_7d"]), "t6_7d": int(row["t6_7d"]),
                "first_utc": first, "last_utc": last, "built_at_utc": built_at}
        else:   # one tx heard under several group_keys
            for c in ("n_24h", "t6_24h", "n_7d", "t6_7d"):
                h[c] += int(row[c])
            h["first_utc"], h["last_utc"] = min(h["first_utc"], first), max(h["last_utc"], last)
    if skipped:
        out("groups/heard: skipped %d path(s) with no station position, no candidate "
            "or no transmitter position" % skipped)
    unplaced = sorted({r["reporter_id"] for r in source.get("agg:heard") or []}
                      - set(index["stations"]))
    if unplaced:
        out("groups/heard: NOT ON THE MAP, no receiver position (add them to "
            "sigmondb/seed/receivers.toml): %s" % ", ".join(unplaced))
    return ([groups[k] for k in sorted(groups)], [heard[k] for k in sorted(heard)])


def _med_iqr(q):
    """(median, q75 - q25) from a quantiles array; None, None when it is empty or NaN."""
    if not q or len(q) < 3 or any(v is None or math.isnan(v) for v in q[:3]):
        return None, None
    return float(q[1]), float(q[2]) - float(q[0])


def build_ionosphere(source, built_at, out=print):
    """ionosphere_hourly rows: skywave paths only, one midpoint per member."""
    index = build_index(source)
    rows, skipped = {}, 0
    for row in source.get("agg:ionosphere") or []:
        tgt = resolve_target(row, index)
        if tgt is None:
            skipped += 1
            continue
        if path_kind(tgt["distance_km"], tgt["centre_hz"]) != "skywave":
            continue
        st = tgt["station"]
        r = {"reporter_id": row["reporter_id"], "target_id": tgt["target_id"],
             "target_type": tgt["target_type"], "hour_utc": _unix(row["hour"]),
             "n": int(row["n"]),
             "midpoints": [list(gc_midpoint(st[0], st[1], lat, lon))
                           for lat, lon in tgt["member_positions"]]}
        for pre, col in (("doppler", "dq"), ("s4", "sq"), ("sphi", "pq"), ("level", "lq")):
            r[pre + "_med"], r[pre + "_iqr"] = _med_iqr(row.get(col))
        r["built_at_utc"] = built_at
        key = (r["reporter_id"], r["target_id"], r["hour_utc"])
        if key not in rows or r["n"] > rows[key]["n"]:   # one tx under several group_keys
            rows[key] = r
    if skipped:
        out("ionosphere: skipped %d path(s) with no station position, no candidate "
            "or no transmitter position" % skipped)
    return [rows[k] for k in sorted(rows)]


CHIRP_PUBLISHED_STATES = ("established", "dormant")


def _scaled(v, k):
    return None if v is None else float(v) / k


def build_chirps(chirps, built_at):
    """chirps rows: established and dormant chirps, never HFDL, by chirp_id."""
    out = []
    for c in sorted(chirps or (), key=lambda c: c["chirp_id"]):
        if c.get("state") not in CHIRP_PUBLISHED_STATES or is_hfdl_chirp(c):
            continue
        kind = c.get("kind") or ""
        cls, family = class_family(kind, "")
        lat, lon, sig = c.get("lat"), c.get("lon"), c.get("pos_sigma_m")
        if named(c.get("tx_id")):
            precision = "full"
        else:
            precision = "grid4"
            if lat is not None and lon is not None:
                lat, lon, sig = grid4_position(lat, lon, sig)
            else:
                lat = lon = None
        off = c.get("offset_ns")
        last = c.get("last_heard")
        out.append({
            "chirp_id": c["chirp_id"], "group_key": c.get("group_key") or "", "kind": kind,
            "class": cls, "family": family, "state": c["state"],
            "centre_mhz": float(c["centre_hz"]) / 1e6, "span_khz": _scaled(c.get("span_hz"), 1e3),
            "rate_khz_s": float(c["rate_hz_per_s"]) / 1e3, "period_s": c.get("period_s"),
            "duration_s": c.get("duration_s"), "lat": lat, "lon": lon,
            "pos_sigma_m": None if sig is None else float(sig),
            "pos_source": c.get("pos_source") or "", "pos_precision": precision,
            "offset_ms": None if off is None else emission_minus_utc_ms(off),
            "sigma_ms": _scaled(c.get("offset_sigma_ns"), 1e6),
            "last_heard_utc": None if last is None else _unix(last),
            "n_stations": int(c.get("n_stations") or 0),
            "heard_hours": int(c.get("heard_hours") or 0),
            "tx_id": c.get("tx_id") or "", "built_at_utc": built_at})
    return out


def build_chirp_reject_local(rejects, built_at):
    """chirp_reject_local rows: the active rejects; who set one is not published."""
    out = []
    for r in rejects or ():
        if not r.get("active", 1) or str(r.get("chirp_id") or "").startswith("hfdl:"):
            continue
        out.append({"reporter_id": r["reporter_id"],
                    "centre_mhz": float(r["centre_hz"]) / 1e6,
                    "rate_khz_s": float(r["rate_hz_per_s"]) / 1e3,
                    "period_s": float(r["period_s"]), "span_khz": _scaled(r.get("span_hz"), 1e3),
                    "chirp_id": r.get("chirp_id") or "", "reason": r.get("reason") or "",
                    "built_at_utc": built_at})
    return sorted(out, key=lambda r: (r["reporter_id"], r["centre_mhz"], r["rate_khz_s"],
                                      r["period_s"]))


def build_chirp_menu(source, built_at, out=print):
    """chirp_menu rows: each published receiver's menu (build_receivers: its grid6 centre) for
    UTC hours 0-23.  One Hearing per run, gathered as the menu verb gathers it."""
    from sigmondb import chirp, chirp_job, chirp_menu
    rules = chirp.load_rules()
    now = datetime.fromtimestamp(built_at, timezone.utc).replace(tzinfo=None)
    naive = chirp_job._naive_row
    chirps = [naive(c) for c in source.get("chirp") or ()]
    rx = list(_latest(source.get("receiver") or [], "reporter_id").values())
    hearing, t6_stations = chirp_menu.fleet_hearing(
        chirps, [naive(r) for r in source.get("agg:sweep_hourly") or ()],
        [naive(r) for r in source.get("agg:capture_recent") or ()],
        chirp_job.t6_evidence(source.get("agg:t6_arrival") or (), rx), rx, rules, now)
    if hearing.unparsed_t6:
        out("chirp_menu: %d T6 arrival(s) with a group_key that did not parse count for no "
            "chirp" % hearing.unparsed_t6)
    rows = []
    for st in build_receivers(source.get("receiver"), built_at):
        rid = st["reporter_id"]
        station = dict(reporter_id=rid, lat=st["lat"], lon=st["lon"], is_t6=rid in t6_stations)
        for hour in range(24):
            for m in chirp_menu.channel_menu(station, hour, chirps, hearing, t6_stations, rules):
                rows.append({
                    "reporter_id": rid, "hour_utc": hour, "channel_key": m["channel_key"],
                    "centre_mhz": float(m["centre_hz"]) / 1e6,
                    "rate_khz_s": float(m["rate_hz_per_s"]) / 1e3, "period_s": m["period_s"],
                    "chirp_ids": list(m["chirp_ids"]), "states": list(m["states"]),
                    "timing_value": m["timing_value"],
                    "exploration_value": m["exploration_value"], "cost": m["cost"],
                    "shared_t6": m["shared_t6"], "expected_snr_db": m["expected_snr_db"],
                    "path": m["path"], "rank_timing": m["rank_timing"],
                    "rank_explore": m["rank_explore"], "built_at_utc": built_at})
    return rows


def _deg01(x):
    """A position as an aircraft's leaves wd30: rounded to 0.1 degree (no -0.0)."""
    return round(float(x), 1) + 0.0


def _grid6_of(pos):
    return latlon_to_grid6(pos[0], pos[1])


def _path_row(hour, kind, tx_id, tx, rx_id, rx_grid6, rx, band, freq_hz, n, snr, built_at):
    mid = gc_midpoint(tx[0], tx[1], rx[0], rx[1])
    return {"hour_utc": float(hour), "source": "hfdl", "kind": kind, "tx_id": tx_id,
            "tx_lat": float(tx[0]), "tx_lon": float(tx[1]), "rx_id": rx_id,
            "rx_grid6": rx_grid6, "rx_lat": float(rx[0]), "rx_lon": float(rx[1]),
            "band": band or "", "freq_hz": float(freq_hz), "n": int(n),
            "snr_med": None if snr is None or math.isnan(float(snr)) else float(snr),
            "distance_km": great_circle_m(tx[0], tx[1], rx[0], rx[1]) / 1000.0,
            "mid_lat": mid[0], "mid_lon": mid[1], "built_at_utc": built_at}


def build_heard_paths(source, built_at, out=print):
    """heard_path_hourly rows from agg:hfdl_air, agg:hfdl_gs_station and agg:hfdl_gs_air.
    Each output row is built from named fields only, so nothing else a source row carries
    (an ICAO address) can reach it.  Rows that land on one key merge: n adds, snr_med is the
    larger group's."""
    index = build_index(source)
    stations, txs = index["stations"], index["txs"]
    rows, skipped = {}, 0

    def gs(gs_id):
        t = txs.get("hfdl:%d" % int(gs_id))
        if t is None or t.get("lat") is None or t.get("lon") is None:
            return None, None
        return "hfdl:%d" % int(gs_id), (float(t["lat"]), float(t["lon"]))

    def add(r):
        key = (r["hour_utc"], r["kind"], r["tx_id"], r["tx_lat"], r["tx_lon"], r["rx_id"],
               r["rx_lat"], r["rx_lon"], r["freq_hz"])
        cur = rows.get(key)
        if cur is None:
            rows[key] = r
            return
        if r["n"] > cur["n"]:
            cur["snr_med"] = r["snr_med"]
        cur["n"] += r["n"]

    for r in source.get("agg:hfdl_air") or ():
        st = stations.get(r.get("reporter_id"))
        if st is None or r.get("lat") is None or r.get("lon") is None:
            skipped += 1
            continue
        add(_path_row(r["hour"], "air_to_station", "", (_deg01(r["lat"]), _deg01(r["lon"])),
                      r["reporter_id"], _grid6_of(st), st, r.get("band"), r["freq_hz"],
                      r["n"], r.get("snr_med"), built_at))
    for r in source.get("agg:hfdl_gs_station") or ():
        st = stations.get(r.get("reporter_id"))
        tx_id, tx = gs(r["gs_id"])
        if st is None or tx is None:
            skipped += 1
            continue
        add(_path_row(r["hour"], "gs_to_station", tx_id, tx, r["reporter_id"], _grid6_of(st),
                      st, r.get("band"), r["freq_hz"], r["n"], r.get("snr_med"), built_at))
    for r in source.get("agg:hfdl_gs_air") or ():
        tx_id, tx = gs(r["gs_id"])
        if tx is None or r.get("lat") is None or r.get("lon") is None:
            skipped += 1
            continue
        add(_path_row(r["hour"], "gs_to_air", tx_id, tx, "", "",
                      (_deg01(r["lat"]), _deg01(r["lon"])), "", r["freq_hz"], r["n"], None,
                      built_at))
    if skipped:
        out("heard_path_hourly: skipped %d row(s) with no station position, no ground-station "
            "position or no aircraft position" % skipped)
    return [rows[k] for k in sorted(rows)]


def build_heard_listen(source, built_at, out=print):
    """heard_listen_hourly rows from agg:hfdl_listen, each reporter at its grid6 centre."""
    stations = build_index(source)["stations"]
    rows, skipped = [], 0
    for r in source.get("agg:hfdl_listen") or ():
        st = stations.get(r.get("reporter_id"))
        if st is None:
            skipped += 1
            continue
        rows.append({"hour_utc": float(r["hour"]), "source": "hfdl",
                     "rx_id": r["reporter_id"], "rx_grid6": _grid6_of(st),
                     "rx_lat": float(st[0]), "rx_lon": float(st[1]), "band": r["band"] or "",
                     "spans": int(r["spans"]), "span_s": int(r["span_s"]),
                     "covered_s": float(r["covered_s"]), "frames": int(r["frames"]),
                     "squitters": int(r["squitters"]),
                     "aircraft_frames": int(r["aircraft_frames"]), "built_at_utc": built_at})
    if skipped:
        out("heard_listen_hourly: skipped %d row(s) with no station position" % skipped)
    return sorted(rows, key=lambda r: (r["hour_utc"], r["rx_id"], r["band"]))


GRID6_RE = re.compile(r"^[A-R]{2}[0-9]{2}[a-x]{2}$")
STATION_NAME_RE = re.compile(r"^[A-Za-z0-9/_-]{1,32}$")


def build_hfdl_heard(source, built_at):
    """hfdl_heard rows from agg:hfdl_heard: HFDL ground stations ("hfdl:<id>") only."""
    out = []
    for r in source.get("agg:hfdl_heard") or ():
        if not str(r.get("tx_id") or "").startswith("hfdl:") or not r.get("reporter_id"):
            continue
        lvl = r.get("level_db")
        out.append({"reporter_id": r["reporter_id"], "tx_id": r["tx_id"], "n": int(r["n"]),
                    "hours": int(r["hours"]), "first_utc": _unix(r["first_t"]),
                    "last_utc": _unix(r["last_t"]),
                    "level_db": None if lvl is None or math.isnan(float(lvl)) else float(lvl),
                    "built_at_utc": built_at})
    return sorted(out, key=lambda r: (r["reporter_id"], r["tx_id"]))


def _round1(x):
    """x rounded to 0.1, or None when missing or not a number."""
    try:
        x = float(x)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(x) else round(x, 1)


AIRCRAFT_TIME_S = 600   # hfdl_aircraft's times floor to 10 minutes (build_hfdl_aircraft)


def _floor_s(t, step=AIRCRAFT_TIME_S):
    return math.floor(_unix(t) / step) * step


def build_hfdl_aircraft(source, built_at):
    """hfdl_aircraft rows from agg:hfdl_aircraft: one per (reporter, aircraft) decoded in the
    last 24 h.  PRIVACY: no ICAO address leaves; each aircraft gets a label ("a1", "a2", ...)
    numbered by when any station first heard it in this build, the same at every station; the
    next build numbers afresh.  Every time goes out floored to AIRCRAFT_TIME_S, so a label
    cannot be carried across builds by an exact first-decode time, nor a row matched to an
    outside track by the second.  (Aircraft broadcast in the clear and count as public, as in
    the live-maps design; a determined reader can still link rows by position and count.)
    Its last reported position goes out rounded to 0.1 degree (as heard_path_hourly), or none
    when its frames carried none."""
    rows = [r for r in source.get("agg:hfdl_aircraft") or ()
            if r.get("reporter_id") and r.get("ac_icao")]
    first = {}
    for r in rows:
        t = _unix(r["first_t"])
        first[r["ac_icao"]] = min(t, first.get(r["ac_icao"], t))
    label = {icao: "a%d" % (i + 1) for i, icao in enumerate(
        sorted(first, key=lambda k: (first[k], k)))}
    out = []
    for r in rows:
        lat, lon = _round1(r.get("lat")), _round1(r.get("lon"))
        placed = int(r.get("npos") or 0) > 0 and lat is not None and lon is not None
        out.append({"reporter_id": r["reporter_id"], "aircraft": label[r["ac_icao"]],
                    "n": int(r["n"]), "first_utc": _floor_s(r["first_t"]),
                    "last_utc": _floor_s(r["last_t"]),
                    "lat": lat if placed else None, "lon": lon if placed else None,
                    "pos_utc": _floor_s(r["pos_t"]) if placed else None,
                    "built_at_utc": built_at})
    return sorted(out, key=lambda r: (r["reporter_id"], int(r["aircraft"][1:])))


def normal_grid6(g):
    """g as a 6-character Maidenhead square ("FN31pr"), or None when it is not one: a longer
    square would say more than grid6, and a shorter one is not what the page reads."""
    g = str(g or "").strip()
    if len(g) != 6:
        return None
    g = g[:2].upper() + g[2:4] + g[4:].lower()
    return g if GRID6_RE.match(g) else None


def build_station_names(source, built_at, out=print):
    """station_names rows from agg:station_names: one per (source, reporter), the first by
    (name, grid6) when the map holds several, STATION_NAME_SOURCES only, grid6 and name
    checked (STATION_NAME_RE; a failing name is dropped and counted in one log line)."""
    best, bad = {}, 0
    rows = sorted(source.get("agg:station_names") or (),
                  key=lambda r: (str(r.get("source")), str(r.get("reporter")),
                                 str(r.get("name")), str(r.get("grid6"))))
    for r in rows:
        g = normal_grid6(r.get("grid6"))
        key = (str(r.get("source") or ""), str(r.get("reporter") or ""))
        if g is None or not key[1] or key[0] not in STATION_NAME_SOURCES or key in best:
            continue
        if not STATION_NAME_RE.match(str(r.get("name") or "")):
            bad += 1
            continue
        best[key] = {"source": key[0], "reporter_id": key[1], "name": str(r.get("name") or ""),
                     "grid6": g, "built_at_utc": built_at}
    if bad:
        out("station_names: dropped %d row(s) whose name is not a plain label" % bad)
    return [best[k] for k in sorted(best)]


def _public_status_devices(raw):
    """devices_json as published: the fleet board's shape rules (type set, model pattern,
    state set; serial and detail dropped).  Unparseable or empty text publishes ""."""
    from types import SimpleNamespace
    from fleetboard.board_v3 import _public_devices
    try:
        v = json.loads(raw) if raw else None
    except ValueError:
        return ""
    if not isinstance(v, list):
        return ""
    return _public_devices(SimpleNamespace(
        own_report=True, instruments=[d for d in v if isinstance(d, dict)])) or ""


def _public_status_clients(raw):
    """clients_json as published: the board's client-name and state rules."""
    from types import SimpleNamespace
    from fleetboard.board_v3 import _public_clients
    try:
        v = json.loads(raw) if raw else None
    except ValueError:
        return ""
    if not isinstance(v, dict):
        return ""
    return _public_clients(SimpleNamespace(own_report=True, clients=v)) or ""


def build_station_status_latest(source, built_at):
    """station_status_latest rows from agg:station_status_latest: one per reporter_id, the
    newest by received_at, then by time, whatever the aggregate returned.  devices_json and
    clients_json pass through the fleet board's public shape rules: no serial, detail or
    free-form name leaves wd30."""
    best = {}
    for r in source.get("agg:station_status_latest") or ():
        rid = str(r.get("reporter_id") or "")
        if not rid:
            continue
        key = (_unix(r["received_at"]), _unix(r["time"]))
        if rid not in best or key > best[rid][0]:
            best[rid] = (key, r)
    return [{"reporter_id": rid, "station": str(r.get("station") or ""),
             "time_utc": _unix(r["time"]), "received_at_utc": _unix(r["received_at"]),
             "verdict": public_verdict(r.get("verdict")), "reason": public_reason(r.get("reason")),
             "devices_json": _public_status_devices(r.get("devices_json")),
             "clients_json": _public_status_clients(r.get("clients_json")),
             "built_at_utc": built_at}
            for rid, (_k, r) in sorted(best.items())]


def build_iri_indices(records, built_at, out=print):
    """iri_indices rows from iri_indices.read_state(): each record that still passes
    iri_indices.check() at built_at; a failing one logs a line and stays out."""
    rows = []
    for r in records or ():
        body = r["body"].encode("ascii", errors="replace")
        v = iri_indices.check(r["name"], body, built_at)
        if not v.ok:
            out("iri_indices: %s left out: %s" % (r["name"], v.reason))
            continue
        rows.append({"name": r["name"], "body": r["body"],
                     "sha256": hashlib.sha256(body).hexdigest(),
                     "fetched_utc": float(r.get("fetched_utc") or 0.0),
                     "source": str(r.get("source") or ""), "covers_to": v.covers_to,
                     "created": v.created, "built_at_utc": built_at})
    return rows


def _optional(tables, names, build, out):
    """Run a map builder on its own.  A failure logs one line and leaves its tables OUT of
    `tables`, so publish() skips them and the public hosts keep their last copy."""
    try:
        got = build()
    except Exception as e:
        out("%s: build FAILED, not published this run: %s: %s" % (
            "/".join(names), type(e).__name__, e))
        return
    for n, rows in zip(names, got):
        tables[n] = rows


def build_all(source, built_at, out=print):
    """{table: rows} in ALL_TABLES order.  groups, heard, the three chirp tables, hfdl_heard
    and station_names are left out when their source or aggregate was not read or their
    builder fails; so are the three history tables (heard_path_hourly needs all three path
    aggregates; ionosphere_hourly is read only with its window); the core tables always
    build."""
    core = {
        "transmitter_offsets": build_transmitter_offsets(
            source["solution"], source["transmitter"], built_at),
        "trust": build_trust(source["receiver"], built_at),
        "receivers": build_receivers(source["receiver"], built_at),
        "transmitters": build_transmitters(
            source["transmitter"], built_at, source.get("waveform", ())),
        "t3_calibration": [],
    }
    extra = {}
    if "agg:heard" in source:
        _optional(extra, ("groups", "heard"),
                  lambda: build_groups_heard(source, built_at, out), out)
    if "agg:ionosphere" in source:
        _optional(extra, ("ionosphere_hourly",),
                  lambda: (build_ionosphere(source, built_at, out),), out)
    if "chirp" in source:
        _optional(extra, ("chirps",), lambda: (build_chirps(source["chirp"], built_at),), out)
    if "chirp_reject_local" in source:
        _optional(extra, ("chirp_reject_local",),
                  lambda: (build_chirp_reject_local(source["chirp_reject_local"], built_at),),
                  out)
    if "chirp" in source and all("agg:" + n in source for n in CHIRP_AGG_NAMES):
        _optional(extra, ("chirp_menu",),
                  lambda: (build_chirp_menu(source, built_at, out),), out)
    if "agg:hfdl_heard" in source:
        _optional(extra, ("hfdl_heard",), lambda: (build_hfdl_heard(source, built_at),), out)
    if "agg:hfdl_aircraft" in source:
        _optional(extra, ("hfdl_aircraft",),
                  lambda: (build_hfdl_aircraft(source, built_at),), out)
    if "agg:station_names" in source:
        _optional(extra, ("station_names",),
                  lambda: (build_station_names(source, built_at, out),), out)
    if "agg:station_status_latest" in source:
        _optional(extra, ("station_status_latest",),
                  lambda: (build_station_status_latest(source, built_at),), out)
    hfdl = ("agg:hfdl_air", "agg:hfdl_gs_station", "agg:hfdl_gs_air")
    if all(n in source for n in hfdl):
        _optional(extra, ("heard_path_hourly",),
                  lambda: (build_heard_paths(source, built_at, out),), out)
    if "agg:hfdl_listen" in source:
        _optional(extra, ("heard_listen_hourly",),
                  lambda: (build_heard_listen(source, built_at, out),), out)
    if source.get("iri_indices"):
        _optional(extra, ("iri_indices",),
                  lambda: (build_iri_indices(source["iri_indices"], built_at, out),), out)
        if not extra.get("iri_indices"):   # no good copy: the hosts keep their last one
            extra.pop("iri_indices", None)
    core.update(extra)
    return {t: core[t] for t in ALL_TABLES if t in core}


def read_source(client, out=print, window=None, iono_window=None):
    """The SOURCE_COLUMNS tables from wd30's sigmondb, every table FINAL, and the aggregates
    as "agg:<name>".  A failed aggregate, or a failed read of an OPTIONAL_SOURCES table, is
    logged and left out; the chirp aggregates take chirp_evidence.agg_params(rules).
    With a window (history_window()), the HFDL_AGG_QUERIES run over [since, until) too; with
    an iono_window, IONO_AGG_QUERIES over its [since, until)."""
    log, out = out, {}
    rules = []

    def run(sql, params=None):
        kw = {} if params is None else {"parameters": params}
        try:
            return client.query(sql, query_tz="UTC", **kw)
        except TypeError:   # clickhouse-connect without query_tz; _unix() treats naive as UTC
            return client.query(sql, **kw)

    def params_for(name, sql):
        """The chirp aggregates' {hours:UInt32}: agg_params(rules), except the T6 arrivals,
        which the menu reads only over menu.t6_recent_days (chirp_menu.fleet_hearing)."""
        if "{hours:UInt32}" not in sql:
            return None
        from sigmondb.chirp_evidence import agg_params
        if not rules:
            from sigmondb.chirp import load_rules
            rules.append(load_rules())
        if name == "t6_arrival":
            return {"hours": int(math.ceil(rules[0].menu.t6_recent_days * 24))}
        return agg_params(rules[0])

    for table, cols in SOURCE_COLUMNS.items():
        sql = "SELECT %s FROM sigmondb.%s FINAL %s" % (
            ", ".join(cols), table, SOURCE_WHERE.get(table, ""))
        try:
            out[table] = [dict(zip(cols, r)) for r in run(sql).result_rows]
        except Exception as e:
            if table not in OPTIONAL_SOURCES:
                raise
            log("%s: read FAILED, table(s) built from it not published this run: %s: %s" % (
                table, type(e).__name__, e))
    try:
        chirp_aggs = list(chirp_agg_queries().items())
    except Exception as e:   # the chirp modules must not stop the core tables
        log("agg:%s: queries FAILED to build, chirp_menu not published this run: %s: %s" % (
            "/".join(CHIRP_AGG_NAMES), type(e).__name__, e))
        chirp_aggs = []
    for name, (cols, sql) in (list(AGG_QUERIES.items()) + list(PAGE_AGG_QUERIES.items())
                              + chirp_aggs):
        try:
            out_rows = [dict(zip(cols, r)) for r in run(sql, params_for(name, sql)).result_rows]
        except Exception as e:   # the map must not stop the core tables
            log("agg:%s: read FAILED, table(s) not published this run: %s: %s" % (
                name, type(e).__name__, e))
            continue
        out["agg:" + name] = out_rows
    for win, queries in ((window, HFDL_AGG_QUERIES), (iono_window, IONO_AGG_QUERIES)):
        if win is None:
            continue
        params = {"since": int(win["since"]), "until": int(win["until"])}
        for name, (cols, sql) in queries.items():
            try:
                out["agg:" + name] = [dict(zip(cols, r)) for r in run(sql, params).result_rows]
            except Exception as e:   # the history tables must not stop the others
                log("agg:%s: read FAILED, history table(s) not published this run: %s: %s" % (
                    name, type(e).__name__, e))
    return out


# --- the public hosts ---------------------------------------------------------------------------

def _default_urlopen(req, timeout=None):
    return urllib.request.urlopen(req, timeout=timeout)


class PublishError(Exception):
    pass


class ChHttp:
    """POST statements to one ClickHouse HTTP interface, Basic auth from the arguments.
    The password never enters a URL or a message."""

    def __init__(self, base_url, user, password, timeout=30.0, urlopen=None):
        self.base = base_url.rstrip("/")
        self.password = password
        self.timeout = timeout
        self.urlopen = urlopen or _default_urlopen
        self._auth = "Basic " + base64.b64encode(
            ("%s:%s" % (user, password)).encode()).decode()

    def scrub(self, text):
        return text.replace(self.password, "***") if self.password else text

    def run(self, sql, data=None):
        return self._post(sql, data, lambda resp: resp.read().decode())

    def run_to(self, sql, fileobj, chunk=1 << 20):
        """POST sql with wait_end_of_query=1 and copy the response body, as bytes, to fileobj
        (export.py's Parquet).  Returns {"bytes": n, "summary": the X-ClickHouse-Summary
        header as a dict, or None}.  wait_end_of_query makes the server finish the query
        before it sends the status, so the summary holds the final result_rows; a caller
        must still check the body, since a 200 does not prove the bytes whole."""
        def copy(resp):
            n = 0
            while True:
                b = resp.read(chunk)
                if not b:
                    break
                fileobj.write(b)
                n += len(b)
            raw = resp.headers.get("X-ClickHouse-Summary") if getattr(resp, "headers", None) \
                else None
            try:
                summary = json.loads(raw) if raw else None
            except ValueError:
                summary = None
            return {"bytes": n, "summary": summary}
        return self._post(sql, None, copy, params={"wait_end_of_query": "1"})

    def _post(self, sql, data, consume, params=None):
        q = dict(params or {})
        if data is None:
            body = sql.encode()
        else:
            q["query"] = sql
            body = data.encode()
        url = self.base + "/" + ("?" + urllib.parse.urlencode(q) if q else "")
        req = urllib.request.Request(url, data=body, method="POST",
                                     headers={"Authorization": self._auth})
        try:
            with self.urlopen(req, timeout=self.timeout) as resp:
                return consume(resp)
        except urllib.error.HTTPError as e:
            try:
                detail = e.read().decode(errors="replace").strip() if e.fp else ""
            except Exception:
                detail = ""
            raise PublishError(self.scrub("HTTP %s %s %s" % (e.code, e.reason, detail)[:500])) \
                from None
        except Exception as e:
            raise PublishError(self.scrub("%s: %s" % (type(e).__name__, e))[:500]) from None


def _create_sql(name, schema, database=DATABASE):
    cols = ", ".join("`%s` %s" % (c, t) for c, t in schema)
    return "CREATE TABLE %s.%s (%s) ENGINE = MergeTree ORDER BY tuple()" % (database, name, cols)


def _history_create_sql(name, table, schema, database=DATABASE, if_not_exists=False):
    cols = ", ".join("`%s` %s" % (c, t) for c, t in schema)
    return "CREATE TABLE %s%s.%s (%s) ENGINE = MergeTree PARTITION BY %s ORDER BY (%s)" % (
        "IF NOT EXISTS " if if_not_exists else "", database, name, cols,
        HISTORY_PARTITION_BY.get(table, HISTORY_PARTITION), HISTORY_ORDER[table])


def partition_id(t):
    """The UTC day of unix time t (or of a "YYYY-MM-DD" day) as the history tables' partition
    id, YYYYMMDD."""
    if isinstance(t, str):
        return datetime.strptime(t, "%Y-%m-%d").strftime("%Y%m%d")
    return datetime.fromtimestamp(int(t), timezone.utc).strftime("%Y%m%d")


def replace_days(ch, table, rows, days, retention_days=HISTORY_RETENTION_DAYS, now=None,
                 schema=None, database=DATABASE, rebuilt=None):
    """Put each UTC day in `days` (day-start unix seconds) of a history table in place whole,
    from `rows`, then drop the days older than retention_days.  See the module docstring.
    Every row must fall inside one of `days`; else nothing is sent.  The table's time column
    is hour_utc unless HISTORY_TIME_COLUMN names another.
    rebuilt: None (the default) makes `rows` the whole of each day.  Given, it lists the times
    (unix seconds of the time column) that `rows` rebuild, and every row must sit at one of
    them; the rest of each day stays as stored: ClickHouse copies the live rows at every other
    time of the day into the stage (INSERT ... SELECT, no read-back), and the swap goes on as
    before."""
    schema = SCHEMAS[table] if schema is None else schema
    tcol = HISTORY_TIME_COLUMN.get(table, "hour_utc")
    ids = [partition_id(d) for d in days]
    stray = [r for r in rows if partition_id(r[tcol]) not in ids]
    if stray:
        raise ValueError("%s: %d row(s) outside the days being replaced" % (table, len(stray)))
    if rebuilt is not None:
        rebuilt = sorted({int(t) for t in rebuilt})
        off = [r for r in rows if int(r[tcol]) not in set(rebuilt)]
        if off:
            raise ValueError("%s: %d row(s) at a time not in rebuilt" % (table, len(off)))
    data = _jsonl(rows)
    live, stage = "%s.%s" % (database, table), "%s.%s__stage" % (database, table)
    have = {partition_id(r[tcol]) for r in rows}
    ch.run(_history_create_sql(table, table, schema, database, if_not_exists=True))
    ch.run("DROP TABLE IF EXISTS %s" % stage)
    ch.run(_history_create_sql(table + "__stage", table, schema, database))
    if rebuilt is not None:
        cols = ", ".join("`%s`" % c for c, _ in schema)
        for d in days:
            d = int(d) // 86400 * 86400
            where = "%s >= toDateTime(%d) AND %s < toDateTime(%d)" % (tcol, d, tcol, d + 86400)
            mine = [t for t in rebuilt if d <= t < d + 86400]
            if mine:
                where += " AND toUInt32(%s) NOT IN (%s)" % (tcol, ", ".join(map(str, mine)))
            # the days that keep stored rows must reach the stage too (the lost check below)
            have |= _stage_partitions(ch, database, table, where)
            ch.run("INSERT INTO %s (%s) SELECT %s FROM %s WHERE %s" % (stage, cols, cols, live,
                                                                        where))
    if rows:
        ch.run("INSERT INTO %s FORMAT JSONEachRow" % stage, data)
    staged = _stage_partitions(ch, database, table + "__stage") if have else set()
    lost = sorted(have - staged)
    for pid in ids:
        if pid in lost:   # a REPLACE from a stage without the day would empty it
            continue
        if pid in have:
            ch.run("ALTER TABLE %s REPLACE PARTITION ID '%s' FROM %s" % (live, pid, stage))
        else:
            ch.run("ALTER TABLE %s DROP PARTITION ID '%s'" % (live, pid))
    ch.run("DROP TABLE %s" % stage)
    if lost:
        raise PublishError("%s: the stage lost day(s) %s before the swap; those days kept "
                           "their last rows (another run on the same stage?)"
                           % (table, " ".join(lost)))
    now = now_utc() if now is None else now
    cutoff = int(now) // 86400 * 86400 - int(retention_days) * 86400
    if dict(schema).get(tcol) == "Date":
        bound = "toDate('%s')" % datetime.fromtimestamp(cutoff, timezone.utc).strftime(
            "%Y-%m-%d")
    else:
        bound = "%d" % cutoff
    old = ch.run("SELECT DISTINCT _partition_id FROM %s WHERE %s < %s FORMAT TSV"
                 % (live, tcol, bound))
    for pid in sorted(p.strip() for p in old.splitlines() if p.strip()):
        if not pid.isdigit():
            raise PublishError("%s: unexpected partition id %r" % (table, pid[:40]))
        ch.run("ALTER TABLE %s DROP PARTITION ID '%s'" % (live, pid))
    return len(rows)


def _month_create_sql(name, table, schema, database=DATABASE, if_not_exists=False):
    cols = ", ".join("`%s` %s" % (c, t) for c, t in schema)
    return "CREATE TABLE %s%s.%s (%s) ENGINE = MergeTree PARTITION BY %s ORDER BY (%s)" % (
        "IF NOT EXISTS " if if_not_exists else "", database, name, cols,
        MONTH_PARTITION_BY[table], MONTH_ORDER[table])


def _quote(s):
    return "'%s'" % str(s).replace("\\", "\\\\").replace("'", "\\'")


def month_sets(ch, table, month, database=DATABASE, stage=False):
    """{(station, model): (rows, newest built_at_utc as unix)} of a monthly table's month
    ('YYYY-MM-01') on one host; {} when the table does not exist there."""
    name = "%s.%s%s" % (database, table, "__stage" if stage else "")
    if not stage and ch.run("EXISTS TABLE %s" % name).strip() != "1":
        return {}
    text = ch.run("/* reach:publish_sets */ SELECT station, model, count(), "
                  "toUInt32(max(built_at_utc)) FROM %s WHERE month = toDate('%s') GROUP BY "
                  "station, model FORMAT TSV" % (name, month))
    out = {}
    for line in text.splitlines():
        f = line.split("\t")
        if len(f) == 4:
            out[(f[0], f[1])] = (int(f[2]), int(f[3]))
    return out


def replace_month(ch, table, month, sets, chunks, retention_months=MONTH_RETENTION, now=None,
                  database=DATABASE):
    """Put one month ('YYYY-MM-01') of a monthly table in place whole on one host, with the
    (station, model) `sets` rebuilt from `chunks` and every other set of the month as stored.

    The plan-1 pattern by month: ClickHouse copies the month's other sets from the live table
    into <table>__stage (INSERT ... SELECT, no read-back); each chunk (a list of rows) goes into
    the stage; the stage must then hold exactly sets[(station, model)] rows of each rebuilt set,
    or nothing swaps in (PublishError, the live month untouched).  One ALTER TABLE ... REPLACE
    PARTITION swaps the month in, so a reader sees the old month or the new one, never a mix,
    and a set republished replaces its old rows rather than doubling them.  Then every month
    before (now's month - retention_months) is dropped.  Returns the rows sent."""
    schema = SCHEMAS[table]
    live, stage = "%s.%s" % (database, table), "%s.%s__stage" % (database, table)
    pid = month[:4] + month[5:7]
    ch.run(_month_create_sql(table, table, schema, database, if_not_exists=True))
    ch.run("DROP TABLE IF EXISTS %s" % stage)
    ch.run(_month_create_sql(table + "__stage", table, schema, database))
    try:
        cols = ", ".join("`%s`" % c for c, _ in schema)
        # spelled out, not a tuple IN: a one-tuple list reads ambiguously in ClickHouse
        out = " OR ".join("(station = %s AND model = %s)" % (_quote(st), _quote(md))
                          for st, md in sorted(sets))
        ch.run("INSERT INTO %s (%s) SELECT %s FROM %s WHERE month = toDate('%s') AND NOT (%s)"
               % (stage, cols, cols, live, month, out))
        n = 0
        for rows in chunks:
            if rows:
                ch.run("INSERT INTO %s FORMAT JSONEachRow" % stage, _jsonl(rows))
                n += len(rows)
        got = month_sets(ch, table, month, database, stage=True)
        short = ["%s %s: %d of %d rows" % (st, md, got.get((st, md), (0, 0))[0], want)
                 for (st, md), want in sorted(sets.items()) if got.get((st, md), (0, 0))[0] != want]
        if short:
            raise PublishError("%s %s: the stage is not whole (%s); the month kept its last "
                               "rows" % (table, month[:7], "; ".join(short)))
        ch.run("ALTER TABLE %s REPLACE PARTITION ID '%s' FROM %s" % (live, pid, stage))
    finally:
        ch.run("DROP TABLE %s" % stage)
    now = now_utc() if now is None else now
    d = datetime.fromtimestamp(int(now), timezone.utc)
    k = d.year * 12 + d.month - 1 - int(retention_months)
    cutoff = "%04d-%02d-01" % (k // 12, k % 12 + 1)
    old = ch.run("SELECT DISTINCT _partition_id FROM %s WHERE month < toDate('%s') FORMAT TSV"
                 % (live, cutoff))
    for p in sorted(x.strip() for x in old.splitlines() if x.strip()):
        if not p.isdigit():
            raise PublishError("%s: unexpected partition id %r" % (table, p[:40]))
        ch.run("ALTER TABLE %s DROP PARTITION ID '%s'" % (live, p))
    return n


def _stage_partitions(ch, database, stage, where=None):
    """The partition ids database.stage holds rows in (those matching `where`, if given).
    Reads the table's own _partition_id, as the retention step does: the publisher holds
    SELECT on its database but not on system.parts (wd30, 2026-12-01: ACCESS_DENIED on the
    first run)."""
    text = ch.run("SELECT DISTINCT _partition_id FROM %s.%s%s FORMAT TSV" % (
        database, stage, "" if where is None else " WHERE " + where))
    return {p.strip() for p in text.splitlines() if p.strip()}


def migrate_history(ch, table, database=DATABASE):
    """Make way for history table `table` on one host: when it exists there as a
    replace-whole table (no partition key), rename it to <table>__pre_history so replace_days
    can create the partitioned one.  Returns "absent", "history" (already partitioned:
    nothing done) or "renamed".  Refuses when <table>__pre_history already exists."""
    n, key = (ch.run("SELECT count(), any(partition_key) FROM system.tables WHERE database = "
                     "'%s' AND name = '%s' FORMAT TSV" % (database, table)).rstrip("\n")
              .split("\t") + [""])[:2]
    if n.strip() == "0":
        return "absent"
    if key.strip():
        return "history"
    old = "%s.%s%s" % (database, table, PRE_HISTORY_SUFFIX)
    if ch.run("EXISTS TABLE %s" % old).strip() == "1":
        raise PublishError("%s is a replace-whole table and %s already exists; drop or rename "
                           "that first" % (table, old))
    ch.run("RENAME TABLE %s.%s TO %s" % (database, table, old))
    return "renamed"


def _jsonl(rows):
    return "".join(json.dumps(r, allow_nan=False, ensure_ascii=False) + "\n" for r in rows)


def replace_table(ch, table, rows, schema=None, database=DATABASE):
    """Build <table>__new, then swap it in: EXCHANGE when <table> exists, else RENAME.

    schema and database default to this module's own; fleetboard passes its own."""
    if schema is None:
        schema = SCHEMAS[table]
    new, live = "%s.%s__new" % (database, table), "%s.%s" % (database, table)
    data = _jsonl(rows)   # before any statement: unsendable rows touch nothing
    ch.run("DROP TABLE IF EXISTS %s" % new)
    ch.run(_create_sql(table + "__new", schema, database))
    if rows:
        ch.run("INSERT INTO %s FORMAT JSONEachRow" % new, data)
    if ch.run("EXISTS TABLE %s" % live).strip() == "1":
        ch.run("EXCHANGE TABLES %s AND %s" % (new, live))
        ch.run("DROP TABLE %s" % new)
    else:
        ch.run("RENAME TABLE %s TO %s" % (new, live))
    return len(rows)


def publish(tables, hosts, user, password, urlopen=None, out=print, timeout=30.0,
            names=None, schemas=None, database=DATABASE, history_days=None,
            retention_days=HISTORY_RETENTION_DAYS, now=None, migrate=True):
    """Replace every table on every host.  One line per host+table.  Returns the failures
    as (host, table, message); a failure never stops the next table or host.
    names, schemas and database default to this module's own; fleetboard passes its.
    A HISTORY_TABLES table goes through replace_days() over history_days (its window's
    "days": one list for every history table, or {table: days}); without them it is not
    published.  migrate (default True) runs migrate_history() on each history table first."""
    names = ALL_TABLES if names is None else names
    fails = []
    for host in hosts:
        ch = ChHttp(host, user, password, timeout=timeout, urlopen=urlopen)
        for table in names:
            if table not in tables:   # not built this run: the host keeps its last copy
                continue
            days = (history_days.get(table) if isinstance(history_days, dict)
                    else history_days)
            if table in HISTORY_TABLES and days is None:
                out("%s %s: no history window, not published" % (host, table))
                continue
            try:
                if table in HISTORY_TABLES:
                    if migrate:
                        m = migrate_history(ch, table, database)
                        if m == "renamed":
                            out("%s %s: migrated, the replace-whole table is now %s%s"
                                % (host, table, table, PRE_HISTORY_SUFFIX))
                    n = replace_days(ch, table, tables[table], days,
                                     retention_days=retention_days, now=now,
                                     schema=None if schemas is None else schemas[table],
                                     database=database)
                else:
                    n = replace_table(ch, table, tables[table],
                                      schema=None if schemas is None else schemas[table],
                                      database=database)
                out("%s %s: %d rows" % (host, table, n))
            except Exception as e:
                msg = ch.scrub(str(e) if isinstance(e, PublishError)
                               else "%s: %s" % (type(e).__name__, e))
                fails.append((host, table, msg))
                out("%s %s: FAILED: %s" % (host, table, msg))
    return fails


def now_utc():
    return datetime.now(timezone.utc).timestamp()
