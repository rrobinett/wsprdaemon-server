"""python -m sigmondb: ddl, seed, backfill-codar, backfill-hfdl, load, attribute, receiver-positions, solve,
chirp-seed, chirp-state, chirp, menu, publish, iono-model, iono-driver, iono-cells, export,
set-aside, iri-fetch, ionex-fetch.

Credentials come from /etc/wsprdaemon/clickhouse.conf (--conf overrides the path in tests).
No verb takes a password.  publish reads the public servers' credentials from the
environment (CH_PUB_USER, CH_PUB_PASSWORD, CH_PUB_HOSTS), which its unit's
EnvironmentFile= sets; iono-model, iono-driver and iono-cells read the same three.  clickhouse_connect is imported only where a verb needs it.
"""
import argparse
import re
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from sigmondb import ddl
from sigmondb.half_sweep import to_sweep_start
from sigmondb.set_aside import not_set_aside
from sigmondb.groundwave import fixed_clusters, ground_wave_solutions
from sigmondb.load import insert_file, insert_rows
from sigmondb.rows import read_rows, write_rows

DEFAULT_CONF = "/etc/wsprdaemon/clickhouse.conf"
SOLVER_VERSION = "groundwave-4"
_LINE = re.compile(r'^\s*(?:export\s+)?([A-Z_][A-Z0-9_]*)=(.*?)\s*$')


def read_conf(path):
    out = {}
    for line in Path(path).read_text().splitlines():
        m = _LINE.match(line)
        if not m:
            continue
        v = m.group(2)
        if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
            v = v[1:-1]
        out[m.group(1)] = v
    return out


def connect(conf_path):
    import clickhouse_connect
    c = read_conf(conf_path)
    return clickhouse_connect.get_client(
        host=c["CLICKHOUSE_HOST"], port=int(c["CLICKHOUSE_PORT"]),
        username=c["CLICKHOUSE_ROOT_ADMIN_USER"], password=c["CLICKHOUSE_ROOT_ADMIN_PASSWORD"])


def _out_dir(p):
    d = Path(p)
    d.mkdir(parents=True, exist_ok=True)
    return d


def _write(d, table, rows, source=None):
    """seed writes <table>.jsonl; a back-fill writes <table>.<source>.jsonl."""
    name = table + ("." + source if source else "") + ".jsonl"
    n = write_rows(d / name, rows)
    print("%s: %d rows" % (name, n))


def cmd_ddl(a):
    print(ddl.sql_text())
    return 0


def cmd_seed(a):
    from sigmondb.hfdl_gs import parse_systable
    from sigmondb.hfrnet import parse_hfrnet
    from sigmondb.receivers import load_receivers
    snap = date.fromisoformat(a.snapshot)
    d = _out_dir(a.out)
    tx, wf = [], []
    if a.hfrnet:
        t, w = parse_hfrnet(a.hfrnet, snap)
        tx += t
        wf += w
    if a.systable:
        t, w = parse_systable(a.systable, snap)
        tx += t
        wf += w
    if a.hfrnet or a.systable:
        _write(d, "transmitter", tx)
        _write(d, "waveform", wf)
    if a.receivers:
        _write(d, "receiver", load_receivers(a.receivers))
    return 0


def cmd_backfill_codar(a):
    from sigmondb import backfill_codar as bc
    from sigmondb.provenance import load_minutes
    root, caps, arrs = Path(a.root), [], []
    for s in bc.SETS:
        minutes = load_minutes([root / m for m in s["minutes"] if (root / m).exists()])
        if s["kind"] == "tsv":
            centre, rate = bc.EXACT_GROUPS[s["group"]]
            c, r = bc.read_t6_tsv(root / s["path"], root / s["capture_dir"], s["reporter_id"],
                                  centre, rate, bc.PERIOD_4463_S, minutes)
        else:
            c, r = bc.read_res_jsonl(root / s["path"], s["reporter_id"], minutes)
        caps += c
        arrs += r
    d = _out_dir(a.out)
    _write(d, "capture", caps, "codar")
    _write(d, "arrival", arrs, "codar")
    return 0


def cmd_backfill_hfdl(a):
    from sigmondb import backfill_hfdl as bh
    root, caps, arrs = Path(a.root), [], []
    for s in bh.SETS:
        c, r = bh.read_squitters(root / s["path"], s["reporter_id"])
        caps += c
        arrs += r
    d = _out_dir(a.out)
    _write(d, "capture", caps, "hfdl")
    _write(d, "arrival", arrs, "hfdl")
    return 0


def _table_files(d, table):
    """<table>.jsonl and <table>.*.jsonl in d, sorted by name."""
    return sorted(set(d.glob(table + ".jsonl")) | set(d.glob(table + ".*.jsonl")),
                  key=lambda p: p.name)


def cmd_load(a):
    d = Path(a.dir)
    client = connect(a.conf)
    ddl.ensure_schema(client)
    for table in ddl.TABLE_ORDER:
        for p in _table_files(d, table):
            print("%s: %d rows" % (p.name, insert_file(client, table, p)))
    return 0


def _latest_detector(arr):
    """Keep, per (reporter_id, group_key, time), only the rows of the latest detector_version.
    Keyed on the capture time too: different captures keep their own version, so live and
    back-fill rows of one group both count.  Within one capture "latest" is the largest version
    string in lexical order: right for the dated names in use (offline-2026-11 < offline-2026-12),
    wrong for names that do not sort by date."""
    best = {}
    for r in arr:
        k = (r["reporter_id"], r["group_key"], r["time"])
        if k not in best or r["detector_version"] > best[k]:
            best[k] = r["detector_version"]
    return [r for r in arr if r["detector_version"] == best[(r["reporter_id"], r["group_key"], r["time"])]]


def _utc_naive(t):
    """The solver works in naive UTC.  A tz-aware value is converted, never relabelled."""
    if t is not None and t.tzinfo is not None:
        return t.astimezone(timezone.utc).replace(tzinfo=None)
    return t


def _query(client, sql, params=None):
    """client.query in UTC.  A clickhouse-connect without query_tz gets the plain call; the
    callers convert every time to naive UTC either way."""
    try:
        return client.query(sql, parameters=params, query_tz="UTC")
    except TypeError:
        return client.query(sql, parameters=params)


def _fetch(client, table, cols, where="", params=None):
    """SELECT cols FROM sigmondb.<table> FINAL <where>, as dicts, every time naive UTC.
    FINAL so a re-ingested row counts once."""
    cols = list(cols)
    sql = "SELECT %s FROM %s.%s FINAL %s" % (", ".join(cols), ddl.DATABASE, table, where)
    out = [dict(zip(cols, r)) for r in _query(client, sql, params).result_rows]
    for r in out:
        for c in ("time", "valid_from", "window_from", "window_to", "run_at",
                  "from_time", "to_time", "set_at", "at", "state_since", "updated_at",
                  "first_heard", "last_heard"):
            if c in r:
                r[c] = _utc_naive(r[c])
    return out


def _latest(rows, key):
    """The latest row per rows[key], by (valid_from, version); first-seen order kept."""
    best = {}
    for r in rows:
        k = r[key]
        rank = (r.get("valid_from") or datetime.min, r.get("version") or 0)
        if k not in best or rank > best[k][0]:
            best[k] = (rank, r)
    return [r for _, r in best.values()]


TRANSPORTERS = Path(__file__).parent / "seed" / "transporters.toml"


def load_transporters(path=TRANSPORTERS):
    """radiod_id -> [reporter ids allowed to carry that radiod's receptions], from the seed."""
    import tomllib
    with open(path, "rb") as fh:
        doc = tomllib.load(fh)
    return {k: list(v) for k, v in doc.get("transporters", {}).items()}


def _at_radiod(arrivals, receivers, transporters):
    """Count a carried arrival at the receiver whose radiod heard it.

    An arrival takes the reporter_id of the receiver row whose radiod_id equals its
    engineering['radiod'] only when its own reporter is a listed transporter for that radiod
    (seed/transporters.toml); it keeps its old label as carried_by.  A transporter such as
    KFS-MAIN runs no radiod (Michael, 11-13), so its rows count at KFS-OMNI, never as a second
    station.  engineering['radiod'] comes from the station, so any other reporter keeps its
    own reporter_id: naming another station's radiod must not fake a second station.  A
    radiod_id that two receivers share relabels nothing, and says so on stderr.
    In memory only: the rows in the database keep their labels.  Returns new dicts."""
    owners = {}
    for r in receivers:
        if r.get("radiod_id"):
            owners.setdefault(r["radiod_id"], set()).add(r["reporter_id"])
    by_radiod = {}
    for rd, rids in sorted(owners.items()):
        if len(rids) > 1:
            print("radiod %s belongs to %d receivers (%s); its arrivals keep their own labels"
                  % (rd, len(rids), ", ".join(sorted(rids))), file=sys.stderr)
        else:
            by_radiod[rd] = next(iter(rids))
    out = []
    for a in arrivals:
        rd = (a.get("engineering") or {}).get("radiod")
        rid = by_radiod.get(rd)
        if rid and rid != a["reporter_id"] and a["reporter_id"] in transporters.get(rd, ()):
            a = dict(a, reporter_id=rid, carried_by=a["reporter_id"])
        out.append(a)
    return out


def _one_per_capture(arrivals):
    """Keep the first row per (reporter_id, group_key, time, delay to the microsecond), the
    arrival table's own grain (intDiv truncates toward zero).  After _at_radiod, one capture
    carried under two labels (KFS-MAIN and KFS/MAIN) would otherwise count twice, and skew a
    cluster's n, median and MAD.  Returns (kept, dropped count)."""
    seen, kept = set(), []
    for a in arrivals:
        d = a["delay_ns"]
        k = (a["reporter_id"], a["group_key"], a["time"], -(-d // 1000) if d < 0 else d // 1000)
        if k not in seen:
            seen.add(k)
            kept.append(a)
    return kept, len(arrivals) - len(kept)


def _carried(arr, rx, latest_detector=True):
    """Count each arrival at its radiod (_at_radiod), THEN keep the latest detector per capture,
    THEN one row per capture.  In that order: judged on the old labels, one capture carried
    under KFS-MAIN and KFS/MAIN by two detector versions would keep both rows and reach
    KFS-OMNI twice.  Returns (arrivals, duplicates dropped)."""
    arr = _at_radiod(arr, rx, load_transporters())
    if latest_detector:
        arr = _latest_detector(arr)
    return _one_per_capture(arr)


def _hours(days):
    """A day count as whole hours, for an integer INTERVAL."""
    return int(round(float(days) * 24))


def _from_db(a, client=None):
    """(arrivals, transmitters, receivers) from the registry, every table read FINAL so a
    re-ingested row counts once.  Arrivals: anchored only, within --days; by default the
    latest detector_version per (reporter_id, group_key, time), judged after each arrival
    counts at the receiver whose radiod heard it (_carried); --detector-version picks one.
    Rows inside an active 'codar' or 'all' set-aside window never come back (set_aside.py).
    codar-sounder rows before 0.8.0 come back half a sweep earlier (half_sweep.py)."""
    client = client or connect(a.conf)

    def fetch(table, where="", params=None):
        return _fetch(client, table, ddl.COLUMNS[table], where, params)

    where = ("WHERE u_epoch_ns IS NOT NULL AND u_epoch_ns <= 1000 AND origin = 't6_anchor' "
             "AND time > now() - INTERVAL {hours:UInt32} HOUR AND " + not_set_aside("codar"))
    params = {"hours": _hours(a.days)}
    if a.detector_version:
        arr = fetch("arrival", where + " AND detector_version = {dv:String}",
                    dict(params, dv=a.detector_version))
    else:
        arr = fetch("arrival", where, params)
    rx = fetch("receiver")
    arr, dropped = _carried(arr, _latest(rx, "reporter_id"),
                            latest_detector=not a.detector_version)
    if dropped:
        print("solve: %d duplicate carried arrivals dropped" % dropped, file=sys.stderr)
    arr = to_sweep_start(arr, "solve")      # as _attribution_inputs does (half_sweep.py)
    return arr, fetch("transmitter"), rx


_ATTR_ARRIVAL_COLS = ("time", "reporter_id", "group_key", "delay_ns", "level_db",
                      "detector_version", "engineering")
_ATTR_WHERE = ("WHERE u_epoch_ns IS NOT NULL AND u_epoch_ns <= 1000 AND origin = 't6_anchor' AND clean_tag = 'A' "
               "AND rate_hz_per_s != 0 AND time > now() - INTERVAL {hours:UInt32} HOUR AND "
               + not_set_aside("codar"))


# The path job also reads each arrival's Doppler, scintillation and timing provenance.
_PATH_ARRIVAL_COLS = _ATTR_ARRIVAL_COLS + ("doppler_hz", "s4", "sigma_phi_rad", "u_epoch_ns",
                                           "origin")


def _attribution_inputs(client, days, cols=_ATTR_ARRIVAL_COLS):
    """(arrivals, sites, rxpos, coherence) for attribution.run_attribution.

    arrivals: T6-anchored, CLEAN 'A', chirped, within `days`, outside every active 'codar' or
    'all' set-aside window; the latest detector per capture;
    live when engineering carries sweep_repetition_hz; counted at their radiod; codar-sounder
    rows before 0.8.0 half a sweep earlier, exactly as _from_db (half_sweep.py).
    sites: the latest codar or discovered (chirp-state) transmitter row per tx_id with a
    position, one site per waveform
    (latest per centre); a transmitter with no waveform drops out.  Sorted by tx_id, so ties
    break the same way every run.
    rxpos: reporter_id -> (lat, lon, pos_source) from the latest receiver row with a position;
    coherence: reporter_id -> coherence_group for the same rows."""
    arr = _fetch(client, "arrival", cols, _ATTR_WHERE, {"hours": _hours(days)})
    for r in arr:
        eng = r.get("engineering") or {}
        r["live"] = "sweep_repetition_hz" in eng
        if eng.get("sweep_repetition_hz"):
            r["sweep_repetition_hz"] = eng["sweep_repetition_hz"]
    tx = _latest(_fetch(client, "transmitter", ddl.COLUMNS["transmitter"],
                        "WHERE kind = 'codar' OR source = 'discovered' ORDER BY tx_id"), "tx_id")
    wf = _fetch(client, "waveform", ddl.COLUMNS["waveform"], "ORDER BY tx_id")
    # The latest row per (tx_id, centre) among rows WITH a period; a centre with none keeps its
    # latest row, period None: analyse_group skips it for the period yet keeps it as a rival.
    # Dropping it could turn an ambiguous fit into a name.
    keyed = [dict(w, _k=(w["tx_id"], w["centre_hz"])) for w in wf]
    best = {w["_k"]: w for w in _latest([w for w in keyed if not w.get("period_s")], "_k")}
    best.update((w["_k"], w) for w in _latest([w for w in keyed if w.get("period_s")], "_k"))
    wf_by = {}
    for w in best.values():
        wf_by.setdefault(w["tx_id"], []).append(w)
    noper = sorted({w["tx_id"] for w in best.values() if not w.get("period_s")})
    if noper:
        print("attribute: %d waveform(s) with no period_s kept as candidates: %s"
              % (len(noper), ", ".join(noper)))
    sites = []
    for t in sorted(tx, key=lambda t: t["tx_id"]):
        if t.get("lat") is None or t.get("lon") is None:
            continue
        for w in sorted(wf_by.get(t["tx_id"], []), key=lambda w: w["centre_hz"]):
            sites.append({"id": t["tx_id"], "lat": t["lat"], "lon": t["lon"],
                          "freq": w["centre_hz"], "rate": w["rate_hz_per_s"],
                          "period": w["period_s"]})
    rx = _latest(_fetch(client, "receiver", ddl.COLUMNS["receiver"]), "reporter_id")
    placed = [r for r in rx if r.get("lat") is not None and r.get("lon") is not None]
    rxpos = {r["reporter_id"]: (r["lat"], r["lon"], r.get("pos_source") or "") for r in placed}
    coherence = {r["reporter_id"]: r.get("coherence_group") or "" for r in placed}
    arr, dropped = _carried(arr, rx)
    if dropped:
        print("attribute: %d duplicate carried arrivals dropped" % dropped)
    arr = to_sweep_start(arr, "attribute")  # as _from_db does (half_sweep.py)
    return arr, sites, rxpos, coherence


_NAMED = frozenset({"named", "named_two_stations"})
_FITS_GW900 = frozenset({"fits_gw900", "fits_gw900_two_stations"})


def _summary(policy_name, n_groups, rows):
    """attribute <policy>: <n> groups, <n> named, <n> ambiguous, <n> unattributable; the
    ground-wave-only pass adds its fits, which never carry a name."""
    count = lambda st: sum(1 for r in rows if r["status"] in st)  # noqa: E731
    line = "attribute %s: %d groups, %d named, %d ambiguous, %d unattributable" % (
        policy_name, n_groups, count(_NAMED), count({"ambiguous"}), count({"unattributable"}))
    if policy_name == "gw_only_900km":
        line += ", %d fits_gw900 (never named)" % count(_FITS_GW900)
    return line


def cmd_attribute(a):
    """Name the CODAR radar behind each sweep group's clusters, under the default path policy
    and then the ground-wave-only 900 km pass, and write every fit to sigmondb.attribution
    (or to --out as JSON Lines, leaving the database alone).  Exits 0 when nothing gets named;
    a database error propagates, so systemd records a failure."""
    from sigmondb import attribution as at
    client = connect(a.conf)
    if not a.out:                       # --out leaves the database alone; so does reading
        ddl.ensure_schema(client)
    arr, sites, rxpos, coherence = _attribution_inputs(client, a.days)
    if not arr:
        print("attribute: no arrivals in the last %g days; nothing written" % a.days)
        if a.out:
            write_rows(a.out, [])
        return 0
    run_at = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    times = [r["time"] for r in arr]
    digest = at.inputs_digest(arr)
    rows = []
    for policy in (at.DEFAULT, at.GW900):
        groups = at.run_attribution(arr, sites, rxpos, policy, n_fake=a.n_fake,
                                    coherence=coherence)
        mine = at.attribution_rows(groups, policy, run_at, min(times), max(times), digest)
        print(_summary(policy.name, len(groups), mine))
        for r in mine:
            if r["status"] in _NAMED | _FITS_GW900:
                print("  %s %s %s: %d stations, offset %d ns (%s), p_null %s" % (
                    r["group_key"], r["tx_id"], r["status"], r["n_stations"], r["offset_ns"],
                    r["offset_from"], "n/a" if r["p_null"] is None else "%.3f" % r["p_null"]))
        rows += mine
    if a.out:
        print("attribution: %d rows to %s" % (write_rows(a.out, rows), a.out))
        return 0
    print("attribution: %d rows" % insert_rows(client, "attribution", rows))
    return 0


def retire_old_path(client):
    """Drop the first-build sigmondb.path (no group_key column) so ensure_schema can create the
    draft path-physics table.  Only an empty table goes; one holding rows raises, since nothing
    should have written to it.  Returns True when it dropped the table."""
    db = ddl.DATABASE
    exists = _query(client, "SELECT count() FROM system.tables WHERE database = '%s' AND "
                            "name = 'path'" % db).result_rows[0][0]
    if not exists:
        return False
    new = _query(client, "SELECT count() FROM system.columns WHERE database = '%s' AND "
                         "table = 'path' AND name = 'group_key'" % db).result_rows[0][0]
    if new:
        return False
    n = _query(client, "SELECT count() FROM %s.path" % db).result_rows[0][0]
    if n:
        raise RuntimeError("sigmondb.path (first-build shape) holds %d rows; not dropping it" % n)
    client.command("DROP TABLE %s.path" % db)
    return True


def delete_path_hours(client, hours):
    """Remove the rows of the hours the job is about to rewrite (a lightweight DELETE), so a
    cluster whose median moved between runs never leaves two rows."""
    lit = ", ".join("'%s'" % h.strftime("%Y-%m-%d %H:%M:%S") for h in sorted(hours))
    client.command("DELETE FROM %s.path WHERE time IN (%s)" % (ddl.DATABASE, lit))


def cmd_path(a):
    """Hourly path physics, draft (path_physics.py): rewrite the last --hours complete UTC hours
    of sigmondb.path from T6 CODAR arrivals and the latest attribution runs, or write them to
    --out as JSON Lines and leave the database alone."""
    from sigmondb import path_physics as pp
    client = connect(a.conf)
    if not a.out:
        if retire_old_path(client):
            print("path: dropped the empty first-build sigmondb.path")
        ddl.ensure_schema(client)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    hours = pp.complete_hours(now, a.hours)
    arr, sites, rxpos, _ = _attribution_inputs(client, (a.hours + 2) / 24.0,
                                               cols=_PATH_ARRIVAL_COLS)
    for r in arr:
        r.setdefault("live", False)
    attrs = _latest_attributions(client)
    rows = pp.path_rows(arr, sites, rxpos, attrs, hours, now)
    n_abs = sum(1 for r in rows if not r["absolute_reason"])
    n_tx = sum(1 for r in rows if r["tx_id"])
    print("path: %d hours, %d arrivals -> %d rows, %d with a candidate radar, %d with absolute "
          "values" % (len(hours), len(arr), len(rows), n_tx, n_abs))
    if a.out:
        print("path: %d rows to %s" % (write_rows(a.out, rows), a.out))
        return 0
    delete_path_hours(client, hours)
    print("path: %d rows" % insert_rows(client, "path", rows))
    return 0


def cmd_receiver_positions(a):
    """Insert a new receiver version for each reporter whose GPSDO position the private file
    gives.  Prints counts and unknown ids; never a coordinate."""
    from sigmondb.receivers import load_positions, position_rows
    positions = load_positions(a.file)
    client = connect(a.conf)
    now = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    rows, unknown = position_rows(_fetch(client, "receiver", ddl.COLUMNS["receiver"]),
                                  positions, now)
    if rows:
        ddl.ensure_schema(client)
        insert_rows(client, "receiver", rows)
    known = len(positions) - len(unknown)
    print("receiver-positions: %d updated, %d unchanged, %d unknown: %s"
          % (len(rows), known - len(rows), len(unknown), " ".join(unknown)))
    return 0


def _read_receivers(path):
    if str(path).endswith(".toml"):
        from sigmondb.receivers import load_receivers
        return load_receivers(path)
    return read_rows(path)


# The latest attribution run per (group_key, mode_policy), among runs no older than
# attribution.ATTRIB_MAX_AGE_H.  run_id hashes the inputs, so a run on changed inputs adds rows
# beside the old run's, and FINAL alone would keep both.  A group missing from every recent run
# yields no rows, so its name lapses instead of going stale.
_LATEST_ATTRIBUTION = (
    "WHERE (group_key, mode_policy, run_at) IN (SELECT group_key, mode_policy, max(run_at) "
    "FROM %s.attribution WHERE run_at > now() - INTERVAL {max_age_h:UInt32} HOUR "
    "GROUP BY group_key, mode_policy)" % ddl.DATABASE)


def _latest_attributions(client):
    """sigmondb.attribution rows of the latest recent run per (group_key, mode_policy); []
    when the table holds none.  apply_attribution picks the default-policy names among them
    and checks the age again."""
    from sigmondb.attribution import ATTRIB_MAX_AGE_H
    return _fetch(client, "attribution", ddl.COLUMNS["attribution"], _LATEST_ATTRIBUTION,
                  {"max_age_h": ATTRIB_MAX_AGE_H})


def cmd_solve(a):
    """Fixed ground-wave clusters -> sigmondb.solution rows (--write-db) or JSON Lines (--out).
    Names come only from default-policy attribution rows (attribution.apply_attribution);
    a cluster left unnamed gets no offset."""
    from sigmondb.attribution import apply_attribution
    client = None
    if a.from_db:
        client = connect(a.conf)
        ddl.ensure_schema(client)
        arr, tx, rx = _from_db(a, client)
        attrs = [] if a.no_attribution else _latest_attributions(client)
    else:
        arr = read_rows(a.arrivals)
        tx = read_rows(a.transmitters) if a.transmitters else []
        rx = _read_receivers(a.receivers) if a.receivers else []
        attrs = read_rows(a.attributions) if a.attributions else []
    aside = {}
    clusters = fixed_clusters(arr, rx, max_sd_ns=a.max_sd_us * 1000.0, set_aside=aside)
    for rid, why in sorted(aside.items()):
        print("set aside %s: %s" % (rid, why), file=sys.stderr)
    station_named = {c["cluster_key"] for c in clusters if any(c.get("tx_ids") or [])}
    for key, why in sorted(apply_attribution(clusters, attrs).items()):
        print("attribution not applied %s: %s" % (key, why), file=sys.stderr)
    attributed = sum(1 for c in clusters
                     if any(c.get("tx_ids") or []) and c["cluster_key"] not in station_named)
    sols = ground_wave_solutions(clusters, tx, rx, SOLVER_VERSION,
                                 max_ground_km=a.max_ground_km)
    print("solve: %d clusters, %d station-named, %d attributed"
          % (len(clusters), len(station_named), attributed))
    if a.out:
        print("solution: %d rows" % write_rows(a.out, sols))
        return 0
    client = client or connect(a.conf)
    ddl.ensure_schema(client)
    print("solution: %d rows" % insert_rows(client, "solution", sols))
    return 0


def cmd_chirp_seed(a):
    """Seed established chirp rows from solved or named transmitters.  --out writes JSON Lines
    (chirp rows; the log rows go to FILE.log) and leaves the database alone.  Prints counts only, never a coordinate."""
    from sigmondb import chirp, chirp_seed
    client = connect(a.conf)
    if not a.out:
        ddl.ensure_schema(client)
    # On the --out path the table may not exist yet, and nothing here creates it.
    have = client.query("SELECT name FROM system.tables WHERE database = {db:String} "
                        "AND name = 'chirp'", parameters={"db": ddl.DATABASE}).result_rows
    existing = ({r["chirp_id"] for r in _fetch(client, "chirp", ["chirp_id"])} if have
                else set())
    tx = _fetch(client, "transmitter", ddl.COLUMNS["transmitter"])
    wf = _fetch(client, "waveform", ddl.COLUMNS["waveform"])
    sols = _fetch(client, "solution", ["tx_id", "solve_id", "offset_ns", "offset_sigma_ns", "window_to"])
    rows, logs, n = chirp_seed.seed_with_counts(
        tx, wf, sols, _latest_attributions(client), existing, chirp_seed._now(),
        chirp.load_rules())
    if a.out:
        write_rows(a.out, rows)
        write_rows(str(a.out) + ".log", logs)
    else:
        insert_rows(client, "chirp_log", logs)
        insert_rows(client, "chirp", rows)
    print("chirp-seed: seeded %d, skipped-existing %d, skipped-no-waveform %d, "
          "skipped-listed-only %d" % (n["seeded"], n["skipped_existing"],
                                      n["skipped_no_waveform"], n["skipped_listed_only"]))
    return 0


# Two runs that write at once would each log the same moves, so a writing run holds a lock.
# It lives in a directory only the running user can write: $XDG_STATE_HOME/sigmondb, else
# ~/.local/state/sigmondb, for the unit (User=wsprdaemon) and for a person running the verb
# by hand as wsprdaemon alike.  A world-writable directory such as /run/lock would let another
# local user pre-create the file or plant a symlink there.
CHIRP_STATE_LOCK_NAME = "chirp-state.lock"


class LockRefused(Exception):
    """The lock could not be taken safely, or another run holds it."""


def chirp_state_lock_dir():
    import os
    base = os.environ.get("XDG_STATE_HOME") or os.path.join(os.path.expanduser("~"),
                                                            ".local", "state")
    return os.path.join(base, "sigmondb")


def _try_lock(directory, name=CHIRP_STATE_LOCK_NAME):
    """An open file descriptor holding an exclusive non-blocking flock on
    <directory>/<name> (default chirp-state.lock); the lock lasts until it closes (or the process exits).
    Creates directory with mode 0700 when missing.  Raises LockRefused when the directory is
    not a real directory owned by this user and closed to group and others, when the lock
    file is a symlink or another user's, on any OSError, or when another run holds it."""
    import errno
    import fcntl
    import os
    import stat
    uid = os.getuid()
    try:
        os.makedirs(directory, mode=0o700, exist_ok=True)
        st = os.lstat(directory)
    except OSError as e:
        raise LockRefused("cannot make lock directory %s: %s" % (directory, e))
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != uid or st.st_mode & 0o022:
        raise LockRefused("lock directory %s must be a directory owned by uid %d and not "
                          "group- or world-writable" % (directory, uid))
    path = os.path.join(directory, name)
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    except OSError as e:
        why = "it is a symlink" if e.errno == errno.ELOOP else str(e)
        raise LockRefused("cannot open lock %s: %s" % (path, why))
    try:
        if os.fstat(fd).st_uid != uid:
            raise LockRefused("lock %s is not owned by uid %d" % (path, uid))
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise LockRefused("another run holds %s" % path)
        except OSError as e:
            raise LockRefused("cannot lock %s: %s" % (path, e))
    except LockRefused:
        os.close(fd)
        raise
    return fd


def cmd_chirp_state(a):
    """Move every chirp on the fleet's evidence (chirp_job).  The log rows go in first, the
    chirp rows last.  --dry-run writes every row set as JSON Lines into --out and leaves the
    database alone, even on a host whose chirp tables do not exist yet.  A run that writes
    holds the lock in chirp_state_lock_dir() (_try_lock); while another run holds it, or when
    it cannot be taken safely, the run prints one line, writes nothing and exits 1.  Prints
    counts only, never a coordinate."""
    import os
    from sigmondb import chirp, chirp_job
    lock = None
    if not a.dry_run:
        try:
            lock = _try_lock(chirp_state_lock_dir())
        except LockRefused as e:
            print("chirp-state: %s; nothing written" % e, file=sys.stderr)
            return 1
    try:
        client = connect(a.conf)
        if not a.dry_run:
            ddl.ensure_schema(client)
        res = chirp_job.run(client, chirp.load_rules(), _now_s())
        if a.dry_run:
            chirp_job.write_files(_out_dir(a.out), res)
        else:
            chirp_job.write(client, res)
        return 0
    finally:
        if lock is not None:
            os.close(lock)


# One publish at a time.  Two runs share the history tables' <t>__stage tables (one may drop
# the stage the other is filling) and swap the same tables, so publish holds
# <lock dir>/publish.lock (same directory and checks as chirp-state) for its whole run.
# A run that finds the lock held retries for PUBLISH_LOCK_WAIT_S, then exits 0 with one line:
# the timer's runs take about 30 s, so a short wait lets a by-hand run follow a timer run,
# and a timer run that meets a long by-hand backfill skips cleanly; every history table
# rebuilds a lookback of 6 h or more, so the next hourly run covers a skipped one.
PUBLISH_LOCK_NAME = "publish.lock"
PUBLISH_LOCK_WAIT_S = 90.0
PUBLISH_LOCK_POLL_S = 5.0


def _publish_lock(wait_s=None, sleep=None):
    """The publish lock's fd, or None when another run held it for the whole wait.
    Raises LockRefused when the lock cannot be taken safely."""
    import time
    wait_s = PUBLISH_LOCK_WAIT_S if wait_s is None else wait_s
    sleep = time.sleep if sleep is None else sleep
    waited = 0.0
    while True:
        try:
            return _try_lock(chirp_state_lock_dir(), PUBLISH_LOCK_NAME)
        except LockRefused as e:
            if "another run holds" not in str(e):
                raise
            if waited >= wait_s:
                return None
        sleep(PUBLISH_LOCK_POLL_S)
        waited += PUBLISH_LOCK_POLL_S


def cmd_iri_fetch(a):
    """Fetch IRI's apf107.dat and ig_rz.dat from CHAIN into the state dir, keeping the last
    good copy of each.  Exit 1 when either file failed (its kept copy stays)."""
    from sigmondb import iri_indices
    failed = iri_indices.update(a.state_dir, base=a.source, now=iri_indices._now,
                                out=lambda s: print(s, flush=True))
    return 1 if failed else 0


def cmd_ionex_fetch(a):
    """Fetch the global ionosphere maps (IGS Final and Rapid, CODE Rapid) and CAS satellite biases
    of the last --days days, plus CODE's current forecasts, from CDDIS into --out-dir, which nginx
    serves at /gnss-products/.  Exit 1 on a network
    error, 2 when Earthdata refused the login or none is installed."""
    from sigmondb import ionex_mirror
    return ionex_mirror.update(a.out_dir, days=a.days, keep_days=a.keep_days,
                               out=lambda s: print(s, flush=True))


def cmd_publish(a):
    """Build sigmondb_public from this host's sigmondb and replace it on every public host.
    Exit 1 when any host+table failed, 2 when the environment lacks credentials, 0 with one
    line when another publish held the lock throughout PUBLISH_LOCK_WAIT_S."""
    import os
    user, password = os.environ.get("CH_PUB_USER"), os.environ.get("CH_PUB_PASSWORD")
    hosts = (os.environ.get("CH_PUB_HOSTS") or "").split()
    if not (user and password and hosts):
        print("publish: CH_PUB_USER, CH_PUB_PASSWORD and CH_PUB_HOSTS must all be set",
              file=sys.stderr)
        return 2
    try:
        lock = _publish_lock()
    except LockRefused as e:
        print("publish: %s; nothing published" % e, file=sys.stderr)
        return 1
    if lock is None:
        print("publish: another publish held %s for %g s; this run skipped, the next one "
              "covers it" % (PUBLISH_LOCK_NAME, PUBLISH_LOCK_WAIT_S), flush=True)
        return 0
    try:
        return _publish_locked(a, user, password, hosts)
    finally:
        os.close(lock)


def _publish_locked(a, user, password, hosts):
    from sigmondb import publish
    built_at = publish.now_utc()
    window = publish.history_window(built_at, a.history_lookback_h, a.history_from)
    iono = publish.history_window(built_at, a.ionosphere_lookback_h, a.history_from)
    days = {t: window["days"] for t in publish.HFDL_HISTORY_TABLES}
    days["ionosphere_hourly"] = iono["days"]
    client = connect(a.conf)
    from sigmondb import iri_indices
    source = publish.read_source(client, window=window, iono_window=iono)
    source["iri_indices"] = iri_indices.read_state(a.iri_dir,
                                                   out=lambda s: print(s, flush=True))
    tables = publish.build_all(source, built_at)
    fails = publish.publish(tables, hosts, user, password, timeout=a.timeout,
                            out=lambda s: print(s, flush=True), history_days=days,
                            retention_days=a.history_retention_days, now=built_at)
    from sigmondb import meteor   # meteor_spot: its own source, same lock (sigmondb/meteor.py)
    since = min((d for d in (a.history_from, a.meteor_from) if d is not None), default=None)
    fails += meteor.run(client, hosts, user, password, meteor.window(built_at, since),
                        built_at, retention_days=a.history_retention_days, timeout=a.timeout,
                        out=lambda s: print(s, flush=True))
    if fails:
        print("publish: %d of %d host+table replacements FAILED"
              % (len(fails), len(hosts) * len(publish.ALL_TABLES)), file=sys.stderr)
        return 1
    return 0


# One iono-model run at a time: two would share iono_model_hourly__stage.  Its own lock, not
# publish's: the two jobs write different tables and run from different venvs.  A run that
# finds the lock held skips with one line; the next hourly run covers it.
IONO_MODEL_LOCK_NAME = "iono-model.lock"


def cmd_iono_model(a):
    """IRI on the 5-degree grid into sigmondb_public.iono_model_hourly on every host in
    CH_PUB_HOSTS (sigmondb/iono_model.py).  Exit 1 when F10.7 or the model failed (nothing
    written, existing rows kept) or any host failed, 2 when the environment lacks
    credentials, 0 with one line when another run holds the lock."""
    import os
    from sigmondb import iono_model
    user, password = os.environ.get("CH_PUB_USER"), os.environ.get("CH_PUB_PASSWORD")
    hosts = (os.environ.get("CH_PUB_HOSTS") or "").split()
    if not (user and password and hosts):
        print("iono-model: CH_PUB_USER, CH_PUB_PASSWORD and CH_PUB_HOSTS must all be set",
              file=sys.stderr)
        return 2
    try:
        lock = _try_lock(chirp_state_lock_dir(), IONO_MODEL_LOCK_NAME)
    except LockRefused as e:
        if "another run holds" in str(e):
            print("iono-model: %s; this run skipped, the next one covers it" % e, flush=True)
            return 0
        print("iono-model: %s; nothing written" % e, file=sys.stderr)
        return 1
    try:
        fails = iono_model.run(
            hosts, user, password, fetch=lambda: iono_model.fetch_gfz(a.gfz_url or iono_model.GFZ_URL),
            lookback_h=a.lookback_h, retention_days=a.retention_days, force=a.force,
            dry_run=a.dry_run, timeout=a.timeout, out=lambda s: print(s, flush=True))
    except iono_model.IonoModelError as e:
        print("iono-model: %s; nothing written, existing rows kept" % e, file=sys.stderr)
        return 1
    finally:
        os.close(lock)
    if fails:
        print("iono-model: %d of %d host(s) FAILED" % (len(fails), len(hosts)),
              file=sys.stderr)
        return 1
    return 0


# One iono-driver run at a time: two would share iono_driver__stage.  Its own lock; a run that
# finds it held skips with one line, and the next run (10 minutes on) covers it.
IONO_DRIVER_LOCK_NAME = "iono-driver.lock"


def cmd_iono_driver(a):
    """Space-weather drivers (GFZ Kp/ap/F10.7, SWPC GOES X-rays and flares, Kyoto Dst) into
    sigmondb_public.iono_driver on every host in CH_PUB_HOSTS (sigmondb/iono_driver.py).
    Exit 1 only when nothing could be written: every source failed, or every host failed;
    a failed source or host short of that is logged and the run exits 0.  Exit 2 when the
    environment lacks credentials (a --dry-run without them fetches and parses only), 0 with
    one line when another run holds the lock."""
    import os
    from sigmondb import iono_driver
    user, password = os.environ.get("CH_PUB_USER"), os.environ.get("CH_PUB_PASSWORD")
    hosts = (os.environ.get("CH_PUB_HOSTS") or "").split()
    if not (user and password and hosts):
        if not a.dry_run:
            print("iono-driver: CH_PUB_USER, CH_PUB_PASSWORD and CH_PUB_HOSTS must all be set",
                  file=sys.stderr)
            return 2
        print("iono-driver: dry run without CH_PUB_*: fetch and parse only, no host read",
              flush=True)
        hosts = []
    try:
        lock = _try_lock(chirp_state_lock_dir(), IONO_DRIVER_LOCK_NAME)
    except LockRefused as e:
        if "another run holds" in str(e):
            print("iono-driver: %s; this run skipped, the next one covers it" % e, flush=True)
            return 0
        print("iono-driver: %s; nothing written" % e, file=sys.stderr)
        return 1
    urls = {"gfz": a.gfz_url, "xrays": a.xrays_url, "flares": a.flares_url, "dst": a.dst_url}
    fetchers = {s: (lambda s=s: iono_driver.fetch(s, urls[s], timeout=a.timeout))
                for s in iono_driver.SOURCES}
    try:
        src_fails, host_fails = iono_driver.run(
            hosts, user, password, fetchers=fetchers, retention_days=a.retention_days,
            force=a.force, dry_run=a.dry_run, timeout=a.timeout,
            out=lambda s: print(s, flush=True))
    except iono_driver.DriverError as e:
        print("iono-driver: %s; nothing written, existing rows kept" % e, file=sys.stderr)
        return 1
    finally:
        os.close(lock)
    if src_fails:
        print("iono-driver: %d of %d source(s) FAILED: %s; their stored rows kept"
              % (len(src_fails), len(iono_driver.SOURCES), " ".join(f[0] for f in src_fails)),
              file=sys.stderr)
    if host_fails:
        print("iono-driver: %d of %d host(s) FAILED" % (len(host_fails), len(hosts)),
              file=sys.stderr)
        if len(host_fails) == len(hosts):
            return 1
    return 0


# One iono-cells run at a time: two would share the two tables' __stage tables.  Its own lock;
# a run that finds it held skips with one line, and the next hourly run covers it.
IONO_CELLS_LOCK_NAME = "iono-cells.lock"


def cmd_iono_cells(a):
    """WSPRnet and PSK Reporter spots and the CODAR radars our stations hear into hourly
    foF2 floors per 5-degree cell: sigmondb_public.iono_cell_hourly and iono_source_hourly
    on every host in CH_PUB_HOSTS (sigmondb/iono_cells.py), and the band clocks,
    iono_bandclock_hourly (sigmondb/iono_bandclock.py).  Reads wd30's spots and sigmondb with
    the credentials in --conf.  Exit 1
    when a day's source read or any host+table failed, 2 when the environment lacks
    credentials, 0 with one line when another run holds the lock."""
    import os
    from sigmondb import iono_cells
    user, password = os.environ.get("CH_PUB_USER"), os.environ.get("CH_PUB_PASSWORD")
    hosts = (os.environ.get("CH_PUB_HOSTS") or "").split()
    if not (user and password and hosts):
        print("iono-cells: CH_PUB_USER, CH_PUB_PASSWORD and CH_PUB_HOSTS must all be set",
              file=sys.stderr)
        return 2
    if a.source and not a.dry_run:
        # a day goes in whole: a run over one source would drop the other's rows that day
        print("iono-cells: --source works only with --dry-run", file=sys.stderr)
        return 2
    c = read_conf(a.conf)
    src = iono_cells.SourceCh("http://%s:%s" % (c["CLICKHOUSE_HOST"], c["CLICKHOUSE_PORT"]),
                              c["CLICKHOUSE_ROOT_ADMIN_USER"],
                              c["CLICKHOUSE_ROOT_ADMIN_PASSWORD"], timeout=a.timeout)
    try:
        lock = _try_lock(chirp_state_lock_dir(), IONO_CELLS_LOCK_NAME)
    except LockRefused as e:
        if "another run holds" in str(e):
            print("iono-cells: %s; this run skipped, the next one covers it" % e, flush=True)
            return 0
        print("iono-cells: %s; nothing written" % e, file=sys.stderr)
        return 1
    try:
        since = None if a.day_from is None else int(a.day_from)
        fails = iono_cells.run(src, hosts, user, password, since=since,
                               sources=tuple(a.source) if a.source else iono_cells.SOURCES,
                               retention_days=a.retention_days, dry_run=a.dry_run,
                               timeout=a.timeout, out=lambda s: print(s, flush=True))
    finally:
        os.close(lock)
    if fails:
        print("iono-cells: %d failure(s): %s" % (len(fails), "; ".join(
            "%s %s" % f[:2] for f in fails)), file=sys.stderr)
        return 1
    return 0


VIEW_FROM_HERE_LOCK_NAME = "view-from-here.lock"


def cmd_view_from_here(a):
    """Hourly evidence and IRI per SigMonD station into sigmondb_public.reach_evidence_hourly,
    reach_model_hourly and reach_stations on every host in CH_PUB_HOSTS
    (sigmondb/reach_job.py).  Reads wd30's spots with the credentials in --conf.  Exit 1 when
    a day's source read or any host+table failed, 2 when the environment lacks credentials,
    0 with one line when another run holds the lock."""
    import os
    from sigmondb import iono_cells, reach_job
    if a.rescore != (a.rescore_since is not None):
        print("view-from-here: --rescore and --since YYYY-MM-DD go together", file=sys.stderr)
        return 2
    user, password = os.environ.get("CH_PUB_USER"), os.environ.get("CH_PUB_PASSWORD")
    hosts = (os.environ.get("CH_PUB_HOSTS") or "").split()
    if not (user and password and hosts):
        print("view-from-here: CH_PUB_USER, CH_PUB_PASSWORD and CH_PUB_HOSTS must all be set",
              file=sys.stderr)
        return 2
    c = read_conf(a.conf)
    src = iono_cells.SourceCh("http://%s:%s" % (c["CLICKHOUSE_HOST"], c["CLICKHOUSE_PORT"]),
                              c["CLICKHOUSE_ROOT_ADMIN_USER"],
                              c["CLICKHOUSE_ROOT_ADMIN_PASSWORD"], timeout=a.timeout)
    try:
        lock = _try_lock(chirp_state_lock_dir(), VIEW_FROM_HERE_LOCK_NAME)
    except LockRefused as e:
        if "another run holds" in str(e):
            print("view-from-here: %s; this run skipped, the next one covers it" % e, flush=True)
            return 0
        print("view-from-here: %s; nothing written" % e, file=sys.stderr)
        return 1
    try:
        since = None if a.day_from is None else int(a.day_from)
        fails = reach_job.run(src, hosts, user, password, since=since, dry_run=a.dry_run,
                              timeout=a.timeout, out=lambda s: print(s, flush=True),
                              rescore_since=None if a.rescore_since is None
                              else int(a.rescore_since))
    finally:
        os.close(lock)
    if fails:
        print("view-from-here: %d failure(s): %s" % (len(fails), "; ".join(
            "%s %s" % f[:2] for f in fails)), file=sys.stderr)
        return 1
    return 0


# One prediction run at a time: two would share the workers' run directories.
VIEW_FROM_HERE_PREDICT_LOCK_NAME = "view-from-here-predict.lock"


def cmd_view_from_here_predict(a):
    """VOACAP and P.533 per SigMonD station, month, hour, kind, band and bin into the private
    sigmondb.reach_prediction_monthly (sigmondb/reach_predict_job.py), for the (station, model)
    sets the month still lacks; then each whole set to sigmondb_public.reach_prediction_monthly
    on every host in CH_PUB_HOSTS.  Exit 1 when a set is still missing afterwards, a publish
    failed (or the lock cannot be taken safely), 2 when the environment lacks the publisher's
    credentials (a dry run needs none), 0 with one line when another run holds the lock."""
    import os
    from sigmondb import publish, reach_predict_job
    user, password = os.environ.get("CH_PUB_USER"), os.environ.get("CH_PUB_PASSWORD")
    hosts = (os.environ.get("CH_PUB_HOSTS") or "").split()
    if not a.dry_run and not (user and password and hosts):
        print("view-from-here-predict: CH_PUB_USER, CH_PUB_PASSWORD and CH_PUB_HOSTS must all "
              "be set", file=sys.stderr)
        return 2
    pubs = [] if a.dry_run else [
        (h, publish.ChHttp(h, user, password, timeout=a.timeout)) for h in hosts]
    try:
        lock = _try_lock(chirp_state_lock_dir(), VIEW_FROM_HERE_PREDICT_LOCK_NAME)
    except LockRefused as e:
        if "another run holds" in str(e):
            print("view-from-here-predict: %s; this run skipped" % e, flush=True)
            return 0
        print("view-from-here-predict: %s; nothing written" % e, file=sys.stderr)
        return 1
    try:
        client = connect(a.conf)
        if not a.dry_run:
            ddl.ensure_schema(client)
        fails = reach_predict_job.run(client, month=a.month, station=a.station,
                                      dry_run=a.dry_run, out=lambda s: print(s, flush=True),
                                      pubs=pubs)
    except ValueError as e:
        print("view-from-here-predict: %s" % e, file=sys.stderr)
        return 2
    finally:
        os.close(lock)
    if fails:
        print("view-from-here-predict: %d failure(s), sets missing or publishes failed: %s" % (
            len(fails), "; ".join("%s %s %s" % tuple(str(x)[:200] for x in f) for f in fails)),
            file=sys.stderr)
        return 1
    return 0


def cmd_export(a):
    """Write the daily Parquet files of sigmondb_public (sigmondb/export.py).  Reads as the
    read-only account the public endpoint uses; no password.  Exit 1 when any file failed."""
    import os
    from sigmondb import export, publish
    if os.geteuid() == 0:
        print("export: refusing to run as root; run it as wsprdaemon (sigmondb-export.service)",
              file=sys.stderr)
        return 2
    now = publish.now_utc()
    days = None
    if a.day_from or a.day_to:
        if not (a.day_from and a.day_to):
            print("export: --from and --to go together", file=sys.stderr)
            return 2
        days = list(range(int(a.day_from), int(a.day_to) + export.DAY_S, export.DAY_S))
        if not days:
            print("export: --from is after --to", file=sys.stderr)
            return 2
    ch = publish.ChHttp(a.url, a.user, "", timeout=a.timeout)
    try:
        fails = export.run(ch, a.dir, now, days=days, lag_h=a.lag_h, force=a.force,
                           out=lambda s: print(s, flush=True))
    except ValueError as e:
        print("export: %s" % e, file=sys.stderr)
        return 2
    if fails:
        print("export: %d file(s) FAILED" % len(fails), file=sys.stderr)
        return 1
    return 0


def _now_s():
    return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


def _set_by(a):
    import getpass
    import os
    return a.by or os.environ.get("SUDO_USER") or getpass.getuser()


def _fmt_window(r):
    return "%s %s [%s, %s) active=%d set %s by %s: %s" % (
        r["scope"], r["reporter_id"], r["from_time"].isoformat(sep=" "),
        r["to_time"].isoformat(sep=" "), r["active"], r["set_at"].isoformat(sep=" "),
        r["set_by"], r["reason"])


def _count(client, sql, params):
    return int(_query(client, sql, params).result_rows[0][0])


def cmd_set_aside(a):
    """add, list and withdraw set-aside windows (sigmondb/set_aside.py).  Nothing is ever
    deleted: withdraw inserts the same key with active = 0 and a later set_at."""
    from sigmondb import set_aside as sa
    if a.action == "add":
        try:
            row = sa.window_row(a.scope, a.reporter, sa.parse_utc(a.from_), sa.parse_utc(a.to),
                                a.reason, _set_by(a), _now_s())
        except ValueError as e:
            print("set-aside add: %s" % e, file=sys.stderr)
            return 2
        print("set-aside: " + _fmt_window(row))
        client = connect(a.conf)
        if a.dry_run:
            asql, ssql = sa.dry_run_queries(a.scope)
            p = {"rid": row["reporter_id"], "f": sa.ch_time(row["from_time"]),
                 "t": sa.ch_time(row["to_time"])}
            print("dry run: would set aside %d arrival rows and %s solution rows; nothing written"
                  % (_count(client, asql, p), "no" if ssql is None else _count(client, ssql, p)))
            return 0
        ddl.ensure_schema(client)
        print("set_aside: %d rows" % insert_rows(client, "set_aside", [row]))
        return 0
    client = connect(a.conf)
    cols = ddl.COLUMNS["set_aside"]
    if a.action == "list":
        for r in _fetch(client, "set_aside", cols, sa.list_where(a.all)):
            print(_fmt_window(r))
        return 0
    # withdraw
    try:
        from_time = sa.parse_utc(a.from_)
    except ValueError as e:
        print("set-aside withdraw: %s" % e, file=sys.stderr)
        return 2
    found = _fetch(client, "set_aside", cols, sa.key_where(),
                   {"scope": a.scope, "rid": a.reporter, "from_time": sa.ch_time(from_time)})
    if not found:
        print("set-aside withdraw: no window %s %s from %s" % (
            a.scope, a.reporter, from_time.isoformat(sep=" ")), file=sys.stderr)
        return 1
    current = max(found, key=lambda r: r["set_at"])
    if not current["active"]:
        print("set-aside withdraw: already withdrawn: " + _fmt_window(current), file=sys.stderr)
        return 1
    row = sa.withdrawal_row(current, _set_by(a), _now_s())
    ddl.ensure_schema(client)
    insert_rows(client, "set_aside", [row])
    print("withdrawn: " + _fmt_window(row))
    return 0


# --- chirp: pins, vetoes and local rejects by hand ---------------------------------------------

_CHIRP_COLS = ddl.COLUMNS["chirp"]
_CHIRP_WHERE = "WHERE chirp_id = {cid:String}"


def _chirp_unnamed(row):
    from sigmondb.publish import named
    return not named(row.get("tx_id"))


def _fmt_chirp(row):
    """The chirp row as text.  An unnamed chirp shows its 4-character grid square, never lat/lon."""
    from sigmondb.publish import latlon_to_grid6
    out = []
    for c in _CHIRP_COLS:
        v = row.get(c)
        if c in ("lat", "lon") and _chirp_unnamed(row):
            continue
        out.append("%s=%s" % (c, v.isoformat(sep=" ") if isinstance(v, datetime) else v))
    if _chirp_unnamed(row) and row.get("lat") is not None and row.get("lon") is not None:
        out.append("grid4=%s" % latlon_to_grid6(row["lat"], row["lon"])[:4].upper())
    return "\n".join("  " + x for x in out)


def _after(t, *prior):
    """t, moved one second past the latest of `prior` when it does not follow them, so a
    person's row never ties with the row it answers."""
    last = max((p for p in prior if p is not None), default=None)
    return last + timedelta(seconds=1) if last is not None and t <= last else t


def _chirp_current(client, cid):
    """(chirp row, its log rows, current state, when it entered that state), or None for an
    unknown chirp, as on a host whose chirp tables do not exist yet."""
    from sigmondb import chirp_job
    have = chirp_job._tables(client)
    if "chirp" not in have:
        return None
    rows = [r for r in _fetch(client, "chirp", _CHIRP_COLS, _CHIRP_WHERE, {"cid": cid})
            if r["chirp_id"] == cid]
    if not rows:
        return None
    row = max(rows, key=lambda r: r["updated_at"])
    logs = ([r for r in _fetch(client, "chirp_log", ddl.COLUMNS["chirp_log"],
                               _CHIRP_WHERE + " ORDER BY at", {"cid": cid})
             if r["chirp_id"] == cid] if "chirp_log" in have else [])
    cur = chirp_job.current_states(logs).get(cid)
    return row, logs, (cur[0] if cur else row["state"]), (cur[1] if cur else row["state_since"])


def cmd_chirp(a):
    """pin, veto, unpin, reject-local, withdraw-local and show.  Each action by a person on the
    rules' list records who and why; nothing is deleted."""
    from sigmondb import chirp, chirp_job
    rules = chirp.load_rules()
    if a.action != "show":
        if a.by not in rules.people.allowed:
            print("chirp %s: --by %r is not in the rules' list of people" % (a.action, a.by),
                  file=sys.stderr)
            return 2
        if a.action in ("reject-local", "withdraw-local") and not a.reporter.strip():
            print("chirp %s: --reporter must not be empty" % a.action, file=sys.stderr)
            return 2
    client = connect(a.conf)
    if a.action != "show":
        ddl.ensure_schema(client)
    found = _chirp_current(client, a.chirp)
    if found is None:
        print("chirp %s: unknown chirp %s" % (a.action, a.chirp), file=sys.stderr)
        return 1
    row, logs, state, state_since = found
    if a.action == "show":
        print("chirp %s" % a.chirp)
        print(_fmt_chirp(row))
        for r in sorted(logs, key=lambda r: r["at"]):
            ev = " ".join("%s=%s" % kv for kv in sorted((r.get("evidence") or {}).items()))
            print("%s  %s -> %s  %s  %s  %s" % (
                r["at"].isoformat(sep=" "), r.get("from_state") or "", r["to_state"],
                r["actor"], r.get("why") or "", ev))
        return 0
    now = _now_s()
    if a.action in ("reject-local", "withdraw-local"):
        cur = [r for r in _fetch(client, "chirp_reject_local", ddl.COLUMNS["chirp_reject_local"],
                                 "WHERE reporter_id = {rid:String} AND chirp_id = {cid:String}",
                                 {"rid": a.reporter, "cid": a.chirp})
               if r["reporter_id"] == a.reporter and r["chirp_id"] == a.chirp]
        last = max(cur, key=lambda r: r["set_at"]) if cur else None
        if a.action == "reject-local":
            out = dict(reporter_id=a.reporter, centre_hz=row["centre_hz"],
                       rate_hz_per_s=row["rate_hz_per_s"],
                       # No period counts as a 1 s sweep, as group_key and gather's match do.
                       period_s=1.0 if row["period_s"] is None else row["period_s"],
                       span_hz=row["span_hz"], chirp_id=a.chirp, reason=a.why, set_by=a.by,
                       set_at=_after(now, *(r["set_at"] for r in cur)), active=1)
        else:
            if last is None or not last["active"]:
                print("chirp withdraw-local: %s has no active local reject for %s"
                      % (a.reporter, a.chirp), file=sys.stderr)
                return 1
            out = dict(last, set_by=a.by, set_at=_after(now, last["set_at"]), active=0)
        insert_rows(client, "chirp_reject_local", [out])
        print("%s: %s %s by %s" % (a.action, a.reporter, a.chirp, a.by))
        return 0
    people = rules.people.allowed
    latest = chirp_job.latest_log_rows(logs, people).get(a.chirp)
    at = _after(now, row["updated_at"],
                latest["at"] if latest and latest["actor"] in people else None)
    target, pin = {"pin": ("established", "pin"), "veto": ("rejected", "veto"),
                   "unpin": (state, "")}[a.action]
    why = a.why or ("unpin" if a.action == "unpin" else "")
    evidence = {}
    heard = row.get("last_heard")
    if state == "rejected" and heard is not None and state_since is not None \
            and heard > state_since:
        # The job never moves a rejected chirp; a person's next row records that it was heard.
        evidence["heard_while_rejected"] = heard.isoformat(sep=" ")
    log = dict(at=at, chirp_id=a.chirp, from_state=state, to_state=target, actor=a.by, why=why,
               evidence=evidence, reporter_ids=list(row.get("reporter_ids") or []),
               rules_version=rules.rules_version)
    new = dict(row, state=target, pin=pin, pin_by=a.by if pin else "",
               pin_why=why if pin else "", rules_version=rules.rules_version, updated_at=at)
    if target != row["state"]:
        new["state_since"] = at
    insert_rows(client, "chirp_log", [log])
    insert_rows(client, "chirp", [new])
    print("%s: %s %s -> %s by %s" % (a.action, a.chirp, state, target, a.by))
    return 0


def _grid6(text):
    """argparse type: a 6-character Maidenhead square."""
    from sigmondb.receivers import grid_to_latlon
    g = text.strip()
    try:
        if len(g) != 6:
            raise ValueError(g)
        grid_to_latlon(g)
    except (ValueError, IndexError):
        raise argparse.ArgumentTypeError("want a 6-character grid square, got %r" % text)
    return g[:2].upper() + g[2:4] + g[4:].lower()


def _utc_day(text):
    """argparse type: a UTC day YYYY-MM-DD, as the unix seconds of its start."""
    try:
        return datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()
    except ValueError:
        raise argparse.ArgumentTypeError("want a UTC day YYYY-MM-DD, got %r" % text) from None


def _utc_month(text):
    """argparse type: a UTC month YYYY-MM, kept as text."""
    try:
        datetime.strptime(text, "%Y-%m")
    except ValueError:
        raise argparse.ArgumentTypeError("want a month YYYY-MM, got %r" % text) from None
    return text


def _utc_hour(text):
    """argparse type: a UTC hour, 0-23."""
    try:
        h = int(text)
    except ValueError:
        h = -1
    if not 0 <= h <= 23:
        raise argparse.ArgumentTypeError("want a UTC hour 0-23, got %r" % text)
    return h


def _fmt_menu_row(r, rank):
    snr = "-" if r["expected_snr_db"] is None else "%.1f" % r["expected_snr_db"]
    return ("  %2d  %-26s  timing=%.4f  explore=%.4f  snr=%s  path=%s  shared_t6=%d  "
            "cost=%g  %s" % (rank, r["channel_key"], r["timing_value"], r["exploration_value"],
                             snr, r["path"] or "-", r["shared_t6"], r["cost"],
                             " ".join("%s(%s)" % cs for cs in zip(r["chirp_ids"], r["states"]))))


def cmd_menu(a):
    """Print a grid square's two rankings for one UTC hour, for review.  Reads the database
    as chirp-state does (chirp_job.read_inputs); state comes from the log.  T6 stations: the
    reporters with T6 arrivals in the last menu.t6_recent_days days.  Writes nothing and
    prints no station coordinate."""
    from sigmondb import chirp, chirp_job, chirp_menu
    from sigmondb.receivers import grid_to_latlon
    rules = chirp.load_rules()
    now = _now_s()
    inp = chirp_job.read_inputs(connect(a.conf), rules)
    states = chirp_job.current_states(inp["log"], rules.people.allowed)
    chirps = []
    for c in _latest([dict(c, valid_from=c.get("updated_at")) for c in inp["chirp"]],
                     "chirp_id"):
        st = states.get(c["chirp_id"])
        chirps.append(dict(c, state=st[0] if st else c["state"]))
    hearing, t6_stations = chirp_menu.fleet_hearing(
        chirps, inp["aggs"].get("sweep_hourly"), inp["aggs"].get("capture_recent"),
        inp["t6"], _latest(inp["receivers"], "reporter_id"), rules, now)
    lat, lon = grid_to_latlon(a.grid)
    rows = chirp_menu.channel_menu(dict(reporter_id=None, lat=lat, lon=lon, is_t6=a.t6),
                                   a.hour, chirps, hearing, t6_stations, rules)
    print("menu %s %02dZ%s  rules %s" % (a.grid, a.hour, "  (T6 station)" if a.t6 else "",
                                         rules.rules_version))
    if hearing.unparsed_t6:
        print("menu: %d T6 arrival(s) with a group_key that did not parse count for no chirp"
              % hearing.unparsed_t6)
    for name, rank in (("timing", "rank_timing"), ("exploration", "rank_explore")):
        placed = sorted((r for r in rows if r[rank]), key=lambda r: r[rank])
        print("%s (%d):" % (name, len(placed)))
        for r in placed:
            print(_fmt_menu_row(r, r[rank]))
    return 0


def build_parser():
    p = argparse.ArgumentParser(prog="python -m sigmondb")
    sub = p.add_subparsers(dest="verb", required=True)
    sub.add_parser("ddl", help="print the schema SQL; it creates nothing (load creates the schema)",
                   description="Print the schema SQL to stdout.  This verb creates nothing: "
                               "`load` creates the database and tables before it inserts.").set_defaults(fn=cmd_ddl)
    s = sub.add_parser("seed", help="write transmitter, waveform and receiver rows")
    s.add_argument("--hfrnet")
    s.add_argument("--systable")
    s.add_argument("--receivers")
    s.add_argument("--snapshot", required=True, help="YYYY-MM-DD")
    s.add_argument("--out", required=True)
    s.set_defaults(fn=cmd_seed)
    for name, fn in (("backfill-codar", cmd_backfill_codar), ("backfill-hfdl", cmd_backfill_hfdl)):
        s = sub.add_parser(name)
        s.add_argument("--root", required=True, help="the hamsci root holding tasks/")
        s.add_argument("--out", required=True)
        s.set_defaults(fn=fn)
    s = sub.add_parser("load", help="insert every <table>.jsonl and <table>.*.jsonl in DIR; creates the schema first")
    s.add_argument("--dir", required=True)
    s.add_argument("--conf", default=DEFAULT_CONF)
    s.set_defaults(fn=cmd_load)
    s = sub.add_parser("attribute",
                       help="name the CODAR radar behind each cluster; write sigmondb.attribution")
    s.add_argument("--days", type=float, default=30.0,
                   help="arrivals from the last DAYS days (default 30)")
    s.add_argument("--n-fake", type=int, default=400,
                   help="fake sites per group for the null test (default 400)")
    s.add_argument("--out", help="write JSON Lines here and leave the database alone")
    s.add_argument("--conf", default=DEFAULT_CONF)
    s.set_defaults(fn=cmd_attribute)
    s = sub.add_parser("path", help="hourly path physics (draft) into sigmondb.path")
    s.add_argument("--hours", type=int, default=3,
                   help="rewrite the last HOURS complete UTC hours (default 3)")
    s.add_argument("--out", help="write JSON Lines here and leave the database alone")
    s.add_argument("--conf", default=DEFAULT_CONF)
    s.set_defaults(fn=cmd_path)
    s = sub.add_parser("receiver-positions",
                       help="write receiver versions with GPSDO positions from a private file")
    s.add_argument("--file", required=True, help="JSON, mode 600; never printed")
    s.add_argument("--conf", default=DEFAULT_CONF)
    s.set_defaults(fn=cmd_receiver_positions)
    s = sub.add_parser("solve", help="fixed ground-wave clusters, named from the latest "
                                      "attribution run; write sigmondb.solution or --out")
    o = s.add_mutually_exclusive_group(required=True)
    o.add_argument("--out", help="write JSON Lines here and leave the database alone")
    o.add_argument("--write-db", action="store_true",
                   help="insert the solutions into sigmondb.solution")
    g = s.add_mutually_exclusive_group(required=True)
    g.add_argument("--from-db", action="store_true")
    g.add_argument("--arrivals")
    s.add_argument("--transmitters", help="with --arrivals: transmitter.jsonl")
    s.add_argument("--receivers",
                   help="with --arrivals: receiver.jsonl, or the seed receivers.toml")
    s.add_argument("--max-sd-us", type=float, default=20.0,
                   help="largest delay sd, in microseconds, a fixed cluster may have (default 20)")
    s.add_argument("--max-ground-km", type=float, default=300.0,
                   help="farthest transmitter, in km, whose fixed cluster may give an offset "
                        "as a ground wave (default 300)")
    s.add_argument("--detector-version",
                   help="with --from-db: use only this detector_version (default: the latest, "
                        "in lexical order, per reporter and group)")
    s.add_argument("--days", type=float, default=30.0,
                   help="with --from-db: arrivals from the last DAYS days (default 30)")
    s.add_argument("--no-attribution", action="store_true",
                   help="with --from-db: attach no names from sigmondb.attribution")
    s.add_argument("--attributions",
                   help="with --arrivals: attribution rows (JSON Lines) to name clusters from")
    s.add_argument("--conf", default=DEFAULT_CONF)
    s.set_defaults(fn=cmd_solve)
    s = sub.add_parser("chirp-seed",
                       help="seed established chirp rows from solved or named transmitters")
    s.add_argument("--out", metavar="FILE",
                   help="write the chirp rows to FILE and the log rows to FILE.log, as "
                        "JSON Lines; leave the database alone")
    s.add_argument("--conf", default=DEFAULT_CONF)
    s.set_defaults(fn=cmd_chirp_seed)
    s = sub.add_parser("chirp-state",
                       help="move each chirp through its lifecycle on fleet evidence; write "
                            "chirp_log first, then chirp rows")
    s.add_argument("--dry-run", action="store_true",
                   help="write every row set as JSON Lines into --out; leave the database alone")
    s.add_argument("--out", metavar="DIR", help="with --dry-run: the directory for the rows")
    s.add_argument("--conf", default=DEFAULT_CONF)
    s.set_defaults(fn=cmd_chirp_state)
    s = sub.add_parser("menu",
                       help="print a grid square's channel menu for one UTC hour: the timing "
                            "and the exploration rankings, apart")
    s.add_argument("--grid", required=True, type=_grid6, help="the station's grid6 square")
    s.add_argument("--hour", required=True, type=_utc_hour, help="UTC hour, 0-23")
    s.add_argument("--t6", action="store_true", help="score as a T6 station")
    s.add_argument("--conf", default=DEFAULT_CONF)
    s.set_defaults(fn=cmd_menu)
    s = sub.add_parser("publish",
                       help="build sigmondb_public and replace each table whole on every "
                            "host in CH_PUB_HOSTS")
    s.add_argument("--conf", default=DEFAULT_CONF, help="this host's sigmondb credentials")
    s.add_argument("--timeout", type=float, default=30.0, help="seconds per HTTP request")
    s.add_argument("--history-lookback-h", type=float, default=6.0,
                   help="the HFDL history tables (heard_path_hourly, heard_listen_hourly) "
                        "rebuild every UTC day from the one holding now minus this many hours "
                        "(default 6)")
    s.add_argument("--ionosphere-lookback-h", type=float, default=24.0,
                   help="the same for ionosphere_hourly (default 24: arrivals land late)")
    s.add_argument("--history-from", metavar="YYYY-MM-DD", type=_utc_day,
                   help="backfill: rebuild every history table from this UTC day on")
    s.add_argument("--meteor-from", metavar="YYYY-MM-DD", type=_utc_day,
                   help="backfill meteor_spot alone from this UTC day on")
    s.add_argument("--history-retention-days", type=int, default=365,
                   help="drop history days older than this (default 365)")
    s.add_argument("--iri-dir", default="/var/lib/sigmondb-iri",
                   help="where iri-fetch keeps the IRI index files (table iri_indices)")
    s.set_defaults(fn=cmd_publish)
    s = sub.add_parser("iri-fetch",
                       help="fetch IRI's apf107.dat and ig_rz.dat from CHAIN; keep the last "
                            "good copy of each for publish")
    s.add_argument("--state-dir", default="/var/lib/sigmondb-iri")
    s.add_argument("--source", default="https://chain-new.chain-project.net/echaim_downloads",
                   help="base URL holding both files (default: CHAIN)")
    s.set_defaults(fn=cmd_iri_fetch)
    s = sub.add_parser("ionex-fetch",
                       help="fetch the global ionosphere maps (IGS, CODE, CODE forecasts) and CAS satellite biases from "
                            "CDDIS for the fleet mirror (Earthdata login from $NETRC)")
    s.add_argument("--out-dir", default="/srv/wd_data/gnss-products")
    s.add_argument("--days", type=int, default=14, help="days back to fill (default 14)")
    s.add_argument("--keep-days", type=int, default=60, help="prune maps older than this")
    s.set_defaults(fn=cmd_ionex_fetch)
    s = sub.add_parser("iono-model",
                       help="IRI (PyIRI via hamsci-dsp[iri]) foF2/hmF2 on a 5-degree grid, "
                            "hourly, into sigmondb_public.iono_model_hourly on every host in "
                            "CH_PUB_HOSTS")
    s.add_argument("--timeout", type=float, default=120.0, help="seconds per HTTP request")
    s.add_argument("--lookback-h", type=float, default=48.0,
                   help="cover the completed hours this far back, and the current hour; "
                        "whole UTC days are rewritten (default 48)")
    s.add_argument("--retention-days", type=int, default=365,
                   help="drop days older than this (default 365)")
    s.add_argument("--gfz-url", help="GFZ's Kp/ap/F10.7 file (default iono_model.GFZ_URL, "
                   "the nowcast file)")
    s.add_argument("--force", action="store_true",
                   help="rebuild every day of the window, even those already current")
    s.add_argument("--dry-run", action="store_true",
                   help="fetch, read state, compute and check; write nothing")
    s.set_defaults(fn=cmd_iono_model)
    s = sub.add_parser("iono-driver",
                       help="space-weather drivers (F10.7, Kp, ap, GOES X-rays and flares, Dst) "
                            "into sigmondb_public.iono_driver on every host in CH_PUB_HOSTS")
    s.add_argument("--timeout", type=float, default=60.0,
                   help="seconds per HTTP request, to a source or a host")
    s.add_argument("--retention-days", type=int, default=365,
                   help="drop days older than this (default 365)")
    s.add_argument("--gfz-url", help="GFZ's Kp/ap/F10.7 nowcast file (default "
                   "iono_driver.GFZ_URL)")
    s.add_argument("--xrays-url", help="SWPC GOES X-rays (default iono_driver.XRAYS_URL)")
    s.add_argument("--flares-url", help="SWPC GOES flares (default iono_driver.FLARES_URL)")
    s.add_argument("--dst-url", help="SWPC Kyoto Dst (default iono_driver.DST_URL)")
    s.add_argument("--force", action="store_true",
                   help="rewrite every day the sources cover, even those already current")
    s.add_argument("--dry-run", action="store_true",
                   help="fetch, parse and read state; write nothing (without CH_PUB_*: fetch "
                        "and parse only)")
    s.set_defaults(fn=cmd_iono_driver)
    s = sub.add_parser("iono-cells",
                       help="WSPRnet and PSK Reporter spots and CODAR radars heard into "
                            "hourly foF2 floors per 5-degree cell: "
                            "sigmondb_public.iono_cell_hourly and "
                            "iono_source_hourly on every host in CH_PUB_HOSTS")
    s.add_argument("--conf", default=DEFAULT_CONF, help="this host's ClickHouse credentials "
                   "(the spots' source)")
    s.add_argument("--timeout", type=float, default=600.0, help="seconds per HTTP request")
    s.add_argument("--from", dest="day_from", metavar="YYYY-MM-DD", type=_utc_day,
                   help="backfill: rebuild every completed hour from this UTC day on (days "
                        "before 2026-11-29, where IRI has no grid, reflect at 300 km)")
    s.add_argument("--source", action="append", choices=("wspr", "psk", "codar"),
                   help="with --dry-run: only this source (repeatable; default all three)")
    s.add_argument("--retention-days", type=int, default=365,
                   help="drop days older than this (default 365)")
    s.add_argument("--dry-run", action="store_true",
                   help="read and compute every hour; write nothing")
    s.set_defaults(fn=cmd_iono_cells)
    s = sub.add_parser("view-from-here",
                       help="hourly evidence and IRI per SigMonD station: "
                            "sigmondb_public.reach_evidence_hourly, reach_model_hourly and "
                            "reach_stations on every host in CH_PUB_HOSTS")
    s.add_argument("--conf", default=DEFAULT_CONF, help="this host's ClickHouse credentials "
                   "(the spots' source)")
    s.add_argument("--timeout", type=float, default=600.0, help="seconds per HTTP request")
    s.add_argument("--from", dest="day_from", metavar="YYYY-MM-DD", type=_utc_day,
                   help="backfill: rebuild every completed hour from this UTC day on")
    s.add_argument("--rescore", action="store_true",
                   help="build no hours; score every day from --since to yesterday into "
                        "reach_score_daily, replacing each day")
    s.add_argument("--since", dest="rescore_since", metavar="YYYY-MM-DD", type=_utc_day,
                   help="with --rescore: the first UTC day to score")
    s.add_argument("--dry-run", action="store_true",
                   help="read and compute every hour; write nothing; one line per "
                        "station-hour (counts only)")
    s.set_defaults(fn=cmd_view_from_here)
    s = sub.add_parser("view-from-here-predict",
                       help="monthly VOACAP and P.533 per SigMonD station: the private "
                            "sigmondb.reach_prediction_monthly, the (station, model) sets "
                            "the month still lacks, then sigmondb_public's copy on every "
                            "host in CH_PUB_HOSTS")
    s.add_argument("--conf", default=DEFAULT_CONF, help="this host's ClickHouse credentials")
    s.add_argument("--month", type=_utc_month, metavar="YYYY-MM",
                   help="this month only (default: the current month, and from the 25th "
                        "the next)")
    s.add_argument("--station", help="this station only (its name in the roster)")
    s.add_argument("--timeout", type=float, default=600.0,
                   help="seconds per HTTP request to a public host")
    s.add_argument("--dry-run", action="store_true",
                   help="list the missing (station, model) sets; run, write and publish "
                        "nothing")
    s.set_defaults(fn=cmd_view_from_here_predict)
    s = sub.add_parser("export",
                       help="write one Parquet file per sigmondb_public table per UTC day, "
                            "and index.json (sigmondb/export.py)")
    s.add_argument("--dir", default="/srv/wd_data/sigmondb-export",
                   help="the served directory (default /srv/wd_data/sigmondb-export)")
    s.add_argument("--url", default="http://127.0.0.1:8123", help="ClickHouse HTTP")
    s.add_argument("--user", default="public_web",
                   help="a read-only account with no password (default public_web)")
    s.add_argument("--timeout", type=float, default=300.0, help="seconds per HTTP request")
    from sigmondb.export import FINAL_LAG_H
    s.add_argument("--lag-h", type=float, default=FINAL_LAG_H,
                   help="a history day is final at least this many hours after it ends "
                        "(default %g; each table waits its own job's lookback plus 1 h if "
                        "that is longer: 25 h for ionosphere_hourly and meteor_spot, 49 h for "
                        "iono_model_hourly, 8 d for iono_driver; a smaller value is "
                        "refused)" % FINAL_LAG_H)
    s.add_argument("--from", dest="day_from", metavar="YYYY-MM-DD", type=_utc_day,
                   help="re-export the history tables' final days from this one ...")
    s.add_argument("--to", dest="day_to", metavar="YYYY-MM-DD", type=_utc_day,
                   help="... through this one (both, inclusive)")
    s.add_argument("--force", action="store_true",
                   help="with --from/--to: replace a listed file even with fewer rows")
    s.set_defaults(fn=cmd_export)
    s = sub.add_parser("set-aside",
                       help="keep a reporter's rows in a UTC window out of every product; "
                            "list or withdraw such windows (nothing is deleted)")
    ssub = s.add_subparsers(dest="action", required=True)
    x = ssub.add_parser("add", help="set aside [FROM, TO) for one reporter")
    x.add_argument("--scope", required=True, help="codar, hfdl or all")
    x.add_argument("--reporter", required=True, help="reporter_id as stored in the rows")
    x.add_argument("--from", dest="from_", required=True, help="ISO 8601; no zone means UTC")
    x.add_argument("--to", required=True, help="ISO 8601, exclusive; no zone means UTC")
    x.add_argument("--reason", required=True)
    x.add_argument("--by", help="who sets it (default: $SUDO_USER, else the login name)")
    x.add_argument("--dry-run", action="store_true",
                   help="print the row and the arrival and solution rows it would set aside; "
                        "write nothing")
    x.add_argument("--conf", default=DEFAULT_CONF)
    x = ssub.add_parser("list", help="active windows (--all: withdrawn ones too)")
    x.add_argument("--all", action="store_true")
    x.add_argument("--conf", default=DEFAULT_CONF)
    x = ssub.add_parser("withdraw", help="withdraw the window keyed (SCOPE, REPORTER, FROM)")
    x.add_argument("--scope", required=True)
    x.add_argument("--reporter", required=True)
    x.add_argument("--from", dest="from_", required=True)
    x.add_argument("--by", help="who withdraws it (default: $SUDO_USER, else the login name)")
    x.add_argument("--conf", default=DEFAULT_CONF)
    s.set_defaults(fn=cmd_set_aside)
    s = sub.add_parser("chirp",
                       help="pin, veto or unpin a chirp, reject or un-reject one locally, or "
                            "show its history; each records who and why, nothing is deleted")
    csub = s.add_subparsers(dest="action", required=True)
    for name, hlp in (("pin", "hold the chirp established"), ("veto", "hold the chirp rejected"),
                      ("unpin", "clear the pin; the job resumes next run"),
                      ("reject-local", "one reporter refuses the chirp"),
                      ("withdraw-local", "withdraw that refusal"),
                      ("show", "the chirp row and its whole log")):
        x = csub.add_parser(name, help=hlp)
        x.add_argument("--chirp", required=True, help="chirp_id")
        if name != "show":
            x.add_argument("--by", required=True, help="a name from the rules' list of people")
        if name in ("pin", "veto", "reject-local"):
            x.add_argument("--why", required=True)
        if name == "unpin":
            x.add_argument("--why", default="")
        if name in ("reject-local", "withdraw-local"):
            x.add_argument("--reporter", required=True)
        x.add_argument("--conf", default=DEFAULT_CONF)
    s.set_defaults(fn=cmd_chirp)
    return p


def main(argv=None):
    p = build_parser()
    a = p.parse_args(argv)
    if a.verb == "solve":
        # Refuse a flag the chosen source would ignore, rather than ignore it silently.
        if a.no_attribution and not a.from_db:
            p.error("solve: --no-attribution works only with --from-db; "
                    "with --arrivals, leave out --attributions instead")
        if a.attributions and a.from_db:
            p.error("solve: --attributions works only with --arrivals; "
                    "--from-db reads sigmondb.attribution")
    if a.verb == "chirp-state" and a.dry_run != bool(a.out):
        p.error("chirp-state: --dry-run and --out go together")
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
