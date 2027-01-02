"""Per-reporter arrivals from wd30's ClickHouse tables.

Liveness comes from the server's own clock: `last` reads ingested_at, the time
a row reached wd30.  A station's own timestamps (`time`) feed statistics only
(usual gap, active days, hourly counts), because a station with a wrong clock
must not look alive or dead by its own word.

Only `fetch` touches ClickHouse.  `queries` builds SQL from a caller-supplied
`now`, and `parse` turns result tuples into an Activity, so both stay testable
without a database.
"""
from __future__ import annotations

import json
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from statistics import median

SOURCES = ("wspr_noise", "wspr_spots", "ft8", "codar", "hfdl", "status")
# Hourly counts: activity_low reads USUAL_SOURCES; client_quiet's usual-hours
# rule reads ft8, codar and hfdl, whose rows follow the band and the day.
HOURLY_SOURCES = ("wspr_spots", "ft8", "codar", "hfdl")
USUAL_SOURCES = ("wspr_spots", "ft8")

EPOCH = datetime(1970, 1, 1)

BASELINE_DAYS = 7
EXPECT_WINDOW_DAYS = 14
# Arrivals are read this far back, so a long silence still reads as silence
# after the 14-day learning window has forgotten the source.
LAST_WINDOW_DAYS = 30

# source -> (table, reporter column, extra WHERE clause)
_SPEC = {
    "wspr_noise": ("wsprdaemon.noise", "site", ""),
    "wspr_spots": ("wsprdaemon.spots", "rx_sign", ""),
    "ft8": ("psk.spots", "rx_sign", "mode = 'ft8'"),
    "codar": ("sigmondb.capture", "reporter_id", "rate_hz_per_s != 0"),
    "hfdl": ("sigmondb.capture", "reporter_id", "rate_hz_per_s = 0"),
    # A sigmond station's own heartbeat: one row per 5 min, a liveness reading for
    # hosts that run no data client.  Not an HOURLY_SOURCE, and no client_quiet rule.
    "status": ("sigmondb.station_status", "reporter_id", ""),
}
# The column a source's arrivals are read from; ingested_at unless named here.  A
# status row's ingested_at is the time the server inserted it, but received_at is
# the tar's arrival, so a backlog drained late does not fake liveness.
_ARRIVAL_COL = {"status": "received_at"}

# mode -> (its parent source, the mode's test, the rows it is a share of).  A
# mode is one product of a client that has others: it can die while the
# client's total looks healthy.  Band activity moves a mode by the hour, so a
# station is compared with the others on the same day, not with its own past:
# replayed over 10-01..12-16, its own past raised FT4 alarms at every station
# at once and missed most of FST4W's month at 7 %.
# wsprdaemon.spots code 3 is FST4W-120.
MODES = {
    "ft4": ("ft8", "mode = 'ft4'", "mode = 'ft8'"),
    "fst4w": ("wspr_spots", "code = 3", "1"),
}
MODE_WINDOW_H = 24
MODE_MIN_PARENT = 2000      # a reporter with fewer parent rows is no yardstick
MODE_MIN_PEERS = 8

Key = tuple[str, str]

# The drift report (sigmond `smd align --report`) lands one sigmondb.station_drift
# row a day.  The latest row per reporter feeds the drift check; it is not an
# arrival source, so it never counts toward liveness.
DRIFT_TABLE = "sigmondb.station_drift"
DRIFT_WINDOW_DAYS = 30
# A row stamped further ahead than this carries a wrong station clock; it is
# ignored, so it can neither win "latest" nor keep a station looking fresh.
DRIFT_FUTURE_S = 600
STATUS_TABLE = _SPEC["status"][0]

# What the heartbeat says of the station itself (checks._health_findings).
HEALTH_WINDOW_DAYS = 30     # an instrument that worked this recently is expected
TIER_WINDOW_DAYS = 7
GPS_TIERS = ("T4", "T5", "T6")      # time that a GPS clock reaches, by any route
# The instruments judged.  A TS-1 that goes unheard shows in the tier; a KiwiSDR's
# state is never known.
INSTRUMENTS = ("rx888", "gpsdo", "magnetometer")


def status_key(name: str) -> str:
    """The key a station's status rows and its fleet key share: a status row names
    its station as the reporter id (AC0G/B4), the fleet as the designator (AC0G-B4)."""
    return name.upper().replace("/", "-")

# wsprnet delivery of proxied spots (proxy_upload = 1): wd30's wsprnet-forwarder
# posts them, the scraper reads them back into wspr.rx.  A proxied spot that
# reached wd30 over WSPRNET_SETTLE_S ago and is newer than the reporter's last
# spot in wspr.rx is pending: wsprnet should hold it by now.  The forwarder posts
# every 5 min after a 2 min settle, so an hour is far past normal.  Only
# reporters wspr.rx has seen in WSPRNET_RX_WINDOW_DAYS are judged: a merged site
# posts under another name (KPH1 -> KPH), and its own name never appears there.
WSPRNET_SETTLE_S = 3600
WSPRNET_WINDOW_HOURS = 48
WSPRNET_RX_WINDOW_DAYS = 7


@dataclass(frozen=True)
class WsprnetLag:
    rx_last: datetime       # the reporter's newest spot on wsprnet (wspr.rx), naive UTC
    wd_last: datetime       # its newest proxied spot on wd30, naive UTC
    pending: int            # proxied spots past the settle time and still not on wsprnet


@dataclass(frozen=True)
class DriftRow:
    time: datetime              # the station's own clock, naive UTC (display only)
    ingested: datetime | None = None   # the server's clock; freshness reads this
    n_fault: int = 0
    n_drift: int = 0
    faults: tuple = ()          # dicts: kind, subject, detail, fix, key
    reminders: tuple = ()       # dicts: station, key, by, reason, until, fix
    release: str | None = None  # the release the station last aligned to (aligned.json)
    baseline: str = ""          # "blessed" | "candidate" | "none"
    # Schema 2: the station designator the row names, and the reporter ids of the
    # receivers it lists; a schema-1 row leaves both empty.
    station: str = ""
    receivers: tuple = ()
    sender: str = ""            # the upload site ingest filed the row under (server-set)


@dataclass(frozen=True)
class ReceiverRef:
    reporter_id: str
    grid6: str = ""             # may be ""
    radiod_id: str = ""         # e.g. "ac0g-b1-a-status.local"; never published


@dataclass(frozen=True)
class HostReport:
    """The newest drift report of one station (its designator, else its hostname)."""
    station: str                # station_key(row)
    reporter_id: str
    receivers: tuple[ReceiverRef, ...]
    release: str | None
    baseline: str
    n_fault: int
    n_drift: int
    time: datetime              # the station's own clock, naive UTC
    ingested: datetime          # the server's clock, naive UTC
    faults: tuple = ()          # dicts: kind, subject, detail, fix, key
    counts: dict = field(default_factory=dict, compare=False, hash=False)  # {kind: {severity: n}}
    # Schema 2 (2026-12-08): the station's own report.  Empty on a schema-1 row.
    own_report: bool = False    # the row names its station designator
    site_name: str = ""
    role: str = ""              # "full" | "radiod-only" | ""
    rx_grid: str = ""           # the station's own grid6
    hostname: str = ""          # PRIVATE: matches hand-kept info keyed by it; never published
    following: dict = field(default_factory=dict, compare=False, hash=False)
    versions: dict = field(default_factory=dict, compare=False, hash=False)
    instruments: tuple = ()     # dicts: type, model, state, serial, detail (the last two PRIVATE)
    clients: dict = field(default_factory=dict, compare=False, hash=False)
    actions: tuple = ()         # dicts: fix, subjects, count


def station_key(row: dict) -> str:
    """The station a drift report belongs to: its `station` field when set, else
    its hostname.  The one place that choice lives."""
    return row.get("station") or row["hostname"]


@dataclass(frozen=True)
class StatusRow:
    """A station's newest sigmond status row."""
    verdict: str
    reason: str
    received: datetime          # naive UTC, the server's clock


@dataclass(frozen=True)
class DeviceHealth:
    """One instrument type at one station.  Times are naive UTC, the server's clock."""
    first: datetime             # the first status row in the window that lists any device
    last: datetime              # the newest one
    last_ok: datetime | None    # the newest row with a working one of this type
    last_bad: datetime | None   # the newest row that reads fault, bootloader or unlocked
    last_lost: datetime | None  # the newest row that reads absent for one known to exist


@dataclass(frozen=True)
class TierHealth:
    last: datetime              # the newest status row
    last_gps: datetime | None   # the newest row on a GPS_TIERS tier
    gps_share: float            # of the rows of TIER_WINDOW_DAYS
    tier: str                   # the newest row's tier, "" for none


@dataclass(frozen=True)
class UploadHealth:
    """One upload pipeline, over the last day."""
    first: datetime
    last: datetime
    last_clear: datetime | None     # the newest row with nothing waiting to be retried
    waiting: int                    # in the newest row
    new_dead: int                   # dead letters gained over the day


@dataclass
class Health:
    devices: dict[str, DeviceHealth] = field(default_factory=dict)    # type -> health
    tier: TierHealth | None = None
    uploads: dict[str, UploadHealth] = field(default_factory=dict)    # pipeline -> health


@dataclass(frozen=True)
class Activity:
    last_arrival: dict[Key, datetime] = field(default_factory=dict)
    days_active: dict[Key, frozenset[date]] = field(default_factory=dict)
    usual_gap_s: dict[Key, float] = field(default_factory=dict)
    hourly: dict[Key, dict[datetime, int]] = field(default_factory=dict)
    # (mode, reporter) -> (the mode's rows, its parent's rows) over MODE_WINDOW_H
    modes: dict[Key, tuple[int, int]] = field(default_factory=dict)
    drift: dict[str, DriftRow] = field(default_factory=dict)  # reporter_id -> latest row
    hosts: dict[str, HostReport] = field(default_factory=dict)  # station -> newest report
    wsprnet: dict[str, WsprnetLag] = field(default_factory=dict)  # wspr_spots reporter -> lag
    status: dict[str, StatusRow] = field(default_factory=dict)  # status_key -> newest row
    health: dict[str, Health] = field(default_factory=dict)  # status_key -> what it reports


def usual_share(activity: Activity, mode: str) -> float | None:
    """The median over every reporter that runs ``mode`` of its share of the
    parent's rows, or None with too few of them to say."""
    shares = [n / whole for (m, _), (n, whole) in activity.modes.items()
              if m == mode and n > 0 and whole >= MODE_MIN_PARENT]
    return median(shares) if len(shares) >= MODE_MIN_PEERS else None


def _lit(t: datetime) -> str:
    return f"toDateTime('{t:%Y-%m-%d %H:%M:%S}', 'UTC')"


def _naive_utc(t: datetime) -> datetime:
    """clickhouse_connect may return aware datetimes; compare and store naive UTC."""
    if t.tzinfo is not None:
        t = t.astimezone(timezone.utc).replace(tzinfo=None)
    return t


def _where(col: str, now: datetime, days_back: str, extra: str) -> str:
    cond = f"{col} > {_lit(now)} - INTERVAL {days_back}"
    return f"{cond} AND {extra}" if extra else cond


def queries(now: datetime) -> dict[str, str]:
    """name -> SQL: last, days and gap per source, hourly for HOURLY_SOURCES;
    reporter is the first column of each."""
    out: dict[str, str] = {}
    for src, (table, rep, extra) in _SPEC.items():
        # The time clause, one day wider than the arrival window, adds
        # nothing to the answer; it lets ClickHouse prune the monthly partitions.
        prune = f"time > {_lit(now)} - INTERVAL {LAST_WINDOW_DAYS + 1} DAY"
        arrived = _ARRIVAL_COL.get(src, "ingested_at")
        out[f"{src}_last"] = (
            f"SELECT {rep} AS reporter, max({arrived}) FROM {table} "
            f"WHERE {_where(arrived, now, f'{LAST_WINDOW_DAYS} DAY', extra)} "
            f"AND {prune} "
            f"GROUP BY reporter"
        )
        out[f"{src}_days"] = (
            f"SELECT {rep} AS reporter, toDate(time, 'UTC') AS day FROM {table} "
            f"WHERE {_where('time', now, f'{EXPECT_WINDOW_DAYS} DAY', extra)} "
            f"GROUP BY reporter, day"
        )
        out[f"{src}_gap"] = (
            f"SELECT reporter, arrayReduce('quantileExact(0.9)', gaps) FROM ("
            f"SELECT {rep} AS reporter, "
            f"arrayPopFront(arrayDifference(arraySort("
            f"groupUniqArray(toUnixTimestamp(toStartOfMinute(time)))))) AS gaps "
            f"FROM {table} "
            f"WHERE {_where('time', now, f'{BASELINE_DAYS} DAY', extra)} "
            f"GROUP BY reporter) WHERE length(gaps) > 0"
        )
        if src in HOURLY_SOURCES:
            out[f"{src}_hourly"] = (
                f"SELECT {rep} AS reporter, toStartOfHour(time, 'UTC') AS hour, count() "
                f"FROM {table} "
                f"WHERE {_where('time', now, f'{BASELINE_DAYS * 24 + 3} HOUR', extra)} "
                f"GROUP BY reporter, hour"
            )
    for mode, (parent, is_mode, is_whole) in MODES.items():
        table, rep, _ = _SPEC[parent]
        out[f"{mode}_share"] = (
            f"SELECT {rep} AS reporter, countIf({is_mode}), countIf({is_whole}) FROM {table} "
            f"WHERE {_where('time', now, f'{MODE_WINDOW_H} HOUR', '')} "
            f"AND time <= {_lit(now)} GROUP BY reporter"
        )
    future = f"time <= {_lit(now)} + INTERVAL {DRIFT_FUTURE_S} SECOND"
    # Latest by the server's ingested_at, never the station's own `time`.
    out["drift_latest"] = (
        f"SELECT reporter_id AS reporter, time, ingested_at, n_fault, n_drift, "
        f"faults_json, reminders_json, release, baseline, receivers_json, station, sender "
        f"FROM {DRIFT_TABLE} "
        f"WHERE ingested_at > {_lit(now)} - INTERVAL {DRIFT_WINDOW_DAYS} DAY AND {future} "
        f"ORDER BY reporter_id, ingested_at DESC LIMIT 1 BY reporter_id"
    )
    # Keyed as station_key() keys: the designator a schema-2 row names, else the hostname.
    out["drift_hosts"] = (
        f"SELECT if(station != '', station, hostname) AS skey, reporter_id, receivers_json, "
        f"release, baseline, n_fault, n_drift, time, ingested_at, faults_json, counts_json, "
        f"station, site_name, role, following_json, versions_json, instruments_json, "
        f"clients_json, actions_json, host_key, rx_grid, hostname FROM {DRIFT_TABLE} "
        f"WHERE ingested_at > {_lit(now)} - INTERVAL {DRIFT_WINDOW_DAYS} DAY AND {future} "
        f"AND (station != '' OR hostname != '') "
        f"ORDER BY skey, ingested_at DESC LIMIT 1 BY skey"
    )
    # The newest status row per station, by the server's received_at; a row stamped
    # more than DRIFT_FUTURE_S after it arrived carries a wrong station clock and is ignored.
    # Rows of one tar share received_at, so `time DESC` breaks the tie.
    out["status_newest"] = (
        f"SELECT reporter_id AS reporter, verdict, reason, received_at "
        f"FROM {STATUS_TABLE} "
        f"WHERE received_at > {_lit(now)} - INTERVAL {LAST_WINDOW_DAYS} DAY "
        f"AND time <= received_at + INTERVAL {DRIFT_FUTURE_S} SECOND "
        f"ORDER BY reporter_id, received_at DESC, time DESC LIMIT 1 BY reporter_id"
    )
    # The same guard against a wrong station clock; `time` prunes the partitions.
    def status_rows(days: int) -> str:
        return (f"FROM {STATUS_TABLE} "
                f"WHERE received_at > {_lit(now)} - INTERVAL {days} DAY "
                f"AND received_at <= {_lit(now)} "
                f"AND time > {_lit(now)} - INTERVAL {days + 1} DAY "
                f"AND time <= received_at + INTERVAL {DRIFT_FUTURE_S} SECOND")
    state = "JSONExtractString(d, 'state')"
    # "absent" alone says only that the software expects one: a station that never had
    # a magnetometer reads the same.  A serial number, or the station's own word
    # (detail.seen_before, sigmond v4.1), says that it was there.
    known = ("(JSONExtractString(d, 'serial') != '' "
             "OR JSONExtractBool(d, 'detail', 'seen_before'))")
    out["status_devices"] = (
        f"SELECT reporter_id AS reporter, JSONExtractString(d, 'type') AS kind, "
        f"maxOrNullIf(received_at, {state} = 'ok'), "
        f"maxOrNullIf(received_at, {state} IN ('fault', 'bootloader', 'unlocked')), "
        f"maxOrNullIf(received_at, {state} = 'absent' AND {known}) "
        f"FROM (SELECT reporter_id, received_at, "
        f"arrayJoin(JSONExtractArrayRaw(devices_json)) AS d {status_rows(HEALTH_WINDOW_DAYS)}) "
        f"GROUP BY reporter, kind"
    )
    # A row that lists no device (its reader failed) says nothing of them.
    out["status_span"] = (
        f"SELECT reporter_id AS reporter, min(received_at), max(received_at) "
        f"{status_rows(HEALTH_WINDOW_DAYS)} AND JSONLength(devices_json) > 0 GROUP BY reporter"
    )
    tier = "JSONExtractString(timing_json, 'tier')"
    gps = f"{tier} IN ({', '.join(repr(t) for t in GPS_TIERS)})"
    out["status_tier"] = (
        f"SELECT reporter_id AS reporter, max(received_at), maxOrNullIf(received_at, {gps}), "
        f"countIf({gps}) / count(), argMax({tier}, (received_at, time)) "
        f"{status_rows(TIER_WINDOW_DAYS)} GROUP BY reporter"
    )
    wait, dead = ("JSONExtractUInt(p.2, 'deliverable')", "JSONExtractUInt(p.2, 'dead_letters')")
    out["status_uploads"] = (
        f"SELECT reporter_id AS reporter, p.1 AS pipeline, min(received_at), max(received_at), "
        f"maxOrNullIf(received_at, {wait} = 0), argMax({wait}, (received_at, time)), "
        f"greatest(0, toInt64(argMax({dead}, (received_at, time))) "
        f"- toInt64(argMin({dead}, (received_at, time)))) "
        f"FROM (SELECT reporter_id, received_at, time, "
        f"arrayJoin(JSONExtractKeysAndValuesRaw(uploads_json)) AS p {status_rows(1)}) "
        f"WHERE p.1 != '_truncated' GROUP BY reporter, pipeline"
    )
    settled = f"{_lit(now)} - INTERVAL {WSPRNET_SETTLE_S} SECOND"
    recent = f"{_lit(now)} - INTERVAL {WSPRNET_WINDOW_HOURS} HOUR"
    proxied = (f"SELECT DISTINCT rx_sign FROM wsprdaemon.spots WHERE proxy_upload = 1 "
               f"AND ingested_at > {recent} AND time > {recent} - INTERVAL 1 DAY")
    out["wsprnet_lag"] = (
        f"SELECT s.rx_sign AS reporter, r.rx_last, max(s.time), "
        f"countIf(s.time > r.rx_last AND s.ingested_at < {settled}) "
        f"FROM wsprdaemon.spots AS s INNER JOIN ("
        f"SELECT rx_sign, max(time) AS rx_last FROM wspr.rx "
        f"WHERE time > {_lit(now)} - INTERVAL {WSPRNET_RX_WINDOW_DAYS} DAY "
        f"AND rx_sign IN ({proxied}) GROUP BY rx_sign) AS r ON s.rx_sign = r.rx_sign "
        f"WHERE s.proxy_upload = 1 AND s.ingested_at > {recent} "
        f"AND s.time > {recent} - INTERVAL 1 DAY "
        f"GROUP BY reporter, r.rx_last"
    )
    out["drift_future"] = (
        f"SELECT reporter_id AS reporter, count() FROM {DRIFT_TABLE} "
        f"WHERE ingested_at > {_lit(now)} - INTERVAL {DRIFT_WINDOW_DAYS} DAY "
        f"AND time > {_lit(now)} + INTERVAL {DRIFT_FUTURE_S} SECOND GROUP BY reporter"
    )
    return out


def _json_dict(text) -> dict:
    """A JSON object, else {}."""
    try:
        v = json.loads(text) if isinstance(text, str) and text else {}
    except ValueError:
        return {}
    return v if isinstance(v, dict) else {}


def _json_list(text) -> tuple:
    """A JSON list of objects, or () for anything else (a bad row says nothing)."""
    try:
        v = json.loads(text or "[]")
    except (TypeError, ValueError):
        return ()
    return tuple(x for x in v if isinstance(x, dict)) if isinstance(v, list) else ()


def _receivers(text) -> tuple[ReceiverRef, ...]:
    """The receivers a drift report lists, first of each reporter_id; a receiver
    without a reporter_id is skipped."""
    seen: dict[str, ReceiverRef] = {}
    for d in _json_list(text):
        rid = d.get("reporter_id")
        if not isinstance(rid, str) or not rid or rid in seen:
            continue
        seen[rid] = ReceiverRef(rid, str(d.get("grid6") or ""), str(d.get("radiod_id") or ""))
    return tuple(seen.values())


def parse(results: dict[str, list[tuple]], now: datetime | None = None) -> Activity:
    last: dict[Key, datetime] = {}
    days: dict[Key, set[date]] = {}
    gap: dict[Key, float] = {}
    hourly: dict[Key, dict[datetime, int]] = {}
    for src in SOURCES:
        for rep, t in results.get(f"{src}_last", []):
            if t is None:
                continue
            t = _naive_utc(t)
            if t != EPOCH:
                last[(src, rep)] = t
        for rep, d in results.get(f"{src}_days", []):
            days.setdefault((src, rep), set()).add(d)
        for rep, g in results.get(f"{src}_gap", []):
            gap[(src, rep)] = float(g)
        if src in HOURLY_SOURCES:
            for rep, h, n in results.get(f"{src}_hourly", []):
                hourly.setdefault((src, rep), {})[_naive_utc(h)] = int(n)
    modes = {(m, rep): (int(n), int(whole)) for m in MODES
             for rep, n, whole in results.get(f"{m}_share", [])}
    drift: dict[str, DriftRow] = {}
    for rep, t, ing, n_fault, n_drift, faults, reminders, *ver in results.get("drift_latest", []):
        if t is None or ing is None:
            continue
        t, ing = _naive_utc(t), _naive_utc(ing)
        if now is not None and (t - now).total_seconds() > DRIFT_FUTURE_S:
            continue
        rel, base, rj, station, sender = (list(ver) + [None] * 5)[:5]
        drift[rep] = DriftRow(t, ing, int(n_fault), int(n_drift),
                              _json_list(faults), _json_list(reminders),
                              release=rel or None, baseline=base or "",
                              station=station or "", sender=sender or "",
                              receivers=tuple(r.reporter_id for r in _receivers(rj)))
    hosts: dict[str, HostReport] = {}
    machine: dict[str, list[str]] = {}    # host_key -> the keys of its reports
    for host, rep, rj, rel, base, n_fault, n_drift, t, ing, *more in results.get("drift_hosts", []):
        if t is None or ing is None:
            continue
        t, ing = _naive_utc(t), _naive_utc(ing)
        if now is not None and (t - now).total_seconds() > DRIFT_FUTURE_S:
            continue
        (faults, counts, station, site_name, role, following, versions, instruments,
         clients, actions, host_key, rx_grid, hostname) = (list(more) + [None] * 13)[:13]
        key = station_key({"hostname": host, "station": station or ""})
        report = HostReport(key, rep or "", _receivers(rj), rel or None, base or "",
                            int(n_fault), int(n_drift), t, ing,
                            faults=_json_list(faults), counts=_json_dict(counts),
                            own_report=bool(station), site_name=site_name or "",
                            role=role or "", rx_grid=rx_grid or "",
                            hostname=(hostname or "") if station else host,
                            following=_json_dict(following),
                            versions=_json_dict(versions), instruments=_json_list(instruments),
                            clients=_json_dict(clients), actions=_json_list(actions))
        # A station that moved from its hostname key (schema 1) to its designator
        # (schema 2) leaves an older report under the hostname; the newer one wins.
        # Only that transition collapses: two machines cloned from one image share
        # a host_key, and two reports of one schema never hide each other.
        if host_key:
            other = next((k for k in machine.get(host_key, ())
                          if k != key and k in hosts
                          and hosts[k].own_report != report.own_report), None)
            if other is not None:
                keep, drop = (other, key) if hosts[other].ingested >= ing else (key, other)
                print("sources: one machine (host_key) filed under %s and %s; showing %s"
                      % (drop, keep, keep), file=sys.stderr, flush=True)
                if keep == other:
                    continue
                del hosts[other]
            machine.setdefault(host_key, []).append(key)
        hosts[key] = report
    wsprnet: dict[str, WsprnetLag] = {}
    for rep, rx_last, wd_last, pending in results.get("wsprnet_lag", []):
        if rx_last is None or wd_last is None:
            continue
        wsprnet[rep] = WsprnetLag(_naive_utc(rx_last), _naive_utc(wd_last), int(pending))
    status: dict[str, StatusRow] = {}
    for rep, verdict, reason, received in results.get("status_newest", []):
        if received is None or not rep:
            continue
        status[status_key(rep)] = StatusRow(str(verdict or ""), str(reason or ""),
                                            _naive_utc(received))
    return Activity(
        health=_health(results),
        drift=drift,
        hosts=hosts,
        last_arrival=last,
        days_active={k: frozenset(v) for k, v in days.items()},
        usual_gap_s=gap,
        hourly=hourly,
        wsprnet=wsprnet,
        modes=modes,
        status=status,
    )


def _opt(t: datetime | None) -> datetime | None:
    return None if t is None else _naive_utc(t)


def _health(results: dict) -> dict[str, Health]:
    out: dict[str, Health] = {}
    spans = {status_key(rep): (_naive_utc(a), _naive_utc(b))
             for rep, a, b in results.get("status_span", []) if rep}
    for rep, kind, ok, bad, lost in results.get("status_devices", []):
        key = status_key(rep or "")
        if kind in INSTRUMENTS and key in spans:
            out.setdefault(key, Health()).devices[kind] = DeviceHealth(
                *spans[key], _opt(ok), _opt(bad), _opt(lost))
    for rep, last, last_gps, share, tier in results.get("status_tier", []):
        if rep:
            out.setdefault(status_key(rep), Health()).tier = TierHealth(
                _naive_utc(last), _opt(last_gps), float(share), str(tier or ""))
    for rep, pipe, first, last, clear, waiting, dead in results.get("status_uploads", []):
        if rep and pipe:
            out.setdefault(status_key(rep), Health()).uploads[pipe] = UploadHealth(
                _naive_utc(first), _naive_utc(last), _opt(clear), int(waiting), int(dead))
    return out


def fetch(client, now: datetime) -> Activity:
    """Run every query on `client` (clickhouse_connect) and parse the rows."""
    results = {name: client.query(sql).result_rows for name, sql in queries(now).items()}
    for rep, n in results.get("drift_future", []):
        print("sources: ignoring %d drift row(s) of %s stamped over %d s ahead"
              % (n, rep, DRIFT_FUTURE_S), file=sys.stderr, flush=True)
    return parse(results, now)
