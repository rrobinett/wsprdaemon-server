"""sigmondb_public.meteor_spot: meteor-scatter spots from PSK Reporter, for the Ionosphere
page's meteor layer.

SOURCE.  wd30's pskreporter.rx, worldwide PSK Reporter spots (about 1.4 M rows an hour).  The
  query keeps the meteor-scatter modes (MODES): MSK144, FSK441, JT6M, JTMS and FSK315.  Q65
  stays out: it also carries EME and tropo.  So does ISCAT: operators use it for other
  scatter too.  On 2026-12-01 the last 30 days held 41,036 MSK144, 119 FSK441, 83 JT6M,
  48 JTMS and 1 FSK315 spot (and 1 ISCAT-B).  The query filters on time first and reads only
  those modes.  The table orders by locator, not time, so ClickHouse prunes by each part's
  time range: 24 h took about 0.1 s on wd30.

ONE ROW PER SPOT.  The same spot reported twice (same time, transmitter, receiver and
  frequency) counts once, the row with the higher SNR kept.  Callsigns serve only as that
  dedupe key and never leave the query; the endpoint positions reach Python only to compute
  the midpoint.  A row carries the path's great-circle midpoint (where a meteor trail would
  reflect it), rounded to 0.1 degree, the path length and the band.

DROPPED, and counted in the run's log line:
  no_locator  an end without a locator: PSK Reporter then gives (0, 0) and distance 0.
  no_freq     frequency 0 (band -1).
  too_near    distance under MIN_DISTANCE_KM (300).  So short a contact more likely went by
              line of sight or tropo than by a meteor trail.
  too_far     distance over MAX_DISTANCE_KM (2,400).  Meteor scatter reaches about 2,300 km;
              a longer MSK144 path came by other propagation or from a bad locator.

BAND.  pskreporter.rx keeps band as an Int16, the band's lower edge in whole MHz: 50 for 6 m,
  144 for 2 m, 222 for 1.25 m.  The table carries it as that number in a string ('50', '144').

THE RUN.  Part of cli publish (sigmondb-publish.timer, hourly), after the other tables, under
  the same lock.  It rebuilds the completed hours of the previous and current UTC day
  (LOOKBACK_H, as ionosphere_hourly; late spots land on the next run) and swaps each day in
  whole with publish.replace_days: a stage table, then ALTER TABLE ... REPLACE PARTITION.
  Days outside the window stay as they were; days past the retention (365) go.  A backfill
  starts the window earlier: cli publish --meteor-from rebuilds meteor_spot alone from that
  day, --history-from every history table (meteor_spot from the earlier of the two).
  Unlike publish.HISTORY_TABLES, the table dates its rows by `time` (DateTime), not hour_utc;
  the daily Parquet export (export.py, JOB_TABLES) writes each day 25 h after it ends.
"""
from sigmondb import publish
from sigmondb.paths import gc_midpoint

TABLE = "meteor_spot"
DATABASE = publish.DATABASE
SCHEMA = publish.SCHEMAS[TABLE]
MODES = ("MSK144", "FSK441", "JT6M", "JTMS", "FSK315")
MIN_DISTANCE_KM = 300
MAX_DISTANCE_KM = 2400
LOOKBACK_H = 24
SOURCE = "pskreporter"

COLUMNS = ("t", "mode", "band", "freq_hz", "tx_lat", "tx_lon", "rx_lat", "rx_lon",
           "distance_km", "snr", "located")
# {since:UInt32} and {until:UInt32}: unix seconds, [since, until).  Time first, then mode.
QUERY = (
    "/* meteor:spots */ SELECT toUInt32(time) AS t, toString(mode) AS mode, "
    "toString(band) AS band, frequency, tx_lat, tx_lon, rx_lat, rx_lon, distance, snr, "
    "(tx_loc != '' AND rx_loc != '') AS located FROM pskreporter.rx "
    "WHERE time >= toDateTime({since:UInt32}) AND time < toDateTime({until:UInt32}) "
    "AND mode IN (" + ", ".join("'%s'" % m for m in MODES) + ") "
    "ORDER BY time, tx_sign, rx_sign, frequency, snr DESC "
    "LIMIT 1 BY time, tx_sign, rx_sign, frequency")


def window(now, since=None):
    """The completed hours a run rebuilds (publish.history_window over LOOKBACK_H)."""
    return publish.history_window(now, LOOKBACK_H, since)


def read_spots(client, win):
    """The QUERY's rows over the window, as dicts keyed by COLUMNS."""
    params = {"since": int(win["since"]), "until": int(win["until"])}
    return [dict(zip(COLUMNS, r)) for r in client.query(QUERY, parameters=params).result_rows]


def _deg01(x):
    return round(float(x), 1)


def midpoint(tx_lat, tx_lon, rx_lat, rx_lon):
    """The great-circle midpoint rounded to 0.1 degree, longitude in [-180, 180)."""
    lat, lon = gc_midpoint(tx_lat, tx_lon, rx_lat, rx_lon)
    lat, lon = _deg01(lat), _deg01(lon)
    return lat, (-180.0 if lon >= 180.0 else lon)


def build_rows(spots, built_at):
    """(rows, dropped) from read_spots() rows; dropped counts by reason (module docstring)."""
    rows, dropped = [], {"no_locator": 0, "no_freq": 0, "too_near": 0,
                                "too_far": 0}
    for s in spots:
        if not s["located"]:
            dropped["no_locator"] += 1
        elif not s["freq_hz"]:
            dropped["no_freq"] += 1
        elif s["distance_km"] < MIN_DISTANCE_KM:
            dropped["too_near"] += 1
        elif s["distance_km"] > MAX_DISTANCE_KM:
            dropped["too_far"] += 1
        else:
            lat, lon = midpoint(s["tx_lat"], s["tx_lon"], s["rx_lat"], s["rx_lon"])
            rows.append({"time": int(s["t"]), "mode": s["mode"], "band": s["band"],
                         "freq_hz": int(s["freq_hz"]), "mid_lat": lat, "mid_lon": lon,
                         "distance_km": int(s["distance_km"]), "snr": int(s["snr"]),
                         "source": SOURCE, "built_at_utc": int(built_at)})
    return rows, dropped


def run(client, hosts, user, password, win, built_at, retention_days=None, timeout=30.0,
        urlopen=None, out=print):
    """Read the window's spots once and replace its days on every host.  Returns the host
    failures as (host, table, message).  A failed read logs one line and writes nothing
    anywhere, as a failed aggregate does in publish.read_source: the hosts keep their days."""
    retention_days = publish.HISTORY_RETENTION_DAYS if retention_days is None \
        else retention_days
    try:
        spots = read_spots(client, win)
    except Exception as e:
        msg = "read FAILED, not published this run: %s: %s" % (type(e).__name__, e)
        out("%s: %s" % (TABLE, msg))
        return []
    rows, dropped = build_rows(spots, built_at)
    out("%s: %d spot(s) kept of %d; dropped %s" % (
        TABLE, len(rows), len(spots), ", ".join("%s %d" % kv for kv in dropped.items())))
    fails = []
    for host in hosts:
        ch = publish.ChHttp(host, user, password, timeout=timeout, urlopen=urlopen)
        try:
            n = publish.replace_days(ch, TABLE, rows, win["days"], retention_days=retention_days,
                                     now=built_at, schema=SCHEMA, database=DATABASE)
            out("%s %s: %d rows" % (host, TABLE, n))
        except Exception as e:
            msg = ch.scrub(str(e) if isinstance(e, publish.PublishError)
                           else "%s: %s" % (type(e).__name__, e))
            fails.append((host, TABLE, msg))
            out("%s %s: FAILED: %s" % (host, TABLE, msg))
    return fails
