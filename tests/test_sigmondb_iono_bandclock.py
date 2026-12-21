"""sigmondb band clocks (sigmondb/iono_bandclock.py): per hour, region, band and source, the
paths a band carried over the region, their SNR against each path's own usual, and WSPR's proof
of listening.  The SQL runs in embedded ClickHouse (chdb) against tables made like wd30's, with
the fixtures of test_sigmondb_iono_cells; without chdb those tests skip.

The rule these tests guard above all: a blank is not closed.  A band-hour says "listened, heard
nothing" (state -1) only from WSPR, only with proof of listening, only with enough misses from
enough stations, and never with a single path heard."""
import json
import os
import random
import re
import sys

import pytest

np = pytest.importorskip("numpy")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests"))
from sigmondb import iono_bandclock as bc, iono_cells as ic, publish  # noqa: E402
import test_sigmondb_iono_cells as tc  # noqa: E402

DAY, H, D, NOW = tc.DAY, tc.H, tc.D, tc.NOW
# Eastern North America (25-50N, 90-65W): a pair whose bounce falls there, ~1,570 km
ENA_TX, ENA_RX = (38.0, -88.0), (38.0, -70.0)


# --- regions ----------------------------------------------------------------------------------

def test_regions_are_whole_cells_named_and_disjoint():
    ids = [r[0] for r in bc.REGIONS]
    assert len(ids) == len(set(ids)) == 13
    for rid, name, s, n, w, e in bc.REGIONS:
        assert re.fullmatch(r"[a-z]+", rid) and name and name[0].isupper()
        assert all(v % ic.CELL_DEG == 0 for v in (s, n, w, e)) and s < n and w < e
        assert -90 <= s and n <= 90 and -180 <= w and e <= 180
    reg = bc.region_of_cells()
    sizes = [int((reg == k).sum()) for k in range(1, len(bc.REGIONS) + 1)]
    want = [(n - s) * (e - w) // 25 for _, _, s, n, w, e in bc.REGIONS]
    assert sizes == want           # every cell of a box is its own; none shared (else raises)
    assert bc.REGIONS[3][0] == "ena" and reg[ic.cell_of(*ENA_TX)] == 4


def test_region_sql_agrees_with_the_cells():
    chdb_session = pytest.importorskip("chdb.session")
    s = chdb_session.Session()
    rnd = random.Random(7)
    pts = [(rnd.uniform(-89.9, 89.9), rnd.uniform(-179.9, 179.9)) for _ in range(3000)]
    # and the edges of every box
    for _, _, so, n, w, e in bc.REGIONS:
        pts += [(so, w), (n - 1e-4, e - 1e-4), (n, w), (so, e)]
    vals = ", ".join("(%d, %r, %r)" % (k, la, lo) for k, (la, lo) in enumerate(pts))
    got = str(s.query("SELECT k, %s FROM (SELECT * FROM VALUES('k UInt32, la Float64, lo "
                      "Float64', %s)) ORDER BY k" % (bc._region_sql("la", "lo"), vals),
                      "TSV")).split()
    got = [int(x) for x in got[1::2]]
    reg = bc.region_of_cells()
    # longitude 180 is -180: in no box (a cell index would wrap it to the first column)
    want = [int(reg[ic.cell_of(la, lo)]) if lo < 180 else 0 for la, lo in pts]
    assert got == want


# --- the rule: a blank is not closed --------------------------------------------------------

PROOF = dict(heard=0, missed=30, missed_tx=3, missed_rx=3)


def _st(source="wspr", paths=0, es_paths=0, tx=0, rx=0, **kw):
    a = dict(PROOF, **kw)
    return bc.state_of(source, paths, es_paths, tx, rx, a["heard"], a["missed"],
                       a["missed_tx"], a["missed_rx"])


def test_closed_needs_wspr_proof_enough_misses_and_stations_and_silence():
    assert _st() == -1
    # each condition, taken away alone, leaves "no evidence", never "closed"
    assert _st(missed=29) == 0
    assert _st(missed_tx=2) == 0
    assert _st(missed_rx=2) == 0
    assert _st(heard=1) == 0                  # one listener heard the band
    assert _st(paths=1, tx=1, rx=1) == 0      # one path heard over the region: not open, not shut
    assert _st(es_paths=1) == 0               # a held-back (sporadic E) path counts as heard
    assert _st(source="psk") == 0             # PSK Reporter records no listening
    assert _st(missed=0, missed_tx=0, missed_rx=0) == 0    # silence without proof: a blank


def test_the_thresholds_not_the_data_hold_closed_back(monkeypatch):
    assert _st(missed=29) == 0
    monkeypatch.setattr(bc, "CLOSED_MIN_MISSES", 29)
    assert _st(missed=29) == -1
    monkeypatch.setattr(bc, "CLOSED_MIN_ENDS", 2)
    assert _st(missed_tx=2, missed_rx=2) == -1


def test_open_needs_two_transmitters_and_two_receivers():
    assert _st(paths=2, tx=2, rx=2) == 1
    assert _st(paths=50, tx=1, rx=9) == 0     # one station, however many paths
    assert _st(paths=50, tx=9, rx=1) == 0
    assert _st(source="psk", paths=2, tx=2, rx=2) == 1


def _pair(d_km=None, tx=1, rx=2, n_hit=0, n_noise=1, n_spot=0, khz=28126, tx_ll=ENA_TX,
          rx_ll=ENA_RX):
    if d_km is not None:            # along the 38N parallel from ENA_TX
        rx_ll = (38.0, -88.0 + d_km / (111.195 * np.cos(np.radians(38.0))))
    return (tx_ll[0], tx_ll[1], rx_ll[0], rx_ll[1], khz, n_hit, n_noise, n_spot, tx, rx)


def _pairs(*rows):
    return np.array(list(rows), dtype=ic.MISS_DTYPE)


def test_listening_takes_the_ceilings_proof_and_one_hop_pairs():
    e = bc.region_of_cells()[ic.cell_of(*ENA_TX)]
    li = bc.listening(_pairs(
        _pair(tx=1, rx=10, n_noise=1),               # missed, noise proof
        _pair(tx=2, rx=11, n_noise=0, n_spot=3),     # missed, spot proof
        _pair(tx=3, rx=12, n_noise=0, n_spot=2),     # no proof: not a listener
        _pair(tx=4, rx=13, n_hit=2, n_noise=0),      # heard
        _pair(d_km=900.0, tx=5, rx=14),              # under 1,000 km
        _pair(d_km=3600.0, tx=6, rx=15),             # two hops
        _pair(tx=7, rx=16, tx_ll=(0.0, -30.0), rx_ll=(0.0, -14.0)),   # bounce in no region
        _pair(tx=8, rx=17, khz=14097)))              # another band
    assert set(li) == {(e, 28), (e, 14)}
    listened, heard, lrx, mtx, mrx = li[(e, 28)]
    assert (listened, heard, lrx, mtx, mrx) == (3, 1, 3, {1, 2}, {10, 11})
    assert bc.listening(_pairs()) == {}


def _proven_silence(n=30, ends=3, n_noise=1, n_spot=0):
    return _pairs(*[_pair(tx=k % ends, rx=100 + k % ends, n_noise=n_noise, n_spot=n_spot)
                    for k in range(n)])


def test_rows_closed_from_proof_and_a_blank_without_it():
    h = DAY + 4 * H
    e = bc.region_of_cells()[ic.cell_of(*ENA_TX)]
    (row,) = bc.rows_for("wspr", [h], {}, {}, {h: bc.listening(_proven_silence())}, NOW)
    assert (row["region"], row["band"], row["state"], row["paths"]) == ("ena", 28, -1, 0)
    assert (row["listened"], row["heard"], row["missed"], row["listen_rx"]) == (30, 0, 30, 3)
    # the same silence without proof: no row at all, so the page draws nothing (no evidence)
    assert bc.rows_for("wspr", [h], {}, {}, {h: bc.listening(
        _proven_silence(n_noise=0, n_spot=2))}, NOW) == []
    # two stations' silence is not enough
    (row,) = bc.rows_for("wspr", [h], {}, {}, {h: bc.listening(_proven_silence(ends=2))}, NOW)
    assert row["state"] == 0
    # one path heard over the region that hour lifts "closed", though it does not open the band
    one = {(h, e, 28): (1, 0, 1, 1, -24.0, 0, None)}
    (row,) = bc.rows_for("wspr", [h], one, {}, {h: bc.listening(_proven_silence())}, NOW)
    assert row["state"] == 0 and row["paths"] == 1
    # PSK Reporter rows never close, whatever listening is passed
    (row,) = bc.rows_for("psk", [h], {}, {}, {h: bc.listening(_proven_silence())}, NOW)
    assert row["state"] == 0


def test_anomaly_needs_three_paths_with_a_baseline():
    h = DAY + 4 * H
    e = 4
    for ap, want in ((2, None), (3, -7.5)):
        (row,) = bc.rows_for("psk", [h], {(h, e, 14): (9, 0, 3, 3, -12.0, ap, -7.5)},
                             {}, {}, NOW)
        assert row["anom_db"] == want and row["snr_med"] == -12.0 and row["state"] == 1
    (row,) = bc.rows_for("wspr", [h], {(h, e, 14): (9, 0, 3, 3, -20.0, 5, -1.0)},
                         {(h, e, 14): (4, 0, 2, 2, None, 4, -3.0)}, {}, NOW)
    assert row["level_anom_db"] == -3.0 and row["level_paths"] == 4


def test_chunks_and_the_window():
    hs = [DAY + k * H for k in range(27)]
    assert [len(c) for c in bc.chunks(hs)] == [6, 6, 6, 6, 3]
    assert bc.chunks([DAY, DAY + 2 * H, DAY + 9 * H]) == [[DAY, DAY + 2 * H], [DAY + 9 * H]]
    sql = bc.clock_sql("wspr", DAY, DAY + 6 * H)
    assert "time >= toDateTime(%d) AND time < toDateTime(%d)" % (DAY - 23 * H, DAY + 6 * H) in sql
    assert "RANGE BETWEEN 82800 PRECEDING AND CURRENT ROW" in sql
    assert "WHERE h >= %d AND h < %d" % (DAY, DAY + 6 * H) in sql


# --- the contract ---------------------------------------------------------------------------

def test_the_table_carries_the_contract_and_nothing_that_identifies():
    cols = [c for c, _ in publish.SCHEMAS[bc.TABLE]]
    assert cols == ["hour_utc", "source", "region", "band", "state", "paths", "es_paths", "tx",
                    "rx", "snr_med", "anom_db", "anom_paths", "level_anom_db", "level_paths",
                    "listened", "heard", "missed", "listen_rx", "built_at_utc",
                    "usual_paths", "usual_share"]
    # the columns added later sit last, in the order migrate adds them
    assert cols[-2:] == list(ic.ADDED_COLUMNS[bc.TABLE])
    assert not re.search(r"sign|call|loc|tx_|rx_|grid|lat|lon", " ".join(cols))
    assert bc.TABLE not in publish.ALL_TABLES and ic.CLOCK_TABLE == bc.TABLE
    ddl = publish._history_create_sql(bc.TABLE, bc.TABLE, publish.SCHEMAS[bc.TABLE])
    assert "PARTITION BY toDate(hour_utc) ORDER BY (source, region, hour_utc, band)" in ddl
    (row,) = bc.rows_for("wspr", [DAY], {(DAY, 4, 14): (3, 0, 2, 2, -20.0, 3, -1.0)}, {}, {},
                         NOW)
    assert list(row) == cols
    # what the queries return: hour, region index, band and aggregates; the locators and signs
    # stay inside, hashed
    for sql in (bc.clock_sql("psk", DAY, DAY + H), bc.clock_sql("wspr", DAY, DAY + H),
                bc.level_sql(DAY, DAY + H), bc.usual_sql("psk", DAY, DAY + H),
                bc.usual_sql("wspr", DAY, DAY + H)):
        outer = sql.split(" FROM ")[0]
        assert re.search(r"SELECT (h|hh), reg, b, count", outer) and not re.search(
            r"sign|_loc|lat|lon", outer)
        assert sql.count(" FROM ") == 4 and "FINAL" not in sql    # one table read
    assert "FROM pskreporter.rx WHERE time >= " in bc.clock_sql("psk", DAY, DAY + H)
    assert "mode IN ('FT8', 'FT4', 'JS8', 'CW', 'WSPR')" in bc.clock_sql("psk", DAY, DAY + H)
    assert "FROM wspr.rx WHERE time >= " in bc.clock_sql("wspr", DAY, DAY + H)
    assert "FROM wsprdaemon.spots WHERE time >= " in bc.level_sql(DAY, DAY + H)


# --- the SQL, in embedded ClickHouse ------------------------------------------------------

def _wspr(t, snr, tx="K1AA", rx="W8BB", tx_ll=ENA_TX, rx_ll=ENA_RX, tx_loc="EM78",
          rx_loc="FM28", freq=14097050):
    tc._ID[0] += 1
    return ("(%d, '%s', 14, '%s', %s, %s, '%s', '%s', %s, %s, '%s', 0, 0, 0, %d, 23, %d, 0, "
            "'v', 0)" % (tc._ID[0], tc._ts(t), rx, rx_ll[0], rx_ll[1], rx_loc, tx, tx_ll[0],
                         tx_ll[1], tx_loc, freq, snr))


def _psk(t, snr, mode="FT8", tx="K1AA", rx="W8BB", tx_ll=ENA_TX, rx_ll=ENA_RX,
         tx_loc="EM78", rx_loc="FM28", freq=14075500):
    return ("('%s', 14, '%s', '%s', %s, %s, '%s', '%s', %s, %s, '%s', 0, 0, 0, %d, %d, 'v')"
            % (tc._ts(t), mode, rx, rx_ll[0], rx_ll[1], rx_loc, tx, tx_ll[0], tx_ll[1],
               tx_loc, freq, snr))


def _wd(t, snr, noise, tx="K1AA", rx="W8BB", freq=14097050):
    return ("('%s', 14, '%s', 'FM28', '%s', 'EM78', %d, %d, 'KIWI_0', %s, %s, %s, %s, 23, %r)"
            % (tc._ts(t), rx, tx, freq, snr, ENA_RX[0], ENA_RX[1], ENA_TX[0], ENA_TX[1],
               noise))


WD_COLS = ("(time, band, rx_sign, rx_loc, tx_sign, tx_loc, frequency, snr, rx_id, rx_lat, "
           "rx_lon, tx_lat, tx_lon, power, rms_noise)")


def test_chdb_clock_paths_es_and_the_anomaly_against_the_path_s_own_usual():
    s = tc._chdb()
    src = tc._ChdbSrc(s)
    h0 = DAY + 2 * H
    rows = []
    # one path, heard -10 dB at 02, 03, 04Z, then -22 dB at 05Z: 12 dB under its usual
    for k, snr in enumerate((-10, -10, -10, -22)):
        rows += [_wspr(h0 + k * H + 120, snr), _wspr(h0 + k * H + 240, snr)]
    t = h0 + 3 * H + 360
    rows += [
        _wspr(t, -5, tx="K2CC", tx_loc="EM60", tx_ll=(32.0, -85.0), rx="W1DD", rx_loc="FN44",
              rx_ll=(44.0, -72.0)),                             # a second path, no baseline yet
        _wspr(t, -15, tx="K3EE", tx_loc="EM79", freq=28126100),  # 10 m at 1,570 km: sporadic E?
        _wspr(t, -1, tx="K4FF", tx_loc="EM48", rx_ll=(38.5, -87.0), rx_loc="EM58"),  # 90 km
        _wspr(t, -1, tx="DL1GG", tx_loc="JO50", tx_ll=(50.0, 10.0)),   # ~6,900 km: two hops
        _wspr(t, -1, tx="K5HH", tx_loc="DM79", tx_ll=(39.0, -105.0), rx_ll=(39.0, -89.0),
              rx_loc="EM59"),                                    # bounce at -97: Central NA
    ]
    s.query("INSERT INTO wspr.rx VALUES " + ", ".join(rows))
    c = bc.read_clock(src, bc.clock_sql("wspr", h0, h0 + 4 * H), range(h0, h0 + 4 * H, H))
    ena, cna = 4, 3
    assert c[(h0, ena, 14)] == (1, 0, 1, 1, -10.0, 0, None)       # one hour: no baseline
    assert c[(h0 + 2 * H, ena, 14)][5:] == (1, 0.0)                # three hours: 0 dB
    paths, es, tx, rx, snr, ap, anom = c[(h0 + 3 * H, ena, 14)]
    assert (paths, tx, rx, ap, anom) == (2, 2, 2, 1, -12.0)
    assert snr in (-22.0, -5.0, -13.5)                             # the raw median of two
    assert c[(h0 + 3 * H, ena, 28)][:2] == (0, 1)                  # 10 m short: es_paths only
    assert c[(h0 + 3 * H, cna, 14)][0] == 1
    assert set(k[1] for k in c) == {ena, cna}                      # short and two-hop: nowhere
    # the window reaches back 23 hours, no further: a path heard yesterday at 04Z (24 h before
    # 04Z today) is outside the window
    s.query("INSERT INTO wspr.rx VALUES " + ", ".join(
        _wspr(h0 + k * H + 120 - D, -40) for k in range(2, 4)))
    c2 = bc.read_clock(src, bc.clock_sql("wspr", h0, h0 + 4 * H), [h0 + 3 * H])
    assert c2[(h0 + 3 * H, ena, 14)][6] == -12.0                   # 03Z yesterday: outside


def _usual_fixture(s):
    """Four ENA 20 m paths and one 10 m short path, around 05Z (h5):
    A heard 02-04Z, not at 05Z: usual at 05Z, unheard;  B heard 02-05Z: usual, heard;
    C heard only at 05Z: not usual;  D heard 24, 23 and 22 hours before 05Z: two hours inside
    the window, not usual;  E on 10 m at 1,570 km, 02-05Z: possible sporadic E, never usual."""
    h0, h5 = DAY + 2 * H, DAY + 5 * H
    rows = []
    for k in range(3):
        rows.append(_wspr(h0 + k * H + 120, -10))                                   # A
    for k in range(4):
        rows.append(_wspr(h0 + k * H + 240, -12, tx="K2CC", tx_loc="EM60",
                          tx_ll=(32.0, -85.0), rx="W1DD", rx_loc="FN44",
                          rx_ll=(44.0, -72.0)))                                      # B
        rows.append(_wspr(h0 + k * H + 360, -15, tx="K3EE", tx_loc="EM79",
                          freq=28126100))                                            # E
    rows.append(_wspr(h5 + 480, -8, tx="K4FF", tx_loc="EM66", tx_ll=(36.0, -86.0)))  # C
    for k in (24, 23, 22):
        rows.append(_wspr(h5 - k * H + 600, -9, tx="K6GG", tx_loc="EM67",
                          tx_ll=(37.0, -86.0)))                                      # D
    s.query("INSERT INTO wspr.rx VALUES " + ", ".join(rows))
    return h0, h5


def test_chdb_usual_paths_count_the_unheard_and_agree_with_the_anomaly_s_paths():
    s = tc._chdb()
    src = tc._ChdbSrc(s)
    h0, h5 = _usual_fixture(s)
    ena = 4
    u = bc.read_usual(src, bc.usual_sql("wspr", h0, h5 + H), range(h0, h5 + H, H))
    assert u[(h5, ena, 14)] == (2, 1)            # A and B usual; only B heard at 05Z
    assert u[(h5 - H, ena, 14)] == (3, 2)        # 04Z: A and B heard; D still has three hours
    assert u[(h0, ena, 14)] == (1, 0)            # 02Z: only D has three hours, unheard
    assert not [k for k in u if k[2] == 28]      # sporadic E: never usual
    # the heard usual paths are exactly the paths behind the anomaly, hour by hour
    c = bc.read_clock(src, bc.clock_sql("wspr", h0, h5 + H), range(h0, h5 + H, H))
    for k, (usual, heard) in u.items():
        assert heard == c[k][5], k
    # into the rows: the share, and no row from usual paths alone
    rows = {r["band"]: r for r in bc.rows_for("wspr", [h5], c, {}, {}, NOW, u)}
    assert (rows[14]["usual_paths"], rows[14]["usual_share"], rows[14]["anom_paths"]) == (2, 0.5, 1)
    assert (rows[28]["usual_paths"], rows[28]["usual_share"]) == (0, None)    # E: es only
    assert bc.rows_for("wspr", [h5], {}, {}, {}, NOW, u) == []
    rows = {r["band"]: r for r in bc.rows_for("wspr", [h5], c, {}, {}, NOW, {})}
    assert (rows[14]["usual_paths"], rows[14]["usual_share"]) == (0, None)


def test_mutation_the_threshold_and_the_window_not_the_data_set_the_usual_paths(monkeypatch):
    """Lower the hours a path needs, or widen the window by one hour, and the same rows count
    as usual: C (one hour) and D (two hours inside, one just outside) were held back by the
    rule, not missing from the data."""
    s = tc._chdb()
    src = tc._ChdbSrc(s)
    h0, h5 = _usual_fixture(s)
    q = lambda: bc.read_usual(src, bc.usual_sql("wspr", h5, h5 + H), [h5])[(h5, 4, 14)]  # noqa
    assert q() == (2, 1)
    monkeypatch.setattr(bc, "ANOM_MIN_HOURS", 1)
    assert q() == (4, 2)                         # + C (heard now) + D (two hours)
    monkeypatch.setattr(bc, "ANOM_MIN_HOURS", 3)
    monkeypatch.setattr(bc, "BASE_H", 25)
    assert q() == (3, 1)                         # + D: its third hour falls inside 25 h


def test_chdb_psk_raw_snr_from_ft8_only_and_modes_kept_apart():
    s = tc._chdb()
    src = tc._ChdbSrc(s)
    h0 = DAY + 2 * H
    rows = []
    for k in range(4):
        rows.append(_psk(h0 + k * H + 30, -5 if k < 3 else -17))                     # FT8
        rows.append(_psk(h0 + k * H + 40, 25 if k < 3 else 13, mode="CW",
                         freq=14030000))                                             # CW
    s.query("INSERT INTO pskreporter.rx VALUES " + ", ".join(rows))
    c = bc.read_clock(src, bc.clock_sql("psk", h0, h0 + 4 * H), [h0 + 3 * H])
    paths, es, tx, rx, snr, ap, anom = c[(h0 + 3 * H, 4, 14)]
    # two paths (FT8, CW); the raw median from FT8 alone; each mode against its own usual
    assert (paths, tx, rx, snr, ap, anom) == (2, 1, 1, -17.0, 2, -12.0)


def test_chdb_level_adds_the_receiver_s_noise():
    s = tc._chdb()
    src = tc._ChdbSrc(s)
    h0 = DAY + 2 * H
    rows = []
    # SNR falls 6 dB in the last hour only because the noise rose 6 dB: the level holds
    for k in range(4):
        rows.append(_wd(h0 + k * H + 120, -10 if k < 3 else -16, -150.0 if k < 3 else -144.0))
    rows.append(_wd(h0 + 3 * H + 240, -10, 0.0, tx="K9ZZ"))      # no noise figure: left out
    s.query("INSERT INTO wsprdaemon.spots %s VALUES %s" % (WD_COLS, ", ".join(rows)))
    lv = bc.read_clock(src, bc.level_sql(h0, h0 + 4 * H), [h0 + 3 * H])
    assert lv[(h0 + 3 * H, 4, 14)][0] == 1 and lv[(h0 + 3 * H, 4, 14)][5:] == (1, 0.0)
    c = bc.read_clock(src, bc.clock_sql("wspr", h0, h0 + 4 * H), [h0 + 3 * H])
    assert c == {}                     # wsprdaemon's own spots feed the level only


def test_chdb_run_creates_the_table_writes_keeps_and_a_dry_run_writes_nothing(monkeypatch):
    s = tc._chdb()
    ch = tc._ChdbCh(s)
    monkeypatch.setattr(publish, "ChHttp", lambda *a, **k: ch)
    src = tc._ChdbSrc(s)
    q = lambda sql: str(s.query(sql, "TSV")).strip()   # noqa: E731
    h4 = DAY + 4 * H
    s.query("INSERT INTO wspr.rx VALUES " + ", ".join([
        _wspr(h4 + 120, -10), _wspr(h4 + 120, -12, tx="K2CC", rx="W1DD", tx_loc="EM60",
                                     rx_loc="FN44", tx_ll=(32.0, -85.0), rx_ll=(44.0, -72.0))]))
    s.query("INSERT INTO pskreporter.rx VALUES " + _psk(h4 + 30, -5))
    lines = []
    assert ic.run(src, ["h"], "u", "p", now=NOW, dry_run=True, out=lines.append) == []
    assert q("EXISTS TABLE sigmondb_public.iono_bandclock_hourly") == "0"
    assert any("would write 2 band-clock rows" in ln for ln in lines)
    assert ic.run(src, ["h"], "u", "p", now=NOW, out=lines.append) == []
    assert q("SELECT source, region, band, state, paths, tx, rx FROM "
             "sigmondb_public.iono_bandclock_hourly ORDER BY source, hour_utc") == (
        "psk\tena\t14\t0\t1\t1\t1\nwspr\tena\t14\t1\t2\t2\t2")
    # an hour the clock table lacks gets rebuilt, while the cells keep theirs
    s.query("INSERT INTO pskreporter.rx VALUES " + _psk(h4 + 60, -6, tx="K7QQ", tx_loc="EM61",
                                                         tx_ll=(33.0, -85.0)))
    s.query("ALTER TABLE sigmondb_public.iono_bandclock_hourly DELETE WHERE source = 'psk' "
            "SETTINGS mutations_sync = 2")
    lines = []
    assert ic.run(src, ["h"], "u", "p", now=NOW + 3 * H, out=lines.append) == []
    assert any("iono_bandclock_hourly lacks" in ln for ln in lines)
    assert q("SELECT paths, tx, state FROM sigmondb_public.iono_bandclock_hourly WHERE "
             "source = 'psk'") == "2\t2\t0"
    assert q("SELECT count() FROM sigmondb_public.iono_bandclock_hourly WHERE source = "
             "'wspr'") == "1"
    assert q("EXISTS TABLE sigmondb_public.iono_bandclock_hourly__stage") == "0"
    dump = q("SELECT * FROM sigmondb_public.iono_bandclock_hourly FORMAT TSV")
    assert not any(x in dump for x in ("K1AA", "W8BB", "K2CC", "W1DD", "EM78", "FM28", "EM60",
                                       "FN44", "K7QQ", "EM61"))
    # the page's query
    data = json.loads(str(s.query(
        "SELECT toUInt32(hour_utc) AS hour, source, region, band, state, paths, es_paths, "
        "anom_db, anom_paths, snr_med, level_anom_db, listened, heard FROM "
        "sigmondb_public.iono_bandclock_hourly WHERE hour_utc >= %d AND hour_utc < %d AND "
        "region = 'ena' FORMAT JSONCompact" % (DAY, DAY + D), "JSONCompact")))
    assert len(data["data"]) == 2


def test_a_failed_clock_read_still_writes_the_cells(monkeypatch):
    s = tc._chdb()
    ch = tc._ChdbCh(s)
    monkeypatch.setattr(publish, "ChHttp", lambda *a, **k: ch)
    s.query("INSERT INTO pskreporter.rx VALUES " + _psk(DAY + 4 * H + 30, -5))

    class Src(tc._ChdbSrc):
        def run(self, sql):
            if "iono_bandclock" in sql:
                raise publish.PublishError("HTTP 500 boom")
            return super().run(sql)
    fails = ic.run(Src(s), ["h"], "u", "p", now=NOW, out=lambda x: None)
    assert [f[:2] for f in fails] == [("source", "iono_bandclock_hourly")]
    q = lambda sql: str(s.query(sql, "TSV")).strip()   # noqa: E731
    assert q("SELECT count() FROM sigmondb_public.iono_bandclock_hourly") == "0"
    assert q("SELECT sum(paths) FROM sigmondb_public.iono_cell_hourly") == "1"


def test_the_page_draws_the_same_regions():
    """logic.js BANDCLOCK.REGIONS lists the same boxes, in the same order (the page draws the job's
    rows by region id).  Skips where node or the page is not at hand."""
    node = tc.shutil.which("node")
    if not node or not os.path.exists(tc.LOGIC_JS):
        pytest.skip("node or logic.js not at hand")
    out = tc.subprocess.run([node, "-e", "const L = require(%r); console.log(JSON.stringify("
                             "L.BANDCLOCK.REGIONS))" % tc.LOGIC_JS], capture_output=True, text=True,
                            check=True).stdout
    page = [(r["id"], r["name"], r["s"], r["n"], r["w"], r["e"]) for r in json.loads(out)]
    assert page == [tuple(r) for r in bc.REGIONS]


def test_migrate_adds_the_usual_columns_to_a_live_clock_table():
    s = tc._chdb()
    ch = tc._ChdbCh(s)
    q = lambda sql: str(s.query(sql, "TSV")).strip()   # noqa: E731
    old = [c for c in publish.SCHEMAS[bc.TABLE] if c[0] not in ic.ADDED_COLUMNS[bc.TABLE]]
    s.query("DROP TABLE IF EXISTS sigmondb_public.iono_bandclock_hourly")
    s.query(publish._history_create_sql(bc.TABLE, bc.TABLE, old))
    s.query("INSERT INTO sigmondb_public.iono_bandclock_hourly (hour_utc, source, region, band, "
            "state, paths, built_at_utc) VALUES (%d, 'wspr', 'ena', 14, 1, 5, %d)" % (DAY, NOW))
    for _ in range(2):          # IF NOT EXISTS: a second run changes nothing
        ic.migrate(ch)
    cols = q("SELECT name FROM system.columns WHERE database = 'sigmondb_public' AND table = "
             "'iono_bandclock_hourly' ORDER BY position").split("\n")
    assert cols == [c for c, _ in publish.SCHEMAS[bc.TABLE]]
    assert q("SELECT usual_paths, usual_share IS NULL FROM "
             "sigmondb_public.iono_bandclock_hourly") == "0\t1"
    # a day swapped in from a stage with the full schema lands on the migrated table
    (row,) = bc.rows_for("wspr", [DAY + H], {(DAY + H, 4, 14): (3, 0, 2, 2, -20.0, 3, -1.0)},
                         {}, {}, NOW, {(DAY + H, 4, 14): (6, 3)})
    publish.replace_days(ch, bc.TABLE, [row], [DAY], now=NOW)
    assert q("SELECT usual_paths, usual_share FROM sigmondb_public.iono_bandclock_hourly "
             "WHERE hour_utc = %d" % (DAY + H)) == "6\t0.5"


def test_build_skips_a_source_with_no_band_clock():
    # The hourly run hands its whole SOURCES (wspr, psk, codar) to build.  CODAR radars
    # are no spot source; on wd30 2026-12-21 22:0xZ, "KeyError: 'codar'" wrote no clock day.
    from sigmondb import iono_bandclock as bc
    h = 1_766_350_800
    assert bc.build(None, [h], {}, h, sources=("codar",), out=lambda *a: None) == []
