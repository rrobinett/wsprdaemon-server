"""Path physics, draft: one row per receiver, sweep group, UTC hour and delay cluster.

Plan: the "Reviewing each client" section of the HamSCI data-management plan (2026-12-09),
worked example CODAR and chirp sounding.  This module holds pure functions; the `path` verb
in cli.py reads sigmondb and writes sigmondb.path.

Two kinds of column, kept apart on purpose.

Measurements need no radar offset.  For each cluster of T6-timed arrivals in one hour at one
receiver: the median delay from the sweep start (on the station's T6 ruler, so it still holds
the radar's unknown sweep offset), its spread, its rate of change across the hour (the
reflection height moving), and the median Doppler, S4, phase scintillation and level.

Absolute values need the radar's sweep offset: group delay = delay - offset (mod the period),
group path = c * group delay, then virtual height over a spherical-earth mirror (the inverse
of attribution.sky_km) and equivalent vertical frequency by the secant law (Kaeppler et al.
2022).  They fill only when every one of these holds; otherwise absolute_reason names the
first that failed:
  - one radar matches this cluster in the latest attribution run (default policy, at most
    attribution.ATTRIB_MAX_AGE_H old);
  - that radar's status is named or named_two_stations, and its null test passed;
  - its offset came from ground wave.  An offset from the skywave model assumed a 300 km
    mirror; a virtual height computed from it would return that assumption, not a measurement;
  - the cluster's mode is a skywave hop (1F or 2F), and both ends have positions.
"""
import math
import statistics
from collections import defaultdict
from datetime import datetime, timedelta

from . import attribution as at
from .paths import gc_midpoint

MODEL_VERSION = "path-physics-1"
SCHEMA_VERSION = 1
# A cluster this hour matches an attribution member within this much (mod the period).  The
# attribution run pools weeks of arrivals; a skywave track wanders a few tenths of a ms
# around that median over a night (attribution.IONO_TOL_MS and the 250-350 km mirror spread).
MATCH_TOL_NS = 500_000
INDEPENDENT_OFFSETS = frozenset({"ground_wave"})
SKY_HOPS = {"1F": 1, "2F": 2}


# ------------------------------------------------------------------ geometry

def virtual_height_km(distance_km, group_path_km, hops):
    """Mirror height h whose hops-hop path over a spherical earth has length group_path_km;
    the inverse of attribution.sky_km.  None when the path cannot reach the ground range."""
    s = group_path_km / (2 * hops)                       # one half-hop leg
    th = distance_km / at.RE / (2 * hops)                # half the hop's central angle
    disc = s * s - (at.RE * math.sin(th)) ** 2
    if disc < 0:
        return None
    r = at.RE * math.cos(th) + math.sqrt(disc)
    h = r - at.RE
    if h <= 0:
        return None
    return h


def equiv_vertical_freq_hz(freq_hz, distance_km, group_path_km, hops):
    """Secant law over a flat earth, per hop: f_v = f * sqrt(P^2 - D^2) / P (Kaeppler et al.
    2022, eq. 14's nominal value).  None when the path is shorter than the ground range."""
    p, d = group_path_km / hops, distance_km / hops
    if p <= d:
        return None
    return freq_hz * math.sqrt(p * p - d * d) / p


# ------------------------------------------------------------------ hourly clusters

def period_ms(group_key, sites, eng_period=None):
    """The sweep period of a group, in ms, chosen as attribution.analyse_group chooses it."""
    centre, rate, kperiod = at.parse_key(group_key)
    if kperiod:
        return kperiod * 1e3
    cands, _ = at.candidates_for(centre, rate, sites)
    if any(s.get("period") for s in cands):
        return statistics.mode(round(s["period"], 4) for s in cands if s.get("period")) * 1e3
    if eng_period:
        return 1e3 / eng_period
    return 1e3


def _median(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def _slope(points):
    """Least-squares slope of (t, y); None with fewer than two distinct times."""
    if len({t for t, _ in points}) < 2:
        return None
    mt = sum(t for t, _ in points) / len(points)
    my = sum(y for _, y in points) / len(points)
    den = sum((t - mt) ** 2 for t, _ in points)
    return sum((t - mt) * (y - my) for t, y in points) / den


def hour_clusters(rows, P_ms):
    """Clusters of one receiver's arrivals in one group and hour, with their measurements.

    rows: arrival dicts (time, delay_ns from the sweep start, level_db, doppler_hz, s4,
    sigma_phi_rad, u_epoch_ns, origin, live, group_key).  Uses attribution.clusters_of, then
    its twin and rung guards; a flagged cluster drops out."""
    if not rows:
        return []
    centre, rate, _ = at.parse_key(rows[0]["group_key"])
    pts, back = [], {}
    for a in rows:
        p = (at._epoch(a["time"]), (a["delay_ns"] / 1e6) % P_ms, float(a["level_db"]))
        pts.append(p)
        back[id(p)] = a
    cl, _ = at.clusters_of(pts, P_ms, members=True)
    at.flag_twins(cl, P_ms)
    at.flag_rungs(cl, at.rung_spacing_ms(centre, rate), P_ms, any(a.get("live") for a in rows))
    out = []
    for c in cl:
        if c["flags"]:
            continue
        mem = [(p, back[id(p)]) for p in c["rows"]]
        D = c["D"]
        unwrapped = [(p[0], (D + at.cdiff(p[1], D, P_ms)) * 1e6) for p, _ in mem]
        slope = _slope(unwrapped)
        origins = {a.get("origin") or "" for _, a in mem}
        u = [a.get("u_epoch_ns") for _, a in mem if a.get("u_epoch_ns") is not None]
        out.append({
            "delay_ns": int(round(D * 1e6)),
            "delay_mad_ns": c["mad_us"] * 1e3,
            "delay_p10_90_ns": c["p10_90_us"] * 1e3,
            "delay_rate_ns_per_s": slope,
            "doppler_hz": _median(a.get("doppler_hz") for _, a in mem),
            "s4": _median(a.get("s4") for _, a in mem),
            "sigma_phi_rad": _median(a.get("sigma_phi_rad") for _, a in mem),
            "level_db": c["level"],
            "n_arrivals": c["n"],
            "n_captures": c["caps"],
            "u_epoch_max_ns": max(u) if u else None,
            "time_origin": origins.pop() if len(origins) == 1 else "mixed",
        })
    return out


# ------------------------------------------------------------------ attribution

def match_attribution(reporter_id, group_key, delay_ns, attributions, now, tol_ns=MATCH_TOL_NS):
    """The radar the latest attribution runs put at this receiver and delay.

    Considers rows of the default policy with a tx_id and a run_at no older than
    attribution.ATTRIB_MAX_AGE_H; any status (an ambiguous radar still names a candidate).
    Returns a dict with tx_id ('' when none or several match) and reason."""
    oldest = now - timedelta(hours=at.ATTRIB_MAX_AGE_H)
    hits = []
    for r in attributions:
        t = at._naive_utc(r.get("run_at"))
        if (r.get("mode_policy") != "default" or not r.get("tx_id") or r.get("group_key") != group_key
                or t is None or t < oldest):
            continue
        P = r.get("period_ns") or 0
        modes = list(r.get("modes") or [])
        for i, (st, d) in enumerate(zip(r.get("reporter_ids") or [], r.get("cluster_delays_ns") or [])):
            if st == reporter_id and d is not None and at._period_gap(d, delay_ns, P) <= tol_ns:
                hits.append((r, modes[i] if i < len(modes) else ""))
                break
    names = sorted({r["tx_id"] for r, _ in hits})
    if not names:
        return {"tx_id": "", "reason": "no attribution at this delay"}
    if len(names) > 1:
        return {"tx_id": "", "reason": "two candidate radars: " + ", ".join(names)}
    r, mode = max(hits, key=lambda h: at._naive_utc(h[0]["run_at"]))
    return {"tx_id": r["tx_id"], "status": r.get("status") or "", "run_id": r.get("run_id") or "",
            "mode": mode, "offset_ns": r.get("offset_ns"), "offset_from": r.get("offset_from") or "",
            "spread_ns": r.get("spread_ns"), "row": r, "reason": ""}


def _absolute_reason(m, has_geometry):
    if not m["tx_id"]:
        return m["reason"]
    if m["status"] not in at.NAMED_STATUSES:
        return "radar not named (%s)" % (m["status"] or "no status")
    if not at.null_passed(m["row"]):
        return "the radar's name failed its null test"
    if m["offset_from"] not in INDEPENDENT_OFFSETS:
        return ("offset from the %s, which assumes the mirror height a virtual height would "
                "return" % ("skywave model" if m["offset_from"] == "skywave_model"
                            else (m["offset_from"] or "no source")))
    if m["offset_ns"] is None:
        return "no offset"
    if m["mode"] == "G":
        return "ground wave path; no reflection"
    if m["mode"] not in SKY_HOPS:
        return "mode %r is not a skywave hop" % m["mode"]
    if not has_geometry:
        return "no transmitter or receiver position"
    return ""


def _absolute(c, m, P_ns, distance_km, centre_hz):
    """The absolute columns for a cluster whose reason came back empty."""
    tau = (c["delay_ns"] - m["offset_ns"]) % P_ns
    path = tau * 1e-9 * at.C_KM_S
    hops = SKY_HOPS[m["mode"]]
    h = virtual_height_km(distance_km, path, hops)
    if h is None:
        return None, "group path shorter than the ground path"
    sig = math.sqrt(c["delay_mad_ns"] ** 2 + (m.get("spread_ns") or 0.0) ** 2
                    + (c["u_epoch_max_ns"] or 0.0) ** 2)
    dp = sig * 1e-9 * at.C_KM_S
    hi = virtual_height_km(distance_km, path + dp, hops)
    lo = virtual_height_km(distance_km, path - dp, hops)
    sig_h = (abs(hi - lo) / 2 if hi is not None and lo is not None
             else abs(hi - h) if hi is not None else None)
    return {"group_delay_ns": int(tau), "group_delay_sigma_ns": sig, "group_path_km": path,
            "virtual_height_km": h, "virtual_height_sigma_km": sig_h,
            "equiv_vertical_freq_hz": equiv_vertical_freq_hz(centre_hz, distance_km, path, hops)}, ""


# ------------------------------------------------------------------ rows

_EMPTY_ABS = {"group_delay_ns": None, "group_delay_sigma_ns": None, "group_path_km": None,
              "virtual_height_km": None, "virtual_height_sigma_km": None,
              "equiv_vertical_freq_hz": None}


def _hour(t):
    t = at._naive_utc(t)
    return t.replace(minute=0, second=0, microsecond=0)


def complete_hours(now, n):
    """The n whole UTC hours that end at or before now, oldest first."""
    top = _hour(now)
    return [top - timedelta(hours=k) for k in range(n, 0, -1)]


def path_rows(arrivals, sites, rxpos, attributions, hours, now):
    """sigmondb.path rows for the given hours.

    arrivals: T6 CODAR arrival dicts, delays already from the sweep start (half_sweep).
    sites: attribution sites (id, lat, lon, freq, rate, period).  rxpos: reporter_id ->
    (lat, lon, pos_source).  attributions: sigmondb.attribution rows.  hours: hour starts
    (naive UTC).  now: naive UTC, for the age of attribution runs."""
    want = set(hours)
    txpos = {s["id"]: (s["lat"], s["lon"]) for s in sites}
    by = defaultdict(list)
    eng = {}
    for a in arrivals:
        h = _hour(a["time"])
        if h in want:
            by[(h, a["reporter_id"], a["group_key"])].append(a)
            if a.get("sweep_repetition_hz"):
                eng[a["group_key"]] = float(a["sweep_repetition_hz"])
    out = []
    for (h, rid, gk) in sorted(by):
        rows = by[(h, rid, gk)]
        centre, rate, _ = at.parse_key(gk)
        P = period_ms(gk, sites, eng.get(gk))
        P_ns = int(round(P * 1e6))
        digest = at.inputs_digest(rows)
        for c in hour_clusters(rows, P):
            m = match_attribution(rid, gk, c["delay_ns"], attributions, now)
            tx, rx = txpos.get(m["tx_id"]), rxpos.get(rid)
            geo = {"distance_km": None, "mid_lat": None, "mid_lon": None}
            if tx and rx:
                geo["distance_km"] = at.gc_km(tx, rx[:2])
                geo["mid_lat"], geo["mid_lon"] = gc_midpoint(tx[0], tx[1], rx[0], rx[1])
            reason = _absolute_reason(m, geo["distance_km"] is not None)
            ab = dict(_EMPTY_ABS)
            if not reason:
                got, reason = _absolute(c, m, P_ns, geo["distance_km"], centre)
                if got:
                    ab = got
            out.append(dict(
                time=h, reporter_id=rid, group_key=gk, centre_hz=centre, rate_hz_per_s=rate,
                period_ns=P_ns, **c,
                tx_id=m["tx_id"], attribution_status=m.get("status", ""),
                attribution_run_id=m.get("run_id", ""), mode=m.get("mode", ""),
                offset_ns=m.get("offset_ns"), offset_from=m.get("offset_from", ""),
                offset_spread_ns=m.get("spread_ns"), **geo, **ab, absolute_reason=reason,
                model_version=MODEL_VERSION, inputs_digest=digest, schema_version=SCHEMA_VERSION))
    out.sort(key=lambda r: (r["time"], r["reporter_id"], r["group_key"], r["delay_ns"]))
    return out
