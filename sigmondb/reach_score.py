"""The view from here, scored: each day, how often each model's open/closed call matched what
each SigMonD station heard or provably missed (sigmondb_public.reach_score_daily).

THE UNIT.  A bin-hour per source: one row of reach_evidence_hourly (station, hour, source,
  band, bearing bin, distance bin).  It counts as heard when heard_scored > 0, as missed when
  missed_scored > 0 and heard_scored == 0, and not at all when both are 0: those paths fall
  under reach.scorable's exclusions (under 1,000 km; 21 MHz and up under 2,300 km).
  A bin-hour with both heard and missed far ends counts as heard, and both_heard_and_missed
  tallies it as well.

THE MODELS.  SCORED_MODELS: iri, voacap, p533.  iri_corrected never scores: the evidence
  corrected it, so it would grade its own homework.  MSK144 evidence never scores (meteor
  scatter: no model predicts it).  An IRI row (kind 'any', band 0, one MUF per bin) meets
  every source's evidence in its bin, on every band: open when the band's centre lies at or
  below the MUF.  A VOACAP or P.533 row meets only the source its kind names, on its own
  band: open is the row's own call (reliability >= OPEN_RELIABILITY).

THE TALLY, per (day, station, band, model, source):
  agreed           heard where open, or missed where closed
  too_pessimistic  heard where closed (firm: the path worked)
  too_optimistic   missed where open (weaker: a miss proves less than a decode)
  no_model         evidence where the model gives no call (no row, or a null in it)
  bins_with_evidence  every heard or missed bin-hour, no_model ones included; so
                   agreed + too_pessimistic + too_optimistic + no_model = bins_with_evidence
  The row with source 'all' sums the sources of the same (day, station, band, model).
  open_threshold states the reliability at which VOACAP and P.533 call a band open.

Pure: score_day takes the day's rows and returns the table's rows; the job (reach_job) reads
and writes.
"""
import time
from typing import Optional

from sigmondb.reach_predict import OPEN_RELIABILITY

SCORE_TABLE = "reach_score_daily"
SCORED_MODELS = ("iri", "voacap", "p533")
SCORED_SOURCES = ("wspr", "psk", "hfdl")          # never msk144
POOLED = "all"
COUNTS = ("agreed", "too_pessimistic", "too_optimistic", "both_heard_and_missed",
          "bins_with_evidence", "no_model")


def model_open(row, band_centre_mhz) -> Optional[bool]:
    """The model's call for one band: True open, False closed, None no call.  IRI: open when
    the band centre lies at or below muf_mhz.  VOACAP, P.533: the row's own `open`.  Any other
    model (iri_corrected among them): None."""
    m = row.get("model")
    if m == "iri":
        muf = row.get("muf_mhz")
        return None if muf is None else band_centre_mhz <= muf
    if m in ("voacap", "p533"):
        o = row.get("open")
        return None if o is None else bool(o)
    return None


def _day_iso(t):
    return time.strftime("%Y-%m-%d", time.gmtime(int(t) // 86400 * 86400))


def score_day(evidence, models, bands):
    """The reach_score_daily rows (without built_at_utc) for the evidence and model rows given.
    evidence: reach_evidence_hourly rows (hour_utc, station, source, band, bearing_bin,
    dist_bin, heard_scored, missed_scored).  models: model rows (hour_utc, station, model,
    kind, band, bearing_bin, dist_bin, muf_mhz, open): IRI's from reach_model_hourly, VOACAP's
    and P.533's from reach_prediction_monthly with hour_utc set from the day and utc_hour.  bands: {band id:
    centre MHz}; evidence on any other band stays out.  `day` is the UTC day of each row's
    hour, as YYYY-MM-DD."""
    iri, kinded = {}, {}
    for r in models:
        if r["model"] not in SCORED_MODELS:
            continue
        b = (int(r["hour_utc"]), r["station"], int(r["bearing_bin"]), int(r["dist_bin"]))
        if r["model"] == "iri":
            iri[b] = r
        else:
            kinded[(r["model"], r["kind"], int(r["band"])) + b] = r
    tally = {}
    for e in evidence:
        src, band = e["source"], int(e["band"])
        if src not in SCORED_SOURCES or band not in bands:
            continue
        hs, ms = int(e["heard_scored"]), int(e["missed_scored"])
        if hs <= 0 and ms <= 0:
            continue
        heard = hs > 0
        b = (int(e["hour_utc"]), e["station"], int(e["bearing_bin"]), int(e["dist_bin"]))
        day = _day_iso(e["hour_utc"])
        for m in SCORED_MODELS:
            row = iri.get(b) if m == "iri" else kinded.get((m, src, band) + b)
            call = None if row is None else model_open(row, bands[band])
            for s in (src, POOLED):
                t = tally.setdefault((day, e["station"], band, m, s), dict.fromkeys(COUNTS, 0))
                t["bins_with_evidence"] += 1
                if heard and ms > 0:
                    t["both_heard_and_missed"] += 1
                if call is None:
                    t["no_model"] += 1
                elif heard == call:
                    t["agreed"] += 1
                elif heard:
                    t["too_pessimistic"] += 1
                else:
                    t["too_optimistic"] += 1
    out = []
    for (day, station, band, m, s), t in sorted(tally.items()):
        row = {"day": day, "station": station, "band": band, "model": m, "source": s}
        row.update(t)
        row["open_threshold"] = OPEN_RELIABILITY
        out.append(row)
    return out
