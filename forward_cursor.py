"""Exact cursors and newest-first catch-up, shared by both forwarders.

TWO PROBLEMS, ONE MODULE (2026-12-18).

1. ⛔ A CURSOR ON `ingested_at` MUST NEVER SPLIT ONE VALUE.  `ingested_at`
   is a DateTime (whole seconds) stamped once per ingest flush, so thousands
   of rows share each value: up to 14,926 in psk.spots and 3,458 in
   wsprdaemon.spots on wd30 that day.  Both forwarders fetched
   `ingested_at > cursor ORDER BY ingested_at LIMIT n` and moved the cursor
   to the last row's value, so every pass that stopped inside a group
   skipped the rest of it, silently and for good.  The PSKReporter forwarder
   (LIMIT 500) sent 108,774 of 606,784 spots between 19:00 and 20:00 UTC:
   82 % never left, while its cursor looked current.  `trim_group` drops the
   trailing, possibly incomplete, group of a full fetch so the next pass
   starts at it; a group bigger than a whole fetch is fetched on its own.

2. NEWEST FIRST WHEN BEHIND (Rob, 2026-12-18: "when catching up upload the
   newest spots, not the oldest").  After the 16 h WD30 disk gap every
   station sat hours behind on wsprnet while the forwarder worked through
   the backlog oldest first: the spots people look at were the last to
   arrive.  Now, when the cursor falls more than `catchup_after_s` behind,
   the gap becomes a BACKLOG RANGE and the head cursor jumps to the present.
   Each pass posts the live rows first, then one bounded batch of the
   backlog, newest first.  Ranges persist in `backlog.json` beside the
   watermark, so a restart resumes them rather than losing them.

The head cursor stays a plain timestamp (watermark file unchanged), so the
status rows, the electors and the handover rules see what they always did;
the posted point reported to them is the OLDEST unfinished backlog bound,
so a successor never skips what this host had not yet posted.

⚠ The "- 1 second" arithmetic below assumes `ingested_at` is a whole-second
DateTime, which it is in both tables.  A DateTime64 column would need a
smaller step.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, List, Optional, Sequence, Tuple

ONE_SECOND = timedelta(seconds=1)


def floor_second(t: datetime) -> datetime:
    return t.replace(microsecond=0)


def trim_group(rows: Sequence, limit: int, *, desc: bool = False,
               fetched: Optional[int] = None,
               edge: Optional[datetime] = None,
               fetch_group: Optional[Callable[[datetime], List]] = None
               ) -> Tuple[List, bool, Optional[datetime]]:
    """Make a fetch safe to move a cursor over.

    Returns (rows, full, bound).  `full`: the fetch hit `limit` (counted as
    `fetched`, the rows the query returned, when the caller filtered some
    out), so there is more behind it.  When full, the rows at the fetch's
    last `ingested_at` (`edge`; by default the last row's) may be only part
    of their value's group, so they are dropped and `bound` is the value
    every remaining row is complete through: edge - 1 s ascending, edge +
    1 s descending.  When nothing but that group was fetched (one value
    larger than a whole fetch, or the rest filtered out), `fetch_group(edge)`
    supplies the complete group and `bound` is edge itself.  Not full:
    `bound` is None and the caller moves to its newest row as before."""
    rows = list(rows)
    n = fetched if fetched is not None else len(rows)
    if n < limit:
        return rows, False, None
    if edge is None:
        if not rows:
            return rows, False, None
        edge = rows[-1].ingested_at
    kept = [r for r in rows if r.ingested_at != edge]
    if kept:
        return kept, True, (edge + ONE_SECOND if desc else edge - ONE_SECOND)
    if fetch_group is None:
        raise RuntimeError("a single ingested_at group larger than the fetch "
                           "limit, and no way to fetch it whole")
    return list(fetch_group(edge)), True, edge


@dataclass
class Range:
    """Rows with low < ingested_at <= high, posted newest first."""
    low: datetime
    high: datetime

    def to_json(self) -> dict:
        return {"low": self.low.isoformat(), "high": self.high.isoformat()}

    @staticmethod
    def from_json(d: dict) -> "Range":
        def p(s):
            t = datetime.fromisoformat(s)
            return t if t.tzinfo else t.replace(tzinfo=timezone.utc)
        return Range(p(d["low"]), p(d["high"]))


@dataclass
class Backlog:
    """Gaps set aside for newest-first catch-up, newest range first."""
    path: Optional[Path] = None
    ranges: List[Range] = field(default_factory=list)

    @staticmethod
    def load(path: Path, log=None) -> "Backlog":
        b = Backlog(path)
        try:
            raw = json.loads(path.read_text())
            b.ranges = [Range.from_json(d) for d in raw.get("ranges", [])]
        except FileNotFoundError:
            pass
        except (OSError, ValueError, KeyError, TypeError) as exc:
            # ⛔ An unreadable backlog is NOT an empty one: say so loudly.
            # Its rows are still in ClickHouse, between the bounds the
            # journal logged when the range was set aside.
            if log:
                log("backlog file %s unreadable (%s): its ranges are NOT "
                    "being caught up" % (path, exc))
        return b

    def save(self) -> None:
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"ranges": [r.to_json() for r in self.ranges]}) + "\n")
        tmp.replace(self.path)

    def __bool__(self) -> bool:
        return bool(self.ranges)

    def oldest(self) -> Optional[datetime]:
        return min((r.low for r in self.ranges), default=None)

    def rows_pending_hint(self) -> str:
        return ", ".join("%s..%s" % (r.low.isoformat(), r.high.isoformat())
                         for r in self.ranges)

    def set_aside(self, low: datetime, high: datetime) -> bool:
        """Add (low, high] as the newest range.  False when it is empty."""
        if high <= low:
            return False
        self.ranges.insert(0, Range(low, high))
        self.save()
        return True

    def clear(self) -> None:
        if self.ranges:
            self.ranges = []
            self.save()

    def done_through(self, new_high: datetime) -> None:
        """The newest range is posted above `new_high` (inclusive bound kept)."""
        r = self.ranges[0]
        if new_high <= r.low:
            self.ranges.pop(0)
        else:
            r.high = new_high
        self.save()

    def finish_current(self) -> None:
        self.ranges.pop(0)
        self.save()


def should_set_aside(cursor: datetime, now: datetime, catchup_after_s: int) -> bool:
    return catchup_after_s > 0 and (now - cursor).total_seconds() > catchup_after_s
