"""The shape a station-written status verdict and reason must have before a public page
may show them.  One rule for the fleet board and for sigmondb_public.station_status_latest,
so neither shows text the other would have dropped."""
import re

STATUS_VERDICT = re.compile(r"[A-Z_]{1,16}")
# Plain words only: a station writes the reason, and the tables are public.  A slash,
# a dotted number or anything long reads as nothing.
STATUS_REASON = re.compile(r"[A-Za-z0-9 ,:;()_+-]{0,120}")


def public_verdict(v) -> str:
    return v if isinstance(v, str) and STATUS_VERDICT.fullmatch(v) else ""


def public_reason(r) -> str:
    return r if isinstance(r, str) and STATUS_REASON.fullmatch(r) else ""
