# Does a decode make sense?  A check ahead of PSKReporter

**Status: report only.**  The forwarder still posts every spot.

## The problem

When a signal is very weak, or only noise, a jt9 decoder sometimes prints a
message nobody sent.  Stations upload every decode, and the forwarder posts
every row that has a callsign, so PSKReporter gets those too.  In one week
K3LR's receiver reported 37 FT4 decodes on 6 m.  All looked false: no
callsign appeared twice, and many calls or grids cannot exist.

Signal strength does not separate them.  jt9 prints -21 dB for any FT4 signal
at or below its floor, and we found garbled decodes as strong as +21 dB.

## Why here

Stations keep sending everything, and `psk.spots` keeps everything, so a wrong
rule loses nothing and can be corrected later.  The server also sees every
receiver, which one station cannot.  A station that posts to PSKReporter by
itself does not pass through here and is not checked.

## The rules (`psk_plausibility.py`)

A spot that raises one of these questions waits up to an hour for a second
hearing.  If one comes, the outcome is `released`; if not, `withheld`.

| Reason | Question |
|---|---|
| `not_a_call` | Does the callsign lack a letter or a digit, or have under 3 characters?  (Never released.) |
| `first_hearing` | Has no receiver heard this callsign before, and is the message marked `?`, or its callsign malformed or from no country, or its grid outside that country, or without both a grid and a CQ? |
| `grid_jump` | Was this grid heard once, and too far from where the callsign was just heard to travel there in time (1,000 km/h, with 300 km of slack)? |
| `grid_country` | Was this grid heard once, and does it lie outside the callsign's country? |
| `contradicted` | Was this grid heard once, while two or more receivers read the same transmission without it? |

A second hearing means another receiver or another time slot.  A different grid
does not confirm the first one.  History covers three days.  `grid_jump` trusts
an old grid only when two receivers, or five time slots, have it.

Two notes are `flagged` and never hold a spot.  Both ask for two receivers and
two time slots, so one receiver alone never raises them: `two_places`, one callsign with
two such grids and no time to travel between them, and `grid_country` on
such a grid.  Remote stations and shared callsigns do this, so the spots
are real, but the transmitter's position is uncertain.

A grid fits a country when it lies within 1,500 km of the country's centre, or
when three well-heard calls of that country transmit from the same field.

## What a replay showed

All 2,184,485 forwardable rows wd30 took in from 2026-12-29 22:30 to
2026-12-30 00:30 UTC, after three days of history:

- 521 FT8 and FT4 spots withheld as doubtful, plus 155 whose "callsign" was a
  word or a number.  11 were questioned and then released.  17 flagged.
- The 518 withheld as `first_hearing` hold 517 callsigns.  In PSKReporter's
  own feed, receivers outside our network reported 6 of them (3 by two or more
  receivers) in the 26 hours around the replay.  So about 1 in 86 withheld
  callsigns was probably real.
- 12 microseconds a row; the longest pass took 0.8 s.

The replay changed one rule.  `contradicted` first covered any different
message, and 137 of the 148 spots it questioned were then confirmed: W1AW and
other special-event stations send several messages in one slot.  It now looks
at the grid alone.

## Limits

- Two hours is a short test.  The report-only run should decide the numbers.
- Backlog rows (`forward_cursor.py`) join the history but are not judged: they
  arrive newest first, and the check reads time forwards.
- MSK144 adds to the history and is not judged.
- A receiver that repeats the same false decode confirms itself.
- Evidence that arrives after a spot was judged cannot un-post it.
- The history starts afresh when another server becomes leader; it reloads from
  that server's own `psk.spots`.

Before this could withhold anything, the forwarder would need to hold rows
across a restart; today a waiting spot lives only in memory.

## Turning it on

Deploy the same code to all three servers.  On each one that should report,
set `PSKREPORTER_FORWARDER_CHECK=report` in `/etc/default/pskreporter-forwarder`
and restart `pskreporter-forwarder`.  The forwarder creates `psk.spot_check`
itself.  Then read:

    SELECT outcome, reason, count() FROM psk.spot_check FINAL
    WHERE checked_at > now() - 86400 GROUP BY outcome, reason ORDER BY 3 DESC

    SELECT time, rx_sign, snr_db, message, reason, detail
    FROM psk.spot_check FINAL WHERE outcome = 'withheld' ORDER BY rand() LIMIT 50

## Lessons consulted

From the shared fault classes: a check must not share a term with what it checks
(4), so confirmation needs another receiver or another slot; a consumer can look
healthy while it produces nothing (7), so the log carries an hourly count, with
any outcomes it could not write;
memory fills (9), so history expires after three days and the table after 90;
one-shot triggers (12), so the history load retries; and data passed over before
delivery (14), so `psk.spots` is never touched.

## Country file

`data/cty.dat` is the AD1C country file (country-files.com), taken from the
WSJT-X source tree at ccdfaf3c.
