# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Project Is

WSPRDAEMON is a WSPR (Weak Signal Propagation Reporter) data collection and distribution platform. Radio receivers ("Kiwis") upload compressed spot/noise data to this server, which validates, stores, and cross-distributes it. A companion scraper also pulls public data from wsprnet.org.

## Installation & Running Services

There is no build step. The project runs directly from Python source under a venv managed by the install scripts.

```bash
# Install everything (venv at /opt/wsprdaemon-server/venv, systemd services, ClickHouse users)
sudo bash install-servers.sh

# Install the reflector service only
sudo bash install-reflector.sh

# Manage individual services
sudo systemctl status  wsprdaemon_server@wsprdaemon
sudo systemctl status  wsprnet_scraper@wsprnet
sudo systemctl status  wsprdaemon_reflector@reflector

# Tail live logs
sudo journalctl -fu wsprdaemon_server@wsprdaemon
sudo journalctl -fu wsprnet_scraper@wsprnet
sudo journalctl -fu wsprdaemon_reflector@reflector
```

Python dependencies: `requests`, `clickhouse-connect`, `numpy` (Python 3.10+).

## Architecture

Three long-running Python services communicate via the filesystem and a ClickHouse database.

### Data Flow

```
Radio receivers (Kiwis)
    │  upload .tbz files
    ▼
wsprdaemon_reflector.py   ← validates tarballs, hard-links to per-dest queues,
    │                        rsync-pushes to each destination server
    ▼
wsprdaemon_server.py      ← extracts .tbz, parses spots & noise CSVs,
    │                        inserts into ClickHouse
    ▼
ClickHouse DB             ← wsprdaemon.spots, wsprdaemon.noise, wspr.rx
    ▲
wsprnet_scraper.py        ← downloads JSON from wsprnet.org, inserts into wspr.rx
```

### Service Summaries

| File | Role | Threading model |
|------|------|-----------------|
| `wsprdaemon_server.py` | Processes .tbz uploads from receivers | Producer thread → bounded queue → N extraction workers |
| `wsprnet_scraper.py` | Scrapes wsprnet.org | Download thread → insert thread (producer-consumer) |
| `wsprdaemon_reflector.py` | Distributes .tbz to multiple servers | Scanner → per-destination rsync worker threads |

### ClickHouse Schema

- `wspr.rx` — public WSPR spots from wsprnet.org (`schema/wspr.rx.sql`)
- `wsprdaemon.spots` — spots uploaded directly by receivers
- `wsprdaemon.noise` — noise measurements uploaded by receivers

All tables use `ReplacingMergeTree` with ZSTD(3) compression and delta codecs.

### Key Runtime Directories

| Path | Purpose |
|------|---------|
| `/var/spool/wsprdaemon/server/` | Incoming .tbz upload staging |
| `/var/spool/wsprdaemon/reflector/` | Per-destination rsync queues |
| `/tmp/wsprdaemon/extraction/` | Temporary extraction workspace |
| `/opt/wsprdaemon-server/` | Installed venv and config |

### Configuration

Each service reads a JSON config file (path passed as a CLI argument or defaulting to `/opt/wsprdaemon-server/<service>.conf`). Example configs are in `config-examples/`. The install scripts write the initial configs.

### Startup Optimisation (recent)

`wsprdaemon_server.py` uses an in-memory cache of already-processed file hashes to skip re-processing on restart. The cache is written atomically and a bad-directory cap prevents unbounded quarantine growth.

## Database Tools

`database-tools/` contains standalone scripts for ClickHouse migration, backup, sync, and schema inspection. Each has its own README.

## Peer sync between WD servers (`ch-sync-peers.sh`, `ch-mirror-tables.sh`)

Two timers keep ClickHouse tables in step between WD10, WD20 and WD30. Both read the admin login from `/etc/wsprdaemon/clickhouse.conf`, pull from peers with `remote()`, and run as `wsprdaemon`.

- `ch-sync-peers` compares distinct rows per hour over a window (48 h every 15 min, 30 days daily) and copies only the rows this host lacks. It suits big, append-only, time-stamped tables. Its per-hour copy assumes the time column is named `time`; `TABLE_TIME_COL` only reaches the whole-chunk fast path.
- `ch-mirror-tables` (2026-12-27) copies a peer's whole table into `<table>__mirror_new` with `optimize_on_insert = 0`. It checks that the row count equals the peer's, then swaps the copy in with `EXCHANGE TABLES`. On a failure or mismatch it leaves the current table alone. It suits small lookup and state tables whose old rows change. `TABLES` runs every 15 min, `DAILY_TABLES` once a day. It does nothing when both are empty, and it refuses to run if `PEER` names this host.

Since 2026-12-28 ch-sync-peers runs as a full mesh: each server pulls the tables all three ingest (spots, noise, `wspr.rx`, the reporter tables, the 10 chirp tables) from both peers, so a row that reached only one server gets to the other two in one hop. `pskreporter.rx` has one source (WD30's loader) and `sigmondb.path` is computed on WD30; both are pinned with `TABLE_PEERS`. Per-host settings are in `ch-sync-peers.conf.example`. Copies into `wsprdaemon.spots` are stamped with this host's `ingested_at` on purpose (`STAMP_INGESTED_AT_TABLES`), so the elected wsprnet forwarder posts a spot that reached only a peer; rows with `proxy_upload = 0` are never forwarded.

`pskreporter.rx` is a ReplacingMergeTree on all three servers, keyed on a MATERIALIZED full-row `row_hash`, so only exact duplicates collapse. WD10's copy was a plain MergeTree from its loader days, and its duplicates never merged away. It was converted on 2026-12-28 with `ch-convert-pskreporter-rx-rmt.sh` (copy, then verify, then swap; the swap pauses the ch-sync-peers timers while it re-copies the months still being written). Afterwards every month matched WD30's distinct rows. The old table stays as `pskreporter.rx_rmt` until `drop` is run.

Since 2026-12-27, WD10 and WD20 hold backup copies of WD30's `sigmondb` and `fleet` databases. The schemas come from WD30's `SHOW CREATE`, including the `heard` materialized view, so `heard_state` is rebuilt locally from `arrival` and appears in neither list. The 11 tables whose time column is named `time` are in ch-sync-peers (10 of them meshed, `path` pinned to wd30). The other 14 small tables are in ch-mirror-tables. `reach_prediction_monthly` (63.6 M rows) is in `DAILY_TABLES`. Nothing on WD10 or WD20 writes to these databases. A new sigmondb table on WD30 must be created on the peers by hand before either tool will copy it, because both skip tables missing locally.

## Common Patterns

- All three services loop indefinitely; they are controlled solely via systemd.
- Inter-thread communication uses `queue.Queue` with explicit `maxsize` to apply backpressure.
- File operations use hard links where possible to avoid copying large .tbz files.
- Remote rsync uses `--bwlimit` and checks free space on the destination before transferring.
- Retry logic throughout uses exponential backoff with jitter.

## psk.spots ingestion (Phase 2 PR 1, default off)

`wsprdaemon_server.py` can also ingest FT8/FT4/MSK144 spots from the same
.tbz pipeline into the `psk.spots` ClickHouse table. The feature is
**off by default** during rollout — flip it on per host with either:

```bash
sudo systemctl edit wsprdaemon_server@wsprdaemon   # add Environment=WSPRDAEMON_INGEST_PSK=1
# or, ad hoc:
WSPRDAEMON_INGEST_PSK=1 wsprdaemon_server.py ...
# or, --ingest-psk on the CLI
```

Chirp ingestion (`chirp/` into `sigmondb`) has the same gate:
`WSPRDAEMON_INGEST_CHIRP=1` or `--ingest-chirp`.  `install-servers.sh` turns
it on with the drop-in `wsprdaemon_server@wsprdaemon.service.d/chirp.conf`
(on WD10, WD20 and WD30 since 2026-12-27).

Expected tar layout (Phase 2): modes live as **peer subdirs** at the tar
root, alongside the existing `wsprdaemon/` (or new `wspr/`) wspr tree:

```
<tar root>/
├── wspr/spots/RX_SITE/RECEIVER/BAND/YYMMDD_HHMM_spots.txt    # WSPR (new root)
├── wsprdaemon/spots/...                                       # WSPR (legacy root, still accepted)
├── ft8/RX_SITE/RECEIVER/BAND/YYMMDD_HHMM_ft8.jsonl
├── ft4/RX_SITE/RECEIVER/BAND/YYMMDD_HHMM_ft4.jsonl
└── routing.json                                               # optional per-receiver forwarding flags
```

Each `*.jsonl` file is one ClickHouse row per line — directly the dict
that `psk-recorder`'s `ch_tailer` writes to local SQLite. The server
fills in path-derived fields (`rx_site`, `receiver`, `band`) and the
`forward_to_pskreporter` flag from `routing.json` before insert.

`routing.json` (optional, at tar root):

```json
{
  "default": {"forward_to_pskreporter": true},
  "AC0G=ND_EN16ov/KA9Q_DXE": {"forward_to_pskreporter": false}
}
```

Default when missing: forward everything. The flag governs whether the
forthcoming gw1-elected `pskreporter_forwarder` service (Phase 2 PR 2)
re-posts the row to pskreporter.info.

Adding a new modulation = add a string to `config['psk_modes']` (default
`['ft8', 'ft4', 'msk144']`). Schema is mode-agnostic.

Tests: `python3 tests/test_psk_ingest.py` — exercises parsing + scanning
helpers against synthetic extracted-tar trees. No ClickHouse required.

## station.heartbeat ingestion (status/ subdir, default off)

`wsprdaemon_server.py` can also ingest station STATUS envelopes from the same
.tbz pipeline into the `station.heartbeat` ClickHouse table.  Off by default,
exactly like psk ingestion:

```bash
sudo systemctl edit wsprdaemon_server@wsprdaemon   # Environment=WSPRDAEMON_INGEST_STATUS=1
# or --ingest-status on the CLI
```

The `chirp/` peer subdir (HFDL squitter arrivals and captures, in
`chirp/<RX_SITE>/<RECEIVER>/{arrival,capture}.jsonl`) feeds `sigmondb.arrival`
and `sigmondb.capture` the same way.  The station scout adds two more files in
the same directory, `sweep.jsonl` (one row per streak) and `scout_dwell.jsonl`
(one row per dwell), which feed `sigmondb.sweep` and `sigmondb.scout_dwell`.
The scout's rows carry no timing fields.  Their `time` places a dwell for
bookkeeping only and never feeds an offset.  Off by default in the code;
`install-servers.sh` turns it on (see above):

```bash
sudo systemctl edit wsprdaemon_server@wsprdaemon   # Environment=WSPRDAEMON_INGEST_CHIRP=1
# or --ingest-chirp on the CLI
```

Tar layout — `status` is a peer subdir at the tar root, beside `wspr/` and the
psk modes:

```
<tar root>/status/<ROLE>/<HOST_ID>/<YYYYMMDDTHHMMSSZ>.jsonl    ROLE is 'vm' or 'pm'
```

One envelope per line.  The wire contract is
`sigmond/lib/sigmond/heartbeat_schema.py` (`kind = "station_heartbeat"`,
`schema_version = 1`), and this server does not re-specify it: additive fields
are allowed at every depth, so a station one release ahead is never dropped
for carrying a field we have not learned about yet.

Three rules govern the parse, and each exists because its opposite is a bug
that hides itself:

- **⛔ `received_at` is the TAR'S MTIME.**  Availability comes from ARRIVAL,
  never from anything a station says about itself — a station that has stopped
  cannot report that it stopped.  The mtime survives the reflector's hard-link
  and `rsync -a`, so it is one server clock's reading of the gateway arrival,
  identical on wd10, wd20 and wd30.  `emitted_at` is stored for forensics and
  must never decide liveness.
- **⛔ `role` and `host_id` come from the TAR PATH**, never from which blocks
  are present.  Inferring `pm` from a `rac` block would misfile every Proxmox
  host that carries no RAC switch script, because `pm-heartbeat.py` omits
  `rac` on exactly those hosts — the inference fails for the hosts least
  likely to be noticed.
- **⛔ Status is the PASSENGER in this tar, not the cargo.**  A tar whose
  spots parsed is never rejected because its status did not, and a status
  insert that fails never pins a tar on the gateway: that would turn a status
  fault into a SPOT outage.  The next envelope is 60 s away.

`gateway` is read from the incoming spool directory (`from-gw1` → `gw1`), not
from the envelope, for the same reason: it is a property of where the tar
landed.

Schema: `schema/station.heartbeat.sql`, mirrored inline in
`setup_status_tables()` so a fresh wd self-bootstraps.  A test asserts the two
copies agree — a row key with no column fails the INSERT for the whole batch,
which is every station's heartbeat in that flush, not just the one.

Block verdicts and reasons are stored as `Map`s rather than columns on
purpose: adding a block is a schema change in `heartbeat_schema.py` and must
not ALSO be a ClickHouse migration.  `payload` holds the envelope verbatim,
because the rule that a vanished block can never read as healthy only holds if
the original is recoverable.

Tests: `python3 tests/test_status_ingest.py` — 21, against synthetic extracted
trees, no ClickHouse required.  All twelve guards are mutation-checked.

Design and remaining phases: `sigmond/tasks/plan-status-via-uploader.md`.

## PSKReporter forwarder (Phase 2 PR 2)

Two new daemons:

* `pskreporter_forwarder.py` — runs on each wd{10,20,30}. Polls
  `psk.spots WHERE forward_to_pskreporter=1 AND ingested_at > <watermark>`
  every 30 s and ships rows via `ftlib-pskreporter`. Only the
  gw1-elected leader actually forwards; the others idle but keep
  their watermark fresh so failover is gap-free. systemd unit:
  `pskreporter-forwarder.service`.

* `forward_elector.py` — runs on BOTH gateways and elects for both
  services.  See "Forwarder election" below.

Per-spot routing flag (set by psk-recorder Phase 2 PR 3):

| `PSK_DELIVERY_MODE` (client) | `forward_to_pskreporter` (row) | Forwarder action |
|---|---|---|
| `server` (default)           | 1     | POST to PSKReporter |
| `both`                       | 0     | skip (client posts direct) |
| `direct`                     | n/a   | row never in psk.spots |

Rows whose `message` ends in ` a7` are never posted, whatever the flag says;
they stay in `psk.spots`.  jt9's a7 pass used the wrong history on every
station before HamSCI/psk-recorder#8 (2026-12-30).

### Reporter identity (`psk.reporter`) — unique by default, merging is DECLARED

rob's rule, 2026-10-27: *"each site should include what its callsign is —
the reporter ID should be unique — and then if it wants to be merged, what
should it be merged with?"*

- **The default is each row's own `rx_sign` and `rx_loc`** — the identity
  the station uses posting to PSKReporter directly.  Moving onto the proxy
  therefore cannot move anyone's credit or their pin on the map.
- **Two receivers are reported as ONE station only when their operator
  declares the SAME `(call, grid)` for both**, in `routing.json`
  (`psk_reporter: {call, grid}`), recorded at ingest into `psk.reporter`
  (`schema/psk_reporter.sql`).  That is the answer to "merge with what?",
  expressed as data rather than as a server-wide switch.
- The key is the bare `rx_sign`, because in `psk.spots` that already names
  ONE receiver (`AC0G/B4`, `W3USR/02`).  It differs from
  `wsprdaemon.wsprnet_reporter`, where the receiver is a separate `rx_id`.
- A declaration with no `call` is dropped whole, never half-applied.
- An unreadable `psk.reporter` degrades to **no merge**, never to a merge:
  a database hiccup must not be able to move a station's identity.

**⛔ MERGING MUST NEVER BE INFERRED FROM A SHARED CALLSIGN PREFIX.**  Until
this change, `PSKREPORTER_FORWARDER_MERGE_BASE` defaulted to `1` and the
forwarder keyed its ftlib instance on `(base call, grid)` — stripping
`/suffix` fleet-wide.  Measured on wd30:

| rx_sign | psk.spots rx_loc | truth |
|---|---|---|
| `AC0G/B4` | `EM38ww` | Missouri — correct |
| `AC0G/ND` | `EM38ww` | **North Dakota — the WSPR path has `EN16ov`** |

Both therefore resolved to `("AC0G", "EM38ww")`: one instance, one map pin,
and one ftlib `spotEquals` dedup pool in which each site deleted the
other's spots.  `AC0G/B1` and `/B2`, the receivers the merge was written
for, are not in `psk.spots` at all — so the setting merged exactly the two
sites that must never merge and none of the ones it was meant for.

`PSKREPORTER_FORWARDER_MERGE_BASE` survives as an operator escape hatch,
**now defaulting to OFF**, and a declaration beats it.  Flipping the
default also made two long-failing tests in
`tests/test_pskreporter_forwarder.py` pass: the suite had encoded
per-receiver identity all along.

⚠ The wrong `rx_loc` for `AC0G/ND` is a SEPARATE, still-open fault in the
producer's own data — `process_mode_files` only `setdefault`s `rx_loc` from
the tar path (`AC0G=ND_EN16ov` → `EN16ov`), so a producer-supplied value
wins.  It is wrong with or without merging.

Tests: `python3 tests/test_pskreporter_forwarder.py` (30) and the identity
half of `tests/test_psk_ingest.py` (22) — fakes for clickhouse-driver,
ftlib PskReporter, and the leader URL fetch.  No ClickHouse or network
required.  13 mutations across the two, all caught.

### Plausibility check (`psk_plausibility.py`, 0.5.0) — REPORT ONLY

`PSKREPORTER_FORWARDER_CHECK=report` judges each FT8/FT4 spot after posting
it and records in `psk.spot_check` what would have been withheld, and why.
Every spot is posted either way; there is no enforcing mode yet, and `off`
is the default.  ⛔ No failure of the check may reach the posting loop.
Rules, measurements and limits: `docs/psk-plausibility.md`.
Tests: `tests/test_psk_plausibility.py`, `tests/test_psk_spot_check_forwarder.py`.

## The software a spot names (`CLIENT_SOFTWARE`)

Ledger item spot-software-name-sigmond: a SigMonD station's spots reach
wsprnet and PSKReporter naming SigMonD and its release, not "WD_4.0".
The station's hs-uploader adds two keys to `uploads_config.txt`:

```
CLIENT_SOFTWARE=SigMonD
CLIENT_SOFTWARE_VERSION=3.99
```

and leaves `CLIENT_VERSION` as it was.  At ingest, `get_client_software`
reads them (both keys, well formed, and never the name `WD`; anything else
is ignored whole):

- WSPR spots are stored with `version = 'SigMonD_3.99'`
  (`declared_spot_version`).  `wsprnet_forwarder.wsprnet_version` posts a
  stored `<name>_<version>` as it stands; a bare version still gets `WD_`.
- PSK rows mark their receiver in `psk.software` (`key` = rx_sign,
  `software` = `SigMonD 3.99`; `schema/psk_software.sql`), a passenger
  insert like `psk.reporter`.  `pskreporter_forwarder` reports that string
  for the receiver, else `PSKREPORTER_FORWARD_SOFTWARE`.  ch-sync-peers
  copies the table; a peer without it is skipped.

⛔ A tar without the keys (every wsprdaemon classic station) ingests and
forwards exactly as before.  Tests: `tests/test_spot_software.py`.

## wsprnet.org forwarder (`wsprnet_forwarder.py`)

A station today sends its WSPR spots **twice** — once inside the .tbz to the
WD servers, and again, separately, to wsprnet.org.  Same observations, two
connections, two formats.  Everything a MEPT line needs is already in the
extended row (`sync_quality`, `dt`, `code` included), so the wsprnet
submission is **derivable server-side** and the duplicate transmission stops
existing.  Measured on one small real site, the saving is the whole second
upload: the spots cross the link once.

Two daemons, mirroring the PSKReporter pair:

* `wsprnet_forwarder.py` — on each wd{10,20,30}.  Polls
  `wsprdaemon.spots WHERE proxy_upload = 1 AND ingested_at > <watermark>`,
  collapses multi-receiver duplicates with the client's own dedup key,
  renders MEPT, POSTs to `http://wsprnet.org/meptspots.php`.  Only the
  elected leader posts; the others idle but keep their watermark fresh.
  Unit: `wsprnet-forwarder.service`.
* The leader comes from `forward_elector.py` on both gateways (order
  **wd30, wd20, wd10**), shared with PSKReporter but judged and published
  separately per service.  See "Forwarder election" below.

Four properties carry the weight, and each would be a real incident:

- **The dedup key must match the client's exactly** — `(date, time, callsign,
  freq rounded to 1e-4 MHz)`, best SNR, ties keep first.  Otherwise the
  station's own audit and the server's posting disagree on how many spots a
  cycle yielded and nobody can say which is right.  A test runs the same
  spots through this code and through hs-uploader's and asserts the MEPT
  lines are **byte-identical**; once the server posts on a station's behalf
  there are two implementations of one wire format, and a drift between them
  is invisible because wsprnet accepts both.
- **⛔ Dedup per reporter identity (call, grid), never per version.**  Receivers
  merged under one call can run different software.  Deduping inside each
  version's group posted KPH's and KFS's shared spots twice on 2026-12-24
  (SigMonD hosts beside wsprdaemon 4.0 hosts); wsprnet kept both because the
  version field differed.  Survivors are split by version only for the POSTs.
  The PSKReporter forwarder likewise gives each identity one software string
  (`software_for_identity`), so merged receivers share one ftlib dedup pool.
- **⛔ No leader information means NOT leader.**  Losing the elector is
  exactly when three servers must not each decide they are in charge —
  wsprnet would get every spot three times from three addresses.
- **⛔ A failed POST holds the watermark.**  Advancing past failed spots
  loses them with no record anywhere; a duplicate is harmless because
  wsprnet de-duplicates.  Favour the duplicate.
- **Chunked at 999, and a 100-DUPLICATE cutoff on top of it.**  wsprnet's own
  reply states both: *"Upload limit of 1000 spots or 100 dupes reached."*  The
  1000-spot ceiling is why chunks are 999.  The dupe cutoff is the dangerous
  one: after 100 duplicates wsprnet abandons the **rest of the upload** and
  still answers HTTP 200, so the tail it never read looks posted.  The
  watermark therefore advances only as far as wsprnet says it READ.

**It is inert until a station opts in.**  The selector is `proxy_upload = 1`,
and across the fleet every row is 0.  So it deploys with no effect, stations
move one at a time, and `--dry-run` shows what it would post first.

### The station-level switch (`forward_to_wsprnet`)

rob's spec: *"this would be a single setting that would apply to all spots."*
The station declares it once in `routing.json`; the server turns it into the
`proxy_upload` column the forwarder selects on.  **No schema migration** —
that column has existed since the WsprDaemon client first wrote field 33 of
the enhanced spot line.

```json
{
  "default": {
    "forward_to_pskreporter": true,
    "forward_to_wsprnet": true,
    "wsprnet_reporter": {"call": "AC0G", "grid": "EM38ww"}
  },
  "AC0G=B4_EM38ww/KA9Q_0": {"forward_to_wsprnet": false}
}
```

- **⛔ `forward_to_wsprnet` is THREE-VALUED, and absent ≠ false.**  The legacy
  WsprDaemon client carries this decision *per spot* in field 33.  If a
  missing key read as `false`, upgrading a server would switch those
  stations' proxy uploads off from a file they never shipped — and the
  symptom would be spots quietly absent from wsprnet.org, not an error here.
  Only an explicit key overrides field 33; present, it governs **every** spot
  of that receiver in that tar.
- `routing.json` is now read for **every** tar, not only psk-bearing ones.
  A WSPR-only station (no `ft8/`, no `ft4/`) is exactly the kind that proxies
  its wsprnet uploads; gating the read on `psk_modes` would make the switch
  work or not depending on an unrelated mode being enabled.
- hs-uploader writes the switch **both** into `routing.json` and into field 33
  of every extended line, from one argument, so the two cannot disagree: a
  server predating the routing key reads field 33, and a tar whose
  routing.json were lost still carries the intent in the spots.
- **⚠ Turning it on does not stop the station posting to wsprnet directly.**
  That is hs-uploader's own `WsprNet` pipeline.  Switch them together or
  wsprnet gets both.

### Reporter identity (`wsprdaemon.wsprnet_reporter`)

The one thing a MEPT line *cannot* be derived from the extended row is the
call/grid the site reports to wsprnet **under** — usually its own `rx_sign`,
but not for an operator keeping one unbroken wsprnet history across several
receivers.  A station declares it in `routing.json`; ingest records it in
`wsprdaemon.wsprnet_reporter` (`schema/wsprnet_reporter.sql`), keyed exactly
as `reporter_for()` looks it up.

Resolution order, most specific last: row's own `rx_sign` → station
declaration (ClickHouse) → **operator's overrides file**, which wins, because
a wd admin fixing a misattribution at 02:00 must not be undone by the next
tar from the station that caused it.

- **⛔ A bare `rx_id` is not a key.**  `KA9Q_0`, `rx888-1` are station-local
  names that unrelated sites routinely share; an identity filed under one
  would re-attribute another operator's spots to this site's callsign.  The
  key is `<rx_sign>/<rx_id>`, or `<rx_sign>` for a whole site.
- **An identity with no `call` is dropped whole**, never half-applied: a grid
  alone cannot name a reporter, and honouring the grid while inventing the
  call from `rx_sign` would post real spots from a location the operator
  never claimed.
- The identity insert is a **passenger**, like status: it is not retried and
  never fails the flush.  Losing it degrades to the row's own `rx_sign`,
  which is right for every single-receiver site; losing the spots would be an
  outage.

Tests: `tests/test_wsprnet_forwarder.py` (78) and `tests/test_wsprnet_routing.py`
(14), plus the cross-repo contract test in hs-uploader's
`tests/test_transport_wsprdaemon.py` that asserts the server reads back
exactly what the client wrote.  No ClickHouse or network required.

### The batching window (`--post-interval-sec`, default 300 s)

The forwarder POLLS every `poll_sec` but FETCHES AND POSTS once per
`post_interval_sec`, so several WSPR cycles ride one wsprnet transaction.

Why it exists, measured on this fleet 2026-10-27: a wsprnet transaction costs
~1.5 kB of connection setup over plain HTTP and ~8.9 kB over HTTPS, against
74 B per spot.  At one POST per 2-minute cycle **this proxy posts exactly as
often as the 85 clients it replaced** — so the fleet-wide saving comes only
from skipping TLS, and would vanish the day anyone enables it:

| | MB/day, fleet |
|---|---|
| 85 clients, HTTPS, 1 POST/cycle (what we replaced) | 683.7 |
| server, plain HTTP, 1 POST/cycle | 249.3 |
| server, HTTPS, 1 POST/cycle | **683.7 — no saving at all** |
| server, plain HTTP, 1 POST/10 min | 179.6 |

The per-STATION saving is unaffected by any of this and is the real prize:
a median site drops 19.8 → 2.5 MB/day (87 %), and a 500-spot/day site spends
12,940 B of its link per spot delivered today, 99 % of it overhead.

Two rules the implementation depends on:

- **⛔ The window is enforced by not QUERYING, never by holding rows in
  memory.**  Rows wait in ClickHouse where they are already durable, and the
  watermark stays the only cursor.  An accumulator would put minutes of
  unposted spots in a process a deploy can restart, and they would be lost
  along with the log line that promised them — the same shape as the dry-run
  watermark bug below.
- **⛔ A full batch means there is more**, so it drains immediately instead of
  waiting out the window.  Otherwise the backlog grows by a window every
  window and the only symptom is spots reaching wsprnet later and later,
  never an error.  `DEFAULT_BATCH` is 20,000 because one 5-minute window
  across this fleet is ~8,000 rows.

Cost is latency: a spot appears on wsprnet up to one window after its cycle.
wsprnet stores the spot's OWN timestamp, so nothing is distorted — only its
appearance is later.  `0` restores posting on every poll.

### Staging state (2026-10-27): LIVE on wd30 for AC0G/B4

(Superseded in part: the electors now exist; see "Forwarder election".  The
pin on wd30 stays until the rollout there is done.)

There is **no elector**.  gw1 serves neither `wsprnet-leader.txt` nor
`pskreporter-leader.txt`; the PSKReporter forwarder has never been elected
either, and `/etc/default/pskreporter-forwarder` says so — "Stage 1: only wd30
forwards... Stage 2 (later): deploy elector on gw1, remove this pin."
wsprnet-forwarder stages identically: `WSPRNET_FORWARDER_PIN_LEADER=wd30`.
**The pin is what stops all three servers posting at once**, so do not enable
the service on wd10/wd20 without either the pin or a real elector.

`WSPRNET_FORWARDER_DRY_RUN` is an EnvironmentFile switch; only an explicit
affirmative enables it, so a later `=0` genuinely goes live.

B4 opted in by hand-editing its GENERATED `/etc/hs-uploader/pipelines.toml`
(`forward_to_wsprnet = true`, `wspr-wsprnet` pipeline deleted).  Any `smd apply`
reverts that and B4 returns to posting directly — intended, but surprising.

Proven end to end: B4 tar → gw1/gw2 → reflector → wd30 ingest (`proxy_upload=1`)
→ forwarder → wsprnet.org, confirmed by `wspr.rx` (scraped back **from**
wsprnet) showing AC0G/B4 unbroken across the cutover.

### Five defects only deployment found

Every one was invisible to a test suite written from the same mental model as
the code.  The first two surfaced within minutes of touching real data; the
last two needed a night of it, and the fourth hid the third:

- **One site's spot deleted every other site's.**  `forward_rows` deduped the
  whole batch *before* grouping by reporter.  The dedup key has no receiver in
  it — right on a station, where the duplicates are its own receivers — but
  this server reads every site's rows at once.  2,752 rows from 55 sites
  collapsed to 388.  Group first, dedup inside the group.
- **Dry-run advanced the watermark.**  Idle (non-leader) servers *must*
  advance so failover is gap-free, but dry-run is the same process that goes
  live later, and the staging instructions say to run it first.  Flipping to
  live then skipped exactly what dry-run promised to post: 40 AC0G/B4 spots,
  with the log saying "would forward" and the watermark saying "done".
  Recovered by rewinding the watermark; wsprnet's reply ("40 out of 101 spot(s)
  added") confirmed the count exactly.

- **A 15 s HTTP timeout turned a slow reply into a duplicate storm.**
  wsprnet's own reply measures its speed — *"Processing took 9033
  milliseconds"* for 101 spots, about **89 ms per spot** — so a full
  999-spot upload is ~90 s of work on their side.  At 15 s the forwarder
  abandoned the read, but wsprnet had already ingested the spots; the
  watermark was held, the next pass re-posted the same batch, the backlog
  grew, the next POST was bigger and timed out sooner.  Self-reinforcing.
  It stayed hidden overnight because B4's rate was under the threshold until
  morning: at ~800 spots/h a window is ~7 s of wsprnet processing, at
  ~1,750 spots/h it is ~13 s and crosses the limit.  Cost over one night:
  **61,126 spot-lines transmitted for 14,309 distinct spots — 4.3x** the
  traffic, on a feature whose entire purpose is to cut traffic.  The timeout
  is now 180 s, at least 2x the measured worst case, and a test pins it to
  that measured rate so it cannot be trimmed back.
- **The success counter read one block of a multi-block reply.**  wsprnet
  answers a large upload with one *"N out of M spot(s) added"* sentence **per
  block**, and `_ADDED_RE.search()` took the first.  A 999-spot upload that
  landed in full read back as `0 of 100` — indistinguishable in the journal
  from total rejection.  Over the same night the counter claimed 4,868 added
  against 61,126 sent, while `wspr.rx` — wsprnet's own public record, scraped
  back — matched wd30 hour for hour to within six spots.  **The log was the
  only thing that was wrong.**  The verdict now sums every block and, when
  what wsprnet accounted for differs from what we sent, says so in capitals:
  silent truncation is the one failure here that nothing else can detect.

- **wsprnet's 100-duplicate cutoff silently discarded the tail of a batch.**
  Found by the shortfall warning added for the defect above, on its very
  first POST after deploy: `SENT 999, wsprnet accounted for only 100`.
  Asking wsprnet directly — re-posting 299 already-delivered spots, which is
  harmless because it de-duplicates — produced the sentence that explains
  every "0 of 100" in the journal:

      Upload limit of 1000 spots or 100 dupes reached.
      0 out of 100 spot(s) added
      Processing took 9881 milliseconds.

  So 999 per transaction was never the problem.  But once a duplicate storm
  is under way, **every batch is cut at its first 100 duplicates**, wsprnet
  answers 200, and the old code advanced the watermark over the ~899 spots it
  had never looked at.  A duplicate storm therefore converted itself into
  real loss.  `forward_rows` now returns `stopped_at` — the `ingested_at` of
  the last row wsprnet actually processed, the EARLIEST such point across
  reporters, since one cursor serves them all — and `run_loop` advances only
  to there.  A group that is cut stops posting its later chunks, which would
  hit the same cutoff and deliver nothing but more duplicates.

- **wsprnet got 20x slower and the 180 s timeout became the storm again
  (2026-11-13, v1.1.0).**  Under load wsprnet took 255 s for 123 spots
  (K9TRV-5's own upload log), so 999-spot posts timed out 353 times in 24 h
  on wd30, plus 130 HTTP 500s.  Each timeout held the watermark, wsprnet
  often went on recording, and the re-post a few minutes later raced it:
  ~0.3 % duplicates on wsprnet for KFS, AC0G/B4 and AC0G/B1A, and the
  forwarder ran 2-3 h behind.  Now it posts `DEFAULT_MAX_PER_UPLOAD` = 250
  per transaction (999 stays the hard cap), waits up to 600 s, and after any
  failed pass posts nothing for `RETRY_HOLDOFF_SEC` = 300 s, so wsprnet
  finishes the first copy before the second arrives.  The same fix went into
  the WD client as 8a48999.  Tests pin a 250-spot chunk inside the timeout
  at the slowest measured rate, and the hold-off even with
  `post_interval_sec=0` or a full batch.

### Best SNR across hosts (`WSPRNET_FORWARDER_SETTLE_SEC`, default 120, v1.3.0)

A merged site whose receivers are decoded on DIFFERENT hosts delivers one
spot's reports in different tars, at different times.  Before 1.3.0 a fetch
that fell between them posted the first report alone, and the better one was
then skipped as already on wsprnet.  Measured on wd30 2026-12-03 for KFS (four
receivers, three hosts; KFS/OMNI lands ~148 s after the cycle, the rest
~210 s): 3,812 of 44,579 spots (8.6 %) went out with a worse SNR than KFS had
measured, by up to 45 dB.

- Each pass fetches only rows ingested at least `settle_sec` ago, then
  `fetch_siblings` pulls the same minutes' rows outside the window.
  `pool_with_siblings` adds siblings that arrived after the cutoff to the
  best-SNR pick (a tie keeps the fetched row) and drops a fetched row whose
  spot an earlier pass already handled (a sibling with `ingested_at <= since`),
  so a late report is never posted a second time.
- **⛔ The watermark follows the FETCH, never the pooled rows.**  A late sibling
  carries the `ingested_at` of the fetched row it competes with, so neither
  the cursor nor the duplicate-cutoff point can move past rows not yet fetched.
- Siblings are the same (call, grid, version) group plus the dedup key, which
  is exactly what forward_rows dedups on.  Another site's report of the same
  transmission is never a sibling.
- A failed sibling lookup posts the fetch as 1.2.0 did.  `settle_sec = 0`
  restores 1.2.0 behaviour exactly: no delay and no sibling query.
- Replayed on wd30 against 2 h of real data for KFS (3,535 spots): 0 not
  best, 0 posted twice, 0 missing.

### Skipping what wsprnet already holds (`WSPRNET_FORWARDER_SKIP_KNOWN`, default on)

A POST that times out on our side usually lands on wsprnet anyway.  The
watermark then holds, and each later pass re-posts those spots until
wsprnet's 100-duplicate cutoff stops it: the cursor crept 100 rows per
5-minute window on wd30 on 2026-10-30.  So before each POST the forwarder
asks `wspr.rx` (wsprnet's own record, scraped back) which spots it already
holds, drops them, and counts them as delivered.

- **The match is exact and errs towards "not found".**  Key: the posted
  reporter `call` (after overrides), `tx_sign` verbatim (the scraper does
  not normalise either call), the MEPT minute, and frequency within 10 Hz
  (stands in for band: wspr.rx's `band` is wsprnet's code, spots' is metres).
  A missed match costs a duplicate; a false match would lose a spot.
- **One query per batch**, on wspr.rx's sorting-key prefix (`rx_sign IN`)
  and partition column (`time BETWEEN` the batch's first and last minute).
- **A saving, never a gate.**  A failed lookup warns once per failure
  streak and posts the batch unfiltered.  Scraper lag only means a just-posted
  spot gets posted again, as before.

**Before widening beyond one station**, two things are relations, not code:
attribution (we post under operators' callsigns from our IP) and wsprnet's
rate limiting from a single address.

## Exact cursors and newest-first catch-up (`forward_cursor.py`, 2026-12-18)

Both forwarders (wsprnet 1.5.0, PSKReporter 0.3.0).

- **⛔ A cursor on `ingested_at` must never split one value.**  It is a
  whole-second DateTime stamped once per ingest flush, so thousands of rows
  share each value (up to 14,926 in psk.spots, 3,458 in wsprdaemon.spots).
  Fetching `> cursor ... LIMIT n` and moving to the last row's value skipped
  the rest of its group every time a pass stopped inside one.  The PSK
  forwarder (LIMIT 500) sent **108,774 of 606,784** spots 19-20Z on wd30:
  82 % lost while its cursor looked current.  `trim_group` drops a full
  fetch's last group (fetched whole next pass; a group larger than a fetch
  is fetched on its own), and wsprnet's duplicate cutoff now moves the
  cursor to one second BELOW the cut row (re-read part dropped by
  skip-known after the hold-off).
- PSK: batch 500 → 20,000; "full" is counted on rows FETCHED, not rows kept
  after skipping unsendable ones (499 of 500 looked short → slept).  Idle
  PSK forwarders now jump to the newest row (`newest_ingested`); they used
  to take ONE row per poll, the oldest.
- **Newest first when behind** (Rob: "when catching up upload the newest
  spots, not the oldest").  Behind by more than `--catchup-after-sec`
  (wsprnet 1800, PSK 600; 0 = off; off by default in the config OBJECT so
  old tests keep their meaning), the gap is set aside in `backlog.json`
  beside the watermark and the live cursor jumps to now.  Each pass posts
  live rows first, then one batch of the newest backlog range, newest first
  (wsprnet 5,000 rows, so live rows never wait long behind it).  Ranges
  survive restarts; an unreadable file is logged as NOT being caught up.
  The posted point reported to the electors is the OLDEST unfinished bound.
  A newly promoted host drops a backlog left from an earlier term (its
  start point already covers it).

Tests: `tests/test_forward_cursor.py` (18): in-memory table with heavy ties,
both forwarders' real loops, every row exactly once, newest first;
10 mutations all caught.

## PSK forwarder stop = flush (0.4.0, 2026-12-20)

- **⛔ ftlib holds spots IN MEMORY** for one upload interval (300 s), and the
  watermark moves when they are ENQUEUED.  Its timers are non-daemon
  threads, so after `run_loop` returned Python waited on them, systemd
  SIGKILLed it at its 90 s stop timeout, and the queue was lost: every stop
  or deploy was a kill.  Found in the Dec 20 failover drill (one wd30
  process enqueued 34,339 rows and uploaded 0).
- On stop (and on a crash in `main`) `flush_on_stop` calls each instance's
  `close()` (cancel timer, upload now) in parallel, bounded by
  `FLUSH_ON_STOP_SEC` = 120 s; the unit's `TimeoutStopSec` is 180.  Spots
  still unsent are logged as an ERROR with their count.
- A hard kill (OOM, power) still loses up to 5 min of queue.

Tests: `tests/test_pskreporter_stop_flush.py` (7), including the real ftlib
class in a subprocess (`FTLIB_PATH`, or skipped), with a control that shows
the hang.

## Forwarder election (`forward_election.py`, `forward_elector.py`, 2026-12-18)

**Why.**  Dec 17-18 2026 wd30's root disk fell under the reflector's
25%-free rule; gw1 and gw2 queued everything for it and wd30 stored nothing
for 16 h.  wd30 was the only forwarder (pinned), so every proxied station
vanished from wsprnet though wd10 and wd20 held every spot.  The old
gw1-only elector (deleted) would not have helped: it TCP-probed ClickHouse
port 9000, which answered all night.

**Shape.**
- `forward_elector.py` runs on **each** gateway (`forward-elector.service`,
  system python3, stdlib only).  Every 60 s, for each candidate and each
  service, it checks: its own reflector queue to the candidate (oldest file
  ≤ 10 min); the candidate's row in `wsprdaemon.forwarder_status`, read via
  the public read-only HTTP port on the wd-mesh (10.112.0.x:80; `public_web`
  can read `wsprdaemon.*` but not `psk.*`, which is why the forwarder
  reports the newest source row itself): row ≤ 10 min old, newest
  forwardable row ≤ 15 min behind the freshest candidate, and a leader not
  stalled (> 30 min behind AND no clean pass for 2 h — a catch-up pass alone
  ran up to 41 min on Dec 18).  Hysteresis: 5 bad
  probes demote, 30 good restore, kept across restarts in
  `/var/lib/wsprdaemon/forward_elector/health.json`.  Serves
  `http://<wg-mesh addr>:8098/{wsprnet,pskreporter}.json` with every
  candidate's verdict and reasons, not just a winner.
- Each forwarder reads both documents (fresh ≤ 5 min).  Leader = first in
  `PREFERENCE` that **every reachable elector** calls healthy (stations
  upload to both gateways, so a server one gateway can't feed lacks those
  stations); failing that, the first any elector calls healthy.  No
  document, or nobody healthy: **keep the last decision**.  Cold start with
  no document: idle.  A pin in any document wins; conflicting pins cancel.
- Every forwarder writes its status row once a minute from its own thread
  and connection (`Heartbeat`: a busy loop must still look alive; a
  passenger: failures warn once and never touch forwarding): role,
  `posted_through` (leader only), `last_ok_at`, `newest_source`.
- **⛔ A promoted forwarder starts from its PREDECESSOR'S POSTED POINT**, not
  its own idle watermark: the idle cursor tracks arrivals, and on Dec 18
  wd30 had posted 16 h less than had arrived.  The electors remember each
  candidate's last posted point, because the dead leader is exactly the one
  that can't be asked.  Unknown predecessor: wsprnet goes back 24 h
  (skip-known drops what wsprnet holds); PSKReporter, with no such filter,
  keeps its own cursor.  A host whose role file says it was already leader
  keeps its own watermark.  Never more than 48 h back.
- ⛔ The host name is **inlined** in the status query, validated as a bare
  name: wd10/wd30's public port refuses query parameters
  (UNKNOWN_QUERY_PARAMETER), found by the first live probe.

**Rollout** (not yet done as of this commit): wd10/wd20 to current main;
install both forwarders there in dry-run with the wd30 pin kept; start
`forward-elector` on both gateways (`install-forward-elector.sh`: copies the
files to /usr/local/lib/wsprdaemon, never pulls a gateway checkout) and
watch the documents; failover drills;
then remove the pins.

Tests: `tests/test_forward_election.py` (53, incl. drills: Dec-17 disk
full, wd30 unreachable, one gateway cut off, recovery, never-installed
forwarder, restart) — no ClickHouse or network.  Mutation-checked.

## wsprnet.org delivery check (`wsprnet_validator.py`)

Every station's WSPR spots reach the WD servers (`wsprdaemon.spots`) and,
separately, wsprnet.org — directly (WD client, hs-uploader) or via
`wsprnet_forwarder.py`.  The scraper copies wsprnet back into `wspr.rx`, so a
spot in the first and not the second is one the station meant to report and
wsprnet never recorded.  Until 2026-11-14 nothing compared them, and the
WSPRnet audit of 2026-11-13 found hs-uploader losing 7-15 % and the WD client
duplicating 0.5 %, months after both began.

Runs hourly on wd30 (`wsprnet-validator.timer`, oneshot, ~3 s against
26 h of data).  Each run re-judges `[now-30h, now-4h)` in whole hours, so a
late scrape replaces an earlier "missing"; the newest 4 h are never judged.

- **Match key = the forwarder's:** reporter (rx_sign, mapped through
  `wsprnet_reporter` + the overrides file in `reporter_for()` order), minute,
  wsprnet band code (integer MHz), tx_sign without angle brackets; `<...>` is
  never expected.  Multi-receiver rows collapse to one expected spot.
- **Tables:** `wsprdaemon.wsprnet_validation` per (hour, reporter):
  wd_spots / on_wsprnet / missing / extra_on_wsprnet / dup_identical /
  dup_diff_snr; `wsprdaemon.wsprnet_missing` one row per missing spot;
  read it through the view `wsprnet_missing_current`.  Missing rows are
  inserted before the summary, whose `checked_at` publishes them.
- **Status:** `absent` (< 10 % found: uploads off, or posting under another
  call — look at `extra_on_wsprnet` of the call it might use) is not an
  alert unless the reporter was `reporting` the 24 h before.  Alerts
  (journal WARNING + `/var/lib/wsprdaemon/wsprnet_validator/latest.txt`):
  > 2 % missing or > 1 % identical duplicates over the newest 6 settled hours.
- **Baseline, 2026-11-13 16:00 .. 11-14 18:00 UTC:** almost every reporting
  station 0.01-0.7 % missing; the floor is spots wsprnet rejects on purpose
  (no grid, bad call), which count as missing.  `extra_on_wsprnet` large =
  the reporter also runs another decoder (WD4ELG) or another receiver posts
  under its call.

```bash
wsprnet_validator.py run --dry-run           # judge now, print, write nothing
wsprnet_validator.py report --hours 24       # from stored results
wsprnet_validator.py missing --reporter AB4EJ --hours 24
```

Tests: `tests/test_wsprnet_validator.py` (no ClickHouse needed).

## Gateway receipts

The reflector writes one receipt line per tarball verdict. The file is `/home/<login>/receipts/YYYY-MM-DD.tsv`, dated in UTC.
Each line has six tab-separated columns: UTC time, login, tar name, size in bytes, sha256, verdict.
The verdict is `queued` or `corrupt`. The reflector writes `queued` once every destination queue holds the tarball, before it deletes the source. It writes `corrupt` before it deletes or quarantines a bad file.
A receipt never holds a tarball, only its name, size and hash.
The `noisegraphs` login gets receipts like any other login.
The scanner reads only `uploads/`, so it never reads the `receipts/` directory.
The reflector keeps receipts for 14 days (`receipt_retain_days`) and prunes them hourly. Set `receipts_enabled` to false to turn them off.
A receipt failure never changes queueing, deletion or corrupt handling. The reflector logs it and counts it.
The count lives in the reflector process, one streak per login. Each login warns once when its streak starts. A success for that login ends its streak.
A verdict line can repeat. This happens when the reflector cannot delete the original, so it judges the same file again next cycle. The station drops repeats by sha256.
The reflector opens the receipts directory and the day file with `O_NOFOLLOW`, so it never follows a symlink. It sets 0755 and 0644 only on what it creates. An admin's own mode on an existing directory or file stays.
The reflector writes only into a receipts directory it owns that nobody else can write. It writes only to a regular, single-link day file it owns. It opens that file non-blocking, so a planted FIFO fails at once and never stalls the queue.
`receipts_home_dir` exists for tests. It defaults to `/home`.
