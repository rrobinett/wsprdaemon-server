"""Every ClickHouse table says how long it keeps its rows.

A table with no TTL grows until the disk fills.  So each CREATE TABLE carries a
``TTL`` clause, or one comment line inside the statement

    -- keep: <why these rows stay for good>

BACKLOG holds the tables that had neither on 2026-12-16.  It only shrinks: a
new table must declare, and a table that declares must leave the list.

The shell scripts and tar-bulk-loader.py copy existing tables and are not read.
A table already on a server keeps its old TTL until someone runs ALTER TABLE;
this test reads the source only.
"""
import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]

BACKLOG = frozenset([
    "schema/psk.spots.sql: psk.spots",
    "schema/psk_reporter.sql: psk.reporter",
    "schema/sigmondb.sql: sigmondb.arrival",
    "schema/sigmondb.sql: sigmondb.capture",
    "schema/sigmondb.sql: sigmondb.chirp",
    "schema/sigmondb.sql: sigmondb.chirp_log",
    "schema/sigmondb.sql: sigmondb.chirp_reject_local",
    "schema/sigmondb.sql: sigmondb.heard_state",
    "schema/sigmondb.sql: sigmondb.hfdl_frame",
    "schema/sigmondb.sql: sigmondb.hfdl_heard",
    "schema/sigmondb.sql: sigmondb.hfdl_listen",
    "schema/sigmondb.sql: sigmondb.hfdl_squitter",
    "schema/sigmondb.sql: sigmondb.path",
    "schema/sigmondb.sql: sigmondb.receiver",
    "schema/sigmondb.sql: sigmondb.scout_dwell",
    "schema/sigmondb.sql: sigmondb.set_aside",
    "schema/sigmondb.sql: sigmondb.solution",
    "schema/sigmondb.sql: sigmondb.sweep",
    "schema/sigmondb.sql: sigmondb.transmitter",
    "schema/sigmondb.sql: sigmondb.waveform",
    "schema/wspr.rx.sql: wspr.rx",
    "schema/wsprnet_reporter.sql: wsprdaemon.wsprnet_reporter",
    "wsprdaemon_server.py: {config['clickhouse_database']}.{config['clickhouse_noise_table']}",
    "wsprdaemon_server.py: {config['clickhouse_database']}.{config['clickhouse_spots_table']}",
    "wsprdaemon_server.py: {db}.{PSK_REPORTER_TABLE}",
    "wsprdaemon_server.py: {db}.{WSPRNET_REPORTER_TABLE}",
    "wsprdaemon_server.py: {psk_db}.{psk_table}",
    "wsprnet_scraper.py: {config['clickhouse_database']}.{config['clickhouse_table']}",
])

CREATE = re.compile(r"^[ \t]*CREATE TABLE (?:IF NOT EXISTS )?(\S+)", re.M)


def unbounded_tables(text):
    """Names of the tables in *text* with neither a TTL nor a keep reason."""
    found = set()
    for m in CREATE.finditer(text):
        for line in text[m.start():].splitlines()[1:]:
            code = line.split("--", 1)[0].rstrip()
            if re.match(r"\s*TTL\s+\S", code) or re.search(r"-- keep: \S", line):
                break
            if code.endswith((";", '"""', "'''")) or CREATE.match(line):
                found.add(m.group(1))
                break
        else:
            found.add(m.group(1))
    return found


def repo_tables():
    sources = [*REPO.glob("schema/*.sql"), *REPO.glob("sigmondb/**/*.sql"),
               REPO / "wsprdaemon_server.py", REPO / "wsprnet_scraper.py",
               REPO / "wsprnet_validator.py"]
    return {f"{p.relative_to(REPO)}: {t}"
            for p in sources for t in unbounded_tables(p.read_text())}


def test_no_new_table_without_a_retention():
    new = repo_tables() - BACKLOG
    assert not new, f"add TTL or '-- keep: <reason>' to: {sorted(new)}"


def test_backlog_only_holds_tables_that_still_lack_one():
    done = BACKLOG - repo_tables()
    assert not done, f"declared, renamed or gone; drop from BACKLOG: {sorted(done)}"


def test_a_planted_table_is_caught():
    ddl = '''
CREATE TABLE IF NOT EXISTS a.bare
(t DateTime)  -- TTL is undecided; see the ledger
ENGINE = MergeTree
ORDER BY t;

CREATE TABLE a.expires
(t DateTime)
ENGINE = MergeTree
ORDER BY t
TTL t + INTERVAL 30 DAY;

CREATE TABLE a.kept
-- keep: one row per transmitter
(t DateTime) ENGINE = MergeTree ORDER BY t;

CREATE TABLE a.no_reason
-- keep:
(t DateTime) ENGINE = MergeTree ORDER BY t;

CREATE TABLE a.no_semicolon
(t DateTime) ENGINE = MergeTree ORDER BY t
'''
    assert unbounded_tables(ddl) == {"a.bare", "a.no_reason", "a.no_semicolon"}
