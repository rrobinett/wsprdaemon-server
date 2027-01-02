#!/usr/bin/env python3
"""
WSPRDAEMON Server - Process .tbz files from wsprdaemon clients
Usage: wsprdaemon_server.py --clickhouse-user <user> --clickhouse-password <pass> [options]
"""

import io
import itertools
import argparse
import base64
import hashlib
import json
import sys
import time
import os
import re
import tarfile
import shlex
import shutil
import subprocess
import queue
import threading
import tempfile
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor, as_completed
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from datetime import datetime, timezone
import clickhouse_connect       # HTTP client — used only for the admin setup queries
import clickhouse_driver        # native TCP client — used for the hot insert path (port 9000)
import logging

# Version
VERSION = "2.32.0"  # upload_account: which gateway login delivered each spot

# Default configuration
DEFAULT_CONFIG = {
    'clickhouse_host': 'localhost',
    'clickhouse_port': 8123,         # HTTP port — used only by the admin client
    'clickhouse_native_port': 9000,  # native TCP port — used by the data-path insert client
    'clickhouse_user': '',
    'clickhouse_password': '',
    'clickhouse_database': 'wsprdaemon',
    'clickhouse_spots_table': 'spots',
    'clickhouse_noise_table': 'noise',
    # psk.spots ingestion (FT8/FT4/MSK144/...): off by default during rollout.
    # Flip via env WSPRDAEMON_INGEST_PSK=1 or --ingest-psk.
    'ingest_psk': False,
    'clickhouse_psk_database': 'psk',
    'clickhouse_psk_spots_table': 'spots',
    'psk_modes': ['ft8', 'ft4', 'msk144'],   # peer subdirs scanned at tar root
    'max_psk_per_insert': 50000,
    'batch_flush_psk': 50000,
    # station.heartbeat ingestion (status/ peer subdir): off by default
    # during rollout, exactly as psk ingestion was.
    # Flip via env WSPRDAEMON_INGEST_STATUS=1 or --ingest-status.
    'ingest_status': False,
    'clickhouse_status_database': 'station',
    'clickhouse_status_table': 'heartbeat',
    'status_subdir': 'status',
    'max_status_per_insert': 50000,
    'batch_flush_status': 5000,
    # sigmondb.{arrival,capture,station_drift,station_status,sweep,scout_dwell,hfdl_frame,hfdl_heard,
    # hfdl_listen} ingestion (chirp/ peer subdir): off by default, like psk and status.
    # Flip via env WSPRDAEMON_INGEST_CHIRP=1 or --ingest-chirp.
    'ingest_chirp': False,
    'chirp_subdir': 'chirp',
    'max_chirp_per_insert': 50000,
    'batch_flush_chirp': 50000,
    'incoming_tbz_dirs': [],  # Must be specified via --incoming-dirs
    'extraction_dir': '/tmp/wsprdaemon/extraction',
    'processed_tbz_file': '/var/lib/wsprdaemon/wsprdaemon/processed_tbz_list.txt',
    'max_processed_file_size': 1000000,
    'max_spots_per_insert': 50000,
    'max_noise_per_insert': 50000,
    'loop_interval': 10,
    'batch_flush_spots': 100000,   # flush accumulated spots when this many are pending. Native TCP inserts (clickhouse-driver, port 9000) handle 100k in ~0.2s reliably; the 25k value was a workaround for the HTTP timeout that bit us during the catch-up burst
    'batch_flush_noise': 50000,    # flush accumulated noise when this many are pending
    'batch_flush_seconds': 10,     # flush if this many seconds have passed since last flush
    'extraction_workers': 0,       # parallel extraction workers; 0 = auto. With processes uses all cores up to 64; with threads, min(32, cpu_count).
    'extraction_use_processes': True,  # True = ProcessPoolExecutor (bypasses GIL); False = ThreadPoolExecutor
    'tmpfs_staging_dir': '/tmp/wsprdaemon/tbz_staging',  # copy tbz here before extraction
    'tmpfs_staging_mb': 4096       # max MB to stage in RAM at once (default 4GB)
}

# Logging configuration
LOG_FILE = 'wsprdaemon_server.log'
LOG_MAX_BYTES = 10 * 1024 * 1024  # 10MB
LOG_KEEP_RATIO = 0.75

class TruncatingFileHandler(logging.FileHandler):
    """File handler that truncates to newest 75% when file grows too large"""

    def __init__(self, filename, max_bytes, keep_ratio=0.75):
        self.max_bytes = max_bytes
        self.keep_ratio = keep_ratio
        super().__init__(filename, mode='a', encoding='utf-8')

    def emit(self, record):
        """Emit a record, truncating file if needed"""
        super().emit(record)
        self.check_truncate()

    def check_truncate(self):
        """Check file size and truncate if needed"""
        try:
            if os.path.exists(self.baseFilename):
                current_size = os.path.getsize(self.baseFilename)
                if current_size > self.max_bytes:
                    self.truncate_file()
        except Exception as e:
            print(f"Error checking log file size: {e}")

    def truncate_file(self):
        """Keep the newest lines that fit in keep_ratio of max_bytes, as bytes.

        Bytes, not text: one byte that is not UTF-8 (a cut character; wd30 2026-12-08) made every
        text read raise, so the log grew past its cap unchecked.  The file is rewritten in place,
        so the handler's open stream keeps appending to it."""
        try:
            if self.stream is not None:
                self.stream.flush()
            with open(self.baseFilename, 'rb') as f:
                lines = f.readlines()
            budget = int(self.max_bytes * self.keep_ratio)
            kept, size = [], 0
            for line in reversed(lines):
                if kept and size + len(line) > budget:
                    break
                kept.append(line)
                size += len(line)
            kept.reverse()
            head = ("[Log truncated - kept newest %d of %d lines]\n" % (len(kept), len(lines))).encode()
            old_size = sum(len(line) for line in lines)
            with open(self.baseFilename, 'r+b') as f:
                f.write(head)
                f.writelines(kept)
                f.truncate()
            logging.info(f"Log file truncated from {old_size:,} to {os.path.getsize(self.baseFilename):,} bytes")
        except Exception as e:
            print(f"Error truncating log file: {e}")


def setup_logging(log_file=None, max_bytes=LOG_MAX_BYTES, keep_ratio=LOG_KEEP_RATIO, verbosity=0):
    """Setup logging - either to file OR console, not both
    
    verbosity levels:
        0: WARNING and ERROR only
        1: INFO + WARNING + ERROR
        2+: DEBUG + INFO + WARNING + ERROR
    """
    logger = logging.getLogger()
    
    # Set level based on verbosity
    if verbosity == 0:
        logger.setLevel(logging.WARNING)
    elif verbosity == 1:
        logger.setLevel(logging.INFO)
    else:
        logger.setLevel(logging.DEBUG)
    
    logger.handlers.clear()

    if log_file:
        file_handler = TruncatingFileHandler(log_file, max_bytes, keep_ratio)
        file_formatter = logging.Formatter('[%(asctime)s] %(levelname)s: %(message)s',
                                          datefmt='%Y-%m-%d %H:%M:%S')
        file_handler.setFormatter(file_formatter)
        logger.addHandler(file_handler)
    else:
        console_handler = logging.StreamHandler()
        console_formatter = logging.Formatter('[%(asctime)s] %(levelname)s: %(message)s',
                                             datefmt='%Y-%m-%d %H:%M:%S')
        console_handler.setFormatter(console_formatter)
        logger.addHandler(console_handler)

    return logger


def log(message: str, level: str = "INFO"):
    """Log a message at the specified level"""
    logger = logging.getLogger()
    level_map = {
        'DEBUG': logging.DEBUG,
        'INFO': logging.INFO,
        'WARNING': logging.WARNING,
        'ERROR': logging.ERROR,
        'CRITICAL': logging.CRITICAL
    }
    logger.log(level_map.get(level, logging.INFO), message)
    # Force flush to disk
    for handler in logger.handlers:
        handler.flush()


def setup_system_directories(wspr_user: str = "wsprdaemon", wspr_group: str = "wsprdaemon") -> bool:
    """Setup system directories and systemd-tmpfiles.d configuration
    
    This ensures all required directories exist and persist across reboots.
    Must be run as root during installation/setup.
    """
    try:
        import pwd
        import grp
        
        # Get UID and GID
        try:
            uid = pwd.getpwnam(wspr_user).pw_uid
            gid = grp.getgrnam(wspr_group).gr_gid
        except KeyError:
            log(f"User {wspr_user} or group {wspr_group} doesn't exist - skipping system setup", "WARNING")
            return True  # Don't fail if running as non-root during development
        
        # Required directories
        required_dirs = [
            "/var/log/wsprdaemon",
            "/var/lib/wsprdaemon",
            "/var/spool/wsprdaemon",
            "/tmp/wsprdaemon"
        ]
        
        log("Setting up system directories...", "INFO")
        for dir_path in required_dirs:
            path = Path(dir_path)
            if not path.exists():
                log(f"Creating {dir_path}", "INFO")
                path.mkdir(parents=True, exist_ok=True)
                os.chown(dir_path, uid, gid)
                os.chmod(dir_path, 0o755)
            else:
                log(f"Directory exists: {dir_path}", "DEBUG")
        
        # Create systemd-tmpfiles.d configuration
        # This ensures /tmp/wsprdaemon is created on every boot
        tmpfiles_conf = Path("/etc/tmpfiles.d/wsprdaemon.conf")
        if not tmpfiles_conf.exists():
            log("Creating systemd-tmpfiles.d configuration...", "INFO")
            tmpfiles_content = f"""# WSPRDAEMON temporary directories
# Type  Path              Mode  User         Group        Age  Argument
d       /tmp/wsprdaemon   0755  {wspr_user}  {wspr_group}  -    -
"""
            tmpfiles_conf.write_text(tmpfiles_content)
            
            # Apply the configuration immediately
            try:
                subprocess.run(
                    ["systemd-tmpfiles", "--create", str(tmpfiles_conf)],
                    check=True,
                    capture_output=True
                )
                log("Applied tmpfiles.d configuration", "INFO")
            except subprocess.CalledProcessError as e:
                log(f"Warning: Could not apply tmpfiles.d: {e}", "WARNING")
            except FileNotFoundError:
                log("Warning: systemd-tmpfiles command not found", "WARNING")
        else:
            log("tmpfiles.d configuration already exists", "DEBUG")
        
        # Create logrotate configuration
        logrotate_conf = Path("/etc/logrotate.d/wsprdaemon")
        if not logrotate_conf.exists():
            log("Creating logrotate configuration...", "INFO")
            logrotate_content = f"""/var/log/wsprdaemon/*.log {{
    daily
    rotate 30
    compress
    delaycompress
    missingok
    notifempty
    create 0644 {wspr_user} {wspr_group}
    sharedscripts
    postrotate
        systemctl reload wsprdaemon_server@*.service > /dev/null 2>&1 || true
    endscript
}}
"""
            logrotate_conf.write_text(logrotate_content)
            log("Created logrotate configuration", "INFO")
        else:
            log("logrotate configuration already exists", "DEBUG")
        
        log("System setup complete", "INFO")
        return True
        
    except PermissionError:
        log("Permission denied - system setup requires root privileges", "WARNING")
        log("Run with sudo to set up system directories and tmpfiles.d", "WARNING")
        return True  # Don't fail - directories might already exist
    except Exception as e:
        log(f"Error during system setup: {e}", "ERROR")
        return False


def setup_clickhouse_tables(admin_user: str, admin_password: str,
                           config: Dict) -> bool:
    """Setup ClickHouse database and tables (assumes admin user already exists)"""
    try:
        # Connect as admin user directly
        log(f"Connecting to ClickHouse as {admin_user}...", "INFO")
        admin_client = clickhouse_connect.get_client(
            host=config['clickhouse_host'],
            port=config['clickhouse_port'],
            username=admin_user,
            password=admin_password
        )

        # Create database if not exists
        result = admin_client.query(
            f"SELECT 1 FROM system.databases WHERE name = '{config['clickhouse_database']}'"
        )
        if not result.result_rows:
            log(f"Creating database {config['clickhouse_database']}...", "INFO")
            admin_client.command(f"CREATE DATABASE {config['clickhouse_database']}")
            log(f"Database {config['clickhouse_database']} created", "INFO")
        else:
            log(f"Database {config['clickhouse_database']} already exists", "INFO")

        # Create spots table
        #   - azimuth/rx_azimuth are Int16: values are 0-360° but -999 is used
        #     as a "no data" sentinel, so unsigned types would corrupt that value.
        #   - id is an ALIAS (cityHash64) so wspr.rocks can use the same SELECT
        #     query against both wspr.rx and wsprdaemon.spots.
        #   - ReplacingMergeTree so re-runs are idempotent
        create_spots_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {config['clickhouse_database']}.{config['clickhouse_spots_table']}
        (
            time          DateTime                          CODEC(Delta(4), ZSTD(1)),
            band          Int16                             CODEC(T64, ZSTD(1)),
            rx_sign       LowCardinality(String)            CODEC(LZ4),
            rx_lat        Float32                           CODEC(Delta(4), ZSTD(3)),
            rx_lon        Float32                           CODEC(Delta(4), ZSTD(3)),
            rx_loc        LowCardinality(String)            CODEC(LZ4),
            tx_sign       LowCardinality(String)            CODEC(LZ4),
            tx_lat        Float32                           CODEC(Delta(4), ZSTD(3)),
            tx_lon        Float32                           CODEC(Delta(4), ZSTD(3)),
            tx_loc        LowCardinality(String)            CODEC(LZ4),
            distance      Int32                             CODEC(T64, ZSTD(1)),
            azimuth       Int16                             CODEC(T64, ZSTD(1)),
            rx_azimuth    Int16                             CODEC(T64, ZSTD(1)),
            frequency     UInt64                            CODEC(Delta(8), ZSTD(3)),
            power         Int8                              CODEC(T64, ZSTD(1)),
            snr           Int8                              CODEC(Delta(4), ZSTD(3)),
            drift         Int8                              CODEC(Delta(4), ZSTD(3)),
            version       LowCardinality(Nullable(String))  CODEC(LZ4),
            code          Int8                              CODEC(ZSTD(1)),
            frequency_mhz Float64                           CODEC(Delta(8), ZSTD(3)),
            rx_id         LowCardinality(String)            CODEC(LZ4),
            v_lat         Float32                           CODEC(Delta(4), ZSTD(3)),
            v_lon         Float32                           CODEC(Delta(4), ZSTD(3)),
            c2_noise      Float32                           CODEC(Delta(4), ZSTD(3)),
            sync_quality  UInt16                            CODEC(ZSTD(1)),
            dt            Float32                           CODEC(Delta(4), ZSTD(3)),
            decode_cycles UInt32                            CODEC(T64, ZSTD(1)),
            jitter        Int16                             CODEC(T64, ZSTD(1)),
            rms_noise     Float32                           CODEC(Delta(4), ZSTD(3)),
            blocksize     UInt16                            CODEC(T64, ZSTD(1)),
            metric        Int32                             CODEC(T64, ZSTD(1)),
            osd_decode    UInt8                             CODEC(T64, ZSTD(1)),
            nhardmin      UInt16                            CODEC(T64, ZSTD(1)),
            ipass         UInt8                             CODEC(T64, ZSTD(1)),
            proxy_upload  UInt8                             CODEC(T64, ZSTD(1)),
            ov_count      UInt32                            CODEC(T64, ZSTD(1)),
            rx_status     LowCardinality(String) DEFAULT 'No Info' CODEC(LZ4),
            band_m        Int16                             CODEC(T64, ZSTD(1)),
            ingested_at   DateTime DEFAULT toDateTime(0)    CODEC(Delta(4), ZSTD(3)),
            upload_account LowCardinality(String) DEFAULT '' CODEC(ZSTD(1)),
            id            UInt64 ALIAS cityHash64(rx_sign, tx_sign, band, rx_id, time, frequency)
        )
        ENGINE = ReplacingMergeTree()
        PARTITION BY toYYYYMM(time)
        ORDER BY (rx_sign, tx_sign, band, rx_id, time)
        SETTINGS index_granularity = 32768, min_age_to_force_merge_seconds = 120
        """
        admin_client.command(create_spots_table_sql)
        log(f"Table {config['clickhouse_database']}.{config['clickhouse_spots_table']} ready", "INFO")

        # Create noise table
        #   site     = rx callsign from RX_SITE directory  (e.g. AC0G/ND)
        #   receiver = rx device from RECEIVER directory   (e.g. KA9Q_DXE)
        #   rx_loc   = Maidenhead grid from RX_SITE suffix (e.g. EN16ov)
        #   band     = band string from BAND directory     (e.g. '17', '60eu')
        #   rms_level / c2_level = fields[12] / fields[13] from the 15-field noise line
        #   ov       = fields[14], A/D overload count
        create_noise_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {config['clickhouse_database']}.{config['clickhouse_noise_table']}
        (
            time       DateTime                CODEC(Delta(4), ZSTD(1)),
            site       LowCardinality(String)  CODEC(LZ4),
            receiver   LowCardinality(String)  CODEC(LZ4),
            rx_loc     LowCardinality(String)  CODEC(LZ4),
            band       LowCardinality(String)  CODEC(LZ4),
            rms_level  Float32                 CODEC(Delta(4), ZSTD(3)),
            c2_level   Float32                 CODEC(Delta(4), ZSTD(3)),
            ov         Int32                   CODEC(T64, ZSTD(1)),
            upload_account LowCardinality(String) DEFAULT '' CODEC(ZSTD(1))
        )
        ENGINE = ReplacingMergeTree()
        PARTITION BY toYYYYMM(time)
        ORDER BY (time, site, receiver, band)
        SETTINGS index_granularity = 8192
        """
        admin_client.command(create_noise_table_sql)
        log(f"Table {config['clickhouse_database']}.{config['clickhouse_noise_table']} ready", "INFO")

        ensure_spots_ingested_at(admin_client, config)
        ensure_noise_ingested_at(admin_client, config)

        ensure_upload_account(admin_client, config['clickhouse_database'],
                              config['clickhouse_spots_table'])
        ensure_upload_account(admin_client, config['clickhouse_database'],
                              config['clickhouse_noise_table'])

        setup_wsprnet_reporter_table(admin_client, config)

        if config.get('ingest_psk'):
            setup_psk_tables(admin_client, config)
            ensure_upload_account(admin_client, config['clickhouse_psk_database'],
                                  config['clickhouse_psk_spots_table'])
            setup_psk_reporter_table(admin_client, config)
            setup_psk_software_table(admin_client, config)

        if config.get('ingest_status'):
            setup_status_tables(admin_client, config)

        if config.get('ingest_chirp'):
            # Chirp is the passenger: a sigmondb fault turns chirp ingestion
            # off and never fails setup, so spots keep flowing.
            try:
                from sigmondb import ddl as _sigmondb_ddl
                _sigmondb_ddl.ensure_schema(admin_client)
            except Exception as e:
                log(f"sigmondb schema setup failed; chirp ingestion "
                    f"DISABLED: {e}", "ERROR")
                config['ingest_chirp'] = False

        return True

    except Exception as e:
        log(f"Setup failed: {e}", "ERROR")
        import traceback
        traceback.print_exc()
        return False


def find_tbz_files(dirs: List[str], chunk_size: int = 10000) -> List[Path]:
    """Find up to chunk_size .tbz files across the specified directories.

    Uses os.scandir() to stream directory entries rather than glob() which
    collects all entries before returning.  Returns at most chunk_size files
    sorted within the chunk so processing is roughly chronological.
    With 2.4M files this avoids the multi-minute sort that blocked startup.
    """
    tbz_files = []
    for directory in dirs:
        dir_path = Path(directory)
        if not dir_path.exists() or not dir_path.is_dir():
            continue
        try:
            with os.scandir(dir_path) as it:
                for entry in it:
                    if entry.name.endswith('.tbz') and entry.is_file():
                        tbz_files.append(Path(entry.path))
                        if len(tbz_files) >= chunk_size:
                            return sorted(tbz_files)
        except Exception as e:
            log(f"Error scanning {directory}: {e}", "WARNING")
    return sorted(tbz_files)


def load_processed_set(processed_file: Path) -> set:
    """Load the set of already-processed tbz file paths from disk."""
    if not processed_file.exists():
        return set()
    try:
        with open(processed_file, 'r') as f:
            return set(line.strip() for line in f if line.strip())
    except Exception as e:
        log(f"Error reading processed file: {e}", "WARNING")
        return set()


def is_tbz_processed(tbz_file: Path, processed_set: set) -> bool:
    """Check if a .tbz file has already been processed (uses pre-loaded set)."""
    return str(tbz_file) in processed_set


def mark_tbz_processed(tbz_file: Path, processed_file: Path, max_size: int):
    """Append a tbz file path to the processed list.

    Uses append mode to avoid rewriting the entire file on every call.
    Truncation to newest 75% only happens when the file exceeds max_size.
    """
    processed_file.parent.mkdir(parents=True, exist_ok=True)

    # Check size before appending — only truncate when needed
    try:
        current_size = processed_file.stat().st_size if processed_file.exists() else 0
    except Exception:
        current_size = 0

    if current_size > max_size:
        # Read, truncate to newest 75%, rewrite
        try:
            with open(processed_file, 'r') as f:
                entries = [line.strip() for line in f if line.strip()]
            keep_count = max(1, int(len(entries) * 0.75))
            entries = entries[-keep_count:]
            with open(processed_file, 'w') as f:
                f.write('\n'.join(entries) + '\n')
            log(f"Truncated processed file to {keep_count} entries", "INFO")
        except Exception as e:
            log(f"Error truncating processed file: {e}", "WARNING")

    # Append new entry
    try:
        with open(processed_file, 'a') as f:
            f.write(f"{tbz_file}\n")
    except Exception as e:
        log(f"Error writing processed file: {e}", "ERROR")


# ---------------------------------------------------------------------------
# psk.spots ingestion (Phase 2 PR 1)
# ---------------------------------------------------------------------------

def setup_status_tables(admin_client, config: Dict) -> None:
    """Ensure `station.heartbeat` exists (idempotent).

    Schema mirrors schema/station.heartbeat.sql, kept inline for the same
    reason setup_psk_tables is: a fresh wd{10,20,30} must self-bootstrap
    without an out-of-band SQL apply step.
    """
    db = config['clickhouse_status_database']
    table = config['clickhouse_status_table']

    result = admin_client.query(
        f"SELECT 1 FROM system.databases WHERE name = '{db}'")
    if not result.result_rows:
        log(f"Creating database {db}...", "INFO")
        admin_client.command(f"CREATE DATABASE {db}")

    admin_client.command(f"""
    CREATE TABLE IF NOT EXISTS {db}.{table}
    (
        `received_at`    DateTime               CODEC(Delta(4), ZSTD(3)),
        `ingested_at`    DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3)),
        `station`        LowCardinality(String) CODEC(ZSTD(3)),
        `host_id`        LowCardinality(String) CODEC(ZSTD(3)),
        `role`           LowCardinality(String) CODEC(ZSTD(3)),
        `gateway`        LowCardinality(String) CODEC(ZSTD(3)),
        `callsign`       LowCardinality(String) CODEC(ZSTD(3)),
        `grid`           LowCardinality(String) CODEC(ZSTD(3)),
        `emitted_at`     DateTime               CODEC(Delta(4), ZSTD(3)),
        `interval_sec`   UInt16                 CODEC(ZSTD(3)),
        `schema_version` UInt16                 CODEC(ZSTD(3)),
        `rollup_verdict` LowCardinality(String) CODEC(ZSTD(3)),
        `rollup_block`   LowCardinality(String) CODEC(ZSTD(3)),
        `rollup_reason`  String                 CODEC(ZSTD(3)),
        `verdict`        Map(LowCardinality(String), LowCardinality(String)),
        `reason`         Map(LowCardinality(String), String),
        `envelope_sha`   FixedString(64)        CODEC(ZSTD(3)),
        `payload`        String                 CODEC(ZSTD(3))
    )
    ENGINE = ReplacingMergeTree(ingested_at)
    PARTITION BY toYYYYMM(received_at)
    ORDER BY (station, emitted_at, envelope_sha)
    TTL received_at + INTERVAL 13 MONTH
    """)
    log(f"Table {db}.{table} ready", "INFO")


def insert_status_rows(client, rows: List[Dict], database: str, table: str,
                       max_per_insert: int = 50000) -> bool:
    """Insert station.heartbeat rows in batches.

    Mirrors insert_psk_spots. status_row() has already coerced every field,
    so there is no per-record conversion step and nothing to quarantine.
    """
    if not rows:
        return True
    try:
        column_names = list(rows[0].keys())
        cols_sql = ','.join(column_names)
        sql = f"INSERT INTO {database}.{table} ({cols_sql}) VALUES"
        for i in range(0, len(rows), max_per_insert):
            batch = rows[i:i + max_per_insert]
            client.execute(sql, [tuple(r[c] for c in column_names)
                                 for r in batch])
            log(f"Inserted status batch {i // max_per_insert + 1} "
                f"({len(batch)} rows)", "DEBUG")
        return True
    except Exception as e:
        log(f"Error inserting status rows: {e}", "ERROR")
        import traceback
        traceback.print_exc()
        return False


def insert_chirp_rows(client, rows_by_table: Dict[str, List[tuple]],
                      max_per_insert: int = 50000) -> bool:
    """Insert sigmondb chirp rows, one statement per table per batch."""
    try:
        from sigmondb.ingest import insert_sql
        for table, rows in rows_by_table.items():
            if not rows:
                continue
            sql = insert_sql(table)
            for i in range(0, len(rows), max_per_insert):
                client.execute(sql, rows[i:i + max_per_insert])
        return True
    except Exception as e:
        log(f"Error inserting chirp rows: {e}", "ERROR")
        return False


def ensure_spots_ingested_at(admin_client, config: Dict) -> None:
    """Add `ingested_at` to an existing spots table (idempotent, metadata-only).

    The wsprnet forwarder's cursor is ARRIVAL order, not spot time: a
    station running minutes behind must not have its spots skipped because
    a prompt station already moved the watermark past their cycle.  So the
    column has to exist before the forwarder can run at all.

    ⛔⛔ THE DEFAULT MUST BE A CONSTANT, NEVER `now()`.  ClickHouse does
    not rewrite existing parts when a column is added; it computes the
    DEFAULT for the missing column AT READ TIME.  With `now()`, all 4.18
    billion pre-existing rows would read as "just arrived" on every query,
    so the forwarder would select the entire table, forever, and post a
    decade of spots to wsprnet.  `toDateTime(0)` makes them read as the
    epoch, which is below any watermark and therefore invisible.
    `psk.spots` can use `DEFAULT now()` safely only because it was created
    with the column and has no partless rows.

    Because the default is a constant, the value has to come from US on
    every insert — see `convert_spot_to_clickhouse`.  ADD COLUMN itself
    touches metadata only, so this is fast on a 50 GiB table and safe to
    run at every startup.
    """
    db = config['clickhouse_database']
    table = config['clickhouse_spots_table']
    try:
        admin_client.command(
            f"ALTER TABLE {db}.{table} ADD COLUMN IF NOT EXISTS "
            f"`ingested_at` DateTime DEFAULT toDateTime(0) "
            f"CODEC(Delta(4), ZSTD(3))")
        log(f"Column {db}.{table}.ingested_at ready", "INFO")
    except Exception as e:
        # Not fatal: without it the forwarder cannot run, but ingest can.
        log(f"Could not add {db}.{table}.ingested_at ({e}) — the wsprnet "
            f"forwarder will not be able to track arrivals", "ERROR")


def ensure_noise_ingested_at(admin_client, config: Dict) -> None:
    """Add `ingested_at` to an existing noise table (idempotent, metadata-only).

    The fleet monitor judges a station's liveness by when the SERVER
    received its rows, never by the station's own `time` column.

    The DEFAULT stays the constant `toDateTime(0)`, never `now()`.  The
    reason is the one `ensure_spots_ingested_at` documents: ClickHouse
    computes the DEFAULT of a newly added column at read time, so `now()`
    would make every old row read as "just arrived".  Because the default
    is a constant, every insert must supply the value itself; see
    `process_noise_files`.
    """
    db = config['clickhouse_database']
    table = config['clickhouse_noise_table']
    try:
        admin_client.command(
            f"ALTER TABLE {db}.{table} ADD COLUMN IF NOT EXISTS "
            f"`ingested_at` DateTime DEFAULT toDateTime(0) "
            f"CODEC(Delta(4), ZSTD(3))")
        log(f"Column {db}.{table}.ingested_at ready", "INFO")
    except Exception as e:
        # Not fatal: ingest continues, the fleet monitor lacks arrival times.
        log(f"Could not add {db}.{table}.ingested_at ({e}) — the fleet "
            f"monitor will not see noise arrivals", "ERROR")


# ---------- upload_account: who delivered the tar ----------
#
# The reflector (2.8.0) queues a tar as `@<login>@<name as uploaded>`, where
# <login> is the gateway account the file was uploaded to.  It is the only
# identity in the chain the sender cannot choose: rx_sign, rx_site, rx_id and
# host_id all come out of the tar.
#
#   ''            unknown: a row from before this, or an older gateway
#   noisegraphs   the FTP login every old station shares: says nothing about who
#   anything else the station's own account
#
# ⛔ Store and report only.  Never reject a row because the account and the
# reporter differ: one account may upload for several reporters.
UPLOAD_ACCOUNT_COLUMN = 'upload_account'
UPLOAD_ACCOUNT_RE = re.compile(r'^@([A-Za-z0-9_][A-Za-z0-9_.-]{0,63})@')
SHARED_UPLOAD_ACCOUNTS = frozenset({'noisegraphs'})

# Tables that could not be given the column: inserts leave it out, because one
# unknown column fails the whole insert and would stop ingest.
_TABLES_WITHOUT_UPLOAD_ACCOUNT: set = set()


def upload_account_from_name(name: str) -> str:
    """The gateway login in a queued tar's name, '' when there is none."""
    m = UPLOAD_ACCOUNT_RE.match(name)
    return m.group(1) if m else ''


def ensure_upload_account(admin_client, database: str, table: str) -> None:
    """Add `upload_account` to an existing table (idempotent, metadata-only).

    Old rows read as '' without being rewritten.  A failure is not fatal.
    """
    full = f"{database}.{table}"
    try:
        admin_client.command(
            f"ALTER TABLE {full} ADD COLUMN IF NOT EXISTS "
            f"`{UPLOAD_ACCOUNT_COLUMN}` LowCardinality(String) DEFAULT '' "
            f"CODEC(ZSTD(1))")
        _TABLES_WITHOUT_UPLOAD_ACCOUNT.discard(full)
        log(f"Column {full}.{UPLOAD_ACCOUNT_COLUMN} ready", "INFO")
    except Exception as e:
        _TABLES_WITHOUT_UPLOAD_ACCOUNT.add(full)
        log(f"Could not add {full}.{UPLOAD_ACCOUNT_COLUMN} ({e}) — rows go in "
            f"without the account that uploaded them", "ERROR")


def _insert_columns(record: Dict, database: str, table: str) -> List[str]:
    """The record's columns, less upload_account where the table lacks it."""
    skip = f"{database}.{table}" in _TABLES_WITHOUT_UPLOAD_ACCOUNT
    return [c for c in record if not (skip and c == UPLOAD_ACCOUNT_COLUMN)]


def account_matches_reporter(account: str, reporter: str) -> bool:
    """Is this account plausibly the reporter's own?

    An account name cannot hold '/', so W0CWA/K uploads as W0CWA-K or W0CWA_K.
    One operator's stations share the first part (K9TRV-2, K9TRV/4), so only
    that part is compared.  It decides what is logged, never what is stored.
    """
    def words(s):
        return [w for w in re.split(r'[^A-Z0-9]+', s.upper()) if w]
    a, r = words(account), words(reporter)
    return bool(a and r) and a[0] == r[0]


_mismatch_last_warned: Dict[Tuple[str, str], str] = {}


def warn_account_mismatches(rows: List[Dict]) -> None:
    """Log each (account, reporter) pair that differs, once per UTC day."""
    pairs = {(r.get(UPLOAD_ACCOUNT_COLUMN) or '', str(r.get('rx_sign') or '')) for r in rows}
    today = datetime.utcnow().strftime('%Y-%m-%d')
    for account, reporter in sorted(pairs):
        if (not account or not reporter or account in SHARED_UPLOAD_ACCOUNTS
                or account_matches_reporter(account, reporter)
                or _mismatch_last_warned.get((account, reporter)) == today):
            continue
        if len(_mismatch_last_warned) >= 10000:   # a sender can invent reporters
            _mismatch_last_warned.clear()
        _mismatch_last_warned[(account, reporter)] = today
        log(f"UPLOAD ACCOUNT MISMATCH: account {account} uploaded spots as "
            f"reporter {reporter[:40]!r} (stored; may be legitimate)", "WARNING")


WSPRNET_REPORTER_TABLE = 'wsprnet_reporter'


REPORTER_SORTING_KEY = "key, call, grid"


def _reporter_table_layout_ok(admin_client, db: str, table: str) -> None:
    """Make a reporter table's sorting key one that can REPLICATE a change.

    ⛔ This sorting key is not a performance choice.  `ch-sync-peers`
    identifies rows on a ReplacingMergeTree by cityHash64 of the peer's
    SORTING KEY, and pulls only the hashes it does not already hold.
    Ordered by `key` alone, a site that changes the callsign it merges
    under keeps the same key, hashes identically, and the new
    declaration never reaches the other two servers — so whichever
    server the elector picks would go on reporting the old identity.
    That is the same blind spot that kept a corrected `rx_loc` from
    propagating on 2026-10-27 and made three separate ALTERs necessary.

    Ordering by (key, call, grid) makes a CHANGED declaration a new row,
    so it syncs, while a REPEATED identical one still collapses, so the
    table does not grow by a row per receiver per flush.

    An empty table with the old layout is rebuilt here.  A populated one
    is left alone and shouted about: dropping an operator's declarations
    to fix their storage layout is not a decision this function gets to
    make unattended on three production servers.
    """
    result = admin_client.query(
        f"SELECT sorting_key FROM system.tables "
        f"WHERE database = '{db}' AND name = '{table}'")
    if not result.result_rows:
        return                      # absent — CREATE TABLE below gets it right
    current = str(result.result_rows[0][0]).replace(" ", "")
    if current == REPORTER_SORTING_KEY.replace(" ", ""):
        return
    rows = admin_client.query(f"SELECT count() FROM {db}.{table}")
    n = int(rows.result_rows[0][0]) if rows.result_rows else 0
    if n:
        log(f"⚠ {db}.{table} is ordered by ({current}) and holds {n} row(s). "
            f"A CHANGED declaration in it will NOT replicate to the peer "
            f"servers.  Rebuild it by hand when convenient: CREATE a copy "
            f"ORDER BY ({REPORTER_SORTING_KEY}), INSERT SELECT, EXCHANGE "
            f"TABLES, DROP.", "WARNING")
        return
    log(f"Rebuilding empty {db}.{table}: ordered by ({current}), which "
        f"cannot replicate a changed declaration", "INFO")
    admin_client.command(f"DROP TABLE {db}.{table}")


def setup_wsprnet_reporter_table(admin_client, config: Dict) -> None:
    """Ensure `wsprdaemon.wsprnet_reporter` exists (idempotent).

    One row per receiver that DECLARED a wsprnet identity differing from
    the callsign it files spots under here.  `key` is spelled exactly as
    `wsprnet_forwarder.reporter_for()` looks it up, `<rx_sign>/<rx_id>`,
    so the table is a drop-in alongside the operator's overrides file
    rather than a second vocabulary to translate between.

    Created unconditionally, not behind an ingest flag: it is empty on
    every server where no station has declared one, and a forwarder that
    found the table missing could not tell "nobody declared an identity"
    from "this server never built the table" — the first is normal, the
    second would silently post under the wrong callsign.
    """
    db = config['clickhouse_database']
    _reporter_table_layout_ok(admin_client, db, WSPRNET_REPORTER_TABLE)
    admin_client.command(f"""
    CREATE TABLE IF NOT EXISTS {db}.{WSPRNET_REPORTER_TABLE}
    (
        `key`        String    CODEC(ZSTD(3)),
        `call`       String    CODEC(ZSTD(3)),
        `grid`       String    CODEC(ZSTD(3)),
        `updated_at` DateTime  CODEC(Delta(4), ZSTD(3))
    )
    ENGINE = ReplacingMergeTree(updated_at)
    ORDER BY (`key`, `call`, grid)
    SETTINGS index_granularity = 8192
    """)
    log(f"Table {db}.{WSPRNET_REPORTER_TABLE} ready", "INFO")


def wsprnet_reporter_rows(spots: List[Dict]) -> List[Dict]:
    """Deduplicated identity rows from spots stamped by `process_spot_files`.

    One row per receiver, not per spot: a tar carrying 400 spots from one
    receiver declares one identity, and inserting it 400 times would turn
    a rarely-changing fact into the busiest write in the flush.
    """
    seen: Dict[str, Dict] = {}
    now = datetime.utcnow()
    for spot in spots:
        call = spot.get('_wsprnet_call')
        if not call:
            continue
        rx_sign = spot.get('rx_sign') or ''
        rx_id   = spot.get('rx_id') or ''
        if not rx_sign:
            continue
        seen[f"{rx_sign}/{rx_id}"] = {
            'key':        f"{rx_sign}/{rx_id}",
            'call':       call,
            'grid':       spot.get('_wsprnet_grid') or '',
            'updated_at': now,
        }
    return list(seen.values())


def insert_wsprnet_reporters(client, rows: List[Dict], database: str) -> bool:
    """Insert declared wsprnet identities.  Never fails the flush.

    ⚠ This is the PASSENGER rule again, in a second place: a station's
    spots must not be held back because its identity row would not go in.
    The forwarder's fallback for a missing identity is the row's own
    rx_sign, which is right for every single-receiver site — so losing
    this write degrades to the default, while losing the spots would be
    an outage.
    """
    if not rows:
        return True
    try:
        column_names = list(rows[0].keys())
        # Backticked: `key` and `call` are ordinary identifiers in
        # ClickHouse today, but both are the kind of word a future
        # release reserves, and the failure would be a parse error on
        # every insert at once.
        cols_sql = ','.join(f'`{c}`' for c in column_names)
        sql = (f"INSERT INTO {database}.{WSPRNET_REPORTER_TABLE} "
               f"({cols_sql}) VALUES")
        client.execute(sql, [tuple(r[c] for c in column_names) for r in rows])
        log(f"Recorded {len(rows)} wsprnet reporter identities", "DEBUG")
        return True
    except Exception as e:
        log(f"Error inserting wsprnet reporter identities "
            f"(spots unaffected): {e}", "WARNING")
        return False


PSK_REPORTER_TABLE = 'reporter'


def setup_psk_reporter_table(admin_client, config: Dict) -> None:
    """Ensure `psk.reporter` exists (idempotent).

    One row per receiver that DECLARED a PSKReporter identity.  `key` is
    spelled exactly as `pskreporter_forwarder.reporter_for()` looks it up
    — the bare `rx_sign`, which in psk.spots already names one receiver
    rather than a site.

    Created unconditionally, like its wsprnet twin: empty means "nobody
    declared", and a forwarder that found the table missing could not
    tell that from "this server never built it".  The first is normal;
    the second would silently report under a default nobody chose.
    """
    db = config['clickhouse_psk_database']
    _reporter_table_layout_ok(admin_client, db, PSK_REPORTER_TABLE)
    admin_client.command(f"""
    CREATE TABLE IF NOT EXISTS {db}.{PSK_REPORTER_TABLE}
    (
        `key`        String    CODEC(ZSTD(3)),
        `call`       String    CODEC(ZSTD(3)),
        `grid`       String    CODEC(ZSTD(3)),
        `updated_at` DateTime  CODEC(Delta(4), ZSTD(3))
    )
    ENGINE = ReplacingMergeTree(updated_at)
    ORDER BY (`key`, `call`, grid)
    SETTINGS index_granularity = 8192
    """)
    log(f"Table {db}.{PSK_REPORTER_TABLE} ready", "INFO")


def psk_reporter_rows(rows: List[Dict]) -> List[Dict]:
    """Deduplicated identity rows from psk rows stamped by process_mode_files.

    One row per receiver, not per spot: a tar carrying 40,000 FT8 rows
    from one receiver declares one identity.
    """
    seen: Dict[str, Dict] = {}
    now = datetime.utcnow()
    for row in rows:
        call = row.get('_psk_call')
        rx_sign = row.get('rx_sign') or ''
        if not call or not rx_sign:
            continue
        seen[rx_sign] = {
            'key':        rx_sign,
            'call':       call,
            'grid':       row.get('_psk_grid') or '',
            'updated_at': now,
        }
    return list(seen.values())


def insert_psk_reporters(client, rows: List[Dict], database: str) -> bool:
    """Insert declared PSKReporter identities.  Never fails the flush.

    The PASSENGER rule: losing this write degrades to each row's own
    rx_sign — the identity the station would have used posting directly —
    while losing the spots would be an outage.
    """
    if not rows:
        return True
    try:
        column_names = list(rows[0].keys())
        cols_sql = ','.join(f'`{c}`' for c in column_names)
        sql = (f"INSERT INTO {database}.{PSK_REPORTER_TABLE} "
               f"({cols_sql}) VALUES")
        client.execute(sql, [tuple(r[c] for c in column_names) for r in rows])
        log(f"Recorded {len(rows)} PSKReporter identities", "DEBUG")
        return True
    except Exception as e:
        log(f"PSKReporter identity insert failed (continuing): {e}", "WARNING")
        return False


PSK_SOFTWARE_TABLE = 'software'


def setup_psk_software_table(admin_client, config: Dict) -> None:
    """Ensure `psk.software` exists (idempotent).

    One row per receiver whose station DECLARED its software
    (CLIENT_SOFTWARE in uploads_config.txt): `key` is the bare `rx_sign`,
    as in `psk.reporter`, and `software` the string pskreporter_forwarder
    reports for it (`SigMonD 3.99`).  A receiver with no row keeps the
    forwarder's PSKREPORTER_FORWARD_SOFTWARE.

    Ordered by (key, software) for the reason `_reporter_table_layout_ok`
    gives: a station that moves to a new release must make a NEW row, or
    ch-sync-peers never copies it to the other servers and whichever one
    is elected goes on reporting the old release.
    """
    db = config['clickhouse_psk_database']
    admin_client.command(f"""
    CREATE TABLE IF NOT EXISTS {db}.{PSK_SOFTWARE_TABLE}
    (
        -- keep: one small row per station per declared release; the forwarder reads the newest
        `key`        String    CODEC(ZSTD(3)),
        `software`   String    CODEC(ZSTD(3)),
        `updated_at` DateTime  CODEC(Delta(4), ZSTD(3))
    )
    ENGINE = ReplacingMergeTree(updated_at)
    ORDER BY (`key`, software)
    SETTINGS index_granularity = 8192
    """)
    log(f"Table {db}.{PSK_SOFTWARE_TABLE} ready", "INFO")


def psk_software_rows(rows: List[Dict]) -> List[Dict]:
    """One `psk.software` row per receiver from rows stamped `_software`."""
    seen: Dict[str, Dict] = {}
    now = datetime.utcnow()
    for row in rows:
        sw = row.get('_software')
        rx_sign = row.get('rx_sign') or ''
        if not sw or not rx_sign:
            continue
        seen[rx_sign] = {'key': rx_sign, 'software': sw, 'updated_at': now}
    return list(seen.values())


def insert_psk_software(client, rows: List[Dict], database: str) -> bool:
    """Insert declared software rows.  Never fails the flush (the PASSENGER
    rule): losing this write only means PSKReporter sees the forwarder's
    default name for that receiver, as before this table existed."""
    if not rows:
        return True
    try:
        column_names = list(rows[0].keys())
        cols_sql = ','.join(f'`{c}`' for c in column_names)
        sql = (f"INSERT INTO {database}.{PSK_SOFTWARE_TABLE} "
               f"({cols_sql}) VALUES")
        client.execute(sql, [tuple(r[c] for c in column_names) for r in rows])
        log(f"Recorded {len(rows)} PSKReporter software declarations", "DEBUG")
        return True
    except Exception as e:
        log(f"PSKReporter software insert failed (continuing): {e}", "WARNING")
        return False


def setup_psk_tables(admin_client, config: Dict) -> None:
    """Ensure the `psk` database and `psk.spots` table exist (idempotent).

    Schema mirrors schema/psk.spots.sql in this repo. Kept inline so the
    server can self-bootstrap on a fresh wd{10,20,30} install without an
    out-of-band SQL apply step.
    """
    psk_db = config['clickhouse_psk_database']
    psk_table = config['clickhouse_psk_spots_table']

    result = admin_client.query(
        f"SELECT 1 FROM system.databases WHERE name = '{psk_db}'"
    )
    if not result.result_rows:
        log(f"Creating database {psk_db}...", "INFO")
        admin_client.command(f"CREATE DATABASE {psk_db}")

    create_psk_table_sql = f"""
    CREATE TABLE IF NOT EXISTS {psk_db}.{psk_table}
    (
        `time`                  DateTime               CODEC(Delta(4), ZSTD(3)),
        `ingested_at`           DateTime DEFAULT now() CODEC(Delta(4), ZSTD(3)),
        `mode`                  LowCardinality(String) CODEC(ZSTD(3)),
        `decoder_kind`          LowCardinality(String) CODEC(ZSTD(3)),
        `rx_sign`               LowCardinality(String) CODEC(ZSTD(3)),
        `rx_loc`                LowCardinality(String) CODEC(ZSTD(3)),
        `rx_site`               LowCardinality(String) CODEC(ZSTD(3)),
        `receiver`              LowCardinality(String) CODEC(ZSTD(3)),
        `host_id`               LowCardinality(String) CODEC(ZSTD(3)),
        `tx_call`               LowCardinality(String) CODEC(ZSTD(3)),
        `grid`                  LowCardinality(String) CODEC(ZSTD(3)),
        `report`                Nullable(Int16)        CODEC(ZSTD(3)),
        `message`               String                 CODEC(ZSTD(3)),
        `frequency`             UInt64    CODEC(Delta(8), ZSTD(3)),
        `band`                  Int16     CODEC(T64, ZSTD(3)),
        `snr_db`                Nullable(Int16)   CODEC(ZSTD(3)),
        `score`                 Nullable(Int16)   CODEC(ZSTD(3)),
        `dt`                    Float32   CODEC(Delta(4), ZSTD(3)),
        `spectral_width_hz`     Nullable(Float32) CODEC(ZSTD(3)),
        `forward_to_pskreporter` UInt8    DEFAULT 1 CODEC(ZSTD(3)),
        `processing_version`    LowCardinality(String) CODEC(ZSTD(3)),
        `upload_account`        LowCardinality(String) DEFAULT '' CODEC(ZSTD(1)),
        INDEX rx_sign_idx rx_sign TYPE bloom_filter GRANULARITY 1,
        INDEX tx_call_idx tx_call TYPE bloom_filter GRANULARITY 1
    )
    ENGINE = ReplacingMergeTree
    PARTITION BY toYYYYMM(time)
    ORDER BY (mode, rx_sign, receiver, time, frequency)
    SETTINGS index_granularity = 8192,
             min_age_to_force_merge_seconds = 120
    """
    admin_client.command(create_psk_table_sql)
    log(f"Table {psk_db}.{psk_table} ready", "INFO")


def load_routing(extraction_dir: Path) -> Dict:
    """Read the per-tar `routing.json` if present.

    Schema (all optional):
        {
          "default":  {"forward_to_pskreporter": true},
          "<RX_SITE>/<RECEIVER>": {"forward_to_pskreporter": false}
        }

    A missing or unreadable file is treated as "forward everything" — the
    Phase 2 PR 1 / PR 3 contract: client sets the policy, server respects
    it; old clients that ship no routing.json keep the safe default.
    """
    routing_file = extraction_dir / 'routing.json'
    fallback = {'default': {'forward_to_pskreporter': True}}
    if not routing_file.exists():
        return fallback
    try:
        with open(routing_file) as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return fallback
        return data
    except Exception as e:
        log(f"Error reading routing.json: {e}", "WARNING")
        return fallback


def _forward_flag(routing: Dict, receiver_key: str) -> bool:
    per_recv = routing.get(receiver_key) or {}
    if 'forward_to_pskreporter' in per_recv:
        return bool(per_recv['forward_to_pskreporter'])
    default = routing.get('default') or {}
    return bool(default.get('forward_to_pskreporter', True))


WSPRNET_FLAG_KEY     = 'forward_to_wsprnet'
WSPRNET_REPORTER_KEY = 'wsprnet_reporter'


def _wsprnet_flag(routing: Dict, receiver_key: str) -> Optional[bool]:
    """Did this receiver ask the SERVER to post its WSPR spots to wsprnet?

    ⛔ THREE-VALUED ON PURPOSE, and `None` is the whole point.  `None`
    means routing.json said nothing, which is NOT the same as `False`.
    The legacy WsprDaemon client has carried this decision per spot in
    field 33 of the enhanced line since long before routing.json existed;
    if silence collapsed to `False`, upgrading a server would switch
    those stations' proxy uploads off from a file they never shipped, and
    the symptom would be spots quietly missing from wsprnet.org rather
    than any error here.  Only an explicit key overrides field 33.

    When the key IS present it governs every spot of that receiver in
    this tar.  That is the contract rob specified: a single station-level
    setting, not a per-spot one.
    """
    per_recv = routing.get(receiver_key) or {}
    if WSPRNET_FLAG_KEY in per_recv:
        return bool(per_recv[WSPRNET_FLAG_KEY])
    default = routing.get('default') or {}
    if WSPRNET_FLAG_KEY in default:
        return bool(default[WSPRNET_FLAG_KEY])
    return None


def _wsprnet_reporter(routing: Dict, receiver_key: str) -> Optional[Tuple[str, str]]:
    """The (call, grid) this receiver posts to wsprnet UNDER, or None.

    Usually the same as its `rx_sign`, and the forwarder defaults to that
    — so this is only declared by a site whose wsprnet identity DIFFERS
    from the callsign it files spots under here (an operator keeping one
    unbroken wsprnet history across several receivers, say).

    A declaration with no `call` is dropped rather than half-applied: a
    grid alone cannot name a reporter, and inventing the call from
    `rx_sign` while honouring the stated grid would post real spots from
    a location the operator did not claim for that identity.
    """
    for src in (routing.get(receiver_key) or {}, routing.get('default') or {}):
        decl = src.get(WSPRNET_REPORTER_KEY)
        if isinstance(decl, dict):
            call = str(decl.get('call') or '').strip()
            if call:
                return (call, str(decl.get('grid') or '').strip())
    return None


PSK_REPORTER_KEY = 'psk_reporter'


def _psk_reporter(routing: Dict, receiver_key: str) -> Optional[Tuple[str, str]]:
    """The (call, grid) this receiver reports to PSKReporter UNDER, or None.

    The twin of `_wsprnet_reporter`, and declared the same way.  Usually
    absent: the forwarder defaults to the row's own `rx_sign` and grid,
    which is exactly the identity the station uses posting directly, so
    moving onto the proxy cannot move anyone's credit.

    It is declared for one reason — to MERGE.  Two receivers that declare
    the SAME (call, grid) are reported as one station, which is what an
    operator means by "merge B1 and B2 under AC0G".  Merging is never
    inferred from a shared callsign prefix: `AC0G/B4` (Missouri) and
    `AC0G/ND` (North Dakota) share one, and inferring it put North
    Dakota's spots on a Missouri map pin.

    A declaration with no `call` is dropped rather than half-applied, for
    the same reason as the wsprnet one: a grid alone cannot name a
    reporter.
    """
    for src in (routing.get(receiver_key) or {}, routing.get('default') or {}):
        decl = src.get(PSK_REPORTER_KEY)
        if isinstance(decl, dict):
            call = str(decl.get('call') or '').strip()
            if call:
                return (call, str(decl.get('grid') or '').strip())
    return None


def process_mode_files(extraction_dir: Path, mode: str,
                       routing: Dict, host_id: str) -> List[Dict]:
    """Scan `<extraction_dir>/<mode>/RX_SITE/RECEIVER/BAND/*_<mode>.jsonl`
    and return one row per parsed line.

    File format is JSONL — one psk.spots row per line, as written by
    hs-uploader's wsprdaemon-tar transport (Phase 2 PR 5). Each row should
    already carry the fields produced by psk-recorder's ch_tailer; this
    function only fills in path-derived fields and applies the routing
    flag.

    The function is mode-agnostic: pass 'ft8', 'ft4', 'msk144', …; new
    modulations only need to be added to config['psk_modes'].
    """
    rows: List[Dict] = []

    mode_root = extraction_dir / mode
    if not mode_root.exists():
        return rows

    spot_files = list(mode_root.rglob(f'*_{mode}.jsonl'))
    if not spot_files:
        return rows

    log(f"Processing {len(spot_files)} {mode} files", "DEBUG")

    for spot_file in spot_files:
        rel_parts = spot_file.relative_to(mode_root).parts
        if len(rel_parts) < 4:
            log(f"Skipping {mode} file with unexpected path depth: {spot_file}",
                "WARNING")
            continue

        rx_site_dir = rel_parts[0]   # e.g. AC0G=ND_EN16ov
        receiver    = rel_parts[1]   # e.g. KA9Q_DXE
        band_str    = rel_parts[2]   # e.g. '20'

        rx_sign_dir, rx_grid_dir = decode_rx_site_dir(rx_site_dir)
        band = band_str_to_meters(band_str) or 0

        receiver_key = f"{rx_site_dir}/{receiver}"
        forward = _forward_flag(routing, receiver_key)
        psk_ident = _psk_reporter(routing, receiver_key)

        try:
            with open(spot_file, 'r') as f:
                for line_num, line in enumerate(f, 1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        row = json.loads(line)
                    except json.JSONDecodeError as e:
                        log(f"Skipping bad JSONL line {line_num} in "
                            f"{spot_file.name}: {e}", "WARNING")
                        continue
                    if not isinstance(row, dict):
                        continue

                    # Path-derived identity (fallback only; producer-set
                    # fields are authoritative when present).
                    row.setdefault('rx_sign', rx_sign_dir)
                    row.setdefault('rx_loc',  rx_grid_dir)
                    row['rx_site']  = rx_site_dir
                    row['receiver'] = receiver
                    if not row.get('host_id'):
                        row['host_id'] = host_id or ''
                    if not row.get('mode'):
                        row['mode'] = mode
                    row['band'] = band
                    row['forward_to_pskreporter'] = bool(forward)
                    if psk_ident is not None:
                        # Underscore-prefixed: collected by
                        # psk_reporter_rows, never a psk.spots column.
                        row['_psk_call'], row['_psk_grid'] = psk_ident
                    rows.append(row)
        except Exception as e:
            log(f"Error reading {spot_file}: {e}", "WARNING")

    log(f"Processed {len(rows)} {mode} rows", "DEBUG")
    return rows


# ---------- station.heartbeat ingestion (status/ subdir) ----------
#
# sigmond/tasks/plan-status-via-uploader.md Phase 1.  Status envelopes ride
# the SAME .tbz as spots, as a peer subdir at the tar root, exactly as the
# psk modes do:
#
#     <tar root>/status/<ROLE>/<HOST_ID>/<YYYYMMDDTHHMMSSZ>.jsonl
#
# one envelope per line.  Wire contract:
# sigmond/lib/sigmond/heartbeat_schema.py (kind "station_heartbeat",
# schema_version 1).  Gated off by default, like psk ingestion:
# --ingest-status or WSPRDAEMON_INGEST_STATUS=1.

STATUS_KIND = "station_heartbeat"
STATUS_ROLES = ("vm", "pm")
# Four states, from heartbeat_schema.VERDICTS.  Neither INCONCLUSIVE nor
# INDETERMINATE may ever render as healthy, which is why a two-state verdict
# was rejected there and why they are carried through verbatim here.
STATUS_VERDICTS = ("VALID", "INVALID", "INCONCLUSIVE", "INDETERMINATE")


def status_gateway_from_dir(incoming_dir) -> str:
    """'gw1' from .../from-gw1, '' when the directory does not say.

    The gateway is a property of WHERE the tar landed, not of anything the
    station claims, so it is read from the spool path and never from the
    envelope.
    """
    name = Path(incoming_dir).name
    m = re.match(r'^from-(.+)$', name)
    return m.group(1) if m else ''


def _status_dt(value) -> Optional[datetime]:
    """An envelope timestamp as a naive UTC datetime, or None.

    Accepts ISO 8601 with or without a trailing Z, an epoch number, or a
    datetime.  None (rather than a raise) because a bad `emitted_at` is
    forensic detail: it must not cost us the row, whose availability signal
    is the tar's mtime and is unaffected.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return (value.astimezone(timezone.utc).replace(tzinfo=None)
                if value.tzinfo else value)
    if isinstance(value, (int, float)):
        try:
            return datetime.utcfromtimestamp(float(value))
        except (OverflowError, OSError, ValueError):
            return None
    if isinstance(value, str):
        txt = value.strip().replace('Z', '+00:00')
        try:
            parsed = datetime.fromisoformat(txt)
        except ValueError:
            return None
        return (parsed.astimezone(timezone.utc).replace(tzinfo=None)
                if parsed.tzinfo else parsed)
    return None


def status_row(envelope: Dict, *, role: str, host_id: str,
               received_at: datetime, gateway: str) -> Optional[Dict]:
    """One station.heartbeat row from one envelope, or None if it is not one.

    ⛔ `role` AND `host_id` COME FROM THE TAR PATH, NEVER FROM THE BLOCKS.
    Inferring "pm" from the presence of a `rac` block would misfile every
    Proxmox host that carries no RAC switch script — pm-heartbeat.py leaves
    `rac` out on exactly those hosts, so the inference fails for the hosts
    least likely to be noticed.

    ⛔ `received_at` IS THE TAR'S MTIME.  Availability comes from arrival; a
    station that has stopped cannot report that it stopped.  `emitted_at` is
    stored for forensics and must never decide liveness.

    An envelope that is not a station_heartbeat, or carries no station name,
    is rejected: those are the two fields the row is keyed on, and a row
    keyed on a guess is worse than no row.  Everything else is permitted to
    be missing — ADDITIVE FIELDS ARE ALLOWED AT EVERY DEPTH (validate()'s
    rule), so a station one release ahead of this server is never dropped for
    carrying a field we have not learned about yet.
    """
    if not isinstance(envelope, dict):
        return None
    if envelope.get('kind') != STATUS_KIND:
        return None
    station = envelope.get('station')
    if not isinstance(station, str) or not station.strip():
        return None

    rollup = envelope.get('rollup')
    rollup = rollup if isinstance(rollup, dict) else {}
    blocks = envelope.get('blocks')
    blocks = blocks if isinstance(blocks, dict) else {}

    verdicts, reasons = {}, {}
    for name in sorted(blocks):
        block = blocks[name]
        if not isinstance(block, dict):
            continue
        verdicts[name] = str(block.get('verdict') or '')
        reasons[name] = str(block.get('reason') or '')

    # The envelope verbatim, with its own key order, so the sha is stable
    # across re-serialisation and the stored payload IS the evidence.
    payload = json.dumps(envelope, sort_keys=True, separators=(',', ':'))
    emitted = _status_dt(envelope.get('emitted_at'))

    try:
        interval = int(envelope.get('interval_sec') or 0)
    except (TypeError, ValueError):
        interval = 0
    try:
        schema_version = int(envelope.get('schema_version') or 0)
    except (TypeError, ValueError):
        schema_version = 0

    return {
        'received_at': received_at,
        'station': station.strip(),
        'host_id': host_id or '',
        'role': role or '',
        'gateway': gateway or '',
        'callsign': str(envelope.get('callsign') or ''),
        'grid': str(envelope.get('grid') or ''),
        # A missing or unparseable emitted_at stores the epoch rather than
        # losing the row: it is forensic, and the ORDER BY still separates
        # rows by envelope_sha.
        'emitted_at': emitted or datetime(1970, 1, 1),
        'interval_sec': max(0, min(interval, 65535)),
        'schema_version': max(0, min(schema_version, 65535)),
        'rollup_verdict': str(rollup.get('verdict') or ''),
        'rollup_block': str(rollup.get('block') or ''),
        'rollup_reason': str(rollup.get('reason') or ''),
        'verdict': verdicts,
        'reason': reasons,
        'envelope_sha': hashlib.sha256(payload.encode()).hexdigest(),
        'payload': payload,
    }


def process_status_files(extraction_dir: Path, status_subdir: str,
                         received_at: datetime, gateway: str) -> List[Dict]:
    """Scan `<extraction_dir>/<status_subdir>/<ROLE>/<HOST_ID>/*.jsonl`.

    Mirrors process_mode_files(): path-derived identity, one row per JSONL
    line, every error contained to the smallest unit so one bad line cannot
    cost a file and one bad file cannot cost a tar.  A tar whose spots are
    good must not be rejected because its status was malformed — status is
    the passenger here, not the cargo.
    """
    rows: List[Dict] = []
    root = extraction_dir / status_subdir
    if not root.exists():
        return rows

    files = sorted(root.rglob('*.jsonl'))
    if not files:
        return rows
    log(f"Processing {len(files)} status files", "DEBUG")

    for path in files:
        rel = path.relative_to(root).parts
        if len(rel) < 3:
            log(f"Skipping status file with unexpected path depth: {path}",
                "WARNING")
            continue
        role, host_id = rel[0], rel[1]
        if role not in STATUS_ROLES:
            # Not fatal, and not silent: a new role is a schema decision on
            # both sides, and a typo here would otherwise file a whole host
            # under a role nothing queries.
            log(f"Unknown status role {role!r} in {path} — storing it as sent",
                "WARNING")
        try:
            with open(path, 'r') as fh:
                for line_num, line in enumerate(fh, 1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        envelope = json.loads(line)
                    except json.JSONDecodeError as exc:
                        log(f"Skipping bad status line {line_num} in "
                            f"{path.name}: {exc}", "WARNING")
                        continue
                    row = status_row(envelope, role=role, host_id=host_id,
                                     received_at=received_at, gateway=gateway)
                    if row is None:
                        log(f"Skipping non-heartbeat line {line_num} in "
                            f"{path.name}", "WARNING")
                        continue
                    rows.append(row)
        except Exception as exc:
            log(f"Error reading {path}: {exc}", "WARNING")

    log(f"Processed {len(rows)} status rows", "DEBUG")
    return rows


def process_chirp_files(extraction_dir: Path, chirp_subdir: str,
                        received_at: datetime) -> Dict[str, List[tuple]]:
    """Scan `<extraction_dir>/<chirp_subdir>/<RX_SITE>/<RECEIVER>/<table>.jsonl`.

    Returns {table: [row tuples]} for the tables in sigmondb.ingest.CHIRP_TABLES.
    `received_at` is the tar's mtime, never the host's now.  Any other depth
    or table name is skipped with a WARNING.  A missing sigmondb package logs
    a WARNING and returns {}.
    """
    try:
        from sigmondb.ingest import CHIRP_TABLES, read_chirp_file
    except ImportError as exc:
        log(f"sigmondb.ingest unavailable, skipping chirp: {exc}", "WARNING")
        return {}
    out: Dict[str, List[tuple]] = {}
    root = extraction_dir / chirp_subdir
    if not root.exists():
        return out
    for path in sorted(root.rglob('*.jsonl')):
        rel = path.relative_to(root).parts
        if len(rel) != 3:
            log(f"Skipping chirp file with unexpected path depth: {path}",
                "WARNING")
            continue
        table = path.stem
        if table not in CHIRP_TABLES:
            log(f"Skipping chirp file with unknown table {table!r}: {path}",
                "WARNING")
            continue
        fallback = decode_rx_site_dir(rel[0])[0]
        try:
            rows, _n_bad = read_chirp_file(
                path, table, received_at=received_at, fallback_reporter=fallback)
        except Exception as exc:
            log(f"Error reading {path}: {exc}", "WARNING")
            continue
        out.setdefault(table, []).extend(rows)
    return out


def _parse_psk_time(ts) -> datetime:
    """Coerce a JSONL `time` value into a naive UTC datetime.

    Accepts (a) an ISO 8601 string with or without trailing Z, (b) a
    POSIX epoch number, (c) a datetime instance (already parsed). Raises
    on anything else so the per-record quarantine in `insert_psk_spots`
    catches it.
    """
    if isinstance(ts, datetime):
        if ts.tzinfo is not None:
            return ts.astimezone(timezone.utc).replace(tzinfo=None)
        return ts
    if isinstance(ts, (int, float)):
        return datetime.utcfromtimestamp(float(ts))
    if isinstance(ts, str):
        cleaned = ts.replace('Z', '+00:00')
        dt = datetime.fromisoformat(cleaned)
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    raise ValueError(f"unparseable psk row time: {ts!r}")


def _psk_int16_or_null(row: Dict, field: str):
    """A Nullable(Int16) psk column: a value outside Int16 is no real report,
    and one such value fails the whole insert, so it is stored as NULL."""
    value = row.get(field)
    if value is None or -32768 <= int(value) <= 32767:
        return value
    who = row.get('receiver') or row.get('rx_sign') or '?'
    _warn_out_of_range(who, field,
                       f"PSK row from {who} ({row.get('tx_call') or '?'}): "
                       f"{field}={value} outside Int16, stored as NULL")
    return None


def convert_psk_spot_to_clickhouse(row: Dict) -> Dict:
    """Convert a psk-recorder JSONL row to a clickhouse-driver insert dict."""
    return {
        'time':                  _parse_psk_time(row.get('time')),
        'mode':                  (row.get('mode') or '').lower(),
        'decoder_kind':          row.get('decoder_kind') or '',
        'rx_sign':               row.get('rx_sign') or '',
        'rx_loc':                row.get('rx_loc') or '',
        'rx_site':               row.get('rx_site') or '',
        'receiver':              row.get('receiver') or '',
        'host_id':               row.get('host_id') or '',
        'tx_call':               row.get('tx_call') or '',
        'grid':                  row.get('grid') or '',
        'report':                _psk_int16_or_null(row, 'report'),
        'message':               row.get('message') or '',
        'frequency':             int(row.get('frequency') or 0),
        'band':                  int(row.get('band') or 0),
        'snr_db':                _psk_int16_or_null(row, 'snr_db'),
        'score':                 _psk_int16_or_null(row, 'score'),
        'dt':                    float(row.get('dt') or 0.0),
        'spectral_width_hz':     row.get('spectral_width_hz'),
        'forward_to_pskreporter': 1 if row.get('forward_to_pskreporter', True) else 0,
        'processing_version':    row.get('processing_version') or '',
        'upload_account':        row.get('upload_account') or '',
    }


def insert_psk_spots(client, rows: List[Dict], database: str, table: str,
                     max_per_insert: int = 50000) -> bool:
    """Insert psk rows into ClickHouse in batches.

    Mirrors `insert_spots`: per-record convert with quarantine for bad
    times, batched VALUES insert via clickhouse-driver native TCP.
    """
    if not rows:
        return True

    good_records: List[Dict] = []
    bad_count = 0
    for row in rows:
        try:
            good_records.append(convert_psk_spot_to_clickhouse(row))
        except Exception as e:
            bad_count += 1
            log(f"REJECT psk row "
                f"(time={row.get('time','?')} rx={row.get('rx_sign','?')} "
                f"tx={row.get('tx_call','?')}): {e}", "WARNING")

    if bad_count:
        log(f"Quarantined {bad_count} bad psk row(s) of {len(rows)}", "ERROR")

    if not good_records:
        return True

    try:
        column_names = _insert_columns(good_records[0], database, table)
        cols_sql = ','.join(column_names)
        sql = f"INSERT INTO {database}.{table} ({cols_sql}) VALUES"
        total = len(good_records)
        for i in range(0, total, max_per_insert):
            batch = good_records[i:i+max_per_insert]
            data = [tuple(r[c] for c in column_names) for r in batch]
            client.execute(sql, data)
            log(f"Inserted psk batch {i//max_per_insert + 1} "
                f"({len(batch)} rows)", "DEBUG")
        return True
    except Exception as e:
        log(f"Error inserting psk rows: {e}", "ERROR")
        import traceback
        traceback.print_exc()
        return False


def extract_host_id(extraction_dir: Path) -> str:
    """Best-effort host_id from `uploads_config.txt`, or empty string.

    Used to fill row['host_id'] when the producer didn't set one. The
    field exists for multi-host fan-out — a single SDR site running
    multiple radiods on the same box still needs to be distinguishable
    from a sibling site under the same reporter callsign.
    """
    config_file = extraction_dir / 'uploads_config.txt'
    if not config_file.exists():
        return ''
    try:
        with open(config_file, 'r') as f:
            for line in f:
                line = line.strip()
                if line.startswith('HOST_ID='):
                    return line.split('=', 1)[1].strip('"\'')
    except Exception:
        pass
    return ''


# Magic bytes for the two supported compressors. bzip2 is the historical
# format; zstd was added in Phase 2 PR 5 after a B4-100 benchmark showed
# ~47× faster decompression with similar ratios. The producer (hs-uploader
# WsprdaemonTarSftp) chooses; the server sniffs.
_BZ2_MAGIC  = b"BZh"           # bzip2 file marker (3 bytes)
_ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"  # zstandard frame magic (4 bytes)


def _sniff_compression(head: bytes) -> str:
    """Return 'bz2', 'zstd', or 'unknown' from the first few bytes."""
    if head.startswith(_ZSTD_MAGIC):
        return "zstd"
    if head.startswith(_BZ2_MAGIC):
        return "bz2"
    return "unknown"


def extract_tbz(tbz_source, extraction_dir: Path) -> bool:
    """Extract a tar file (bzip2 or zstd) to the extraction directory.

    `tbz_source` is a Path or bytes/BytesIO. Compression is sniffed
    from the leading magic bytes so the producer can flip bz2↔zstd
    without coordinating filename extensions with this server.

    The filename suffix is historically `.tbz` for backward compat;
    `.tar.zst` and `.tar.bz2` are accepted as additional aliases by
    the discovery loop (not this function).
    """
    try:
        if isinstance(tbz_source, (bytes, bytearray)):
            data = bytes(tbz_source)
        elif isinstance(tbz_source, io.BytesIO):
            data = tbz_source.getvalue()
        else:
            data = Path(tbz_source).read_bytes()
    except OSError as e:
        log(f"Failed to read tar source: {e}", "ERROR")
        return False

    fmt = _sniff_compression(data[:8])
    try:
        if fmt == "zstd":
            try:
                import zstandard
            except ImportError:
                log("Tar is zstd-compressed but `zstandard` is not installed. "
                    "Run: pip install zstandard", "ERROR")
                return False
            dctx = zstandard.ZstdDecompressor()
            raw = dctx.decompress(data, max_output_size=2 * 1024 * 1024 * 1024)
            with tarfile.open(fileobj=io.BytesIO(raw), mode='r:') as tar:
                tar.extractall(path=extraction_dir)
        elif fmt == "bz2":
            with tarfile.open(fileobj=io.BytesIO(data), mode='r:bz2') as tar:
                tar.extractall(path=extraction_dir)
        else:
            log(f"Unknown compression in tar source (head={data[:8]!r})", "ERROR")
            return False
        return True
    except Exception as e:
        log(f"Failed to extract tar ({fmt}): {e}", "ERROR")
        return False


def get_client_version(extraction_dir: Path) -> Tuple[Optional[str], Optional[str], Optional[str]]:
    """Extract CLIENT_VERSION, RUNNING_JOBS, and RECEIVER_DESCRIPTIONS from uploads_config.txt
    
    Returns:
        Tuple of (client_version, running_jobs, receiver_descriptions)
        All can be None if not found
    """
    config_file = extraction_dir / "uploads_config.txt"
    if not config_file.exists():
        return None, None, None
    
    client_version = None
    running_jobs = None
    receiver_descriptions = None
    
    try:
        with open(config_file, 'r') as f:
            for line in f:
                line = line.strip()
                if line.startswith('CLIENT_VERSION='):
                    client_version = line.split('=', 1)[1].strip('"\'')
                elif line.startswith('RUNNING_JOBS='):
                    running_jobs = line.split('=', 1)[1].strip('"\'')
                elif line.startswith('RECEIVER_DESCRIPTIONS='):
                    # This is a bash array, extract the content
                    receiver_descriptions = line.split('=', 1)[1].strip()
    except Exception as e:
        log(f"Error reading uploads_config.txt: {e}", "WARNING")
    
    return client_version, running_jobs, receiver_descriptions


# A station's declaration of the software that made its spots (ledger item
# spot-software-name-sigmond).  hs-uploader on a SigMonD station writes
#     CLIENT_SOFTWARE=SigMonD
#     CLIENT_SOFTWARE_VERSION=3.99
# beside an unchanged CLIENT_VERSION.  A tar without both keys (every
# wsprdaemon classic station) declares nothing and ingests exactly as before.
_SOFTWARE_NAME_RE    = re.compile(r'^[A-Za-z][A-Za-z0-9-]{0,15}$')
_SOFTWARE_VERSION_RE = re.compile(r'^[0-9][0-9A-Za-z.+-]{0,15}$')


def get_client_software(extraction_dir: Path) -> Optional[Tuple[str, str]]:
    """(name, version) from uploads_config.txt, or None.

    Both keys must be present and well formed; anything else is ignored
    whole, so a half or garbled declaration falls back to the classic
    `WD_<CLIENT_VERSION>` rather than sending junk to wsprnet.  "WD" is
    refused: that name belongs to wsprdaemon, which declares itself by
    CLIENT_VERSION alone.
    """
    config_file = extraction_dir / "uploads_config.txt"
    name = version = None
    try:
        with open(config_file, 'r') as f:
            for line in f:
                line = line.strip()
                if line.startswith('CLIENT_SOFTWARE='):
                    name = line.split('=', 1)[1].strip().strip('"\'')
                elif line.startswith('CLIENT_SOFTWARE_VERSION='):
                    version = line.split('=', 1)[1].strip().strip('"\'')
    except OSError:
        return None
    if not name or not version:
        return None
    if (not _SOFTWARE_NAME_RE.match(name) or name.upper() == 'WD'
            or not _SOFTWARE_VERSION_RE.match(version)):
        log(f"Ignoring malformed software declaration "
            f"CLIENT_SOFTWARE={name!r} CLIENT_SOFTWARE_VERSION={version!r}",
            "WARNING")
        return None
    return name, version


def declared_spot_version(client_version: Optional[str],
                          software: Optional[Tuple[str, str]]) -> Optional[str]:
    """The `version` a spot is stored with.

    A declared software makes it `<name>_<version>` (`SigMonD_3.99`), the
    string wsprnet_forwarder then posts as it stands.  Without one it is
    the bare CLIENT_VERSION, as always, and the forwarder adds `WD_`.
    """
    if software is None:
        return client_version
    return f"{software[0]}_{software[1]}"


def psk_software_string(software: Tuple[str, str]) -> str:
    """PSKReporter's decodingSoftware for a declared software: `SigMonD 3.99`
    (pskdev.html: "The name and version of the decoding software")."""
    return f"{software[0]} {software[1]}"


def parse_wsprd_output(file_path: Path, client_version: Optional[str]) -> List[Dict]:
    """Parse a wsprdaemon extended spot file and return a list of spot records.

    The file is produced by decoding.sh create_enhanced_spots_file_and_queue_to_posting_daemon().
    Each line has exactly 34 space-separated fields in this order (defined by
    output_field_name_list in decoding.sh):

      0  spot_date                  YYMMDD
      1  spot_time                  HHMM
      2  spot_sync_quality          float
      3  spot_snr                   int   dB
      4  spot_dt                    float seconds
      5  spot_freq                  float MHz
      6  spot_call  (tx_sign)       string
      7  spot_grid  (tx_loc)        string  (or 'none' when absent)
      8  spot_pwr                   int   dBm
      9  spot_drift                 int   Hz/min
     10  spot_cycles (decode_cycles) int
     11  spot_jitter                int
     12  spot_blocksize             int
     13  spot_metric                int
     14  spot_decodetype (osd_decode) int
     15  spot_ipass                 int
     16  spot_nhardmin              int
     17  spot_pkt_mode (code)       int
     18  wspr_cycle_rms_noise       float dBm  (sox RMS measurement)
     19  wspr_cycle_fft_noise       float dBm  (C2 FFT measurement)
     20  band                       int   metres (e.g. 17, 20, 40)
     21  real_receiver_grid (rx_loc) string
     22  real_receiver_call_sign (rx_sign) string
     23  km   (distance)            int
     24  rx_az (rx_azimuth)         float degrees
     25  rx_lat                     float
     26  rx_lon                     float
     27  tx_az (azimuth)            float degrees
     28  tx_lat                     float
     29  tx_lon                     float
     30  v_lat                      float
     31  v_lon                      float
     32  wspr_cycle_kiwi_overloads_count (ov_count) int
     33  proxy_upload_this_spot     int  (0 or 1)

    Note on the `metric` field (parts[13]): the wsprdaemon client deliberately
    overwrites the wsprd decoder's small-integer metric with `spreading * 1000`
    (decoding.sh ~line 1497) so wsprnet.org uploads carry spreading data in a
    field that exists there. Values can exceed Int16 range, which is why the
    server stores `metric` as Int32.
    """
    spots = []

    try:
        with open(file_path, 'r') as f:
            for line_num, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue

                parts = line.split()
                if len(parts) < 34:
                    log(f"Skipping short line {line_num} ({len(parts)} fields) in "
                        f"{file_path.name}: {line}", "DEBUG")
                    continue

                try:
                    spot = {
                        # Timing / identity
                        'date':          parts[0],            # YYMMDD
                        'time':          parts[1],            # HHMM
                        'sync_quality':  int(float(parts[2])),  # CH column is UInt16; native protocol requires exact int
                        'snr':           int(float(parts[3])),
                        'dt':            float(parts[4]),
                        'freq_hz':       float(parts[5]) * 1_000_000.0,  # MHz -> Hz
                        'tx_sign':       parts[6],
                        'tx_loc':        parts[7] if parts[7].lower() != 'none' else '',
                        'power_dbm':     int(float(parts[8])),
                        'drift':         int(float(parts[9])),
                        # Decoder quality metrics
                        'decode_cycles': int(float(parts[10])),
                        'jitter':        int(float(parts[11])),
                        'blocksize':     int(float(parts[12])),
                        'metric':        int(float(parts[13])),
                        'osd_decode':    int(float(parts[14])),
                        'ipass':         int(float(parts[15])),
                        'nhardmin':      int(float(parts[16])),
                        'code':          int(float(parts[17])),  # spot_pkt_mode
                        # Noise levels (RMS=sox, c2=FFT) — note field order in file
                        'rms_noise':     float(parts[18]),   # wspr_cycle_rms_noise
                        'c2_noise':      float(parts[19]),   # wspr_cycle_fft_noise
                        # Derived geo fields from add_derived()
                        'band_m':        int(float(parts[20])),
                        'rx_loc':        parts[21],
                        'rx_sign_file':  parts[22],          # authoritative rx callsign
                        'distance':      int(float(parts[23])),
                        'rx_azimuth':    float(parts[24]),
                        'rx_lat':        float(parts[25]),
                        'rx_lon':        float(parts[26]),
                        'azimuth':       float(parts[27]),
                        'tx_lat':        float(parts[28]),
                        'tx_lon':        float(parts[29]),
                        'v_lat':         float(parts[30]),
                        'v_lon':         float(parts[31]),
                        'ov_count':      int(float(parts[32])),
                        'proxy_upload':  int(float(parts[33])),
                    }

                    if client_version:
                        spot['client_version'] = client_version

                    spots.append(spot)

                except (ValueError, IndexError) as e:
                    log(f"Error parsing line {line_num} in {file_path.name}: {e} | {line}",
                        "DEBUG")
                    continue

    except Exception as e:
        log(f"Error reading {file_path}: {e}", "ERROR")

    return spots


def band_str_to_meters(band_str: str) -> Optional[int]:
    """Convert a band string to metres.  Handles numeric bands and named variants.

    wsprdaemon uses the band directory name as the band identifier, e.g.:
        '17'    -> 17  (17-metre band)
        '60eu'  -> 60  (European 60m allocation, treated as 60m)
        '80eu'  -> 80
    Returns None for unrecognised strings.
    """
    # Strip trailing non-numeric suffix (e.g. '60eu' -> '60')
    m = re.match(r'^(\d+)', band_str)
    if m:
        return int(m.group(1))
    return None


def decode_rx_site_dir(rx_site_dir: str) -> Tuple[str, str]:
    """Decode a RX_SITE directory name into (rx_sign, rx_grid).

    wsprdaemon encodes the callsign/grid as:
        CALLSIGN=SUFFIX_GRID   e.g.  AC0G=ND_EN16ov
    where '=' replaces '/' in the callsign and '_GRID' is appended.

    Returns (rx_sign, rx_grid).  If the format is not recognised both
    values default to the raw directory string / empty string.
    """
    # Split off the grid: last '_XXXXXX' segment (4–6 char Maidenhead)
    m = re.match(r'^(.+)_([A-Ra-r]{2}[0-9]{2}[A-Xa-x]{0,2})$', rx_site_dir)
    if m:
        sign_part = m.group(1).replace('=', '/')
        grid_part = m.group(2)
        return sign_part, grid_part
    # Fallback: no recognisable grid suffix
    return rx_site_dir.replace('=', '/'), ''


def process_spot_files(extraction_dir: Path, client_version: Optional[str],
                       routing: Optional[Dict] = None) -> List[Dict]:
    """Process all spot files inside an extracted tbz and return spot records.

    Expected directory structure inside the tbz (either layout accepted):
        wspr/spots/RX_SITE/RECEIVER/BAND/YYMMDD_HHMM_spots.txt        (Phase 2+)
        wsprdaemon/spots/RX_SITE/RECEIVER/BAND/YYMMDD_HHMM_spots.txt  (legacy)

    rx_sign and rx_loc come directly from the parsed spot line (fields 22 and 21).
    The directory-decoded values are used only as a fallback when those fields
    are absent or empty.

    `routing` is the tar's `routing.json`.  Its `forward_to_wsprnet` key, when
    present, OVERRIDES field 33 for every spot of that receiver and becomes the
    `proxy_upload` column the wsprnet forwarder selects on.  Absent, field 33
    stands untouched (see `_wsprnet_flag`).  A declared `wsprnet_reporter` is
    stamped onto each spot under `_wsprnet_call` / `_wsprnet_grid`; those keys
    never reach ClickHouse — `convert_spot_to_clickhouse` builds its row
    explicitly — they are collected by `wsprnet_reporter_rows`.
    """
    all_spots = []

    # New layout (Phase 2): peer mode-named roots — `wspr/spots/...`.
    # Legacy layout (pre-2026-05): single service-named root `wsprdaemon/spots/...`.
    # Server accepts both during transition; tar producer flips when ready.
    spots_root = extraction_dir / 'wspr' / 'spots'
    if not spots_root.exists():
        spots_root = extraction_dir / 'wsprdaemon' / 'spots'
    if not spots_root.exists():
        log("No spots directory found in tbz", "DEBUG")
        return []

    wsprd_files = list(spots_root.rglob('*_spots.txt'))
    if not wsprd_files:
        log("No spot files found", "DEBUG")
        return []

    log(f"Processing {len(wsprd_files)} spot files", "DEBUG")

    for wsprd_file in wsprd_files:
        # Path: spots_root / RX_SITE / RECEIVER / BAND / YYMMDD_HHMM_spots.txt
        rel_parts = wsprd_file.relative_to(spots_root).parts
        if len(rel_parts) < 4:
            log(f"Skipping spot file with unexpected path depth: {wsprd_file}", "WARNING")
            continue

        rx_site_dir = rel_parts[0]   # e.g. AC0G=ND_EN16ov
        rx_id       = rel_parts[1]   # e.g. KA9Q_DXE
        band_str    = rel_parts[2]   # e.g. '17', '60eu'

        band = band_str_to_meters(band_str)
        if band is None:
            log(f"Skipping spot file with unrecognised band '{band_str}': {wsprd_file}",
                "WARNING")
            continue

        # Decode directory-based identity (fallback values)
        rx_sign_dir, rx_grid_dir = decode_rx_site_dir(rx_site_dir)

        spots = parse_wsprd_output(wsprd_file, client_version)

        receiver_key   = f"{rx_site_dir}/{rx_id}"
        wsprnet_flag   = _wsprnet_flag(routing or {}, receiver_key)
        wsprnet_ident  = _wsprnet_reporter(routing or {}, receiver_key)

        for spot in spots:
            spot['rx_id']  = rx_id
            spot['band']   = band
            # rx_sign_file (field 22) is the authoritative callsign written by decoding.sh
            spot['rx_sign'] = spot.pop('rx_sign_file', None) or rx_sign_dir
            # rx_loc (field 21) is already in spot; use dir value only if blank
            if not spot.get('rx_loc'):
                spot['rx_loc'] = rx_grid_dir
            if wsprnet_flag is not None:
                spot['proxy_upload'] = 1 if wsprnet_flag else 0
            if wsprnet_ident is not None:
                spot['_wsprnet_call'], spot['_wsprnet_grid'] = wsprnet_ident

        all_spots.extend(spots)

    log(f"Processed {len(all_spots)} total spots", "DEBUG")
    return all_spots


# Out-of-range warnings, capped per (reporter, field) for the life of the
# process, so one station sending garbage cannot flood the log.
_RANGE_WARN_CAP = 20
_range_warnings: Dict = {}


def _warn_out_of_range(who: str, field: str, message: str) -> None:
    n = _range_warnings.get((who, field), 0)
    if n < _RANGE_WARN_CAP:
        _range_warnings[(who, field)] = n + 1
        log(message, "WARNING")


# Unsigned spot columns and their ceilings (the table's UInt16/UInt8 types).
# One value out of range fails the whole insert, and the flush that carries it
# also holds noise, psk and chirp rows: on 2026-11-16 one bad sync_quality
# stopped every insert for six hours.
_SPOT_UNSIGNED_MAX = {
    'sync_quality': 65535,
    'blocksize':    65535,
    'nhardmin':     65535,
    'osd_decode':   255,
    'ipass':        255,
}


def _clamp_unsigned_spot_fields(ch_record: Dict) -> None:
    """Clamp each unsigned column into its range, naming the reporter."""
    for field, ceiling in _SPOT_UNSIGNED_MAX.items():
        value = int(ch_record[field])
        clamped = min(max(value, 0), ceiling)
        if clamped != value:
            _warn_out_of_range(
                ch_record['rx_id'], field,
                f"Spot from {ch_record['rx_id']} ({ch_record['tx_sign']}): "
                f"{field}={value} outside 0..{ceiling}, stored as {clamped}")
        ch_record[field] = clamped


def convert_spot_to_clickhouse(spot: Dict) -> Dict:
    """Convert a parsed spot record to a ClickHouse insert dict."""
    date_str = spot['date']   # YYMMDD
    time_str = spot['time']   # HHMM

    year   = 2000 + int(date_str[0:2])
    month  = int(date_str[2:4])
    day    = int(date_str[4:6])
    hour   = int(time_str[0:2])
    minute = int(time_str[2:4])
    timestamp = datetime(year, month, day, hour, minute)

    freq_hz  = spot['freq_hz']
    freq_mhz = freq_hz / 1_000_000.0

    ch_record = {
        'time':          timestamp,
        'band':          spot['band'],          # metres, e.g. 17
        'rx_sign':       spot['rx_sign'],
        'rx_lat':        spot.get('rx_lat', 0.0),
        'rx_lon':        spot.get('rx_lon', 0.0),
        'rx_loc':        spot.get('rx_loc', ''),
        'tx_sign':       spot['tx_sign'],
        'tx_loc':        spot.get('tx_loc', ''),
        'tx_lat':        spot.get('tx_lat', 0.0),
        'tx_lon':        spot.get('tx_lon', 0.0),
        'distance':      spot.get('distance', 0),
        'azimuth':       int(spot.get('azimuth', -999)),
        'rx_azimuth':    int(spot.get('rx_azimuth', -999)),
        'frequency':     int(freq_hz),
        'frequency_mhz': freq_mhz,
        'power':         spot['power_dbm'],
        'snr':           spot['snr'],
        'drift':         spot.get('drift', 0),
        'rx_id':         spot['rx_id'],
        'dt':            spot['dt'],
        'sync_quality':  int(spot.get('sync_quality', 0)),
        'decode_cycles': spot.get('decode_cycles', 0),
        'jitter':        spot.get('jitter', 0),
        'blocksize':     spot.get('blocksize', 0),
        'metric':        spot.get('metric', 0),
        'osd_decode':    spot.get('osd_decode', 0),
        'nhardmin':      spot.get('nhardmin', 0),
        'ipass':         spot.get('ipass', 0),
        'code':          spot.get('code', 0),
        'rms_noise':     spot.get('rms_noise', 0.0),
        'c2_noise':      spot.get('c2_noise', 0.0),
        'v_lat':         spot.get('v_lat', 0.0),
        'v_lon':         spot.get('v_lon', 0.0),
        'ov_count':      spot.get('ov_count', 0),
        'proxy_upload':  spot.get('proxy_upload', 0),
        # ARRIVAL time, not spot time.  Written explicitly because the
        # column's DEFAULT is a constant on purpose (ensure_spots_ingested_at).
        # ClickHouse's own timezone is UTC on the wd servers, and every
        # reader of this column compares it only against values it read back
        # from the same column, so a naive UTC value is self-consistent.
        'ingested_at':   datetime.utcnow(),
        'band_m':        spot.get('band_m', spot.get('band', 0)),
        'version':       spot.get('client_version', None),
        'rx_status':     'No Info',
        'upload_account': spot.get('upload_account') or '',
    }
    _clamp_unsigned_spot_fields(ch_record)

    return ch_record


def insert_spots(client, spots: List[Dict], database: str, table: str,
                max_per_insert: int = 50000) -> bool:
    """Insert spots into ClickHouse in batches.

    Each spot is converted individually so that a single record with a bad
    date/time field (e.g. month=0 from a corrupt tbz) is quarantined rather
    than poisoning the entire batch and triggering infinite retries.
    """
    if not spots:
        return True

    # Convert per-record, catching bad dates immediately
    good_records = []
    bad_count = 0
    for spot in spots:
        try:
            good_records.append(convert_spot_to_clickhouse(spot))
        except Exception as e:
            bad_count += 1
            log(f"REJECT spot with invalid date "
                f"(date={spot.get('date','?')} time={spot.get('time','?')} "
                f"rx={spot.get('rx_sign','?')} tx={spot.get('tx_sign','?')}): {e}",
                "WARNING")

    if bad_count:
        log(f"Quarantined {bad_count} bad spot(s) out of {len(spots)} in this batch", "ERROR")

    if not good_records:
        # All records were invalid — nothing to insert, but this is a data
        # problem not a DB error, so return True to avoid pointless retries.
        log("No valid spots remaining after quarantine — skipping insert", "WARNING")
        return True

    try:
        # clickhouse-driver wants `INSERT INTO ... (cols) VALUES` + list-of-tuples
        column_names = _insert_columns(good_records[0], database, table)
        cols_sql = ','.join(column_names)
        sql = f"INSERT INTO {database}.{table} ({cols_sql}) VALUES"
        total = len(good_records)
        for i in range(0, total, max_per_insert):
            batch = good_records[i:i+max_per_insert]
            data = [tuple(row[col] for col in column_names) for row in batch]
            client.execute(sql, data)
            log(f"Inserted batch {i//max_per_insert + 1} ({len(batch)} spots)", "DEBUG")

        return True

    except Exception as e:
        log(f"Error inserting spots: {e}", "ERROR")
        import traceback
        traceback.print_exc()
        return False


def process_noise_files(extraction_dir: Path, running_jobs: Optional[str],
                        receiver_descriptions: Optional[str]) -> List[Dict]:
    """Process noise files inside an extracted tbz and return noise records.

    Expected directory structure inside the tbz:
        wsprdaemon/noise/RX_SITE/RECEIVER/BAND/<noise_file>

    Noise filenames come in two formats:
        legacy:  YYMMDD_HHMM_noise.txt
        AC0G/Bn: <rx_sign>_<receiver>_<band>_YYYYMMDD_HHMMSS_noise.txt
                 (KA9Q-radio Bnn receivers; rx/recv/band in the filename are
                  ignored — directory path is authoritative)

    File content (from noise-graphing.sh queue_noise_signal_levels_to_wsprdaemon):
        A single line of exactly 15 space-separated values:
          fields 0-12  : 13 sox dB measurement floats (3 windows × 4 stats + min RMS)
          field  13    : rms_level  — sox RMS noise after calibration (Float32 dBm)
          field  14    : c2_level   — C2/FFT noise after calibration  (Float32 dBm)
          field  15    : ov         — A/D overload count              (Int32)

    Wait — decoding.sh line 2414 builds:
        sox_signals_rms_fft_and_overload_info = "${rms_line} ${fft_noise_level_float} ${new_sdr_overloads_count}"
    where rms_line itself is 13 values (12 sox dB values + the selected rms scalar).
    Total = 13 + 1 + 1 = 15.  NOISE_LINE_FIELDS_COUNT = 15 confirms this.

    So field indices (0-based):
        [12]  rms_level  (the min-of-pre/post RMS Tr dB scalar, sox-calibrated)
        [13]  c2_level   (fft_noise_level_float, C2-calibrated)
        [14]  ov         (integer overload count)

    Noise table schema columns: time, site, receiver, rx_loc, band (String), rms_level, c2_level, ov
    """
    noise_records = []

    # Accept new `wspr/noise/...` (Phase 2) or legacy `wsprdaemon/noise/...`.
    noise_root = extraction_dir / 'wspr' / 'noise'
    if not noise_root.exists():
        noise_root = extraction_dir / 'wsprdaemon' / 'noise'
    if not noise_root.exists():
        log("No noise directory found in tbz", "DEBUG")
        return []

    noise_files = list(noise_root.rglob('*_noise.txt'))
    if not noise_files:
        log("No noise files found", "DEBUG")
        return []

    log(f"Processing {len(noise_files)} noise files", "DEBUG")

    for noise_file in noise_files:
        # Path: noise_root / RX_SITE / RECEIVER / BAND / YYMMDD_HHMM_noise.txt
        rel_parts = noise_file.relative_to(noise_root).parts
        if len(rel_parts) < 4:
            log(f"Skipping noise file with unexpected path depth: {noise_file}", "WARNING")
            continue

        rx_site_dir = rel_parts[0]   # e.g. AC0G=ND_EN16ov
        rx_id       = rel_parts[1]   # RECEIVER dir  -> maps to 'receiver' column
        band_str    = rel_parts[2]   # e.g. '17', '60eu' -> stored as String in noise table

        rx_sign_dir, rx_grid_dir = decode_rx_site_dir(rx_site_dir)

        # Parse timestamp from filename. Two formats are accepted:
        #   legacy:  YYMMDD_HHMM_noise.txt
        #   AC0G/Bn: <rx>_<recv>_<band>_YYYYMMDD_HHMMSS_noise.txt
        # The new format embeds rx/receiver/band in the filename, but those
        # are still derived from the directory path (rel_parts above) — the
        # only thing we need out of the filename is the timestamp.
        m = re.match(r'^(\d{6})_(\d{4})_noise\.txt$', noise_file.name)
        if m:
            d, t = m.group(1), m.group(2)
            year, month, day = 2000 + int(d[0:2]), int(d[2:4]), int(d[4:6])
            hour, minute, second = int(t[0:2]), int(t[2:4]), 0
        else:
            m = re.match(r'^.*_(\d{8})_(\d{6})_noise\.txt$', noise_file.name)
            if not m:
                log(f"Skipping noise file with unexpected name: {noise_file.name}", "WARNING")
                continue
            d, t = m.group(1), m.group(2)
            year, month, day = int(d[0:4]), int(d[4:6]), int(d[6:8])
            hour, minute, second = int(t[0:2]), int(t[2:4]), int(t[4:6])

        try:
            timestamp = datetime(year, month, day, hour, minute, second)
        except ValueError as e:
            log(f"Skipping noise file with bad timestamp {noise_file.name}: {e}", "WARNING")
            continue

        # Parse the 15-field noise line
        try:
            with open(noise_file, 'r') as f:
                content = f.read().strip()
            if not content:
                continue

            fields = content.split()
            if len(fields) != 15:
                log(f"Skipping noise file with {len(fields)} fields "
                    f"(expected 15): {noise_file.name}", "WARNING")
                continue

            rms_level = float(fields[12])
            c2_level  = float(fields[13])
            ov        = int(float(fields[14]))

            noise_records.append({
                'time':       timestamp,
                'site':       rx_sign_dir,   # rx callsign  e.g. AC0G/ND
                'receiver':   rx_id,         # rx device id e.g. KA9Q_DXE
                'rx_loc':     rx_grid_dir,   # Maidenhead   e.g. EN16ov
                'band':       band_str,      # String       e.g. '17', '60eu'
                'rms_level':  rms_level,
                'c2_level':   c2_level,
                'ov':         ov,
                # Server arrival time; the column's DEFAULT is a constant
                # on purpose (ensure_noise_ingested_at).
                'ingested_at': datetime.utcnow(),
                # Optional metadata from uploads_config.txt
            })

        except Exception as e:
            log(f"Error processing noise file {noise_file}: {e}", "WARNING")

    log(f"Processed {len(noise_records)} noise records", "DEBUG")
    return noise_records


def insert_noise(client, noise_records: List[Dict], database: str, table: str,
                max_per_insert: int = 50000) -> bool:
    """Insert noise records into ClickHouse in batches"""
    if not noise_records:
        return True

    try:
        column_names = _insert_columns(noise_records[0], database, table)
        cols_sql = ','.join(column_names)
        sql = f"INSERT INTO {database}.{table} ({cols_sql}) VALUES"
        total = len(noise_records)
        for i in range(0, total, max_per_insert):
            batch = noise_records[i:i+max_per_insert]
            data = [tuple(row[col] for col in column_names) for row in batch]
            client.execute(sql, data)
            log(f"Inserted noise batch {i//max_per_insert + 1} ({len(batch)} records)", "DEBUG")

        return True

    except Exception as e:
        log(f"Error inserting noise: {e}", "ERROR")
        import traceback
        traceback.print_exc()
        return False


def stage_tbz_files_to_ram(tbz_files: List[Path], staging_dir: Path,
                           max_mb: int = 4096) -> List[Path]:
    """Copy tbz files from spinning disk to tmpfs staging directory.

    Returns list of staged Path objects (in staging_dir).  Files that don't
    fit within max_mb are left on disk and returned as-is.  Sequential reads
    from spinning disk are ~200MB/s vs ~450ms random seeks — this converts
    thousands of random seeks into a sequential read pass.
    """
    staging_dir.mkdir(parents=True, exist_ok=True)

    # Clear any leftover files from a previous interrupted run
    for f in staging_dir.glob('*.tbz'):
        try:
            f.unlink()
        except Exception:
            pass

    max_bytes = max_mb * 1024 * 1024
    staged = []
    total_bytes = 0
    skipped = 0

    t0 = time.time()
    for tbz_file in tbz_files:
        try:
            size = tbz_file.stat().st_size
        except Exception:
            staged.append(tbz_file)  # can't stat, use as-is
            continue

        if total_bytes + size > max_bytes:
            staged.append(tbz_file)  # use original path, don't stage
            skipped += 1
            continue

        dest = staging_dir / tbz_file.name
        try:
            shutil.copy2(tbz_file, dest)
            staged.append(dest)
            total_bytes += size
        except Exception as e:
            log(f"Failed to stage {tbz_file.name}: {e}", "WARNING")
            staged.append(tbz_file)  # fall back to original

    elapsed = time.time() - t0
    staged_count = len(tbz_files) - skipped
    log(f"Staged {staged_count}/{len(tbz_files)} tbz files to RAM "
        f"({total_bytes/1024/1024:.1f} MB in {elapsed:.1f}s = "
        f"{total_bytes/1024/1024/max(elapsed,0.001):.0f} MB/s)", "INFO")

    return staged




# ---------------------------------------------------------------------------
# SFTP auto-provisioning
# ---------------------------------------------------------------------------

GW_HOSTS = ['gw1', 'gw2']


# Home directories on the gateways; the tests point it at a scratch directory.
GW_HOME_ROOT = '/home'

_SSH_KEY_TYPES = (
    'ssh-ed25519', 'ssh-rsa',
    'ecdsa-sha2-nistp256', 'ecdsa-sha2-nistp384', 'ecdsa-sha2-nistp521',
    'sk-ssh-ed25519@openssh.com', 'sk-ecdsa-sha2-nistp256@openssh.com',
)
_SSH_COMMENT_RE = re.compile(r'[A-Za-z0-9 _.,:@+=/()#-]{0,100}')
_SFTP_USERNAME_RE = re.compile(r'(?=.*[A-Za-z])[A-Za-z0-9_][A-Za-z0-9_-]{2,31}')


def _sftp_username(reporter_id: str) -> str:
    """Derive Linux SFTP username from reporter ID: AC0G/B1 -> AC0G_B1, K9TRV-5 -> K9TRV-5.

    It must be the name the station logs in with.  hs-uploader (WsprdaemonTarSftp._sftp_user)
    changes only the '/', and the RAC registrar keeps the '-' too.
    """
    return re.sub(r'[^a-zA-Z0-9_-]', '_', reporter_id)


def _valid_ssh_pubkey(line: str) -> bool:
    """True when `line` is one plain OpenSSH public key: type, base64 blob, optional comment.

    No authorized_keys options, and the blob must itself name the type in front of it.
    The line is judged, never rewritten: frps identifies a station by the hash of the whole
    line, comment included.
    """
    parts = line.split(' ', 2)
    if len(parts) < 2 or parts[0] not in _SSH_KEY_TYPES:
        return False
    try:
        blob = base64.b64decode(parts[1], validate=True)
    except ValueError:
        return False
    name = parts[0].encode()
    if not blob.startswith(len(name).to_bytes(4, 'big') + name) or len(blob) < len(name) + 4 + 32:
        return False
    return _SSH_COMMENT_RE.fullmatch(parts[2] if len(parts) == 3 else '') is not None


# Runs on the gateway.  USERNAME, PUBKEY and HOME_ROOT are set, quoted, in front of it.
# The first key an account gets is its owner's.  After that, an upload may repeat that key
# but never add another: a new key for an existing station is installed by an admin.
# Exit 3 = refused, and nothing was changed.
_PROVISION_SCRIPT = r"""
refuse() { echo "refused: $*" >&2; exit 3; }
main() {
    local home="$HOME_ROOT/$USERNAME" entry uid dir shell keys="" p
    local ak="$home/.ssh/authorized_keys"
    if entry=$(getent passwd "$USERNAME"); then
        IFS=: read -r _ _ uid _ _ dir shell <<< "$entry"
        [ "$uid" -ge 1000 ] && [ "$dir" = "$home" ] || refuse "$USERNAME is not a station account"
        case "$shell" in
            /bin/false|/usr/bin/false|/sbin/nologin|/usr/sbin/nologin) ;;
            *) refuse "$USERNAME is not a station account" ;;
        esac
        for p in "$home" "$home/.ssh" "$ak" "$home/uploads"; do
            if sudo test -L "$p"; then refuse "$p is a symbolic link"; fi
        done
        if sudo test -e "$ak"; then keys=$(sudo cat "$ak"); fi
        if grep -qE '^[[:space:]]*[^#[:space:]]' <<< "$keys"; then
            awk -v want="$PUBKEY" 'BEGIN { split(want, w, " ") }
                $1 == w[1] && $2 == w[2] { found = 1 } END { exit !found }' <<< "$keys" \
                || refuse "$USERNAME already has another key; an admin must add this one"
        else
            keys=""
        fi
    else
        sudo useradd -m -s /bin/false -G sftponly "$USERNAME"
    fi
    # An account the RAC registrar created first may lack sftponly (useradd -G applies only on
    # create), and then sshd's Match Group sftponly never chroots it and the login is refused.
    sudo usermod -aG sftponly "$USERNAME"
    if [ -z "$keys" ]; then
        sudo mkdir -p "$home/.ssh"
        printf '%s\n' "$PUBKEY" | sudo tee "$ak" > /dev/null
        sudo chmod 700 "$home/.ssh"
        sudo chmod 600 "$ak"
        sudo chown "$USERNAME:$USERNAME" "$home/.ssh" "$ak"
    elif ! grep -qxF -- "$PUBKEY" <<< "$keys"; then
        # Same key, other comment: frps hashes the whole line.  Written as the station's own
        # user, which controls this file and could have swapped it for a link since the check.
        printf '\n%s\n' "$PUBKEY" | sudo -u "$USERNAME" tee -a "$ak" > /dev/null
    fi
    sudo chown root:root "$home"
    sudo chmod 755 "$home"
    sudo mkdir -p "$home/uploads"
    sudo chown -h "$USERNAME:$USERNAME" "$home/uploads"
    echo ok
}
main
"""


def _provision_sftp_user_on_gw(gw: str, username: str, pubkey: str) -> None:
    """Create an SFTP-only Linux user with this key on a gateway — idempotent.

    Both values come from an upload, so they are checked here as well as quoted.  WD servers
    racing on the same client_upload_info don't conflict: the slower one finds the account.
    """
    if not _SFTP_USERNAME_RE.fullmatch(username) or not _valid_ssh_pubkey(pubkey):
        raise ValueError("bad account name or SSH public key")
    script = (
        "set -euo pipefail\n"
        f"USERNAME={shlex.quote(username)}\n"
        f"PUBKEY={shlex.quote(pubkey)}\n"
        f"HOME_ROOT={shlex.quote(GW_HOME_ROOT)}\n"
        + _PROVISION_SCRIPT
    )
    result = subprocess.run(
        ['ssh', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=accept-new',
         gw, 'bash', '-s'],
        input=script.encode(),
        capture_output=True,
        timeout=30,
    )
    if result.returncode == 0:
        log(f"Provisioned SFTP user {username} on {gw}", "INFO")
    else:
        log(f"Failed to provision {username} on {gw}: "
            f"{result.stderr.decode(errors='replace').strip()}", "WARNING")


def maybe_provision_sftp(worker_dir) -> None:
    """Check for client_upload_info.txt and provision SFTP access on all gateways.

    Phase 2 PR 5 moves the file to the tar ROOT alongside uploads_config.txt
    (matching how `get_client_version` already reads its config from root).
    The legacy `wsprdaemon/client_upload_info.txt` path is still accepted
    so wd-upload-style clients keep working during transition.
    """
    info_file = worker_dir / 'client_upload_info.txt'
    if not info_file.exists():
        info_file = worker_dir / 'wsprdaemon' / 'client_upload_info.txt'
    if not info_file.exists():
        return
    data = {}
    for line in info_file.read_text().splitlines():
        if '=' in line:
            k, _, v = line.partition('=')
            data[k.strip()] = v.strip()
    reporter_id = data.get('reporter_id', '').strip()
    pubkey = data.get('ssh_public_key', '').strip()
    if not reporter_id or not pubkey:
        log("client_upload_info.txt missing reporter_id or ssh_public_key — skipping", "WARNING")
        return
    username = _sftp_username(reporter_id)
    if not _SFTP_USERNAME_RE.fullmatch(username):
        log(f"client_upload_info.txt: unusable reporter_id {reporter_id[:40]!r} — skipping", "WARNING")
        return
    if not _valid_ssh_pubkey(pubkey):
        log(f"client_upload_info.txt from {username}: not a plain SSH public key — skipping", "WARNING")
        return
    log(f"client_upload_info found: reporter={reporter_id} user={username} — provisioning gateways", "INFO")
    for gw in GW_HOSTS:
        try:
            _provision_sftp_user_on_gw(gw, username, pubkey)
        except Exception as exc:
            log(f"Error provisioning {username} on {gw}: {exc}", "WARNING")

def extract_and_parse_tbz(tbz_file: Path, base_extraction_dir: Path,
                          psk_modes: Optional[List[str]] = None,
                          status_subdir: Optional[str] = None,
                          chirp_subdir: Optional[str] = None) -> Optional[Tuple]:
    """Read tbz file into RAM then extract and parse in a private temp directory.

    Reading the file content in one shot minimises disk seeks — one sequential
    read per file instead of multiple random seeks during tarfile streaming.
    Returns (tbz_file, spots, noise_records, psk_rows, status_rows, chirp_rows) on
    success, None on failure.

    `psk_modes` is the list of peer-named modulation subdirs to scan at the
    tar root (`ft8`, `ft4`, `msk144`, …). Empty/None disables psk ingestion
    for this tbz; non-empty enables it and `routing.json` is consulted for
    per-receiver forwarding flags.

    `status_subdir` names the peer subdir holding station.heartbeat
    envelopes (`status`). Empty/None disables status ingestion for this tbz.
    ⛔ The tar's MTIME is read here, before extraction, and carried into
    every status row as `received_at`: that is the instant the station
    finished delivering at the gateway, and it is the ONLY liveness signal
    the board may use. Nothing inside an envelope is allowed to supply it.
    """
    worker_dir = base_extraction_dir / f"worker_{threading.get_ident()}_{tbz_file.stem}"
    # Read the mtime BEFORE anything touches the file. The reflector
    # hard-links (mtime preserved) and rsync -a preserves it to every WD
    # server, so this is one server clock's reading of the gateway arrival,
    # identical on all three boards.
    try:
        tbz_mtime = datetime.utcfromtimestamp(tbz_file.stat().st_mtime)
    except OSError:
        tbz_mtime = datetime.utcnow()
    try:
        # Read entire tbz into memory in one shot — minimises disk seek overhead
        try:
            tbz_bytes = tbz_file.read_bytes()
        except Exception as e:
            log(f"Failed to read {tbz_file.name}: {e}", "ERROR")
            return None

        worker_dir.mkdir(parents=True, exist_ok=True)

        if not extract_tbz(io.BytesIO(tbz_bytes), worker_dir):
            log(f"Failed to extract {tbz_file.name} (corrupt?), deleting", "ERROR")
            try:
                tbz_file.unlink()
            except Exception as e:
                log(f"Failed to delete corrupt file {tbz_file.name}: {e}", "ERROR")
            return None

        # Release raw bytes immediately — extracted files are on tmpfs
        del tbz_bytes

        maybe_provision_sftp(worker_dir)

        client_version, running_jobs, receiver_descriptions = get_client_version(worker_dir)
        # routing.json is read for EVERY tar now, not only psk-bearing ones:
        # `forward_to_wsprnet` governs WSPR spots, and a WSPR-only station
        # (no ft8/ft4 subdirs at all) is exactly the kind that proxies its
        # wsprnet uploads.  Reading it only under `psk_modes` would make the
        # switch work or not depending on an unrelated mode being enabled.
        routing = load_routing(worker_dir)
        software = get_client_software(worker_dir)
        spots = process_spot_files(
            worker_dir, declared_spot_version(client_version, software), routing)
        noise_records = process_noise_files(worker_dir, running_jobs, receiver_descriptions)

        psk_rows: List[Dict] = []
        if psk_modes:
            host_id = extract_host_id(worker_dir)
            for mode in psk_modes:
                psk_rows.extend(process_mode_files(worker_dir, mode, routing, host_id))
            if software is not None:
                # Underscore-prefixed: collected by psk_software_rows, never
                # a psk.spots column.
                psk_sw = psk_software_string(software)
                for row in psk_rows:
                    row['_software'] = psk_sw

        # From the gateway's name for the tar, over anything a row says itself.
        account = upload_account_from_name(tbz_file.name)
        for row in itertools.chain(spots, noise_records, psk_rows):
            row[UPLOAD_ACCOUNT_COLUMN] = account

        status_rows: List[Dict] = []
        if status_subdir:
            # ⚠ Contained on purpose: status is the passenger in this tar,
            # not the cargo. A tar whose spots parsed must never be rejected
            # because its status did not.
            try:
                status_rows = process_status_files(
                    worker_dir, status_subdir, tbz_mtime,
                    status_gateway_from_dir(tbz_file.parent))
            except Exception as exc:
                log(f"Status parse failed for {tbz_file.name} "
                    f"(spots unaffected): {exc}", "WARNING")

        chirp_rows: Dict[str, List[tuple]] = {}
        if chirp_subdir:
            # Contained like status: chirp never costs a tar its spots.
            # received_at is the tar mtime, never the host clock.
            try:
                chirp_rows = process_chirp_files(worker_dir, chirp_subdir, tbz_mtime)
            except Exception as exc:
                log(f"Chirp parse failed for {tbz_file.name} "
                    f"(spots unaffected): {exc}", "WARNING")
                chirp_rows = {}

        return (tbz_file, spots, noise_records, psk_rows, status_rows, chirp_rows)

    except Exception as e:
        log(f"Error processing {tbz_file.name}: {e}", "ERROR")
        return None
    finally:
        try:
            shutil.rmtree(worker_dir, ignore_errors=True)
        except Exception:
            pass


def main():
    parser = argparse.ArgumentParser(description='WSPRDAEMON Server - Process .tbz files')
    parser.add_argument('--clickhouse-user', required=True, help='ClickHouse username')
    parser.add_argument('--clickhouse-password', required=True, help='ClickHouse password')
    parser.add_argument('--incoming-dirs', required=True,
                       help='Comma-separated list of directories to monitor for .tbz files')
    parser.add_argument('--config', help='Path to JSON config file (optional)')
    parser.add_argument('--loop', type=int, metavar='SECONDS',
                       help='Loop interval in seconds (default: run once and exit)')
    parser.add_argument('--log-file', help='Log file path (default: console output)')
    parser.add_argument('-v', '--verbose', action='count', default=0,
                       help='Increase verbosity (use -v for INFO, -vv for DEBUG)')
    parser.add_argument('--setup-system', action='store_true',
                       help='Set up system directories and tmpfiles.d (requires root)')
    parser.add_argument('--dry-run', action='store_true',
                       help='Parse tbz files but do not insert to database')
    parser.add_argument('--spots-table', default=None,
                       help='Override default spots table name')
    parser.add_argument('--noise-table', default=None,
                       help='Override default noise table name')
    parser.add_argument('--ingest-status', action='store_true',
                       help='Enable station.heartbeat ingestion from the '
                            'status/ peer subdir '
                            '(also honors WSPRDAEMON_INGEST_STATUS=1 env var)')
    parser.add_argument('--ingest-chirp', action='store_true',
                       help='Enable sigmondb ingestion of the chirp/ tables (arrival, capture, station_drift, station_status, '
                            'sweep, scout_dwell, hfdl_frame, hfdl_heard, hfdl_listen) from the '
                            'chirp/ peer subdir '
                            '(also honors WSPRDAEMON_INGEST_CHIRP=1 env var)')
    parser.add_argument('--ingest-psk', action='store_true',
                       help='Enable FT8/FT4/MSK144 ingest into psk.spots '
                            '(also honors WSPRDAEMON_INGEST_PSK=1 env var)')
    parser.add_argument('--version', action='version', version=f'%(prog)s {VERSION}')
    
    args = parser.parse_args()

    # Setup logging (either to file OR console)
    setup_logging(log_file=args.log_file, verbosity=args.verbose)
    
    log("=== WSPRDAEMON Server Starting ===", "INFO")
    log(f"Version: {VERSION}", "INFO")
    log(f"Verbosity level: {args.verbose}", "INFO")

    # Run system setup if requested
    if args.setup_system:
        log("Running system setup...", "INFO")
        if not setup_system_directories():
            log("System setup failed", "ERROR")
            sys.exit(1)
        log("System setup completed successfully", "INFO")
        if not args.loop:
            # If just doing setup, exit
            sys.exit(0)

    # Load configuration
    config = DEFAULT_CONFIG.copy()
    if args.config:
        with open(args.config) as f:
            config.update(json.load(f))

    # Override with command line credentials
    config['clickhouse_user'] = args.clickhouse_user
    config['clickhouse_password'] = args.clickhouse_password

    # Apply table name overrides
    if args.spots_table:
        config['clickhouse_spots_table'] = args.spots_table
    if args.noise_table:
        config['clickhouse_noise_table'] = args.noise_table

    # Dry-run mode
    config['dry_run'] = args.dry_run
    if args.dry_run:
        log("DRY RUN mode - no database inserts will be performed", "INFO")

    # psk.spots ingestion — explicit opt-in via CLI flag or env var. Off by
    # default during Phase 2 rollout so a stock wsprdaemon-server install
    # ignores any ft8/ft4 subdirs that may show up in tar files.
    if (args.ingest_status
            or os.environ.get('WSPRDAEMON_INGEST_STATUS', '0') == '1'):
        config['ingest_status'] = True
        log(f"Status ingestion ENABLED: subdir={config['status_subdir']}/ "
            f"-> {config['clickhouse_status_database']}."
            f"{config['clickhouse_status_table']}", "INFO")
    else:
        log("Status ingestion disabled (use --ingest-status or "
            "WSPRDAEMON_INGEST_STATUS=1)", "DEBUG")

    if (args.ingest_chirp
            or os.environ.get('WSPRDAEMON_INGEST_CHIRP', '0') == '1'):
        config['ingest_chirp'] = True
        log(f"Chirp ingestion ENABLED: subdir={config['chirp_subdir']}/ "
            f"-> sigmondb.{{arrival,capture,station_drift,station_status,...}}", "INFO")
    else:
        log("Chirp ingestion disabled (use --ingest-chirp or "
            "WSPRDAEMON_INGEST_CHIRP=1)", "DEBUG")

    if args.ingest_psk or os.environ.get('WSPRDAEMON_INGEST_PSK', '0') == '1':
        config['ingest_psk'] = True
        log(f"PSK ingestion ENABLED: modes={config['psk_modes']} "
            f"-> {config['clickhouse_psk_database']}.{config['clickhouse_psk_spots_table']}",
            "INFO")
    else:
        log("PSK ingestion disabled (use --ingest-psk or WSPRDAEMON_INGEST_PSK=1)", "DEBUG")

    # Parse incoming directories from command line
    config['incoming_tbz_dirs'] = [d.strip() for d in args.incoming_dirs.split(',') if d.strip()]
    if not config['incoming_tbz_dirs']:
        log("ERROR: No valid incoming directories specified", "ERROR")
        sys.exit(1)

    log(f"Incoming directories: {config['incoming_tbz_dirs']}", "INFO")

    # Run table setup (skip in dry-run mode)
    if not config.get('dry_run'):
        log("Running setup to ensure ClickHouse is configured...", "INFO")
        success = setup_clickhouse_tables(
            admin_user=args.clickhouse_user,
            admin_password=args.clickhouse_password,
            config=config
        )
        if not success:
            log("Setup failed - cannot continue", "ERROR")
            sys.exit(1)

    # Connect to ClickHouse via the native TCP protocol (port 9000, clickhouse-driver).
    # HTTP (port 8123, clickhouse-connect) caused intermittent multi-minute hangs on WD20
    # where CH did the insert but the response never reached the urllib3 client.
    # Native TCP is also ~25x faster per insert (0.2s vs 6s for 100k rows).
    try:
        client = clickhouse_driver.Client(
            host=config['clickhouse_host'],
            port=config.get('clickhouse_native_port', 9000),
            user=config['clickhouse_user'],
            password=config['clickhouse_password'],
            database=config['clickhouse_database'],
            send_receive_timeout=600,
        )
        client.execute('SELECT 1')  # eager-validate the connection
        log("Connected to ClickHouse (native TCP)", "INFO")
    except Exception as e:
        log(f"Failed to connect to ClickHouse: {e}", "ERROR")
        sys.exit(1)

    # Ensure extraction directory exists
    extraction_dir = Path(config['extraction_dir'])
    extraction_dir.mkdir(parents=True, exist_ok=True)

    processed_file = Path(config['processed_tbz_file'])

    # Main loop
    loop_count = 0
    while True:
        loop_count += 1
        log(f"=== Processing cycle {loop_count} ===", "INFO")

        # Find .tbz files
        tbz_files = find_tbz_files(config['incoming_tbz_dirs'])
        
        if not tbz_files:
            log("No .tbz files found", "INFO")
            if not args.loop:
                break
            log(f"Sleeping {args.loop} seconds...", "DEBUG")
            time.sleep(args.loop)
            continue

        log(f"Found {len(tbz_files)} .tbz files", "INFO")

        # Load processed set once — O(1) per file instead of O(n) disk reads
        processed_set = load_processed_set(processed_file)

        # Filter out already processed files
        unprocessed = [f for f in tbz_files if not is_tbz_processed(f, processed_set)]

        # Clean up zombie files (exist on disk but already marked processed)
        zombies = [f for f in tbz_files if is_tbz_processed(f, processed_set)]
        if zombies:
            log(f"Found {len(zombies)} zombie files (marked processed but not deleted)", "INFO")
            for zombie in zombies:
                try:
                    zombie.unlink()
                    log(f"Deleted zombie: {zombie.name}", "DEBUG")
                except Exception as e:
                    log(f"Failed to delete zombie {zombie.name}: {e}", "WARNING")
            log(f"Cleaned up {len(zombies)} zombie files", "INFO")
        
        if not unprocessed:
            log("All .tbz files have been processed", "INFO")
            if not args.loop:
                break
            log(f"Sleeping {args.loop} seconds...", "DEBUG")
            time.sleep(args.loop)
            continue

        log(f"Found {len(unprocessed)} unprocessed .tbz files", "INFO")

        # Determine worker count and pool type
        use_processes = config.get('extraction_use_processes', True)
        n_workers = config.get('extraction_workers', 0)
        if not n_workers:
            cpu = os.cpu_count() or 4
            # With processes we bypass the GIL, so we can use all cores up to 64.
            # With threads, GIL caps useful parallelism around 32.
            n_workers = min(64, cpu) if use_processes else min(32, cpu)
        log(f"Using {n_workers} extraction "
            f"{'processes' if use_processes else 'threads'}", "INFO")

        # Producer/consumer pipeline:
        #   - ThreadPoolExecutor: N workers extract+parse tbz files in parallel
        #   - results_queue: workers push (tbz, spots, noise) tuples here
        #   - flush thread: drains queue and inserts to ClickHouse independently
        # Extraction never stalls waiting for ClickHouse inserts.

        SENTINEL = object()
        results_queue = queue.Queue(maxsize=n_workers * 4)  # bounded for backpressure
        flush_errors  = []

        def flush_thread_worker():
            pending_spots = []
            pending_noise = []
            pending_psk   = []
            pending_status = []
            pending_chirp: Dict[str, List[tuple]] = {}
            pending_tbz   = []
            last_flush    = time.time()

            def n_chirp():
                return sum(len(v) for v in pending_chirp.values())

            def do_flush():
                nonlocal pending_spots, pending_noise, pending_psk
                nonlocal pending_status, pending_chirp, pending_tbz, last_flush
                if not (pending_spots or pending_noise or pending_psk
                        or pending_status or n_chirp()):
                    pending_tbz = []
                    last_flush = time.time()
                    return

                if config.get('dry_run'):
                    log(f"DRY RUN: would flush {len(pending_spots)} spots, "
                        f"{len(pending_noise)} noise, {len(pending_psk)} psk, "
                        f"{len(pending_status)} status, {n_chirp()} chirp "
                        f"from {len(pending_tbz)} tbz files", "INFO")
                    pending_spots, pending_noise, pending_psk = [], [], []
                    pending_status, pending_tbz = [], []
                    pending_chirp = {}
                    last_flush = time.time()
                    return

                success = True

                if pending_spots:
                    max_retries, retry_delay, ok = 3, 2, False
                    for attempt in range(max_retries):
                        if insert_spots(client, pending_spots,
                                        config['clickhouse_database'],
                                        config['clickhouse_spots_table'],
                                        config['max_spots_per_insert']):
                            log(f"Flushed {len(pending_spots)} spots from "
                                f"{len(pending_tbz)} tbz files", "INFO")
                            ok = True
                            break
                        if attempt < max_retries - 1:
                            log(f"Spot flush failed, retrying in {retry_delay}s", "WARNING")
                            time.sleep(retry_delay)
                            retry_delay *= 2
                    if not ok:
                        log(f"Spot flush failed after {max_retries} attempts", "ERROR")
                        flush_errors.append("spots")
                        success = False
                    else:
                        # Declared wsprnet identities ride along with the spots
                        # that declared them, deduplicated to one row per
                        # receiver.  Deliberately NOT retried and never sets
                        # `success`: see insert_wsprnet_reporters.
                        insert_wsprnet_reporters(
                            client, wsprnet_reporter_rows(pending_spots),
                            config['clickhouse_database'])

                if pending_noise and success:
                    max_retries, retry_delay, ok = 3, 2, False
                    for attempt in range(max_retries):
                        if insert_noise(client, pending_noise,
                                        config['clickhouse_database'],
                                        config['clickhouse_noise_table'],
                                        config['max_noise_per_insert']):
                            log(f"Flushed {len(pending_noise)} noise records", "INFO")
                            ok = True
                            break
                        if attempt < max_retries - 1:
                            log(f"Noise flush failed, retrying in {retry_delay}s", "WARNING")
                            time.sleep(retry_delay)
                            retry_delay *= 2
                    if not ok:
                        log(f"Noise flush failed after {max_retries} attempts", "ERROR")
                        flush_errors.append("noise")
                        success = False

                # psk.spots flush — independent of wspr success so a transient
                # wsprdaemon-side error doesn't strand psk rows in memory.
                # psk failure does NOT block tbz deletion: the producer's
                # retention janitor (Phase 2 PR 4) keeps a local copy long
                # enough that re-shipping would be cheap, and one lost psk
                # batch shouldn't pin tbz files on the gateway forever.
                if pending_psk and success:
                    max_retries, retry_delay, ok = 3, 2, False
                    for attempt in range(max_retries):
                        if insert_psk_spots(client, pending_psk,
                                            config['clickhouse_psk_database'],
                                            config['clickhouse_psk_spots_table'],
                                            config['max_psk_per_insert']):
                            log(f"Flushed {len(pending_psk)} psk rows", "INFO")
                            # Passenger: see insert_psk_reporters.
                            insert_psk_reporters(
                                client, psk_reporter_rows(pending_psk),
                                config['clickhouse_psk_database'])
                            insert_psk_software(
                                client, psk_software_rows(pending_psk),
                                config['clickhouse_psk_database'])
                            ok = True
                            break
                        if attempt < max_retries - 1:
                            log(f"PSK flush failed, retrying in {retry_delay}s", "WARNING")
                            time.sleep(retry_delay)
                            retry_delay *= 2
                    if not ok:
                        log(f"PSK flush failed after {max_retries} attempts", "ERROR")
                        flush_errors.append("psk")
                        # don't block tbz cleanup

                # station.heartbeat flush — same containment as psk, and for
                # a stronger reason: status is the passenger in this tar.
                # Pinning a tar on the gateway because a heartbeat would not
                # insert would turn a status fault into a SPOT outage, which
                # is backwards. The next envelope is 60 s away.
                if pending_status and success:
                    max_retries, retry_delay, ok = 3, 2, False
                    for attempt in range(max_retries):
                        if insert_status_rows(
                                client, pending_status,
                                config['clickhouse_status_database'],
                                config['clickhouse_status_table'],
                                config['max_status_per_insert']):
                            log(f"Flushed {len(pending_status)} status rows",
                                "INFO")
                            ok = True
                            break
                        if attempt < max_retries - 1:
                            log(f"Status flush failed, retrying in "
                                f"{retry_delay}s", "WARNING")
                            time.sleep(retry_delay)
                            retry_delay *= 2
                    if not ok:
                        log(f"Status flush failed after {max_retries} "
                            f"attempts", "ERROR")
                        flush_errors.append("status")
                        # don't block tbz cleanup

                # sigmondb chirp flush — the same containment as status:
                # a chirp fault never pins a tar, so never costs spots.
                if n_chirp() and success:
                    max_retries, retry_delay, ok = 3, 2, False
                    for attempt in range(max_retries):
                        if insert_chirp_rows(client, pending_chirp,
                                             config['max_chirp_per_insert']):
                            log(f"Flushed {n_chirp()} chirp rows", "INFO")
                            ok = True
                            break
                        if attempt < max_retries - 1:
                            log(f"Chirp flush failed, retrying in "
                                f"{retry_delay}s", "WARNING")
                            time.sleep(retry_delay)
                            retry_delay *= 2
                    if not ok:
                        log(f"Chirp flush failed after {max_retries} "
                            f"attempts", "ERROR")
                        flush_errors.append("chirp")
                        # don't block tbz cleanup

                if success:
                    for tbz_file in pending_tbz:
                        mark_tbz_processed(tbz_file, processed_file,
                                           config['max_processed_file_size'])
                        try:
                            tbz_file.unlink()
                        except Exception as e:
                            log(f"Failed to delete {tbz_file.name}: {e}", "WARNING")
                    pending_spots, pending_noise, pending_psk = [], [], []
                    pending_status, pending_tbz = [], []
                    pending_chirp = {}

                last_flush = time.time()

            while True:
                try:
                    item = results_queue.get(timeout=config['batch_flush_seconds'])
                except queue.Empty:
                    if (pending_spots or pending_noise or pending_psk
                            or pending_status or n_chirp()):
                        log(f"Timeout flush: {len(pending_spots)} spots, "
                            f"{len(pending_noise)} noise, {len(pending_psk)} psk, "
                            f"{len(pending_status)} status, "
                            f"{n_chirp()} chirp, "
                            f"{len(pending_tbz)} files", "INFO")
                        do_flush()
                    continue

                if item is SENTINEL:
                    if (pending_spots or pending_noise or pending_psk
                            or pending_status or n_chirp()):
                        log(f"Final flush: {len(pending_spots)} spots, "
                            f"{len(pending_noise)} noise, {len(pending_psk)} psk, "
                            f"{len(pending_status)} status, "
                            f"{n_chirp()} chirp, "
                            f"{len(pending_tbz)} files", "INFO")
                        do_flush()
                    break

                # Workers return a 5-tuple (tbz, spots, noise, psk, status).
                # Tolerate the older 4- and 3-tuples for an in-flight upgrade
                # from a worker pool still running the previous code.
                tbz_file, spots, noise_records = item[0], item[1], item[2]
                psk_rows = item[3] if len(item) > 3 else []
                status_rows = item[4] if len(item) > 4 else []
                chirp_rows = item[5] if len(item) > 5 else {}
                warn_account_mismatches(spots)
                warn_account_mismatches(psk_rows)
                pending_spots.extend(spots)
                pending_noise.extend(noise_records)
                pending_psk.extend(psk_rows)
                pending_status.extend(status_rows)
                for _t, _rows in chirp_rows.items():
                    pending_chirp.setdefault(_t, []).extend(_rows)
                pending_tbz.append(tbz_file)

                elapsed = time.time() - last_flush
                if (len(pending_spots) >= config['batch_flush_spots'] or
                        len(pending_noise) >= config['batch_flush_noise'] or
                        len(pending_psk) >= config['batch_flush_psk'] or
                        len(pending_status) >= config['batch_flush_status'] or
                        n_chirp() >= config['batch_flush_chirp'] or
                        elapsed >= config['batch_flush_seconds']):
                    log(f"Flush trigger: {len(pending_spots)} spots, "
                        f"{len(pending_noise)} noise, {len(pending_psk)} psk, "
                        f"{len(pending_status)} status, {n_chirp()} chirp, "
                        f"{elapsed:.1f}s elapsed", "INFO")
                    do_flush()

        flusher = threading.Thread(target=flush_thread_worker, daemon=True)
        flusher.start()

        # Submit extraction work to either a process pool (GIL-free) or a thread pool.
        # Workers RETURN their result; the main thread puts it on results_queue so the
        # flusher can consume.  We can't reference results_queue from a subprocess —
        # queue.Queue is not picklable.
        Pool = ProcessPoolExecutor if use_processes else ThreadPoolExecutor
        psk_modes_arg = config['psk_modes'] if config.get('ingest_psk') else None
        status_subdir_arg = (config['status_subdir']
                             if config.get('ingest_status') else None)
        chirp_subdir_arg = (config['chirp_subdir']
                            if config.get('ingest_chirp') else None)
        with Pool(max_workers=n_workers) as executor:
            futures = {executor.submit(extract_and_parse_tbz, f, extraction_dir,
                                       psk_modes_arg, status_subdir_arg,
                                       chirp_subdir_arg): f
                       for f in unprocessed}
            for future in as_completed(futures):
                try:
                    result = future.result()
                    if result is not None:
                        results_queue.put(result)  # blocks if queue full — backpressure
                except Exception as e:
                    tbz = futures[future]
                    log(f"Extraction worker error on {tbz.name}: {e}", "ERROR")

        results_queue.put(SENTINEL)
        flusher.join()


        if not args.loop:
            break

        log(f"Sleeping {args.loop} seconds...", "DEBUG")
        time.sleep(args.loop)


if __name__ == '__main__':
    main()
