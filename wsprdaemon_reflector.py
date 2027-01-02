#!/usr/bin/env python3
"""
WSPRDAEMON Reflector - Distribute .tbz files from clients to multiple servers
Usage: wsprdaemon_reflector.py --config /etc/wsprdaemon/reflector_destinations.json [options]

Simple design:
  1. Scan for .tbz files in /home/*/uploads/
  2. Validate ALL .tbz files with 'tar tf' ONCE (track by inode)
  3. Hard link (or copy if cross-filesystem) to each queue dir
  4. If ALL queues successful -> delete source file
  5. Rsync workers check free space on destination, then sync with --remove-source-files

v2.8.0 changes:
  - The queued name starts with the login that uploaded the file:
    `@<login>@<name as uploaded>`.  The servers store the login with the spots.
  - relay_logins: logins of other gateways, whose `@<login>@` names are kept.

v2.7.0 changes:
  - Receipts: one line per tarball verdict (queued or corrupt) in
    /home/<login>/receipts/YYYY-MM-DD.tsv, written before the original goes.

v2.6.5 changes:
  - FIX: Skip sync when disk space check times out (don't assume OK)
  - Treat timeout/error as "unknown" and skip sync to be safe
"""

VERSION = "2.8.0"

import sys as _sys
if '--version' in _sys.argv:
    print(f'wsprdaemon_reflector.py {VERSION}')
    _sys.exit(0)

import argparse
import fnmatch
import json
import re
import sys
import time
import os
import subprocess
import threading
import shutil
import hashlib
import stat
import datetime
import signal
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple, Set, Iterator
import logging

DEFAULT_CONFIG = {
    'receipts_enabled': True,
    'receipt_retain_days': 14,
    # Logins of OTHER GATEWAYS that forward station uploads to this one.  Their
    # files already carry the station's `@<login>@`, which is kept.  List a
    # login here only when that gateway runs reflector 2.8.0 or later.
    'relay_logins': [],
    'incoming_pattern': '/home/*/uploads/*.tbz',
    'queue_base_dir': '/var/spool/wsprdaemon/reflector',
    'destinations': [],
    'scan_interval': 5,
    'rsync_interval': 5,
    'rsync_bandwidth_limit': 20000,
    'rsync_timeout': 300,
    'min_age_seconds': 10,  # Wait this long before validating (for partial uploads)
    'min_free_space_percent': 25,  # Remote destination minimum free space
    'quarantine_dir': None,
    'max_files_per_scan': 1000,
    'delete_patterns': ['AI6VN_25*'],  # Delete files matching these patterns
    'corrupt_min_age_seconds': 10,  # Only delete corrupt files older than this
    'local_max_used_percent': 80,  # Start purging queues when local disk exceeds this
    'queue_purge_batch': 500,  # Number of files to purge at a time from largest queue
    'heartbeat_interval': 60,  # Log heartbeat every N seconds
    'tar_timeout': 30,  # Timeout for tar validation
}

LOG_FILE = '/var/log/wsprdaemon/reflector.log'
LOG_MAX_BYTES = 10 * 1024 * 1024
LOG_KEEP_RATIO = 0.75


class TruncatingFileHandler(logging.FileHandler):
    def __init__(self, filename, max_bytes, keep_ratio=0.75):
        self.max_bytes = max_bytes
        self.keep_ratio = keep_ratio
        super().__init__(filename, mode='a', encoding='utf-8')

    def emit(self, record):
        super().emit(record)
        self.check_truncate()

    def check_truncate(self):
        try:
            if os.path.exists(self.baseFilename):
                if os.path.getsize(self.baseFilename) > self.max_bytes:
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
    logger = logging.getLogger()
    logger.setLevel([logging.WARNING, logging.INFO, logging.DEBUG][min(verbosity, 2)])
    logger.handlers.clear()
    formatter = logging.Formatter('[%(asctime)s] %(levelname)s: %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
    if log_file:
        os.makedirs(os.path.dirname(log_file), exist_ok=True) if os.path.dirname(log_file) else None
        handler = TruncatingFileHandler(log_file, max_bytes, keep_ratio)
    else:
        handler = logging.StreamHandler()
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    return logger


def log(message: str, level: str = "INFO"):
    logger = logging.getLogger()
    level_map = {'DEBUG': logging.DEBUG, 'INFO': logging.INFO, 'WARNING': logging.WARNING, 'ERROR': logging.ERROR}
    logger.log(level_map.get(level, logging.INFO), message)
    for handler in logger.handlers:
        handler.flush()


# ---------- destination transports: rsync (default) and sftp ----------
#
# A reflector's destinations have always been hosts we hold a SHELL on, so
# `rsync -a --remove-source-files` was the only transport it needed.
#
# Chaining one reflector into another breaks that assumption.  One gateway
# forwarding into another arrives as an ORDINARY UPLOAD ACCOUNT -- the same
# chrooted `sftponly` class every station uses, with `ForceCommand
# internal-sftp`, `ChrootDirectory /home/%u` and `AllowTcpForwarding no`.
# rsync CANNOT run there: it needs to exec a remote rsync binary, and
# internal-sftp never gives it a shell to do that in.
#
# Using the station account class rather than inventing a privileged one is
# the point.  It adds no new trust: the relay writes into its own chroot and
# can do nothing else, exactly like a station.
#
# `transport: "sftp"` on a destination selects this path.  Omitted, a
# destination behaves exactly as it always has, so every existing
# reflector_destinations.json is unaffected.
TRANSPORT_RSYNC = 'rsync'
TRANSPORT_SFTP = 'sftp'


def destination_transport(destination: Dict) -> str:
    return (destination.get('transport') or TRANSPORT_RSYNC).strip().lower()


def destination_ssh_opts(destination: Dict) -> List[str]:
    """The ssh options every transport shares for this destination.

    ⛔ A NON-DEFAULT PORT IS NOT OPTIONAL HERE.  A WsprDaemon server is not
    reachable on 22 from outside its own network.  Without `port`, every
    destination silently dials 22 and every delivery times out -- and a
    timeout reads as "the destination is down" rather than "we called the
    wrong number".  Which host answers on which port is deployment detail
    and belongs in the operator's config file, not here: this repo is public.
    """
    opts = ['-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=accept-new']
    port = destination.get('port')
    if port:
        opts += ['-p', str(port)]
    key = destination.get('ssh_key')
    if key:
        opts += ['-i', str(key)]
    return opts


def confined_rsync_flags(destination: Dict) -> List[str]:
    """Extra rsync flags for a destination whose directory we do not own.

    ⛔ `-a` INCLUDES `-p`, AND `-p` RESTAMPS THE DESTINATION DIRECTORY.
    Measured 2026-10-26: delivering into a drop directory the receiving
    administrator had set 2775 (setgid, group-writable, so their own ingest
    service could delete what landed) left it 755 owned by the sending
    account.  The ingest service then could not remove a single file, and
    nothing logged an error -- the tars simply accumulated.

    A confined destination's directory belongs to the RECEIVING side.  The
    sender's job is to put a file there with its mtime intact and touch
    nothing else, so perms, owner and group are all dropped.

    ⚠ `-t` (times) STAYS.  The mtime is the arrival timestamp the receiving
    server derives station liveness from; dropping it would silently restamp
    every delivery with the relay's clock.
    """
    if destination_has_shell(destination):
        return []
    return ['--no-perms', '--no-owner', '--no-group', '--omit-dir-times']


def destination_has_shell(destination: Dict) -> bool:
    """Can we run an arbitrary command on this destination?

    ⛔ TWO STARTUP CHECKS ASSUME A SHELL, AND BOTH MISFIRE WITHOUT ONE.
    verify_destination_rsync() runs `ssh HOST 'which rsync'` and DISABLES the
    destination when that fails; check_remote_free_space() runs `df` and
    returns None, which the caller treats as a timed-out check and skips the
    sync over.  Against a confined account both fail for reasons that have
    nothing to do with the destination's health, so a perfectly good
    destination either never starts or never receives a file while the log
    blames rsync or disk space.

    Two kinds of destination have no shell:

      * `transport: "sftp"` — a chrooted `ForceCommand internal-sftp`
        station-upload account.
      * `confined: true` — an account whose authorized_keys pins
        `command="rrsync -wo <DIR>",restrict`.  rsync still works there,
        because rrsync IS rsync with a fixed root and write-only
        enforcement; nothing else does.  That is how one administrative
        domain delivers into another without being able to read a byte back
        out -- the property that lets the two stay separated.
    """
    if destination_transport(destination) == TRANSPORT_SFTP:
        return False
    return not bool(destination.get('confined'))


def sftp_batch(files: List[Path], remote_path: str) -> bytes:
    """The sftp batch that delivers ``files`` into ``remote_path``.

    ⛔ PUT TO `.part`, THEN RENAME.  The receiving gateway's own reflector
    globs `*.tbz` on a 5 s loop; a tar still being written under its final
    name is a tar it can hard-link and forward half-complete.  The rename is
    atomic within the directory, so the final name never exists in a partial
    state.  (This is the same `.part` + rename hs-uploader uses when a
    station delivers to a gateway.)

    ⛔ `put -P`, NOT `put`.  -P preserves the MTIME, and the mtime is
    load-bearing all the way down this chain: station.heartbeat's
    `received_at` is the tar's mtime, which is how the WD servers learn when
    a station actually delivered. A plain `put` would restamp every tar with
    the time the RELAY ran, and every station would read as having reported
    at the relay's cadence instead of its own.
    """
    lines = []
    for f in files:
        dest = f"{remote_path}/{f.name}"
        lines.append(f"put -P {f} {dest}.part")
        lines.append(f"rename {dest}.part {dest}")
    return ("\n".join(lines) + "\n").encode()


def verify_destination_rsync(destination: Dict) -> bool:
    name, user, host = destination['name'], destination['user'], destination['host']
    ssh_key = destination.get('ssh_key', '/home/wsprdaemon/.ssh/id_rsa')
    _opts = ' '.join(destination_ssh_opts({**destination, 'ssh_key': ssh_key}))
    ssh_base = f"ssh {_opts} -o ConnectTimeout=10 {user}@{host}"
    
    log(f"Checking rsync on {name} ({host})...", "INFO")
    try:
        result = subprocess.run(f"{ssh_base} 'which rsync'", stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                universal_newlines=True, timeout=15, shell=True)
        if result.returncode == 0:
            log(f"{name}: rsync found at {result.stdout.strip()}", "INFO")
            return True
    except subprocess.TimeoutExpired:
        log(f"{name}: SSH connection timed out", "ERROR")
        return False
    except Exception as e:
        log(f"{name}: Error checking rsync: {e}", "ERROR")
        return False
    
    log(f"{name}: rsync not found, attempting to install...", "WARNING")
    for cmd in ["'sudo apt-get update -qq && sudo apt-get install -y -qq rsync'", "'sudo yum install -y rsync'"]:
        try:
            result = subprocess.run(f"{ssh_base} {cmd}", stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    universal_newlines=True, timeout=120, shell=True)
            if result.returncode == 0:
                log(f"{name}: rsync installed successfully", "INFO")
                return True
        except:
            pass
    
    log(f"{name}: Could not install rsync - destination will be skipped", "ERROR")
    return False


def verify_all_destinations(config: Dict) -> List[Dict]:
    valid = []
    for dest in config['destinations']:
        # An sftp destination has no shell by construction, so there is
        # nothing to probe and nothing to install.  Probing it would run
        # `ssh ... which rsync`, get "This service allows sftp connections
        # only", and DISABLE a destination that works perfectly.
        if not destination_has_shell(dest):
            log(f"{dest['name']}: no shell on this destination — skipping the "
                f"rsync probe (transport={destination_transport(dest)}"
                f"{', confined' if dest.get('confined') else ''})", "INFO")
            valid.append(dest)
            continue
        if verify_destination_rsync(dest):
            valid.append(dest)
        else:
            log(f"Destination {dest['name']} disabled due to missing rsync", "ERROR")
    return valid


def check_remote_free_space(destination: Dict, path: str, min_percent: int = 25) -> Optional[float]:
    """Check free space on remote server. Returns free percentage or None on error/timeout."""
    name, user, host = destination['name'], destination['user'], destination['host']
    # ⚠ NOT MEASURABLE WITHOUT A SHELL, and "unknown" must not read as "full".
    # `df` needs a shell, which neither a chrooted internal-sftp account nor
    # an rrsync-confined one has.  Returning None here would make the caller skip the sync as if
    # the check had TIMED OUT -- it counts consecutive failures and warns
    # about space -- so a perfectly healthy sftp destination would never
    # receive a file, while the log blamed disk space.  Report full instead:
    # the receiving gateway runs its own space guard on the way out.
    if not destination_has_shell(destination):
        return 100.0
    ssh_key = destination.get('ssh_key', '/home/wsprdaemon/.ssh/id_rsa')
    _opts = ' '.join(destination_ssh_opts({**destination, 'ssh_key': ssh_key}))
    ssh_base = f"ssh {_opts} -o ConnectTimeout=10 {user}@{host}"
    
    try:
        result = subprocess.run(
            f"{ssh_base} 'df -P {path} 2>/dev/null | tail -1'",
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            universal_newlines=True, timeout=15, shell=True
        )
        if result.returncode == 0 and result.stdout.strip():
            parts = result.stdout.strip().split()
            if len(parts) >= 5:
                capacity_str = parts[4].rstrip('%')
                used_percent = int(capacity_str)
                free_percent = 100 - used_percent
                return free_percent
    except subprocess.TimeoutExpired:
        log(f"{name}: Timeout checking disk space", "WARNING")
    except Exception as e:
        log(f"{name}: Error checking disk space: {e}", "WARNING")
    
    return None


def check_local_used_percent(path: str) -> Optional[float]:
    """Check used percentage on local filesystem. Returns used percentage or None on error."""
    try:
        stat = os.statvfs(path)
        total = stat.f_blocks * stat.f_frsize
        free = stat.f_bavail * stat.f_frsize
        if total > 0:
            used = total - free
            return (used / total) * 100
    except Exception as e:
        log(f"Error checking local disk space for {path}: {e}", "WARNING")
    return None


def same_filesystem(path1: str, path2: str) -> bool:
    """Check if two paths are on the same filesystem (for hard link support)."""
    try:
        return os.stat(path1).st_dev == os.stat(path2).st_dev
    except OSError:
        return False


def get_file_age(filepath: str) -> float:
    try:
        return time.time() - os.path.getmtime(filepath)
    except OSError:
        return 0


def get_file_inode(filepath: str) -> Optional[int]:
    """Get inode number for a file (unique identifier on filesystem)."""
    try:
        return os.stat(filepath).st_ino
    except OSError:
        return None


def matches_pattern(filename: str, patterns: List[str]) -> bool:
    """Check if filename matches any of the patterns."""
    for pattern in patterns:
        if fnmatch.fnmatch(filename, pattern):
            return True
    return False


def validate_tbz_file(filepath: str, timeout: int = 30) -> Tuple[Optional[bool], str]:
    """Validate a .tbz file with tar tf.
    
    Uses subprocess with timeout and SIGKILL fallback to prevent hangs.
    
    Returns:
        (True, "") - file is valid
        (False, "reason") - file is DEFINITELY corrupt (tar found actual errors)
        (None, "reason") - validation inconclusive (timeout/error), should retry later
    """
    process = None
    try:
        process = subprocess.Popen(
            ['tar', 'tf', filepath],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            preexec_fn=os.setsid  # Create new process group for clean kill
        )
        
        try:
            _, stderr = process.communicate(timeout=timeout)
            
            if process.returncode == 0:
                return True, ""
            
            error_msg = stderr.decode().strip() if stderr else f"exit code {process.returncode}"
            
            # Only return False (definitely corrupt) for actual tar corruption errors
            corruption_indicators = [
                "unexpected eof",
                "truncated",
                "corrupted",
                "invalid tar",
                "not in gzip format",
                "invalid compressed data",
                "crc error",
                "length error",
            ]
            
            error_lower = error_msg.lower()
            for indicator in corruption_indicators:
                if indicator in error_lower:
                    return False, error_msg
            
            # For other errors (permission, busy file, etc), return None to retry later
            return None, error_msg
            
        except subprocess.TimeoutExpired:
            # Try SIGTERM first
            try:
                os.killpg(os.getpgid(process.pid), signal.SIGTERM)
                time.sleep(0.5)
            except:
                pass
            
            # If still running, SIGKILL
            if process.poll() is None:
                try:
                    os.killpg(os.getpgid(process.pid), signal.SIGKILL)
                except:
                    pass
                try:
                    process.kill()
                except:
                    pass
            
            return None, f"timeout after {timeout}s (killed)"
            
    except FileNotFoundError:
        return None, "file not found (may have been moved)"
    except Exception as e:
        return None, str(e)
    finally:
        # Ensure process is cleaned up
        if process and process.poll() is None:
            try:
                process.kill()
            except:
                pass


# Resolved uploads dir -> login name, filled by scan_upload_dirs so a
# symlinked `uploads` still maps back to its login.
UPLOAD_DIR_LOGIN: Dict[str, str] = {}


def receipt_login(filepath: str, home_dir: Path = Path('/home')) -> Optional[str]:
    """Login that owns an uploaded file, or None."""
    login = UPLOAD_DIR_LOGIN.get(os.path.dirname(filepath))
    if login:
        return login
    try:
        rel = Path(filepath).relative_to(home_dir)
    except ValueError:
        return None
    if len(rel.parts) == 3 and rel.parts[1] == 'uploads':
        return rel.parts[0]
    return None


# ---------- who uploaded it: `@<login>@<name as uploaded>` ----------
#
# The login is known only here: it is the folder the file landed in, and sshd
# let nobody else write there.  Everything inside the tar, and the tar's own
# name, is the sender's claim.  So the login travels in the queued NAME, which
# survives the hard link, rsync and sftp, and which a server too old to know
# about it treats as any other .tbz.
#
# ⛔ ALWAYS ADD IT, even to a name that already starts with `@`.  Otherwise a
# station could upload `@SOMEONE@x.tbz` and be stored as SOMEONE.  The server
# reads the first login only.  The one exception is relay_logins.
LOGIN_RE = re.compile(r'[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}')
TAGGED_NAME_RE = re.compile(r'@[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}@.')
# A file name may have 255 bytes.  The queue adds `.` and `.tmp`, sftp adds
# `.part`, and the server makes a folder called `worker_<thread id>_<name>`.
QUEUED_NAME_MAX = 200


def queued_name(filename: str, login: Optional[str], relay_logins=()) -> str:
    """The name a tarball gets in the queues, starting with who uploaded it.

    A login that is unknown or has odd characters gives `@@<name>`, which the
    server stores as "unknown" and never as the sender's own claim.
    """
    if login in relay_logins and TAGGED_NAME_RE.match(filename):
        name = filename
    else:
        if not (login and LOGIN_RE.fullmatch(login)):
            login = ''
        name = f"@{login}@{filename}"
    if len(os.fsencode(name)) > QUEUED_NAME_MAX:
        digest = hashlib.sha256(os.fsencode(filename)).hexdigest()
        name = f"@{name[1:].split('@', 1)[0]}@long-name-{digest}.tbz"
    return name


class ReceiptLog:
    """Appends one receipt line per tarball to <home>/<login>/receipts/YYYY-MM-DD.tsv."""

    def __init__(self, home_dir: Path = Path('/home'), retain_days: int = 14,
                 clock: Callable[[], float] = time.time):
        self.home_dir = Path(home_dir)
        self.retain_days = retain_days
        self.clock = clock
        # Current failure streak per login, kept in this process only.
        # Each login warns once per streak, so one broken login never
        # floods the log between healthy ones.
        self.failures_by_login: Dict[Optional[str], int] = {}
        self._last_prune: Optional[float] = None

    @property
    def failures(self) -> int:
        """Total of every login's current failure streak."""
        return sum(self.failures_by_login.values())

    def record(self, filepath: str, verdict: str) -> None:
        name = os.path.basename(filepath)
        login: Optional[str] = None
        try:
            login = receipt_login(filepath, self.home_dir)
            if not login:
                return
            if any(c in name for c in '\t\n\r'):
                raise ValueError("tar name contains tab/newline/CR")
            h = hashlib.sha256()
            # Root runs this: never follow a planted symlink, never block on
            # a FIFO, and hash only the regular file this fd names.
            fd = os.open(filepath, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    raise OSError(f"{filepath} is not a regular file")
                size = 0
                while True:
                    chunk = os.read(fd, 1 << 20)
                    if not chunk:
                        break
                    h.update(chunk)
                    size += len(chunk)
            finally:
                os.close(fd)
            now = datetime.datetime.fromtimestamp(self.clock(), datetime.timezone.utc)
            line = (f"{now.strftime('%Y-%m-%dT%H:%M:%SZ')}\t{login}\t{name}\t{size}\t"
                    f"{h.hexdigest()}\t{verdict}\n")
            rdir = self.home_dir / login / 'receipts'
            # Root runs this. Every step works on an fd opened with
            # O_NOFOLLOW, so a symlink swapped in after any check is refused,
            # never followed. Modes are set only on what this call created,
            # so an admin's own mode on an existing dir or file stays.
            try:
                os.mkdir(rdir, 0o700)
                created_dir = True
            except FileExistsError:
                created_dir = False
            try:
                dfd = os.open(rdir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            except OSError as exc:
                raise OSError(f"{rdir} is not a real directory: {exc}") from exc
            fd = -1
            try:
                if created_dir:
                    os.fchmod(dfd, 0o755)
                # Write only into a dir we own that nobody else can write:
                # otherwise the login could plant a FIFO or a hard link.
                st = os.fstat(dfd)
                if (not stat.S_ISDIR(st.st_mode) or st.st_uid != os.geteuid()
                        or st.st_mode & 0o022):
                    raise OSError(f"{rdir} is not owned by us, or others can write it")
                fname = f"{now.strftime('%Y-%m-%d')}.tsv"
                # O_NONBLOCK: a FIFO with no reader fails (ENXIO) at once
                # instead of stopping the reflector.
                flags = os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK
                try:
                    fd = os.open(fname, flags | os.O_CREAT | os.O_EXCL, 0o644, dir_fd=dfd)
                    os.fchmod(fd, 0o644)
                except FileExistsError:
                    fd = os.open(fname, flags | os.O_CREAT, 0o644, dir_fd=dfd)
                st = os.fstat(fd)
                if (not stat.S_ISREG(st.st_mode) or st.st_nlink != 1
                        or st.st_uid != os.geteuid()):
                    raise OSError(f"{rdir}/{fname} is not a regular single-link file we own")
                os.write(fd, line.encode())
            finally:
                if fd >= 0:
                    os.close(fd)
                os.close(dfd)
            self.failures_by_login.pop(login, None)
        except Exception as exc:
            streak = self.failures_by_login.get(login, 0) + 1
            self.failures_by_login[login] = streak
            if streak == 1:
                try:
                    log(f"receipt write failed for {name}: {exc} (further failures for this login silent until one succeeds)", "WARNING")
                except Exception:
                    pass

    def prune(self) -> None:
        try:
            now = self.clock()
            if self._last_prune is not None and now - self._last_prune < 3600:
                return
            self._last_prune = now
            cutoff = (datetime.datetime.fromtimestamp(now, datetime.timezone.utc).date()
                      - datetime.timedelta(days=self.retain_days))
            for f in self.home_dir.glob('*/receipts/*.tsv'):
                try:
                    d = datetime.date.fromisoformat(f.stem)
                    if d < cutoff:
                        f.unlink()
                except (ValueError, OSError):
                    continue
        except Exception:
            pass


def scan_upload_dirs(stop_event: threading.Event, home_dir: Path = Path('/home')) -> Iterator[str]:
    """Scan /home/*/uploads/ directories for files. Yields filepaths.
    
    Uses os.scandir() for fast, interruptible scanning.
    Checks stop_event between directories to allow quick shutdown.
    """
    try:
        for user_entry in os.scandir(home_dir):
            if stop_event.is_set():
                return
            
            if not user_entry.is_dir():
                continue
            
            uploads_path = Path(user_entry.path) / 'uploads'
            
            # Handle symlinks
            if uploads_path.is_symlink():
                try:
                    uploads_path = uploads_path.resolve()
                except OSError:
                    continue
            
            if not uploads_path.is_dir():
                continue

            UPLOAD_DIR_LOGIN[str(uploads_path)] = user_entry.name
            
            try:
                for file_entry in os.scandir(uploads_path):
                    if stop_event.is_set():
                        return
                    
                    if file_entry.is_file():
                        yield file_entry.path
                        
            except PermissionError:
                continue
            except OSError as e:
                log(f"Error scanning {uploads_path}: {e}", "DEBUG")
                continue
                
    except PermissionError:
        log("Permission denied scanning /home", "ERROR")
    except OSError as e:
        log(f"Error scanning /home: {e}", "ERROR")


class QueueManager:
    """Manages local queue directories and prevents overflow."""
    
    def __init__(self, config: Dict):
        self.queue_base = Path(config['queue_base_dir'])
        self.local_max_used = config.get('local_max_used_percent', 80)
        self.purge_batch = config.get('queue_purge_batch', 500)
        self.last_check_time = 0
        self.check_interval = 30  # seconds
        self.last_warning_time = 0
    
    def check_and_purge_if_needed(self) -> bool:
        """Check local disk space and purge from largest queue if needed.
        Returns True if OK to continue, False if critically full."""
        now = time.time()
        if now - self.last_check_time < self.check_interval:
            return True
        
        self.last_check_time = now
        used_percent = check_local_used_percent(str(self.queue_base))
        
        if used_percent is None:
            return True  # Can't check, assume OK
        
        if used_percent > self.local_max_used:
            if now - self.last_warning_time > 60:
                log(f"Local disk {used_percent:.1f}% used (max {self.local_max_used}%) - purging from largest queue", "WARNING")
                self.last_warning_time = now
            
            self.purge_from_largest_queue()
            return True  # Continue after purging
        
        return True
    
    def get_queue_sizes(self) -> Dict[str, int]:
        """Get file count for each queue directory."""
        sizes = {}
        try:
            for queue_dir in self.queue_base.iterdir():
                if queue_dir.is_dir():
                    # Use scandir for speed instead of glob
                    count = sum(1 for e in os.scandir(queue_dir) if e.name.endswith('.tbz'))
                    sizes[queue_dir.name] = count
        except Exception as e:
            log(f"Error getting queue sizes: {e}", "ERROR")
        return sizes
    
    def purge_from_largest_queue(self):
        """Purge oldest files from the queue with the most files."""
        sizes = self.get_queue_sizes()
        if not sizes:
            return
        
        # Find queue with most files
        largest_queue = max(sizes, key=sizes.get)
        largest_count = sizes[largest_queue]
        
        if largest_count == 0:
            return
        
        queue_dir = self.queue_base / largest_queue
        
        try:
            # Get files with mtime using scandir (faster than glob + stat)
            files_with_mtime = []
            for entry in os.scandir(queue_dir):
                if entry.name.endswith('.tbz'):
                    try:
                        files_with_mtime.append((entry.path, entry.stat().st_mtime))
                    except OSError:
                        pass
            
            if not files_with_mtime:
                return
            
            # Sort by mtime, oldest first
            files_with_mtime.sort(key=lambda x: x[1])
            
            to_delete = min(self.purge_batch, len(files_with_mtime))
            log(f"Purging {to_delete} oldest files from {largest_queue} (has {largest_count} files)", "WARNING")
            
            deleted = 0
            for filepath, _ in files_with_mtime[:to_delete]:
                try:
                    os.unlink(filepath)
                    deleted += 1
                except Exception as e:
                    log(f"Failed to delete {os.path.basename(filepath)}: {e}", "DEBUG")
            
            log(f"Purged {deleted} files from {largest_queue}", "WARNING")
            
        except Exception as e:
            log(f"Error purging from {largest_queue}: {e}", "ERROR")


class FileScanner(threading.Thread):
    def __init__(self, config: Dict, stop_event: threading.Event, queue_manager: QueueManager):
        super().__init__(name="Scanner", daemon=True)
        self.config = config
        self.stop_event = stop_event
        self.queue_manager = queue_manager
        self.queue_base = Path(config['queue_base_dir'])
        self.dest_names = [d['name'] for d in config['destinations']]
        self.min_age = config.get('min_age_seconds', 10)
        self.corrupt_min_age = config.get('corrupt_min_age_seconds', 10)
        self.quarantine_dir = config.get('quarantine_dir')
        self.max_files_per_scan = config.get('max_files_per_scan', 1000)
        self.delete_patterns = config.get('delete_patterns', ['AI6VN_25*'])
        self.heartbeat_interval = config.get('heartbeat_interval', 60)
        self.tar_timeout = config.get('tar_timeout', 30)
        self.receipts: Optional[ReceiptLog] = None
        if config.get('receipts_enabled', True):
            self.receipts = ReceiptLog(
                home_dir=Path(config.get('receipts_home_dir', '/home')),
                retain_days=config.get('receipt_retain_days', 14))
        
        # Track validated files by inode to avoid re-validating
        self.validated_inodes: Set[int] = set()
        self.corrupt_inodes: Dict[int, Tuple[float, str]] = {}  # inode -> (first_seen_time, reason)
        self.inconclusive_inodes: Dict[int, Tuple[int, str]] = {}  # inode -> (retry_count, reason)
        
        # Check if we can use hard links (same filesystem)
        self.can_hardlink = {}
        
        # Watchdog state
        self.last_heartbeat = time.time()
        self.current_file = None  # Track which file we're currently processing
        self.files_processed_since_heartbeat = 0

    def run(self):
        log("File scanner thread started", "INFO")
        log(f"Validation: wait {self.min_age}s then tar tf (timeout {self.tar_timeout}s, once per file)", "INFO")
        log(f"Corrupt file min age before deletion: {self.corrupt_min_age}s", "INFO")
        log(f"Max files per scan: {self.max_files_per_scan}", "INFO")
        log(f"Heartbeat interval: {self.heartbeat_interval}s", "INFO")
        if self.delete_patterns:
            log(f"Auto-delete patterns: {self.delete_patterns}", "INFO")
        if self.quarantine_dir:
            log(f"Quarantine directory: {self.quarantine_dir}", "INFO")
            os.makedirs(self.quarantine_dir, exist_ok=True)
        
        while not self.stop_event.is_set():
            if self.receipts:
                self.receipts.prune()
            try:
                self.scan_and_queue()
                self.maybe_log_heartbeat()
            except Exception as e:
                log(f"Scanner error: {e}", "ERROR")
                import traceback
                log(f"Traceback: {traceback.format_exc()}", "DEBUG")
            
            # Use wait() instead of sleep() for quick interrupt
            self.stop_event.wait(self.config['scan_interval'])
        
        log("File scanner thread stopped", "INFO")

    def maybe_log_heartbeat(self):
        """Log periodic heartbeat to show scanner is alive."""
        now = time.time()
        if now - self.last_heartbeat >= self.heartbeat_interval:
            queue_sizes = self.queue_manager.get_queue_sizes()
            queue_info = ", ".join(f"{k}:{v}" for k, v in sorted(queue_sizes.items()))
            log(f"HEARTBEAT: Scanner alive, processed {self.files_processed_since_heartbeat} files, queues: {queue_info}", "INFO")
            self.last_heartbeat = now
            self.files_processed_since_heartbeat = 0

    def check_hardlink_support(self, source_dir: str) -> bool:
        """Check if hard links work between source_dir and queue_base."""
        if source_dir in self.can_hardlink:
            return self.can_hardlink[source_dir]
        
        can_link = same_filesystem(source_dir, str(self.queue_base))
        self.can_hardlink[source_dir] = can_link
        
        if can_link:
            log(f"Hard links supported for {source_dir}", "DEBUG")
        else:
            log(f"Hard links NOT supported for {source_dir} (cross-filesystem), using copy", "INFO")
        
        return can_link

    def scan_and_queue(self):
        # Check local disk space and purge if needed
        self.queue_manager.check_and_purge_if_needed()
        
        # Use interruptible scanner instead of glob
        processed = 0
        deleted_unwanted = 0
        tbz_files = []
        
        for filepath in scan_upload_dirs(self.stop_event):
            if self.stop_event.is_set():
                return
            
            filename = os.path.basename(filepath)
            
            # Check for files to delete (any extension)
            if matches_pattern(filename, self.delete_patterns):
                try:
                    os.unlink(filepath)
                    deleted_unwanted += 1
                    log(f"Deleted unwanted file: {filename}", "DEBUG")
                except Exception as e:
                    log(f"Failed to delete {filename}: {e}", "WARNING")
                continue
            
            # Collect .tbz files for processing
            if filename.endswith('.tbz'):
                tbz_files.append(filepath)
                
                # Limit batch size
                if len(tbz_files) >= self.max_files_per_scan:
                    break
        
        if deleted_unwanted > 0:
            log(f"Deleted {deleted_unwanted} unwanted files", "INFO")
        
        if not tbz_files:
            log("No .tbz files found", "DEBUG")
            return
        
        total_found = len(tbz_files)
        if total_found >= self.max_files_per_scan:
            log(f"Found {total_found}+ .tbz files, processing {self.max_files_per_scan} this cycle", "INFO")
        else:
            log(f"Found {total_found} .tbz files", "DEBUG")
        
        for filepath in tbz_files:
            if self.stop_event.is_set():
                return
            
            # Re-check disk space periodically during large batches
            if processed > 0 and processed % 100 == 0:
                self.queue_manager.check_and_purge_if_needed()
                self.maybe_log_heartbeat()
            
            if self.handle_tbz_file(filepath):
                processed += 1
                self.files_processed_since_heartbeat += 1
        
        if processed > 0:
            log(f"Processed {processed} files this cycle", "DEBUG")

    def handle_tbz_file(self, filepath: str) -> bool:
        """Handle a .tbz file. Returns True if processed/handled, False if skipped."""
        filename = os.path.basename(filepath)
        age = get_file_age(filepath)
        
        # Wait for file to be old enough (might still be uploading)
        if age < self.min_age:
            return False
        
        inode = get_file_inode(filepath)
        if inode is None:
            return False  # File disappeared
        
        # Already validated successfully? Process it directly
        if inode in self.validated_inodes:
            self.process_file(filepath)
            return True
        
        # Known corrupt file? Check if old enough to delete
        if inode in self.corrupt_inodes:
            first_seen, reason = self.corrupt_inodes[inode]
            time_known_corrupt = time.time() - first_seen
            if time_known_corrupt >= self.corrupt_min_age:
                # Old enough - delete or quarantine
                self.delete_corrupt_file(filepath, filename, reason)
                del self.corrupt_inodes[inode]
            return True  # Handled (or waiting to delete)
        
        # Previously had inconclusive validation?
        if inode in self.inconclusive_inodes:
            retry_count, reason = self.inconclusive_inodes[inode]
            # Retry every 100 cycles
            if retry_count < 100:
                self.inconclusive_inodes[inode] = (retry_count + 1, reason)
                return False
            else:
                # Reset and try again
                del self.inconclusive_inodes[inode]
        
        # Track which file we're validating (for debugging hangs)
        self.current_file = filename
        log(f"Validating: {filename}", "DEBUG")
        
        # Validate the file
        is_valid, reason = validate_tbz_file(filepath, timeout=self.tar_timeout)
        
        self.current_file = None
        
        if is_valid is True:
            # File is valid - remember this and process it
            self.validated_inodes.add(inode)
            log(f"Validated: {filename}", "DEBUG")
            self.process_file(filepath)
            return True
            
        elif is_valid is False:
            # File is DEFINITELY corrupt - track it, will delete when old enough
            self.corrupt_inodes[inode] = (time.time(), reason)
            log(f"Corrupt file detected: {filename} ({reason}) - will delete after {self.corrupt_min_age}s", "WARNING")
            return True
                    
        else:
            # Validation inconclusive - track and retry later
            self.inconclusive_inodes[inode] = (1, reason)
            log(f"Validation inconclusive for {filename}: {reason}", "WARNING")
            return False

    def delete_corrupt_file(self, filepath: str, filename: str, reason: str):
        """Delete or quarantine a corrupt file."""
        if self.receipts:
            self.receipts.record(filepath, "corrupt")
        if self.quarantine_dir:
            try:
                quarantine_path = os.path.join(self.quarantine_dir, filename)
                shutil.move(filepath, quarantine_path)
                log(f"Quarantined corrupt file: {filename} ({reason})", "WARNING")
            except Exception as e:
                log(f"Failed to quarantine {filename}: {e}", "ERROR")
        else:
            try:
                os.unlink(filepath)
                log(f"Deleted corrupt file: {filename} ({reason})", "WARNING")
            except Exception as e:
                log(f"Failed to delete corrupt file {filename}: {e}", "ERROR")

    def process_file(self, filepath: str):
        """Queue file to all destinations. Delete source only if ALL succeed."""
        filename = queued_name(os.path.basename(filepath),
                               receipt_login(filepath, Path(self.config.get('receipts_home_dir') or '/home')),
                               self.config.get('relay_logins') or ())
        source_dir = os.path.dirname(filepath)
        use_hardlink = self.check_hardlink_support(source_dir)
        
        log(f"Processing: {filename} ({'hardlink' if use_hardlink else 'copy'})", "DEBUG")
        success_count = 0
        total_dests = len(self.dest_names)

        for dest_name in self.dest_names:
            dest_queue = self.queue_base / dest_name
            final_path = dest_queue / filename
            temp_path = dest_queue / f".{filename}.tmp"

            if final_path.exists():
                log(f"{filename} already in queue for {dest_name}", "DEBUG")
                success_count += 1
                continue

            try:
                dest_queue.mkdir(parents=True, exist_ok=True)
                if temp_path.exists():
                    temp_path.unlink()

                if use_hardlink:
                    os.link(filepath, final_path)
                    log(f"Linked {filename} for {dest_name}", "INFO")
                else:
                    shutil.copy2(filepath, temp_path)
                    temp_path.rename(final_path)
                    log(f"Copied {filename} for {dest_name}", "INFO")
                
                success_count += 1

            except OSError as e:
                if e.errno == 28:  # No space left on device
                    log(f"No space left on device while queueing {filename} for {dest_name} - will purge", "ERROR")
                    self.queue_manager.purge_from_largest_queue()
                else:
                    log(f"Failed to queue {filename} for {dest_name}: {e}", "ERROR")
            except Exception as e:
                log(f"Failed to queue {filename} for {dest_name}: {e}", "ERROR")
            finally:
                if temp_path.exists():
                    try:
                        temp_path.unlink()
                    except:
                        pass

        if success_count == total_dests:
            # Clean up validation cache for this inode
            inode = get_file_inode(filepath)
            if inode:
                self.validated_inodes.discard(inode)
                self.corrupt_inodes.pop(inode, None)
                self.inconclusive_inodes.pop(inode, None)
            
            if self.receipts:
                self.receipts.record(filepath, "queued")
            try:
                os.unlink(filepath)
                log(f"Deleted source: {filename} (queued to {success_count}/{total_dests} destinations)", "INFO")
            except Exception as e:
                log(f"Failed to delete source {filepath}: {e}", "ERROR")
        else:
            log(f"{filename}: queued to {success_count}/{total_dests} destinations, keeping source", "WARNING")


class RsyncWorker(threading.Thread):
    def __init__(self, destination: Dict, config: Dict, stop_event: threading.Event):
        super().__init__(name=f"Rsync-{destination['name']}", daemon=True)
        self.destination = destination
        self.config = config
        self.stop_event = stop_event
        self.queue_dir = Path(config['queue_base_dir']) / destination['name']
        self.min_free_percent = config.get('min_free_space_percent', 25)
        self.last_space_warning = 0
        self.consecutive_space_failures = 0  # Track consecutive failures to check space

    def run(self):
        log(f"Rsync worker for {self.destination['name']} started", "INFO")
        while not self.stop_event.is_set():
            try:
                self.sync_files()
            except Exception as e:
                log(f"Rsync worker {self.destination['name']} error: {e}", "ERROR")
            
            # Use wait() instead of sleep() for quick interrupt
            self.stop_event.wait(self.config['rsync_interval'])
        
        log(f"Rsync worker for {self.destination['name']} stopped", "INFO")

    def sync_files(self):
        if self.stop_event.is_set():
            return
            
        if not self.queue_dir.exists():
            self.queue_dir.mkdir(parents=True, exist_ok=True)
            return
        
        # Use scandir for speed
        queued_count = sum(1 for e in os.scandir(self.queue_dir) if e.name.endswith('.tbz'))
        if queued_count == 0:
            log(f"No files queued for {self.destination['name']}", "DEBUG")
            return

        # Check remote disk space
        free_percent = check_remote_free_space(
            self.destination, 
            self.destination['path'], 
            self.min_free_percent
        )
        
        # If we can't determine free space (timeout/error), skip sync to be safe
        if free_percent is None:
            self.consecutive_space_failures += 1
            now = time.time()
            if now - self.last_space_warning > 300:
                log(f"{self.destination['name']}: Cannot check disk space (timeout/error) - skipping sync (queued: {queued_count})", "WARNING")
                self.last_space_warning = now
            return
        
        # Reset failure counter on successful check
        self.consecutive_space_failures = 0
        
        if free_percent < self.min_free_percent:
            now = time.time()
            if now - self.last_space_warning > 300:
                log(f"{self.destination['name']}: Low disk space ({free_percent:.0f}% free, need {self.min_free_percent}%) - skipping sync (queued: {queued_count})", "ERROR")
                self.last_space_warning = now
            return
        else:
            log(f"{self.destination['name']}: Disk space OK ({free_percent:.0f}% free)", "DEBUG")

        log(f"Found {queued_count} files to sync to {self.destination['name']}", "INFO")

        ssh_key = self.destination.get('ssh_key', '/home/wsprdaemon/.ssh/id_rsa')

        if destination_transport(self.destination) == TRANSPORT_SFTP:
            self._sync_over_sftp(ssh_key)
            return

        ssh_e = 'ssh ' + ' '.join(destination_ssh_opts(
            {**self.destination, 'ssh_key': ssh_key}))
        rsync_cmd = [
            'rsync', '-a', *confined_rsync_flags(self.destination),
            '-e', ssh_e,
            '--remove-source-files', f'--bwlimit={self.config["rsync_bandwidth_limit"]}',
            f'--timeout={self.config["rsync_timeout"]}', '--exclude', '.*',
            str(self.queue_dir) + '/',
            f"{self.destination['user']}@{self.destination['host']}:{self.destination['path']}/"
        ]

        try:
            result = subprocess.run(rsync_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    universal_newlines=True, timeout=self.config['rsync_timeout'] + 30)
            if result.returncode == 0:
                log(f"Successfully synced to {self.destination['name']}", "INFO")
            else:
                log(f"Rsync to {self.destination['name']} failed (rc={result.returncode}): {result.stderr.strip()}", "ERROR")
        except subprocess.TimeoutExpired:
            log(f"Rsync to {self.destination['name']} timed out", "ERROR")
        except Exception as e:
            log(f"Rsync to {self.destination['name']} error: {e}", "ERROR")


    def _sync_over_sftp(self, ssh_key: str) -> None:
        """Deliver the queue to a chrooted upload account by sftp.

        Used when this reflector forwards to ANOTHER gateway's station-upload
        account, where there is no shell and so no rsync.  See the transport notes above sftp_batch().

        ⛔ DELETE ONLY WHAT SFTP CONFIRMED IT MOVED, AND ONLY AFTER IT DID.
        rsync's --remove-source-files has the same contract and it is the
        whole safety of the queue: a file deleted on a failed batch is a
        station's spots gone, with nothing upstream holding a copy. sftp -b
        stops at the first failing command and exits non-zero, so on any
        non-zero rc NOTHING here is deleted and the next pass retries the
        whole queue. A duplicate re-delivery is harmless -- the receiving
        gateway hard-links by name and the server de-duplicates by hash --
        while a lost tar is not recoverable.
        """
        name = self.destination['name']
        files = sorted(f for f in self.queue_dir.iterdir()
                       if f.is_file() and not f.name.startswith('.'))
        if not files:
            return
        batch = sftp_batch(files, self.destination['path'])
        cmd = [
            'sftp', '-b', '-',
            '-o', 'ConnectTimeout=10',
            # One connection for the whole queue, reused across passes: this
            # relay ships on the same 5-10 s loop the gateway scans on, and a
            # handshake per pass is the cost the station path already removed.
            '-o', 'ControlMaster=auto',
            '-o', f'ControlPath=/run/wsprdaemon-reflector/cm-%r@%h:%p',
            '-o', 'ControlPersist=10m',
            '-o', 'ServerAliveInterval=30',
            '-o', 'ServerAliveCountMax=3',
        ] + destination_ssh_opts({**self.destination, 'ssh_key': ssh_key}) + [
            f"{self.destination['user']}@{self.destination['host']}",
        ]
        try:
            result = subprocess.run(
                cmd, input=batch, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                timeout=self.config['rsync_timeout'] + 30)
        except subprocess.TimeoutExpired:
            log(f"sftp to {name} timed out — queue kept for the next pass",
                "ERROR")
            return
        except Exception as e:                      # noqa: BLE001
            log(f"sftp to {name} error: {e} — queue kept", "ERROR")
            return

        if result.returncode != 0:
            err = (result.stdout + result.stderr).decode(errors='replace').strip()
            log(f"sftp to {name} failed (rc={result.returncode}): "
                f"{err.splitlines()[-1] if err else '(no output)'} — "
                f"{len(files)} file(s) kept for the next pass", "ERROR")
            return

        removed = 0
        for f in files:
            try:
                f.unlink()
                removed += 1
            except OSError as e:
                log(f"{name}: delivered {f.name} but could not remove the "
                    f"queue copy: {e}", "WARNING")
        log(f"Successfully sent {removed} file(s) to {name} by sftp", "INFO")


def main():
    parser = argparse.ArgumentParser(description='WSPRDAEMON Reflector')
    parser.add_argument('--config', required=True, help='Path to config file (JSON)')
    parser.add_argument('--log-file', default=LOG_FILE, help='Path to log file')
    parser.add_argument('--log-max-mb', type=int, default=10, help='Max log file size in MB')
    parser.add_argument('--verbose', type=int, default=1, choices=range(0, 10),
                        help='Verbosity level 0-9 (0=WARNING+ERROR, 1=INFO, 2+=DEBUG)')
    parser.add_argument('--skip-rsync-check', action='store_true', help='Skip rsync verification at startup')
    args = parser.parse_args()

    setup_logging(args.log_file, args.log_max_mb * 1024 * 1024, verbosity=args.verbose)
    log(f"=== WSPRDAEMON Reflector v{VERSION} Starting ===", "INFO")

    config = DEFAULT_CONFIG.copy()
    try:
        with open(args.config, 'r', encoding='utf-8') as f:
            config.update(json.load(f))
        log(f"Loaded configuration from {args.config}", "INFO")
    except Exception as e:
        log(f"Error loading config: {e}", "ERROR")
        sys.exit(1)

    if not config['destinations']:
        log("No destinations configured", "ERROR")
        sys.exit(1)

    log(f"Configured {len(config['destinations'])} destinations: {[d['name'] for d in config['destinations']]}", "INFO")
    log(f"Remote min free space: {config.get('min_free_space_percent', 25)}%", "INFO")
    log(f"Local max used before purge: {config.get('local_max_used_percent', 80)}%", "INFO")
    log(f"Queue purge batch size: {config.get('queue_purge_batch', 500)} files", "INFO")

    if not args.skip_rsync_check:
        log("Verifying rsync on destination servers...", "INFO")
        config['destinations'] = verify_all_destinations(config)
        if not config['destinations']:
            log("No valid destinations available - exiting", "ERROR")
            sys.exit(1)
        log(f"Verified {len(config['destinations'])} destinations ready", "INFO")

    stop_event = threading.Event()
    
    for dest in config['destinations']:
        (Path(config['queue_base_dir']) / dest['name']).mkdir(parents=True, exist_ok=True)

    queue_manager = QueueManager(config)
    
    threads = []
    scanner = FileScanner(config, stop_event, queue_manager)
    scanner.start()
    threads.append(scanner)

    for dest in config['destinations']:
        worker = RsyncWorker(dest, config, stop_event)
        worker.start()
        threads.append(worker)

    log(f"Started {len(threads)} worker threads", "INFO")

    def signal_handler(signum, frame):
        log(f"Received signal {signum}, shutting down...", "INFO")
        stop_event.set()

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    try:
        while not stop_event.is_set():
            stop_event.wait(10)  # Use wait() for quick response to signals
    except KeyboardInterrupt:
        log("Received keyboard interrupt", "INFO")
    finally:
        log("Stopping worker threads...", "INFO")
        stop_event.set()
        for thread in threads:
            thread.join(timeout=5)
        log(f"WSPRDAEMON Reflector v{VERSION} stopped", "INFO")


if __name__ == '__main__':
    main()
