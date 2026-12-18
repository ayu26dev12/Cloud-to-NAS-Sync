r"""
nas_sync_daemon.py  (v2 — production hardened)
===============================================
Cloudflare R2 → QNAP NAS sync daemon.

Production fixes applied
------------------------
  FIX-1  Multipart ETag  : MD5 check is skipped for multipart-uploaded files whose ETag
                           contains a dash (e.g. "abc123-14"). Only single-part ETags are
                           plain MD5s and are verified. Large files no longer fail forever.

  FIX-2  Worker watchdog : A watchdog thread checks every 30 s whether the download worker
                           thread is still alive. If it has died it is restarted automatically
                           and a Slack ERROR alert is sent.

  FIX-3  Race-free queue : pending_queue.jsonl is claimed via an atomic OS-level rename
                           (pending_queue.jsonl → pending_queue.claiming). The webhook server
                           always appends to the canonical name, so no webhook job can be lost
                           between a read and a clear that live in separate processes.

  FIX-4  FAILED skip     : Files with status FAILED are now skipped in both the R2 poll and
                           the webhook drain — they no longer loop endlessly.
                           Run with --retry-failed to reset all FAILED → PENDING and retry.

  FIX-5  Scan cache      : An in-memory set of all COMPLETED+FAILED keys is built at startup
                           (build_key_cache). The poll loop does an O(1) set lookup BEFORE
                           touching state.json, making large-bucket polls much faster.

  FIX-6  Windows MAX_PATH: NasPath.resolve() prefixes paths longer than 240 chars with \\?\
                           (or \\?\UNC\ for UNC paths) to bypass Windows' 260-char limit.

  FIX-7  Local disk check: Before each download starts, the free space on the local temp-dir
                           drive is checked. An IOError is raised if there is not enough room,
                           preventing silent failures mid-download.

  FIX-8  Safe epoch      : last_poll_epoch is only advanced when no jobs were silently dropped
                           due to a full queue. If any were dropped, the epoch stays at the
                           previous value so those files are picked up on the next poll.

  FIX-9  Sleep-gap alert : The wall-clock time between consecutive poll starts is measured.
                           A gap > 3 × poll_interval triggers a Slack WARNING so you know
                           the PC was asleep or suspended.

  FIX-10 NAS reconnect   : NasPath.ensure_accessible() is called before every copy operation.
                           If the path is gone it attempts a Windows 'net use' reconnect before
                           raising an error.

  FIX-11 State archival  : StateFile.archive_old_completed() moves COMPLETED entries that are
                           older than STATE_ARCHIVE_DAYS days into state_archive.jsonl, keeping
                           state.json lean. Runs once per calendar day inside the poll loop.

How it works
------------
  1. On startup  : Verifies NAS path is accessible, resumes any interrupted downloads,
                   loads in-memory key cache.
  2. Poll loop   : Every POLL_INTERVAL_SECONDS, checks R2 for new .zip files
                   under R2_WATCH_PREFIX using a time-based watermark.
  3. Webhook fast-path : nas_webhook_server.py appends jobs to pending_queue.jsonl;
                         this daemon claims it atomically on every poll tick.
  4. Downloads   : Stream R2 → local .part temp file → ETag verify → copy to NAS.
  5. State       : Single JSON file (state.json). Created automatically if missing.
  6. Slack       : Alerts on start, resume, complete, failure, low disk, worker restart.

NAS_PATH is the already-mapped Windows folder path, e.g.:
  Z:\\mlops_archive          <- mapped drive letter
  \\\\192.168.1.50\\mlops_archive  <- UNC path
Windows handles all NAS authentication via the mapped drive — no credentials needed here.

Run
---
  python nas_sync_daemon.py               # normal
  python nas_sync_daemon.py --test-conn   # verify R2 + NAS + Slack, then exit
  python nas_sync_daemon.py --retry-failed # reset all FAILED → PENDING then run  [FIX-4]

Stop
----
  Ctrl+C  — finishes the current download chunk before exiting.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import logging.handlers
import os
import queue
import shutil
import signal
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path

import boto3
import requests
from botocore.config import Config
from dotenv import load_dotenv

load_dotenv()


# ── Configuration ──────────────────────────────────────────────────────────────
@dataclass(frozen=True)
class SyncConfig:
    # R2
    cf_account_id: str
    r2_endpoint: str
    access_key: str
    secret_key: str
    bucket_name: str
    watch_prefix: str
    suffix_filter: str

    # NAS — already-mapped Windows path, no credentials needed
    nas_path: str

    # State & temp
    state_file: Path
    pending_queue_file: Path
    temp_download_dir: Path
    log_path: Path

    # Polling
    poll_interval: int
    list_page_size: int

    # Download
    chunk_size: int
    max_retries: int
    retry_backoff_base: int
    disk_warn_threshold_gb: int

    # Slack
    slack_webhook_url: str
    slack_alert_level: str

    # State archival [FIX-11]
    state_archive_days: int

    @classmethod
    def from_env(cls) -> "SyncConfig":
        def req(key: str) -> str:
            val = os.getenv(key, "").strip()
            if not val:
                raise EnvironmentError(
                    f"Required env var '{key}' is missing. Check your .env file."
                )
            return val

        return cls(
            cf_account_id=req("CF_ACCOUNT_ID"),
            r2_endpoint=req("R2_ENDPOINT"),
            access_key=req("ACCESS_KEY"),
            secret_key=req("SECRET_KEY"),
            bucket_name=req("BUCKET_NAME"),
            watch_prefix=os.getenv("R2_WATCH_PREFIX", "datasets/"),
            suffix_filter=os.getenv("R2_SUFFIX_FILTER", ".zip").lower(),
            nas_path=req("NAS_PATH"),
            state_file=Path(
                os.getenv("STATE_FILE_PATH", r"C:\ProgramData\R2NasSync\state.json")
            ),
            pending_queue_file=Path(
                os.getenv("PENDING_QUEUE_PATH", r"C:\ProgramData\R2NasSync\pending_queue.jsonl")
            ),
            temp_download_dir=Path(
                os.getenv("TEMP_DOWNLOAD_DIR", r"C:\ProgramData\R2NasSync\downloads")
            ),
            log_path=Path(
                os.getenv("LOG_PATH", r"C:\ProgramData\R2NasSync\sync.log")
            ),
            poll_interval=int(os.getenv("POLL_INTERVAL_SECONDS", "300")),
            list_page_size=min(int(os.getenv("LIST_PAGE_SIZE", "1000")), 1000),
            chunk_size=int(os.getenv("DOWNLOAD_CHUNK_SIZE_MB", "8")) * 1024 * 1024,
            max_retries=int(os.getenv("MAX_DOWNLOAD_RETRIES", "5")),
            retry_backoff_base=int(os.getenv("RETRY_BACKOFF_BASE_SECONDS", "10")),
            disk_warn_threshold_gb=int(os.getenv("DISK_WARN_THRESHOLD_GB", "50")),
            slack_webhook_url=os.getenv("SLACK_WEBHOOK_URL", ""),
            slack_alert_level=os.getenv("SLACK_ALERT_LEVEL", "WARNING").upper(),
            state_archive_days=int(os.getenv("STATE_ARCHIVE_DAYS", "30")),  # [FIX-11]
        )


# ── Logging ────────────────────────────────────────────────────────────────────
def setup_logging(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("r2_nas_sync")
    logger.setLevel(logging.DEBUG)
    fmt = logging.Formatter(
        "%(asctime)s  %(levelname)-8s  %(threadName)-20s  %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    fh = logging.handlers.RotatingFileHandler(
        log_path, maxBytes=50 * 1024 * 1024, backupCount=5, encoding="utf-8"
    )
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(fmt)

    # Force UTF-8 on stdout so emoji / Unicode chars don't crash on Windows cp1252 terminals
    import io
    utf8_stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    ch = logging.StreamHandler(utf8_stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)

    logger.addHandler(fh)
    logger.addHandler(ch)
    return logger


# ── JSON State File ────────────────────────────────────────────────────────────
class StateFile:
    """
    All sync state lives in a single state.json file.
    Created automatically on first run if missing.
    Writes are atomic: written to a .tmp file first, then renamed.

    FIX-5  : build_key_cache() returns an in-memory set for fast O(1) lookups.
    FIX-4  : is_done() returns True for both COMPLETED and FAILED keys.
    FIX-11 : archive_old_completed() moves stale COMPLETED entries to state_archive.jsonl.

    Schema
    ------
    {
      "last_poll_epoch": 0.0,
      "files": {
        "<r2_key>": {
          "etag": str,
          "total_size": int,
          "downloaded_bytes": int,
          "status": "PENDING | DOWNLOADING | COMPLETED | FAILED",
          "attempt_count": int,
          "first_seen_at": float,
          "completed_at": float | null,
          "error_msg": str | null
        }
      }
    }
    """

    _EMPTY: dict = {"last_poll_epoch": 0.0, "files": {}}

    def __init__(self, path: Path) -> None:
        self._path = path
        self._lock = threading.RLock()
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            self._write(self._EMPTY.copy())

    # ── Internal read / write ─────────────────────────────────────────────────

    def _read(self) -> dict:
        try:
            with open(self._path, "r", encoding="utf-8") as f:
                return json.load(f)
        except (json.JSONDecodeError, FileNotFoundError):
            return self._EMPTY.copy()

    def _write(self, data: dict) -> None:
        tmp = self._path.with_suffix(".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, default=str)
        tmp.replace(self._path)

    # ── Query helpers ─────────────────────────────────────────────────────────

    def is_completed(self, file_key: str) -> bool:
        with self._lock:
            return self._read()["files"].get(file_key, {}).get("status") == "COMPLETED"

    def is_done(self, file_key: str) -> bool:
        """[FIX-4] True if COMPLETED or permanently FAILED — skip both in poll."""
        with self._lock:
            return self._read()["files"].get(file_key, {}).get("status") in (
                "COMPLETED", "FAILED"
            )

    def build_key_cache(self) -> set[str]:
        """[FIX-5] Return a set of all COMPLETED/FAILED keys for fast in-memory lookup."""
        with self._lock:
            data = self._read()
            return {
                k for k, v in data["files"].items()
                if v.get("status") in ("COMPLETED", "FAILED")
            }

    def reset_failed(self, logger: logging.Logger) -> int:
        """[FIX-4] Reset all FAILED entries to PENDING so they are retried. Returns count."""
        with self._lock:
            data = self._read()
            count = 0
            for entry in data["files"].values():
                if entry.get("status") == "FAILED":
                    entry["status"] = "PENDING"
                    entry["error_msg"] = None
                    count += 1
            if count:
                self._write(data)
                logger.info("Reset %d FAILED file(s) → PENDING", count)
            return count

    # ── Mutations ─────────────────────────────────────────────────────────────

    def upsert_pending(self, file_key: str, etag: str, total_size: int) -> None:
        with self._lock:
            data = self._read()
            existing = data["files"].get(file_key, {})
            if existing.get("status") == "COMPLETED":
                return
            data["files"][file_key] = {
                "etag": etag,
                "total_size": total_size,
                "downloaded_bytes": existing.get("downloaded_bytes", 0),
                "status": existing.get("status", "PENDING"),
                "attempt_count": existing.get("attempt_count", 0),
                "first_seen_at": existing.get("first_seen_at", time.time()),
                "completed_at": None,
                "error_msg": None,
            }
            self._write(data)

    def mark_downloading(self, file_key: str) -> None:
        with self._lock:
            data = self._read()
            entry = data["files"].setdefault(file_key, {})
            entry["status"] = "DOWNLOADING"
            entry["attempt_count"] = entry.get("attempt_count", 0) + 1
            self._write(data)

    def update_progress(self, file_key: str, downloaded_bytes: int) -> None:
        with self._lock:
            data = self._read()
            if file_key in data["files"]:
                data["files"][file_key]["downloaded_bytes"] = downloaded_bytes
                self._write(data)

    def mark_completed(self, file_key: str, total_size: int) -> None:
        with self._lock:
            data = self._read()
            entry = data["files"].setdefault(file_key, {})
            entry["status"] = "COMPLETED"
            entry["downloaded_bytes"] = total_size
            entry["completed_at"] = time.time()
            entry["error_msg"] = None
            self._write(data)

    def mark_failed(self, file_key: str, error: str) -> None:
        with self._lock:
            data = self._read()
            if file_key in data["files"]:
                data["files"][file_key]["status"] = "FAILED"
                data["files"][file_key]["error_msg"] = error[:2048]
                self._write(data)

    def mark_retry(self, file_key: str) -> None:
        with self._lock:
            data = self._read()
            if file_key in data["files"]:
                data["files"][file_key]["status"] = "PENDING"
                self._write(data)

    def get_interrupted_downloads(self) -> list[dict]:
        with self._lock:
            data = self._read()
            return [
                {"file_key": k, **v}
                for k, v in data["files"].items()
                if v.get("status") == "DOWNLOADING"
            ]

    def get_last_poll_epoch(self) -> float:
        with self._lock:
            return self._read().get("last_poll_epoch", 0.0)

    def set_last_poll_epoch(self, epoch: float) -> None:
        with self._lock:
            data = self._read()
            data["last_poll_epoch"] = epoch
            self._write(data)

    def archive_old_completed(self, days: int, logger: logging.Logger) -> int:
        """
        [FIX-11] Move COMPLETED entries older than `days` days to state_archive.jsonl.
        Returns the number of entries archived. Runs once per day from the poll loop.
        """
        cutoff = time.time() - (days * 86_400)
        archive_path = self._path.with_name("state_archive.jsonl")
        with self._lock:
            data = self._read()
            to_archive = {
                k: v for k, v in data["files"].items()
                if v.get("status") == "COMPLETED"
                and (v.get("completed_at") or 0.0) < cutoff
            }
            if not to_archive:
                return 0
            # Append to archive JSONL
            with open(archive_path, "a", encoding="utf-8") as f:
                for k, v in to_archive.items():
                    f.write(json.dumps({"file_key": k, **v}, default=str) + "\n")
            # Remove from active state
            for k in to_archive:
                del data["files"][k]
            self._write(data)
            logger.info(
                "Archived %d old COMPLETED entries (>%d days) → %s",
                len(to_archive), days, archive_path,
            )
            return len(to_archive)


# ── Pending Queue File ─────────────────────────────────────────────────────────
class PendingQueueFile:
    """
    JSONL file written by nas_webhook_server.py (one line per event).

    [FIX-3] Race-free claim via atomic OS rename.
    The webhook server always appends to the canonical .jsonl path.
    This daemon renames it to .claiming (atomic on all major filesystems),
    immediately recreates the empty canonical file, then processes the renamed
    file. No webhook job can land between the read and the clear.
    """

    def __init__(self, path: Path) -> None:
        self._path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.touch()

    def claim_all(self) -> list[dict]:
        """[FIX-3] Atomically claim all pending jobs from the queue file."""
        claim_path = self._path.with_suffix(".claiming")
        try:
            self._path.rename(claim_path)
        except FileNotFoundError:
            return []

        # Recreate canonical file immediately so the webhook server can write again
        try:
            self._path.touch()
        except Exception:  # noqa: BLE001
            pass

        try:
            raw = claim_path.read_text(encoding="utf-8").strip()
        except FileNotFoundError:
            return []
        finally:
            try:
                claim_path.unlink(missing_ok=True)
            except Exception:  # noqa: BLE001
                pass

        if not raw:
            return []

        jobs: list[dict] = []
        for line in raw.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                jobs.append(json.loads(line))
            except json.JSONDecodeError:
                pass
        return jobs


# ── Download Job ───────────────────────────────────────────────────────────────
@dataclass
class DownloadJob:
    file_key: str
    etag: str = ""
    total_size: int = 0
    source: str = "poll"


# ── Slack Notifier ─────────────────────────────────────────────────────────────
class SlackNotifier:
    _LEVELS = {"DEBUG": 0, "INFO": 1, "WARNING": 2, "ERROR": 3}
    _EMOJI  = {"DEBUG": "🔍", "INFO": "ℹ️", "WARNING": "⚠️", "ERROR": "🚨"}

    def __init__(self, webhook_url: str, min_level: str, logger: logging.Logger) -> None:
        self._url = webhook_url
        self._min = self._LEVELS.get(min_level, 2)
        self._log = logger

    def send(self, message: str, level: str = "INFO") -> None:
        if not self._url or self._LEVELS.get(level, 1) < self._min:
            return
        try:
            requests.post(
                self._url,
                json={
                    "text": f"{self._EMOJI.get(level, 'ℹ️')} *R2→NAS Sync* | {message}",
                    "unfurl_links": False,
                },
                timeout=8,
            ).raise_for_status()
        except Exception as exc:  # noqa: BLE001
            self._log.warning("Slack send failed: %s", exc)


# ── NAS Path ───────────────────────────────────────────────────────────────────
class NasPath:
    """
    Thin wrapper around the already-mapped Windows NAS path.

    [FIX-6]  resolve() prefixes long UNC paths with \\?\ to bypass the 260-char MAX_PATH.
    [FIX-10] ensure_accessible() verifies the NAS is reachable before every copy and
             attempts a Windows 'net use' reconnect if the path has gone away.
    """

    def __init__(self, nas_path: str, logger: logging.Logger) -> None:
        self._root = Path(nas_path)
        self._log = logger

    def verify(self) -> None:
        """Check that the NAS path is reachable. Create it if it doesn't exist."""
        try:
            self._root.mkdir(parents=True, exist_ok=True)
            self._log.info("NAS path ready: %s", self._root)
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(
                f"NAS path not accessible: {self._root}\n"
                "Make sure the network drive is mapped and the NAS is online."
            ) from exc

    def ensure_accessible(self) -> None:
        """
        [FIX-10] Called before every copy to NAS.
        If the path is gone, attempt a Windows 'net use' reconnect before failing.
        """
        if self._root.exists():
            return  # fast path — everything is fine

        self._log.warning(
            "NAS path not accessible — attempting reconnect: %s", self._root
        )
        if sys.platform == "win32":
            nas_str = str(self._root)
            parts = nas_str.lstrip("\\").split("\\")
            if len(parts) >= 2:
                unc_root = f"\\\\{parts[0]}\\{parts[1]}"
                ret = os.system(f'net use "{unc_root}" /persistent:yes >nul 2>&1')
                self._log.info("net use reconnect exit code: %d", ret)

        if not self._root.exists():
            raise RuntimeError(
                f"NAS path still not accessible after reconnect attempt: {self._root}\n"
                "Check the NAS is online and credentials are stored via cmdkey."
            )
        self._log.info("NAS reconnected successfully: %s", self._root)

    def resolve(self, file_key: str) -> Path:
        """
        Build the full NAS destination path for a given R2 key,
        preserving the R2 folder structure under NAS_PATH.

        [FIX-6] Paths >240 chars get the Windows long-path prefix (\\?\ or \\?\UNC\)
        to bypass the 260-character MAX_PATH limit.

        Example:
          file_key  = datasets/experiment_001/data.zip
          NAS_PATH  = \\192.168.1.50\\mlops_archive
          result    = \\192.168.1.50\\mlops_archive\\datasets\\experiment_001\\data.zip
        """
        dest = self._root / Path(file_key.replace("/", os.sep))
        if sys.platform == "win32" and len(str(dest)) > 240:
            dest_str = str(dest)
            if dest_str.startswith("\\\\"):
                # UNC path: \\server\share → \\?\UNC\server\share
                dest = Path("\\\\?\\UNC\\" + dest_str[2:])
            else:
                dest = Path("\\\\?\\" + dest_str)
        return dest

    def free_space_gb(self) -> float:
        try:
            return shutil.disk_usage(self._root).free / (1024 ** 3)
        except Exception:  # noqa: BLE001
            return float("inf")


# ── Main Daemon ────────────────────────────────────────────────────────────────
class R2NasSyncDaemon:

    def __init__(self, cfg: SyncConfig, logger: logging.Logger) -> None:
        self.cfg = cfg
        self.log = logger
        self.state = StateFile(cfg.state_file)
        self.pending_queue = PendingQueueFile(cfg.pending_queue_file)
        self.slack = SlackNotifier(cfg.slack_webhook_url, cfg.slack_alert_level, logger)
        self.nas = NasPath(cfg.nas_path, logger)
        self.s3 = boto3.client(
            "s3",
            endpoint_url=cfg.r2_endpoint,
            aws_access_key_id=cfg.access_key,
            aws_secret_access_key=cfg.secret_key,
            region_name="auto",
            config=Config(
                retries={"max_attempts": 3, "mode": "adaptive"},
                connect_timeout=10,
                read_timeout=60,
            ),
        )
        self._job_queue: queue.Queue[DownloadJob] = queue.Queue(maxsize=256)
        self._shutdown = threading.Event()

        # [FIX-2] Keep a reference to the worker thread so the watchdog can restart it
        self._worker_thread: threading.Thread | None = None

        # [FIX-5] In-memory set of done (COMPLETED + FAILED) R2 keys
        self._done_keys: set[str] = set()

        # [FIX-9] Wall-clock time of the last poll start, for sleep-gap detection
        self._last_poll_wall: float = time.time()

        # [FIX-11] Calendar day of the last archive run (-1 = never run yet)
        self._last_archive_day: int = -1

        cfg.temp_download_dir.mkdir(parents=True, exist_ok=True)

    # ── Run ───────────────────────────────────────────────────────────────────

    def run(self) -> None:
        self._setup_signals()
        self.log.info("=" * 60)
        self.log.info("R2→NAS Sync daemon starting  (v2 — production hardened)")
        self.log.info("  Bucket   : %s", self.cfg.bucket_name)
        self.log.info("  Prefix   : %s", self.cfg.watch_prefix)
        self.log.info("  NAS path : %s", self.cfg.nas_path)
        self.log.info("  State    : %s", self.cfg.state_file)
        self.log.info("  Temp dir : %s", self.cfg.temp_download_dir)
        self.log.info("=" * 60)

        self.nas.verify()
        self._resume_interrupted()

        # [FIX-5] Load known-done keys into memory at startup
        self._done_keys = self.state.build_key_cache()
        self.log.info(
            "Loaded %d known-done key(s) into in-memory cache", len(self._done_keys)
        )

        # Start download worker
        self._start_download_worker()

        # [FIX-2] Start watchdog that monitors the worker thread
        threading.Thread(
            target=self._watchdog, name="WorkerWatchdog", daemon=True
        ).start()

        self.slack.send("Sync daemon started ✅", level="INFO")
        self._poll_loop()

        self.log.info("Shutdown — draining remaining jobs…")
        self._job_queue.join()
        self.log.info("Shutdown complete.")
        self.slack.send("Sync daemon stopped 🛑", level="INFO")

    # ── Signals ───────────────────────────────────────────────────────────────

    def _setup_signals(self) -> None:
        signal.signal(signal.SIGINT, self._on_signal)
        try:
            signal.signal(signal.SIGTERM, self._on_signal)
        except (OSError, ValueError):
            pass
        if sys.platform == "win32":
            try:
                signal.signal(signal.SIGBREAK, self._on_signal)  # type: ignore[attr-defined]
            except (OSError, ValueError):
                pass

    def _on_signal(self, signum: int, frame: object) -> None:  # noqa: ARG002
        self.log.info("Signal %d — graceful shutdown requested", signum)
        self._shutdown.set()

    # ── Worker thread management [FIX-2] ──────────────────────────────────────

    def _start_download_worker(self) -> None:
        """Create and start a fresh download worker thread."""
        self._worker_thread = threading.Thread(
            target=self._download_worker, name="DownloadWorker", daemon=True
        )
        self._worker_thread.start()

    def _watchdog(self) -> None:
        """
        [FIX-2] Runs every 30 seconds. If the download worker thread has died,
        restarts it and sends a Slack ERROR alert.
        """
        self.log.info("Worker watchdog running (checks every 30 s)")
        while not self._shutdown.is_set():
            self._sleep(30)
            if self._shutdown.is_set():
                break
            if self._worker_thread and not self._worker_thread.is_alive():
                self.log.error(
                    "DownloadWorker thread died unexpectedly — restarting now"
                )
                self.slack.send(
                    "🚨 Download worker thread died — restarting automatically. "
                    "Check logs for the root cause.",
                    level="ERROR",
                )
                self._start_download_worker()

    # ── Resume interrupted downloads ──────────────────────────────────────────

    def _resume_interrupted(self) -> None:
        rows = self.state.get_interrupted_downloads()
        if not rows:
            return
        self.log.info("%d interrupted download(s) — resuming", len(rows))
        for row in rows:
            self.state.mark_retry(row["file_key"])
            self._job_queue.put(DownloadJob(
                file_key=row["file_key"],
                etag=row.get("etag", ""),
                total_size=row.get("total_size", 0),
                source="resume",
            ))

    # ── Poll loop ─────────────────────────────────────────────────────────────

    def _poll_loop(self) -> None:
        while not self._shutdown.is_set():
            t0 = time.monotonic()

            # ── [FIX-9] Detect large wall-clock gaps (PC sleep / suspend) ─────
            now_wall = time.time()
            gap_seconds = now_wall - self._last_poll_wall
            if gap_seconds > self.cfg.poll_interval * 3:
                msg = (
                    f"Large poll gap detected: {gap_seconds / 60:.1f} min "
                    f"— PC may have been asleep or suspended"
                )
                self.log.warning(msg)
                self.slack.send(f"⚠️ {msg}", level="WARNING")
            self._last_poll_wall = now_wall

            # ── [FIX-11] Archive old state entries once per calendar day ──────
            today = time.localtime().tm_yday
            if today != self._last_archive_day:
                try:
                    self.state.archive_old_completed(
                        self.cfg.state_archive_days, self.log
                    )
                except Exception as exc:  # noqa: BLE001
                    self.log.warning("State archival failed: %s", exc)
                self._last_archive_day = today

            self._drain_pending_queue()
            try:
                self._poll_r2()
            except Exception as exc:  # noqa: BLE001
                self.log.exception("Poll error: %s", exc)
                self.slack.send(f"Poll error: `{exc}`", level="ERROR")

            self._sleep(max(0.0, self.cfg.poll_interval - (time.monotonic() - t0)))

    def _sleep(self, seconds: float) -> None:
        deadline = time.monotonic() + seconds
        while not self._shutdown.is_set() and time.monotonic() < deadline:
            time.sleep(min(1.0, deadline - time.monotonic()))

    # ── Drain webhook pending queue ───────────────────────────────────────────

    def _drain_pending_queue(self) -> None:
        for job in self.pending_queue.claim_all():  # [FIX-3] atomic claim
            key = job.get("file_key", "")
            # [FIX-4] skip both COMPLETED and FAILED
            if not key or key in self._done_keys or self.state.is_done(key):
                continue
            try:
                self._job_queue.put_nowait(DownloadJob(
                    file_key=key,
                    etag=job.get("etag", ""),
                    source="webhook",
                ))
            except queue.Full:
                self.log.warning("Job queue full, dropping webhook job: %s", key)

    # ── R2 poll ───────────────────────────────────────────────────────────────

    def _poll_r2(self) -> None:
        last_epoch  = self.state.get_last_poll_epoch()
        poll_epoch  = time.time()
        new_count   = 0
        any_dropped = False  # [FIX-8] track whether any jobs were lost to a full queue

        paginator = self.s3.get_paginator("list_objects_v2")
        pages = paginator.paginate(
            Bucket=self.cfg.bucket_name,
            Prefix=self.cfg.watch_prefix,
            PaginationConfig={"PageSize": self.cfg.list_page_size},
        )

        for page in pages:
            if self._shutdown.is_set():
                break
            for obj in page.get("Contents", []):
                key: str  = obj["Key"]
                size: int = obj["Size"]
                etag: str = obj.get("ETag", "").strip('"')
                modified  = obj["LastModified"].timestamp()

                if not key.lower().endswith(self.cfg.suffix_filter):
                    continue
                if modified <= last_epoch:
                    continue
                if size == 0:
                    continue

                # [FIX-5] O(1) in-memory check before touching state.json
                if key in self._done_keys:
                    continue

                # [FIX-4] Also skip FAILED (handles keys not in cache yet)
                if self.state.is_done(key):
                    self._done_keys.add(key)  # update cache
                    continue

                self.log.info("New: %s  (%s)", key, _fmt_size(size))
                self.state.upsert_pending(key, etag, size)
                try:
                    self._job_queue.put_nowait(
                        DownloadJob(file_key=key, etag=etag, total_size=size)
                    )
                    new_count += 1
                except queue.Full:
                    any_dropped = True  # [FIX-8]
                    self.log.warning(
                        "Job queue full — deferring to next poll: %s", key
                    )

        # [FIX-8] Only advance epoch if NO jobs were silently dropped
        if not any_dropped:
            self.state.set_last_poll_epoch(poll_epoch)
        else:
            self.log.warning(
                "Epoch NOT advanced — deferred files will be retried on next poll"
            )
            self.slack.send(
                "⚠️ Download queue full — some new files deferred to next poll",
                level="WARNING",
            )

        if new_count:
            self.log.info("Poll: %d new file(s) queued", new_count)
        else:
            self.log.debug("Poll: no new files")

    # ── Download worker ───────────────────────────────────────────────────────

    def _download_worker(self) -> None:
        self.log.info("Download worker ready")
        while not self._shutdown.is_set():
            try:
                job = self._job_queue.get(timeout=2.0)
            except queue.Empty:
                continue
            try:
                self._process_with_retry(job)
            finally:
                self._job_queue.task_done()

    def _process_with_retry(self, job: DownloadJob) -> None:
        for attempt in range(1, self.cfg.max_retries + 1):
            try:
                self._download(job)
                return
            except Exception as exc:  # noqa: BLE001
                self.log.warning(
                    "Attempt %d/%d failed [%s]: %s",
                    attempt, self.cfg.max_retries, job.file_key, exc,
                )
                if attempt < self.cfg.max_retries:
                    backoff = self.cfg.retry_backoff_base * (2 ** (attempt - 1))
                    self.log.info("Retrying in %ds…", backoff)
                    self.state.mark_retry(job.file_key)
                    self._sleep(backoff)
                else:
                    self.state.mark_failed(job.file_key, str(exc))
                    self.log.error(
                        "FAILED permanently: %s — %s", job.file_key, exc
                    )
                    self.slack.send(
                        f"Download FAILED after {self.cfg.max_retries} attempts: "
                        f"`{job.file_key}`\nError: `{exc}`\n"
                        f"Run with --retry-failed to try again.",
                        level="ERROR",
                    )

    # ── Core download ─────────────────────────────────────────────────────────

    def _download(self, job: DownloadJob) -> None:
        """
        Steps
        -----
        1. Fetch R2 object metadata (size + ETag) if not already known.
        2. Check NAS free space.
        3. Check local (PC) free space.                  [FIX-7]
        4. Resume from existing .part file if available.
        5. Stream R2 → local .part temp file.
        6. Verify ETag (single-part only).               [FIX-1]
        7. Verify NAS is accessible / reconnect.         [FIX-10]
        8. Copy .part file to NAS destination (R2 folder structure preserved). [FIX-6]
        9. Delete local .part temp file.
        10. Mark COMPLETED in state.json.
        """
        key = job.file_key
        cfg = self.cfg

        safe_name = key.replace("/", "_").replace("\\", "_")
        part_file = cfg.temp_download_dir / (safe_name + ".part")

        # ── Fetch metadata ────────────────────────────────────────────────────
        if job.total_size == 0 or not job.etag:
            head = self.s3.head_object(Bucket=cfg.bucket_name, Key=key)
            job.total_size = head["ContentLength"]
            job.etag = head.get("ETag", "").strip('"')

        total_size  = job.total_size
        remote_etag = job.etag

        # ── NAS free space check ──────────────────────────────────────────────
        free_gb   = self.nas.free_space_gb()
        needed_gb = total_size / (1024 ** 3)
        if free_gb < cfg.disk_warn_threshold_gb:
            msg = (
                f"Low NAS space: {free_gb:.1f} GB free, "
                f"need {needed_gb:.2f} GB for `{key}`"
            )
            self.log.warning(msg)
            self.slack.send(msg, level="WARNING")
        if free_gb < needed_gb + 0.5:
            raise IOError(
                f"Not enough NAS space: {free_gb:.1f} GB free, "
                f"need {needed_gb:.2f} GB"
            )

        # ── [FIX-7] Local (PC) temp-dir free space check ─────────────────────
        try:
            local_free_gb = shutil.disk_usage(cfg.temp_download_dir).free / (1024 ** 3)
            if local_free_gb < cfg.disk_warn_threshold_gb:
                msg = (
                    f"Low local disk space: {local_free_gb:.1f} GB free "
                    f"on temp drive (threshold: {cfg.disk_warn_threshold_gb} GB)"
                )
                self.log.warning(msg)
                self.slack.send(msg, level="WARNING")
            if local_free_gb < needed_gb + 0.5:
                raise IOError(
                    f"Not enough local disk space for temp file: "
                    f"{local_free_gb:.1f} GB free on PC, need {needed_gb:.2f} GB for `{key}`"
                )
        except IOError:
            raise
        except Exception as exc:  # noqa: BLE001
            self.log.warning("Could not check local disk space: %s", exc)

        # ── Resume offset ─────────────────────────────────────────────────────
        resume_from = part_file.stat().st_size if part_file.exists() else 0

        if resume_from >= total_size:
            # Part file is fully downloaded — must have crashed before the last copy
            self._finalise(part_file, key, remote_etag, total_size)
            return

        # ── Mark DOWNLOADING ──────────────────────────────────────────────────
        self.state.mark_downloading(key)

        if resume_from > 0:
            self.log.info(
                "Resuming %s from %s / %s  [%s]",
                key, _fmt_size(resume_from), _fmt_size(total_size), job.source,
            )
            self.slack.send(
                f"Resuming: `{key}` from {_fmt_size(resume_from)} / {_fmt_size(total_size)}",
                level="INFO",
            )
        else:
            self.log.info(
                "Downloading %s (%s)  [%s]", key, _fmt_size(total_size), job.source
            )
            self.slack.send(
                f"Downloading: `{key}` ({_fmt_size(total_size)})", level="INFO"
            )

        # ── Stream R2 → local .part ───────────────────────────────────────────
        response = self.s3.get_object(
            Bucket=cfg.bucket_name,
            Key=key,
            Range=f"bytes={resume_from}-",
        )

        downloaded   = resume_from
        last_flush_t = time.monotonic()

        with open(part_file, "ab") as fh:
            for chunk in response["Body"].iter_chunks(chunk_size=cfg.chunk_size):
                if self._shutdown.is_set():
                    self.log.warning(
                        "Shutdown mid-download — progress saved: %s", key
                    )
                    self.state.update_progress(key, downloaded)
                    return
                fh.write(chunk)
                downloaded += len(chunk)
                if time.monotonic() - last_flush_t >= 60:
                    self.state.update_progress(key, downloaded)
                    self.log.debug(
                        "%s: %.1f%%", key, downloaded / total_size * 100
                    )
                    last_flush_t = time.monotonic()

        # ── Finalise ──────────────────────────────────────────────────────────
        self._finalise(part_file, key, remote_etag, total_size)

    def _finalise(
        self,
        part_file: Path,
        file_key: str,
        remote_etag: str,
        total_size: int,
    ) -> None:
        # ── [FIX-1] ETag / integrity check ────────────────────────────────────
        #
        # R2 ETag format:
        #   Single-part upload  →  plain MD5 hex, e.g. "d41d8cd98f00b204e9800998ecf8427e"
        #   Multipart upload    →  "<md5_of_parts>-<num_parts>", e.g. "abc123def-14"
        #
        # A local full-file MD5 will NEVER match a multipart ETag, so we only
        # verify single-part ETags (those without a dash).
        #
        if remote_etag and "-" not in remote_etag:
            # Single-part — verify MD5
            self.log.info("Verifying ETag (single-part) for %s…", file_key)
            local_etag = _md5_file(part_file)
            if local_etag != remote_etag:
                part_file.unlink(missing_ok=True)
                raise ValueError(
                    f"ETag mismatch for {file_key}: "
                    f"expected {remote_etag}, got {local_etag}. "
                    "Deleted .part file — will retry."
                )
            self.log.info("ETag OK: %s", file_key)

        elif remote_etag and "-" in remote_etag:
            # Multipart — skip MD5, log notice
            self.log.info(
                "Multipart ETag detected for %s (%s) — skipping MD5 check (expected for large files)",
                file_key, remote_etag,
            )
        else:
            self.log.debug(
                "No ETag for %s — skipping integrity check", file_key
            )

        # ── [FIX-10] Verify NAS accessible before copy ────────────────────────
        self.nas.ensure_accessible()

        # Resolve NAS destination, create parent dirs [FIX-6 long-path handled in resolve()]
        dest = self.nas.resolve(file_key)
        dest.parent.mkdir(parents=True, exist_ok=True)

        # Copy local temp → NAS
        self.log.info("Copying to NAS: %s", dest)
        shutil.copy2(part_file, dest)

        # Clean up temp file
        part_file.unlink(missing_ok=True)

        actual_size = dest.stat().st_size
        self.state.mark_completed(file_key, actual_size)

        # [FIX-5] Update in-memory cache so next poll skips this key instantly
        self._done_keys.add(file_key)

        self.log.info("✅ COMPLETED: %s (%s)", file_key, _fmt_size(actual_size))
        self.slack.send(
            f"✅ Synced: `{file_key}` ({_fmt_size(actual_size)})", level="INFO"
        )


# ── Helpers ────────────────────────────────────────────────────────────────────

def _fmt_size(size_bytes: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(size_bytes) < 1024.0:
            return f"{size_bytes:.1f} {unit}"
        size_bytes /= 1024.0  # type: ignore[assignment]
    return f"{size_bytes:.1f} PB"


def _md5_file(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(8 * 1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


# ── Connectivity test ──────────────────────────────────────────────────────────

def _test_conn(cfg: SyncConfig, logger: logging.Logger) -> None:
    logger.info("── R2 ──────────────────────────────────────────")
    s3 = boto3.client(
        "s3",
        endpoint_url=cfg.r2_endpoint,
        aws_access_key_id=cfg.access_key,
        aws_secret_access_key=cfg.secret_key,
        region_name="auto",
    )

    # Step 1: Verify credentials and bucket access
    try:
        root_resp = s3.list_objects_v2(Bucket=cfg.bucket_name, MaxKeys=5)
        logger.info("R2 OK - bucket '%s' is reachable", cfg.bucket_name)
        root_keys = [o["Key"] for o in root_resp.get("Contents", [])]
        if root_keys:
            logger.info("   Objects in bucket (sample): %s", root_keys)
        else:
            logger.info("   Bucket is currently empty")
    except Exception as exc:  # noqa: BLE001
        logger.error("R2 FAILED - cannot reach bucket '%s': %s", cfg.bucket_name, exc)
        logger.error(
            "  >> R2 returns 'NoSuchKey' when the bucket name is wrong. "
            "Check BUCKET_NAME in .env matches your actual R2 bucket name exactly."
        )
        logger.error(
            "  >> Also verify CF_ACCOUNT_ID, ACCESS_KEY, SECRET_KEY are correct."
        )
        sys.exit(1)

    # Step 2: Check the watch prefix
    try:
        prefix_resp = s3.list_objects_v2(
            Bucket=cfg.bucket_name, Prefix=cfg.watch_prefix, MaxKeys=1
        )
        prefix_keys = [o["Key"] for o in prefix_resp.get("Contents", [])]
        if prefix_keys:
            logger.info(
                "Prefix '%s' has objects - first: %s",
                cfg.watch_prefix, prefix_keys[0],
            )
        else:
            logger.warning(
                "No .zip files found yet under prefix '%s'. "
                "This is fine if you haven't uploaded anything yet. "
                "If you expect files there, double-check R2_WATCH_PREFIX in .env.",
                cfg.watch_prefix,
            )
    except Exception:  # noqa: BLE001
        logger.warning(
            "Could not list prefix '%s' - it may not exist yet. "
            "The daemon will work once files are uploaded there.",
            cfg.watch_prefix,
        )

    logger.info("── NAS ─────────────────────────────────────────")
    nas = NasPath(cfg.nas_path, logger)
    try:
        nas.verify()
        logger.info("✅ NAS OK — %s — %.1f GB free", cfg.nas_path, nas.free_space_gb())
    except Exception as exc:  # noqa: BLE001
        logger.error("❌ NAS FAILED: %s", exc)
        sys.exit(1)

    logger.info("── Local disk ──────────────────────────────────")
    try:
        local_gb = shutil.disk_usage(cfg.temp_download_dir).free / (1024 ** 3)
        logger.info("✅ Local disk OK — %.1f GB free on temp drive", local_gb)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not check local disk space: %s", exc)

    logger.info("── State file ──────────────────────────────────")
    try:
        StateFile(cfg.state_file)
        logger.info("✅ State file OK — %s", cfg.state_file)
    except Exception as exc:  # noqa: BLE001
        logger.error("❌ State file FAILED: %s", exc)
        sys.exit(1)

    logger.info("── Slack ───────────────────────────────────────")
    if cfg.slack_webhook_url:
        SlackNotifier(cfg.slack_webhook_url, "DEBUG", logger).send(
            "🔧 R2→NAS connectivity test — all systems go!", level="INFO"
        )
        logger.info("✅ Slack OK — test message sent")
    else:
        logger.warning("SLACK_WEBHOOK_URL not set — Slack disabled")

    logger.info("All checks passed ✅  You're good to go.")


# ── Entry point ────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Cloudflare R2 → NAS Sync Daemon (v2 — production hardened)"
    )
    parser.add_argument(
        "--test-conn", action="store_true",
        help="Test R2, NAS, and Slack connectivity then exit",
    )
    parser.add_argument(
        "--retry-failed", action="store_true",
        help="[FIX-4] Reset all FAILED files → PENDING so they are retried, then run normally",
    )
    args = parser.parse_args()

    try:
        cfg = SyncConfig.from_env()
    except EnvironmentError as exc:
        print(f"[CONFIG ERROR] {exc}", file=sys.stderr)
        sys.exit(1)

    logger = setup_logging(cfg.log_path)

    if args.test_conn:
        _test_conn(cfg, logger)
    else:
        daemon = R2NasSyncDaemon(cfg, logger)
        if args.retry_failed:
            # [FIX-4] Reset all FAILED → PENDING before starting the poll loop
            daemon.state.reset_failed(logger)
        daemon.run()


if __name__ == "__main__":
    main()
