"""
nas_webhook_server.py
=====================
Receives push notifications from cf_webhook_worker.js and writes them to
pending_queue.jsonl, which nas_sync_daemon.py drains on every poll tick.

Security
--------
  • HMAC-SHA256 signature validation on every request.
  • Timestamp check (5-min window) to prevent replay attacks.
  • Rate limiting: 60 requests/minute per IP.

Run
---
  python nas_webhook_server.py

  Or as an NSSM Windows service (see SETUP.md).
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import sys
import threading
import time
from collections import defaultdict
from functools import wraps
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from flask import Flask, abort, jsonify, request

load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────
WEBHOOK_SECRET: str         = os.getenv("WEBHOOK_SECRET", "")
PENDING_QUEUE_PATH: str     = os.getenv("PENDING_QUEUE_PATH", r"C:\ProgramData\R2NasSync\pending_queue.jsonl")
NAS_WEBHOOK_PORT: int       = int(os.getenv("NAS_WEBHOOK_PORT", "8765"))
WEBHOOK_MAX_AGE: int        = int(os.getenv("WEBHOOK_MAX_AGE_SECONDS", "300"))
R2_WATCH_PREFIX: str        = os.getenv("R2_WATCH_PREFIX", "datasets/")
R2_SUFFIX_FILTER: str       = os.getenv("R2_SUFFIX_FILTER", ".zip").lower()
ALLOWED_IPS: list[str]      = [ip.strip() for ip in os.getenv("ALLOWED_IPS", "").split(",") if ip.strip()]

RATE_LIMIT_REQUESTS = 60
RATE_LIMIT_WINDOW   = 60  # seconds

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("webhook_server")

# ── Flask App ─────────────────────────────────────────────────────────────────
app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 64 * 1024  # 64 KB

# ── Pending queue writer ──────────────────────────────────────────────────────
_queue_lock = threading.Lock()


def _append_pending_job(file_key: str, etag: str = "") -> None:
    """Append one JSON line to the pending queue file. Created if missing."""
    queue_path = Path(PENDING_QUEUE_PATH)
    queue_path.parent.mkdir(parents=True, exist_ok=True)

    job = json.dumps({"file_key": file_key, "etag": etag, "created_at": time.time()})
    with _queue_lock:
        with open(queue_path, "a", encoding="utf-8") as f:
            f.write(job + "\n")

    log.info("Queued job: %s", file_key)


# ── Rate limiter ──────────────────────────────────────────────────────────────
_rate_store: dict[str, list[float]] = defaultdict(list)
_rate_lock = threading.Lock()


def _is_rate_limited(ip: str) -> bool:
    now = time.time()
    with _rate_lock:
        _rate_store[ip] = [t for t in _rate_store[ip] if now - t < RATE_LIMIT_WINDOW]
        if len(_rate_store[ip]) >= RATE_LIMIT_REQUESTS:
            return True
        _rate_store[ip].append(now)
    return False


# ── HMAC auth decorator ───────────────────────────────────────────────────────
def require_hmac(f):  # type: ignore[no-untyped-def]
    @wraps(f)
    def decorated(*args: Any, **kwargs: Any) -> Any:
        if not WEBHOOK_SECRET:
            log.critical("WEBHOOK_SECRET not set — rejecting all requests")
            abort(500, "Server misconfiguration")

        # IP allowlist
        client_ip = request.headers.get("CF-Connecting-IP") or request.remote_addr or ""
        if ALLOWED_IPS and client_ip not in ALLOWED_IPS:
            log.warning("IP not in allowlist: %s", client_ip)
            abort(403, "IP not allowed")

        # Rate limit
        if _is_rate_limited(client_ip):
            log.warning("Rate limit exceeded: %s", client_ip)
            abort(429, "Rate limit exceeded")

        # Timestamp (replay prevention)
        ts_header = request.headers.get("X-Timestamp", "")
        if not ts_header:
            abort(401, "Missing X-Timestamp")
        try:
            ts = int(ts_header)
        except ValueError:
            abort(401, "Invalid timestamp")
        if abs(time.time() - ts) > WEBHOOK_MAX_AGE:
            log.warning("Stale request (age=%ds) from %s", int(abs(time.time() - ts)), client_ip)
            abort(401, "Request too old")

        # HMAC-SHA256
        sig_header = request.headers.get("X-Signature", "")
        if not sig_header.startswith("hmac-sha256="):
            abort(401, "Missing X-Signature")
        provided_sig = sig_header.removeprefix("hmac-sha256=")
        raw_body = request.get_data()
        expected_sig = hmac.new(
            WEBHOOK_SECRET.encode(),
            f"{ts_header}:".encode() + raw_body,
            hashlib.sha256,
        ).hexdigest()
        if not hmac.compare_digest(provided_sig, expected_sig):
            log.warning("HMAC mismatch from %s", client_ip)
            abort(401, "Invalid signature")

        request.environ["_raw_body"] = raw_body
        return f(*args, **kwargs)

    return decorated


# ── Routes ────────────────────────────────────────────────────────────────────

@app.route("/health", methods=["GET"])
def health() -> Any:
    queue_ok = Path(PENDING_QUEUE_PATH).parent.exists()
    return jsonify({
        "status": "ok" if queue_ok else "degraded",
        "queue_file": PENDING_QUEUE_PATH,
        "timestamp": time.time(),
    }), 200 if queue_ok else 503


@app.route("/webhook", methods=["POST"])
@require_hmac
def webhook() -> Any:
    try:
        raw_body: bytes = request.environ.get("_raw_body", request.get_data())
        event: dict = json.loads(raw_body)
    except (json.JSONDecodeError, ValueError):
        abort(400, "Invalid JSON")

    action: str   = event.get("action", "")
    obj: dict     = event.get("object", {})
    file_key: str = obj.get("key", "")
    etag: str     = obj.get("eTag", "").strip('"')

    if action not in ("PutObject", "CopyObject", "CompleteMultipartUpload"):
        return jsonify({"status": "ignored", "reason": "irrelevant action"}), 200

    if not file_key:
        abort(400, "Missing object.key")

    if not file_key.startswith(R2_WATCH_PREFIX):
        return jsonify({"status": "ignored", "reason": "prefix mismatch"}), 200

    if not file_key.lower().endswith(R2_SUFFIX_FILTER):
        return jsonify({"status": "ignored", "reason": "suffix mismatch"}), 200

    try:
        _append_pending_job(file_key, etag)
    except Exception as exc:  # noqa: BLE001
        log.exception("Failed to write pending job: %s", exc)
        abort(500, "Queue write failed")

    return jsonify({"status": "queued", "key": file_key}), 200


# ── Error handlers ────────────────────────────────────────────────────────────

@app.errorhandler(400)
@app.errorhandler(401)
@app.errorhandler(403)
@app.errorhandler(429)
@app.errorhandler(500)
@app.errorhandler(503)
def handle_error(exc: Any) -> Any:
    code = exc.code if hasattr(exc, "code") else 500
    desc = exc.description if hasattr(exc, "description") else str(exc)
    return jsonify({"error": desc}), code


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    if not WEBHOOK_SECRET:
        log.critical(
            "WEBHOOK_SECRET not set. "
            "Generate: python -c \"import secrets; print(secrets.token_hex(32))\""
        )
        sys.exit(1)

    Path(PENDING_QUEUE_PATH).parent.mkdir(parents=True, exist_ok=True)
    log.info("Starting webhook server on 0.0.0.0:%d", NAS_WEBHOOK_PORT)

    if sys.platform == "win32":
        try:
            from waitress import serve  # type: ignore[import]
        except ImportError:
            log.critical("waitress not installed. Run: pip install waitress")
            sys.exit(1)
        log.info("WSGI: waitress (4 threads)")
        serve(app, host="0.0.0.0", port=NAS_WEBHOOK_PORT, threads=4)
    else:
        app.run(host="0.0.0.0", port=NAS_WEBHOOK_PORT, threaded=True, debug=False)
