"""Safe nightly restart handshake for detector-1 via shared runtime-config files.

Containers never mount ``/var/run/docker.sock``. Instead, Dagster writes an
atomic reload request JSON into ``/runtime-config`` during the night
maintenance window (01:00–06:59 MSK), and a host ``systemd`` path unit executes
``docker restart investment-signals-pro-detector-1`` and writes the resulting
status JSON back for polling.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

_MSK = ZoneInfo("Europe/Moscow")
_FRAC_SECONDS_RE = re.compile(r"(\.\d{6})\d+")

DEFAULT_REQUEST_PATH = Path(
    os.getenv(
        "DETECTOR_RELOAD_REQUEST_PATH",
        "/runtime-config/detector-reload.request.json",
    )
)
DEFAULT_STATUS_PATH = Path(
    os.getenv(
        "DETECTOR_RELOAD_STATUS_PATH",
        "/runtime-config/detector-reload.status.json",
    )
)
DEFAULT_CODE_ROOT = Path(
    os.getenv(
        "DETECTOR_RELOAD_CODE_ROOT",
        "/opt/venv/lib/python3.14/site-packages/tinvest_signal_engine",
    )
)


def is_night_maintenance_window_msk(now_utc: datetime | None = None) -> bool:
    """Return True when Moscow time is within the 01:00–06:59 maintenance window."""
    dt = now_utc if now_utc is not None else datetime.now(UTC)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    hour = dt.astimezone(_MSK).hour
    return 1 <= hour <= 6


def latest_code_mtime(code_root: Path) -> float:
    """Return the latest modification timestamp across Python sources under ``code_root``."""
    if not code_root.exists():
        return 0.0
    newest = 0.0
    for path in code_root.rglob("*.py"):
        if "__pycache__" in path.parts:
            continue
        try:
            mtime = path.stat().st_mtime
        except OSError as exc:
            logger.debug("Skipping unreadable file %s during mtime scan: %s", path, exc)
            continue
        newest = max(newest, mtime)
    return newest


def _parse_iso_ts(raw: object) -> float | None:
    """Parse an ISO-8601 timestamp (including Docker nanosecond precision and trailing Z)."""
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    normalized = _FRAC_SECONDS_RE.sub(r"\1", text)
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError as exc:
        logger.debug("Failed to parse ISO timestamp %r: %s", raw, exc)
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.timestamp()


def _read_json_file(path: Path) -> dict[str, Any]:
    """Read a JSON object file, returning an empty dict if missing or malformed."""
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.debug("Failed to read JSON file %s: %s", path, exc)
        return {}
    return data if isinstance(data, dict) else {}


def _atomic_write_json(path: Path, payload: dict[str, object]) -> None:
    """Atomically write a JSON object via sibling temp file + ``os.replace``."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    tmp_path.replace(path)


def request_detector_reload(
    *,
    reason: str = "nightly_schedule",
    force: bool = False,
    wait_seconds: float = 60.0,
    poll_interval: float = 1.0,
    now_utc: datetime | None = None,
    request_path: Path | None = None,
    status_path: Path | None = None,
    code_root: Path | None = None,
) -> dict[str, object]:
    """Request a host-managed restart of ``detector-1`` when live code is newer.

    Outside the 01:00–06:59 MSK window the call is a no-op unless ``force=True``.
    """
    now = now_utc if now_utc is not None else datetime.now(UTC)
    if now.tzinfo is None:
        now = now.replace(tzinfo=UTC)

    if not force and not is_night_maintenance_window_msk(now):
        return {
            "ok": True,
            "status": "skipped_trading_hours",
            "restarted": False,
            "reason": reason,
            "checked_at": now.isoformat(),
        }

    req_path = request_path if request_path is not None else DEFAULT_REQUEST_PATH
    stat_path = status_path if status_path is not None else DEFAULT_STATUS_PATH
    root = code_root if code_root is not None else DEFAULT_CODE_ROOT

    code_mtime = latest_code_mtime(root)
    prev_status = _read_json_file(stat_path)
    started_raw = prev_status.get("detector_started_at")
    started_ts = _parse_iso_ts(started_raw)

    if not force and started_ts is not None and code_mtime > 0 and code_mtime <= started_ts + 1.0:
        return {
            "ok": True,
            "status": "up_to_date",
            "restarted": False,
            "reason": reason,
            "detector_started_at": started_raw,
            "latest_code_mtime": code_mtime,
            "checked_at": now.isoformat(),
        }

    request_id = uuid.uuid4().hex
    payload: dict[str, object] = {
        "request_id": request_id,
        "requested_at": now.isoformat(),
        "reason": reason,
        "force": force,
        "latest_code_mtime": code_mtime,
    }
    _atomic_write_json(req_path, payload)

    deadline = time.monotonic() + max(0.0, wait_seconds)
    interval = max(0.05, poll_interval)
    while True:
        status = _read_json_file(stat_path)
        if status.get("request_id") == request_id:
            if status.get("ok") is True:
                return {
                    **status,
                    "restarted": bool(status.get("restarted", status.get("status") == "restarted")),
                }
            raise RuntimeError(
                "Detector reload failed: "
                f"{status.get('status') or 'unknown'} ({status.get('error') or 'no details'})"
            )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(
                f"Timed out waiting {wait_seconds:.1f}s for detector reload response "
                f"(request_id={request_id})"
            )
        time.sleep(min(interval, remaining))
