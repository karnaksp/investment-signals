#!/usr/bin/env python3
"""Host-level health watchdog sending Telegram DM alerts via existing project bots.

Pure Python 3 standard library. Designed to run under a systemd timer every 2 minutes
with zero changes to application containers or runtime secrets.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
import html
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener, urlopen
from zoneinfo import ZoneInfo

MSK_TZ = ZoneInfo("Europe/Moscow")

DEFAULT_STATE_FILE = "/var/lib/host-health-watchdog/state.json"
DEFAULT_CONSECUTIVE_THRESHOLD = 2
DEFAULT_REMINDER_SECONDS = 7200
DEFAULT_SEEN_EVENT_LIMIT = 500
DEFAULT_DISK_MAX_PCT = 90.0
DEFAULT_MIN_MEM_AVAILABLE_MB = 200.0
DEFAULT_CRASHLOOP_RESTART_DELTA = 2
DEFAULT_OUTBOX_STUCK_MINUTES = 10
DEFAULT_OUTBOX_ERROR_LOOKBACK_MINUTES = 30
DEFAULT_SIGNAL_STALL_MINUTES = 45
DEFAULT_SIGNAL_ACTIVE_DAY_MIN = 20
DEFAULT_LOAD5_MAX_PER_CPU = 2.5
DEFAULT_DETECTOR_LOG_WINDOW_MINUTES = 15
DEFAULT_DETECTOR_FAST_FORWARD_THRESHOLD = 3
DEFAULT_DETECTOR_ROLLBACK_THRESHOLD = 3
DEFAULT_INGESTOR_RECONNECT_THRESHOLD = 3
DEFAULT_INGESTOR_CANDLE_FLOOD_THRESHOLD = 3000
DEFAULT_PROCESSED_EVENTS_MAX_MB = 5120.0
DEFAULT_OBSERVATION_OUTBOX_MAX_MB = 2560.0
DEFAULT_OBSERVATION_BACKLOG_THRESHOLD = 1000
DEFAULT_OUTCOME_QUEUE_OVERDUE_MINUTES = 30
DEFAULT_OUTCOME_QUEUE_DUE_THRESHOLD = 50
DEFAULT_OUTCOME_QUEUE_STALE_48H_THRESHOLD = 25
DEFAULT_OUTCOME_EV_UNAVAIL_THRESHOLD = 50

POLICY_DROP_ERROR_CODES: frozenset[str] = frozenset(
    {
        "notional_below_delivery_threshold",
        "detector_muted_in_cockpit",
        "config_shadow_override",
        "us_session_unlinked_instrument",
        "us_market_holiday_blocked",
        "thin_session_structural_blocked",
        "short_not_available_in_tinvest",
    }
)
POLICY_DROP_PREFIXES: tuple[str, ...] = ("pre_entry_", "shadow_")

_TOKEN_RE = re.compile(r"bot\d+:[A-Za-z0-9_-]+")
_DAGSTER_FAIL_RE = re.compile(
    r"dagster\s*-\s*ERROR\s*-\s*([A-Za-z0-9_.-]+)\s*-\s*([0-9a-f-]{8,36})\s*-.*RUN_FAILURE"
)
_DETECTOR_FF_RE = re.compile(
    r"Fast-forwarded stale partition\s+\S+:(\d+)\s+\(lag\s+([0-9.]+)s"
)
_DETECTOR_ROLLBACK_RE = re.compile(
    r"cold-reset after processing rollback|batch rewind failed|Could not rewind failed detector batch"
)
_INGESTOR_RECONNECT_RE = re.compile(
    r"Starting raw ingestor|forcing broker stream reconnect"
)
_INGESTOR_CANDLE_FLOOD_RE = re.compile(r"Recovered\s+(\d+)\s+minute candles")


@dataclass(frozen=True)
class LevelIssue:
    key: str
    summary: str
    immediate: bool = False


@dataclass(frozen=True)
class EventIssue:
    event_id: str
    summary: str


@dataclass(frozen=True)
class Notification:
    kind: str  # "alert" | "reminder" | "recovery" | "event"
    text_html: str
    incident_keys: tuple[str, ...] = ()
    event_ids: tuple[str, ...] = ()


def redact_secrets(text: str) -> str:
    return _TOKEN_RE.sub("bot<REDACTED>", text)


def is_policy_drop_error(code: str | None) -> bool:
    if not code:
        return False
    normalized = code.strip().lower()
    if normalized in POLICY_DROP_ERROR_CODES:
        return True
    return normalized.startswith(POLICY_DROP_PREFIXES)


def format_duration(seconds: float) -> str:
    total = max(0, int(round(seconds)))
    if total < 60:
        return f"{total} с"
    minutes, rem_s = divmod(total, 60)
    if minutes < 60:
        return f"{minutes} мин {rem_s} с" if rem_s else f"{minutes} мин"
    hours, rem_m = divmod(minutes, 60)
    if hours < 24:
        return f"{hours} ч {rem_m} мин" if rem_m else f"{hours} ч"
    days, rem_h = divmod(hours, 24)
    return f"{days} д {rem_h} ч" if rem_h else f"{days} д"


def parse_env_file(path: str) -> dict[str, str]:
    values: dict[str, str] = {}
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            if key.startswith("export "):
                key = key[len("export ") :].strip()
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
                value = value[1:-1]
            values[key] = value
    return values


def read_bot_token(cfg: dict[str, Any]) -> str:
    token_file = str(cfg.get("telegram_token_file") or "").strip()
    if token_file:
        token = Path(token_file).read_text(encoding="utf-8").strip()
        if not token:
            raise ValueError(f"Empty telegram_token_file: {token_file}")
        return token

    env_file = str(cfg.get("telegram_env_file") or "").strip()
    env_key = str(cfg.get("telegram_token_env_key") or "TELEGRAM_BOT_TOKEN").strip()
    if env_file:
        env_map = parse_env_file(env_file)
        token = env_map.get(env_key, "").strip()
        if not token:
            raise ValueError(f"Missing {env_key} in {env_file}")
        return token

    raise ValueError("Config must specify telegram_token_file or telegram_env_file")


def read_proxy_url(cfg: dict[str, Any]) -> str | None:
    env_file = str(cfg.get("telegram_env_file") or "").strip()
    proxy_keys = cfg.get("telegram_proxy_env_keys") or ("HTTPS_PROXY", "HTTP_PROXY")
    if not env_file:
        return None
    env_map = parse_env_file(env_file)
    for key in proxy_keys:
        val = env_map.get(str(key), "").strip()
        if val:
            return val
    return None


def send_telegram_dm(
    token: str,
    chat_id: int | str,
    text_html: str,
    *,
    proxy_url: str | None = None,
    timeout: int = 15,
) -> tuple[bool, str]:
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = json.dumps(
        {
            "chat_id": chat_id,
            "text": text_html,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        },
        ensure_ascii=False,
    ).encode("utf-8")
    req = Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
    try:
        if proxy_url:
            opener = build_opener(ProxyHandler({"https": proxy_url, "http": proxy_url}))
            resp_ctx = opener.open(req, timeout=timeout)
        else:
            resp_ctx = urlopen(req, timeout=timeout)
        with resp_ctx as resp:
            status = getattr(resp, "status", 200)
            body = json.loads(resp.read().decode("utf-8"))
        if status == 200 and body.get("ok") is True:
            return True, "ok"
        return False, redact_secrets(f"http={status} ok={body.get('ok')} desc={body.get('description')}")
    except HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            detail = ""
        return False, redact_secrets(f"HTTPError {exc.code}: {detail}")
    except (URLError, TimeoutError, OSError, ValueError) as exc:
        return False, redact_secrets(f"{type(exc).__name__}: {exc}")


def _run_cmd(
    cmd: list[str], *, input_text: str | None = None, timeout: int = 20
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        input=input_text,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def collect_docker_issues(
    containers: list[str],
    prev_restart_counts: dict[str, int],
    *,
    crashloop_delta: int = DEFAULT_CRASHLOOP_RESTART_DELTA,
) -> tuple[list[LevelIssue], dict[str, int]]:
    if not containers:
        return [], dict(prev_restart_counts)

    fmt = (
        "{{.Name}}\t{{.State.Status}}\t"
        "{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}\t"
        "{{.RestartCount}}\t{{.State.ExitCode}}"
    )
    proc = _run_cmd(["docker", "inspect", "--format", fmt, *containers], timeout=20)
    found: dict[str, tuple[str, str, int, str]] = {}
    for line in proc.stdout.splitlines():
        parts = line.strip().split("\t")
        if len(parts) < 5:
            continue
        name = parts[0].lstrip("/")
        try:
            restarts = int(parts[3])
        except ValueError:
            restarts = 0
        found[name] = (parts[1], parts[2], restarts, parts[4])

    issues: list[LevelIssue] = []
    new_counts: dict[str, int] = dict(prev_restart_counts)
    for name in containers:
        info = found.get(name)
        if info is None:
            issues.append(LevelIssue(key=f"container:{name}", summary=f"Контейнер {name} не найден"))
            continue
        status, health, restarts, exit_code = info
        if status != "running":
            issues.append(
                LevelIssue(
                    key=f"container:{name}",
                    summary=f"Контейнер {name}: status={status}, exit={exit_code}",
                )
            )
        elif health == "unhealthy":
            issues.append(
                LevelIssue(
                    key=f"container:{name}",
                    summary=f"Контейнер {name}: health=unhealthy",
                )
            )
        # Note: health == "starting" is treated as healthy warmup to avoid false alarms.

        if name in prev_restart_counts:
            delta = restarts - prev_restart_counts[name]
            if delta >= crashloop_delta:
                issues.append(
                    LevelIssue(
                        key=f"container:{name}:crashloop",
                        summary=f"Контейнер {name}: crash-loop (RestartCount +{delta}, всего {restarts})",
                        immediate=True,
                    )
                )
        new_counts[name] = restarts
    return issues, new_counts


def collect_systemd_issues(
    units: list[str],
    oneshot_units: list[str] | None = None,
) -> list[LevelIssue]:
    issues: list[LevelIssue] = []
    for unit in units:
        proc = _run_cmd(["systemctl", "show", "-p", "ActiveState,SubState,Result", unit], timeout=10)
        props: dict[str, str] = {}
        for line in proc.stdout.splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                props[k] = v.strip()
        active = props.get("ActiveState", "unknown")
        sub = props.get("SubState", "unknown")
        if active != "active":
            issues.append(
                LevelIssue(
                    key=f"systemd:{unit}",
                    summary=f"Юнит {unit}: {active}/{sub}",
                )
            )
        elif unit.endswith(".timer") and sub not in {"waiting", "running", "elapsed"}:
            issues.append(
                LevelIssue(
                    key=f"systemd:{unit}",
                    summary=f"Таймер {unit}: {active}/{sub}",
                )
            )

    for unit in oneshot_units or []:
        proc = _run_cmd(
            ["systemctl", "show", "-p", "ActiveState,Result,ExecMainStatus", unit], timeout=10
        )
        props = {}
        for line in proc.stdout.splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                props[k] = v.strip()
        active = props.get("ActiveState", "unknown")
        result = props.get("Result", "")
        exit_status = props.get("ExecMainStatus", "")
        if active != "activating" and result not in {"success", ""}:
            issues.append(
                LevelIssue(
                    key=f"systemd:{unit}",
                    summary=f"Oneshot {unit}: active={active}, result={result}, exit={exit_status}",
                )
            )
    return issues


def _read_mem_available_mb(meminfo_path: str = "/proc/meminfo") -> float | None:
    try:
        with open(meminfo_path, encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("MemAvailable:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        return int(parts[1]) / 1024.0
    except (OSError, ValueError):
        return None
    return None


def collect_resource_issues(
    *,
    disk_path: str = "/",
    disk_max_pct: float = DEFAULT_DISK_MAX_PCT,
    min_mem_available_mb: float = DEFAULT_MIN_MEM_AVAILABLE_MB,
    meminfo_path: str = "/proc/meminfo",
    load5_max_per_cpu: float = 0.0,
    loadavg_fn: Callable[[], tuple[float, float, float]] = os.getloadavg,
    cpu_count_fn: Callable[[], int | None] = os.cpu_count,
) -> list[LevelIssue]:
    issues: list[LevelIssue] = []
    usage = shutil.disk_usage(disk_path)
    if usage.total > 0:
        used_pct = (usage.used / usage.total) * 100.0
        if used_pct >= disk_max_pct:
            free_gb = usage.free / (1024**3)
            issues.append(
                LevelIssue(
                    key=f"disk:{disk_path}",
                    summary=f"Диск {disk_path} заполнен на {used_pct:.1f}% (свободно {free_gb:.1f} ГБ)",
                )
            )
    mem_mb = _read_mem_available_mb(meminfo_path)
    if mem_mb is not None and mem_mb < min_mem_available_mb:
        issues.append(
            LevelIssue(
                key="mem:available",
                summary=f"Мало свободной RAM: {mem_mb:.0f} МБ (порог {min_mem_available_mb:.0f} МБ)",
            )
        )
    if load5_max_per_cpu > 0:
        cpus = max(1, int(cpu_count_fn() or 1))
        load1, load5, load15 = loadavg_fn()
        limit = cpus * load5_max_per_cpu
        if load5 >= limit:
            issues.append(
                LevelIssue(
                    key="cpu:load_avg",
                    summary=(
                        f"Высокая нагрузка CPU: load {load1:.1f}/{load5:.1f}/{load15:.1f} "
                        f"на {cpus} vCPU (порог 5м: {limit:.1f})"
                    ),
                )
            )
    return issues


def parse_detector_log_issues(
    log_text: str,
    *,
    window_minutes: int = DEFAULT_DETECTOR_LOG_WINDOW_MINUTES,
    ff_threshold: int = DEFAULT_DETECTOR_FAST_FORWARD_THRESHOLD,
    rollback_threshold: int = DEFAULT_DETECTOR_ROLLBACK_THRESHOLD,
) -> list[LevelIssue]:
    issues: list[LevelIssue] = []
    ff_matches = _DETECTOR_FF_RE.findall(log_text)
    if len(ff_matches) >= ff_threshold:
        partitions = sorted({m[0] for m in ff_matches})
        max_lag = max(float(m[1]) for m in ff_matches)
        parts_str = ",".join(partitions)
        issues.append(
            LevelIssue(
                key="pipeline:detector_fast_forward",
                summary=(
                    f"Лаг detector-1: {len(ff_matches)} fast-forward за {window_minutes} мин "
                    f"(партиции {parts_str}, макс. лаг {max_lag:.1f} с)"
                ),
            )
        )
    rollback_count = len(_DETECTOR_ROLLBACK_RE.findall(log_text))
    if rollback_count >= rollback_threshold:
        issues.append(
            LevelIssue(
                key="pipeline:detector_rollbacks",
                summary=(
                    f"Откаты батчей detector-1: {rollback_count} за {window_minutes} мин "
                    "(проверь логи detector/Postgres)"
                ),
            )
        )
    return issues


def parse_ingestor_log_issues(
    log_text: str,
    *,
    window_minutes: int = DEFAULT_DETECTOR_LOG_WINDOW_MINUTES,
    reconnect_threshold: int = DEFAULT_INGESTOR_RECONNECT_THRESHOLD,
    candle_flood_threshold: int = DEFAULT_INGESTOR_CANDLE_FLOOD_THRESHOLD,
) -> list[LevelIssue]:
    issues: list[LevelIssue] = []
    reconnect_count = len(_INGESTOR_RECONNECT_RE.findall(log_text))
    if reconnect_count >= reconnect_threshold:
        issues.append(
            LevelIssue(
                key="pipeline:ingestor_reconnect_storm",
                summary=(
                    f"Шторм реконнектов ingestor-1: {reconnect_count} реконнектов "
                    f"за {window_minutes} мин"
                ),
            )
        )
    candle_counts = [int(m) for m in _INGESTOR_CANDLE_FLOOD_RE.findall(log_text)]
    if candle_counts:
        max_candles = max(candle_counts)
        if max_candles >= candle_flood_threshold:
            issues.append(
                LevelIssue(
                    key="pipeline:ingestor_candle_flood",
                    summary=(
                        f"Массовый backfill свечей ingestor-1: {max_candles} свечей "
                        f"за реконнект (порог {candle_flood_threshold})"
                    ),
                    immediate=True,
                )
            )
    return issues


def parse_outcome_worker_log_issues(
    log_text: str,
    *,
    window_minutes: int = DEFAULT_DETECTOR_LOG_WINDOW_MINUTES,
    ev_unavail_threshold: int = DEFAULT_OUTCOME_EV_UNAVAIL_THRESHOLD,
) -> list[LevelIssue]:
    count = log_text.count("EVIDENCE_VERSION_UNAVAILABLE")
    if count >= ev_unavail_threshold:
        return [
            LevelIssue(
                key="pipeline:outcome_evidence_unavailable",
                summary=(
                    f"outcome-worker-1 зациклен: {count} ошибок "
                    f"EVIDENCE_VERSION_UNAVAILABLE за {window_minutes} мин"
                ),
            )
        ]
    return []


def parse_dagster_run_failures(log_text: str, container: str) -> list[EventIssue]:
    events: list[EventIssue] = []
    seen: set[str] = set()
    for match in _DAGSTER_FAIL_RE.finditer(redact_secrets(log_text)):
        job_name, run_id = match.group(1), match.group(2)
        if run_id in seen:
            continue
        seen.add(run_id)
        events.append(
            EventIssue(
                event_id=f"dagster_fail:{run_id}",
                summary=f"Dagster {job_name}: RUN_FAILURE (run {run_id[:8]}, {container})",
            )
        )
    return events


def is_mid_session_msk(now_utc: datetime) -> bool:
    local = now_utc.astimezone(MSK_TZ)
    if local.weekday() >= 5:
        return False
    hm = (local.hour, local.minute)
    return (10, 30) <= hm <= (18, 35)


def collect_isp_pipeline_issues(
    cfg: dict[str, Any],
    now_utc: datetime,
) -> tuple[list[LevelIssue], list[EventIssue]]:
    pg_container = str(cfg.get("postgres_container") or "").strip()
    if not pg_container:
        return [], []

    level_issues: list[LevelIssue] = []
    event_issues: list[EventIssue] = []

    stuck_min = int(cfg.get("outbox_stuck_minutes") or DEFAULT_OUTBOX_STUCK_MINUTES)
    err_min = int(cfg.get("outbox_error_lookback_minutes") or DEFAULT_OUTBOX_ERROR_LOOKBACK_MINUTES)
    stall_min = int(cfg.get("signal_stall_minutes") or DEFAULT_SIGNAL_STALL_MINUTES)
    active_day_min = int(cfg.get("signal_active_day_min") or DEFAULT_SIGNAL_ACTIVE_DAY_MIN)
    pe_max_mb = float(cfg.get("processed_events_max_mb") or DEFAULT_PROCESSED_EVENTS_MAX_MB)
    obs_max_mb = float(cfg.get("observation_outbox_max_mb") or DEFAULT_OBSERVATION_OUTBOX_MAX_MB)
    obs_backlog_thr = int(
        cfg.get("observation_backlog_threshold") or DEFAULT_OBSERVATION_BACKLOG_THRESHOLD
    )
    outq_overdue_min = int(
        cfg.get("outcome_queue_overdue_minutes") or DEFAULT_OUTCOME_QUEUE_OVERDUE_MINUTES
    )
    outq_due_thr = int(
        cfg.get("outcome_queue_due_threshold") or DEFAULT_OUTCOME_QUEUE_DUE_THRESHOLD
    )
    outq_stale_thr = int(
        cfg.get("outcome_queue_stale_48h_threshold") or DEFAULT_OUTCOME_QUEUE_STALE_48H_THRESHOLD
    )

    sql = f"""
SELECT 'STUCK', count(*)::text, COALESCE(to_char(min(created_at) AT TIME ZONE 'Europe/Moscow', 'HH24:MI'), ''), '', ''
FROM delivery_outbox
WHERE status IN ('pending', 'delivering')
  AND created_at <= now() - interval '{stuck_min} minutes';

SELECT 'ERR', outbox_id::text, COALESCE(last_error_code, ''), COALESCE(payload_json->>'ticker', ''),
       COALESCE(payload_json->>'signal_type', '') || '@' || to_char(created_at AT TIME ZONE 'Europe/Moscow', 'HH24:MI')
FROM delivery_outbox
WHERE status IN ('failed', 'dead_letter')
  AND created_at >= now() - interval '{err_min} minutes'
ORDER BY created_at DESC
LIMIT 50;

SELECT 'SIG',
       count(*) FILTER (
           WHERE detected_at >= (date_trunc('day', now() AT TIME ZONE 'Europe/Moscow') + interval '7 hours') AT TIME ZONE 'Europe/Moscow'
       )::text,
       count(*) FILTER (
           WHERE detected_at >= now() - interval '{stall_min} minutes'
       )::text,
       '', ''
FROM market_signals
WHERE detected_at >= now() - interval '24 hours';

SELECT 'PGSIZE', relname,
       round(pg_total_relation_size(relid) / 1048576.0, 1)::text,
       round(pg_indexes_size(relid) / 1048576.0, 1)::text, ''
FROM pg_stat_user_tables
WHERE relname IN ('processed_events', 'detector_observation_outbox');

SELECT 'OBSBK', count(*)::text, '', '', ''
FROM detector_observation_outbox
WHERE status IN ('pending', 'failed')
  AND created_at < now() - interval '30 minutes';

SELECT 'OUTQ',
       count(*) FILTER (WHERE eligible_at <= now() - interval '{outq_overdue_min} minutes')::text,
       count(*) FILTER (WHERE eligible_at <= now() AND enqueued_at < now() - interval '48 hours')::text,
       count(*) FILTER (WHERE eligible_at <= now())::text,
       ''
FROM signal_outcome_work_queue;
"""
    proc = _run_cmd(
        [
            "docker",
            "exec",
            "-i",
            pg_container,
            "sh",
            "-c",
            'psql -AtF "\t" -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
        ],
        input_text=sql,
        timeout=20,
    )
    if proc.returncode != 0:
        err_preview = redact_secrets((proc.stderr or proc.stdout).strip())[:180]
        level_issues.append(
            LevelIssue(
                key="pipeline:postgres_query",
                summary=f"Ошибка проверки Postgres ({pg_container}): {err_preview or proc.returncode}",
            )
        )
    else:
        for raw_line in proc.stdout.splitlines():
            parts = raw_line.split("\t")
            if len(parts) < 5:
                continue
            tag = parts[0]
            if tag == "STUCK":
                try:
                    stuck_cnt = int(parts[1])
                except ValueError:
                    continue
                if stuck_cnt > 0:
                    oldest = parts[2] or "?"
                    level_issues.append(
                        LevelIssue(
                            key="pipeline:outbox_stuck",
                            summary=f"Застряла очередь delivery_outbox: {stuck_cnt} шт. старше {stuck_min} мин (старейшее {oldest} МСК)",
                        )
                    )
            elif tag == "ERR":
                outbox_id, err_code, ticker, type_at = parts[1], parts[2], parts[3], parts[4]
                if is_policy_drop_error(err_code):
                    continue
                sig_type, _, hm = type_at.partition("@")
                label = f"{ticker} {sig_type}".strip() or "signal"
                event_issues.append(
                    EventIssue(
                        event_id=f"outbox_err:{outbox_id}",
                        summary=f"Сбой отправки ({err_code or 'unknown'}): {label} ({hm} МСК)",
                    )
                )
            elif tag == "SIG" and is_mid_session_msk(now_utc):
                try:
                    today_cnt = int(parts[1])
                    recent_cnt = int(parts[2])
                except ValueError:
                    continue
                if today_cnt >= active_day_min and recent_cnt == 0:
                    level_issues.append(
                        LevelIssue(
                            key="pipeline:signal_stall",
                            summary=(
                                f"Нет новых сигналов в market_signals за {stall_min} мин "
                                f"(сегодня с 07:00 МСК уже было {today_cnt})"
                            ),
                        )
                    )
            elif tag == "PGSIZE":
                relname = parts[1]
                try:
                    total_mb = float(parts[2])
                    idx_mb = float(parts[3])
                except ValueError:
                    continue
                if relname == "processed_events" and total_mb >= pe_max_mb:
                    level_issues.append(
                        LevelIssue(
                            key="pipeline:pg_processed_events_bloat",
                            summary=(
                                f"Разрослась таблица processed_events: {total_mb:.0f} МБ "
                                f"(индексы {idx_mb:.0f} МБ, порог {pe_max_mb:.0f} МБ)"
                            ),
                        )
                    )
                elif relname == "detector_observation_outbox" and total_mb >= obs_max_mb:
                    level_issues.append(
                        LevelIssue(
                            key="pipeline:pg_observation_outbox_bloat",
                            summary=(
                                f"Разрослась таблица detector_observation_outbox: {total_mb:.0f} МБ "
                                f"(индексы {idx_mb:.0f} МБ, порог {obs_max_mb:.0f} МБ)"
                            ),
                        )
                    )
            elif tag == "OBSBK":
                try:
                    obs_cnt = int(parts[1])
                except ValueError:
                    continue
                if obs_cnt >= obs_backlog_thr:
                    level_issues.append(
                        LevelIssue(
                            key="pipeline:observation_outbox_backlog",
                            summary=(
                                "Застряла выгрузка наблюдений (detector_observation_outbox): "
                                f"{obs_cnt} записей pending/failed старше 30 мин"
                            ),
                        )
                    )
            elif tag == "OUTQ":
                try:
                    overdue_cnt = int(parts[1])
                    stale_48h = int(parts[2])
                    total_due = int(parts[3]) if len(parts) > 3 and parts[3] else None
                except ValueError:
                    continue
                if overdue_cnt >= outq_due_thr or stale_48h >= outq_stale_thr:
                    summary = (
                        "Очередь signal_outcome_work_queue разрослась: "
                        f"просрочено >{outq_overdue_min} мин: {overdue_cnt} "
                        f"(всего к обработке: {total_due}, старше 48 ч: {stale_48h})"
                        if total_due is not None
                        else (
                            "Очередь signal_outcome_work_queue разрослась: "
                            f"к обработке {overdue_cnt} (старше 48 ч: {stale_48h})"
                        )
                    )
                    level_issues.append(
                        LevelIssue(
                            key="pipeline:outcome_queue_backlog",
                            summary=summary,
                        )
                    )

    for container in cfg.get("dagster_log_containers") or []:
        log_proc = _run_cmd(["docker", "logs", "--since=15m", str(container)], timeout=20)
        combined = f"{log_proc.stdout}\n{log_proc.stderr}"
        event_issues.extend(parse_dagster_run_failures(combined, str(container)))

    log_window_min = int(
        cfg.get("detector_log_window_minutes") or DEFAULT_DETECTOR_LOG_WINDOW_MINUTES
    )
    detector_container = str(cfg.get("detector_log_container") or "").strip()
    if detector_container:
        log_proc = _run_cmd(
            ["docker", "logs", f"--since={log_window_min}m", detector_container],
            timeout=10,
        )
        combined = f"{log_proc.stdout}\n{log_proc.stderr}"
        level_issues.extend(
            parse_detector_log_issues(
                combined,
                window_minutes=log_window_min,
                ff_threshold=int(
                    cfg.get("detector_fast_forward_threshold")
                    or DEFAULT_DETECTOR_FAST_FORWARD_THRESHOLD
                ),
                rollback_threshold=int(
                    cfg.get("detector_rollback_threshold")
                    or DEFAULT_DETECTOR_ROLLBACK_THRESHOLD
                ),
            )
        )

    ingestor_container = str(cfg.get("ingestor_log_container") or "").strip()
    if ingestor_container:
        log_proc = _run_cmd(
            ["docker", "logs", f"--since={log_window_min}m", ingestor_container],
            timeout=10,
        )
        combined = f"{log_proc.stdout}\n{log_proc.stderr}"
        level_issues.extend(
            parse_ingestor_log_issues(
                combined,
                window_minutes=log_window_min,
                reconnect_threshold=int(
                    cfg.get("ingestor_reconnect_threshold")
                    or DEFAULT_INGESTOR_RECONNECT_THRESHOLD
                ),
                candle_flood_threshold=int(
                    cfg.get("ingestor_candle_flood_threshold")
                    or DEFAULT_INGESTOR_CANDLE_FLOOD_THRESHOLD
                ),
            )
        )

    outcome_container = str(cfg.get("outcome_worker_log_container") or "").strip()
    if outcome_container:
        log_proc = _run_cmd(
            ["docker", "logs", f"--since={log_window_min}m", outcome_container],
            timeout=10,
        )
        combined = f"{log_proc.stdout}\n{log_proc.stderr}"
        level_issues.extend(
            parse_outcome_worker_log_issues(
                combined,
                window_minutes=log_window_min,
                ev_unavail_threshold=int(
                    cfg.get("outcome_ev_unavail_threshold")
                    or DEFAULT_OUTCOME_EV_UNAVAIL_THRESHOLD
                ),
            )
        )

    return level_issues, event_issues


def _fmt_issue_lines(items: list[str]) -> str:
    return "\n".join(f"• {html.escape(redact_secrets(line))}" for line in items)


def evaluate_and_transition(
    state: dict[str, Any],
    level_issues: list[LevelIssue],
    event_issues: list[EventIssue],
    *,
    now_ts: float,
    host_label: str,
    consecutive_threshold: int = DEFAULT_CONSECUTIVE_THRESHOLD,
    reminder_seconds: int = DEFAULT_REMINDER_SECONDS,
    seen_event_limit: int = DEFAULT_SEEN_EVENT_LIMIT,
    restart_counts: dict[str, int] | None = None,
) -> tuple[dict[str, Any], list[Notification]]:
    initialized = bool(state.get("initialized", False))
    prev_streaks = {str(k): int(v) for k, v in (state.get("streaks") or {}).items()}
    prev_active: dict[str, dict[str, Any]] = {
        str(k): dict(v) for k, v in (state.get("active_incidents") or {}).items()
    }
    prev_seen: list[str] = [str(x) for x in (state.get("seen_events") or [])]
    seen_set = set(prev_seen)
    prev_recent_events: list[dict[str, Any]] = [
        dict(x) for x in (state.get("recent_events") or []) if isinstance(x, dict)
    ]

    current_by_key = {issue.key: issue for issue in level_issues}
    new_streaks: dict[str, int] = {}
    new_active: dict[str, dict[str, Any]] = {}
    notifications: list[Notification] = []

    newly_opened: list[tuple[str, str]] = []
    due_reminders: list[tuple[str, str, float]] = []
    recovered: list[tuple[str, str, float]] = []

    for key, issue in sorted(current_by_key.items()):
        streak = prev_streaks.get(key, 0) + 1
        new_streaks[key] = streak
        threshold_met = issue.immediate or streak >= consecutive_threshold

        if key in prev_active:
            entry = dict(prev_active[key])
            entry["summary"] = issue.summary
            last_notified = float(entry.get("last_notified") or 0.0)
            started_at = float(entry.get("started_at") or now_ts)
            if now_ts - last_notified >= reminder_seconds:
                entry["last_notified"] = now_ts
                due_reminders.append((key, issue.summary, now_ts - started_at))
            new_active[key] = entry
        elif threshold_met:
            new_active[key] = {
                "summary": issue.summary,
                "started_at": now_ts,
                "last_notified": now_ts,
            }
            newly_opened.append((key, issue.summary))

    for key, entry in sorted(prev_active.items()):
        if key not in current_by_key:
            started_at = float(entry.get("started_at") or now_ts)
            recovered.append((key, str(entry.get("summary") or key), now_ts - started_at))

    if newly_opened:
        # Include any already-active items for full context, while triggering immediately for new ones.
        existing_lines = [
            f"{entry['summary']} (длится {format_duration(now_ts - float(entry.get('started_at') or now_ts))})"
            for k, entry in sorted(new_active.items())
            if k not in {nk for nk, _ in newly_opened}
        ]
        lines = [summary for _, summary in newly_opened] + existing_lines
        msg = f"🚨 <b>[{html.escape(host_label)}] Проблема с сервисами</b>\n{_fmt_issue_lines(lines)}"
        notifications.append(
            Notification(
                kind="alert",
                text_html=msg,
                incident_keys=tuple(k for k, _ in newly_opened),
            )
        )
    elif due_reminders:
        lines = [
            f"{summary} (длится {format_duration(dur)})"
            for _, summary, dur in due_reminders
        ]
        msg = (
            f"⏰ <b>[{html.escape(host_label)}] Напоминание о проблеме</b>\n"
            f"{_fmt_issue_lines(lines)}"
        )
        notifications.append(
            Notification(
                kind="reminder",
                text_html=msg,
                incident_keys=tuple(k for k, _, _ in due_reminders),
            )
        )

    if recovered:
        lines = [
            f"{summary} (было {format_duration(dur)})" for _, summary, dur in recovered
        ]
        msg = f"✅ <b>[{html.escape(host_label)}] Восстановлено</b>\n{_fmt_issue_lines(lines)}"
        notifications.append(
            Notification(
                kind="recovery",
                text_html=msg,
                incident_keys=tuple(k for k, _, _ in recovered),
            )
        )

    new_seen = list(prev_seen)
    new_recent_events = list(prev_recent_events)
    if not initialized:
        # Seed existing event IDs silently on first boot to avoid retroactive alert spam.
        for ev in event_issues:
            if ev.event_id not in seen_set:
                new_seen.append(ev.event_id)
                seen_set.add(ev.event_id)
    else:
        fresh_events: list[EventIssue] = []
        for ev in event_issues:
            if ev.event_id not in seen_set:
                fresh_events.append(ev)
                new_seen.append(ev.event_id)
                seen_set.add(ev.event_id)
                new_recent_events.append(
                    {
                        "event_id": ev.event_id,
                        "summary": ev.summary,
                        "detected_at": now_ts,
                    }
                )
        if fresh_events:
            msg = (
                f"⚠️ <b>[{html.escape(host_label)}] Сбой доставки/задачи</b>\n"
                f"{_fmt_issue_lines([ev.summary for ev in fresh_events])}"
            )
            notifications.append(
                Notification(
                    kind="event",
                    text_html=msg,
                    event_ids=tuple(ev.event_id for ev in fresh_events),
                )
            )

    if len(new_seen) > seen_event_limit:
        new_seen = new_seen[-seen_event_limit:]
    if len(new_recent_events) > 30:
        new_recent_events = new_recent_events[-30:]

    next_state: dict[str, Any] = {
        "initialized": True,
        "last_checked_at": datetime.fromtimestamp(now_ts, tz=UTC).isoformat(),
        "streaks": new_streaks,
        "active_incidents": new_active,
        "restart_counts": dict(
            restart_counts if restart_counts is not None else (state.get("restart_counts") or {})
        ),
        "seen_events": new_seen,
        "recent_events": new_recent_events,
    }
    return next_state, notifications


def apply_delivery_failures(
    prev_state: dict[str, Any],
    next_state: dict[str, Any],
    failed_notifications: list[Notification],
) -> dict[str, Any]:
    """Revert notification markers for any Telegram DM that failed to deliver so it retries."""
    if not failed_notifications:
        return next_state
    adjusted = json.loads(json.dumps(next_state))
    prev_active = prev_state.get("active_incidents") or {}
    active = adjusted.get("active_incidents") or {}
    failed_events: set[str] = set()
    for note in failed_notifications:
        if note.kind in {"alert", "reminder"}:
            for key in note.incident_keys:
                if key in prev_active:
                    active[key] = dict(prev_active[key])
                elif key in active:
                    active[key]["last_notified"] = 0.0
        elif note.kind == "recovery":
            for key in note.incident_keys:
                if key in prev_active and key not in active:
                    active[key] = dict(prev_active[key])
        elif note.kind == "event":
            failed_events.update(note.event_ids)
    if failed_events:
        adjusted["seen_events"] = [
            eid for eid in (adjusted.get("seen_events") or []) if eid not in failed_events
        ]
    adjusted["active_incidents"] = active
    return adjusted


def load_state(path: str) -> dict[str, Any]:
    p = Path(path)
    if not p.is_file():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def save_state(path: str, state: dict[str, Any]) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.chmod(tmp, 0o600)
    tmp.replace(p)


def collect_all(
    cfg: dict[str, Any],
    state: dict[str, Any],
    now_utc: datetime,
) -> tuple[list[LevelIssue], list[EventIssue], dict[str, int]]:
    prev_restarts = {str(k): int(v) for k, v in (state.get("restart_counts") or {}).items()}
    docker_issues, new_restarts = collect_docker_issues(
        list(cfg.get("docker_containers") or []),
        prev_restarts,
        crashloop_delta=int(cfg.get("crashloop_restart_delta") or DEFAULT_CRASHLOOP_RESTART_DELTA),
    )
    systemd_issues = collect_systemd_issues(
        list(cfg.get("systemd_units") or []),
        list(cfg.get("systemd_oneshot_units") or []),
    )
    resource_issues = collect_resource_issues(
        disk_path=str(cfg.get("disk_path") or "/"),
        disk_max_pct=float(cfg.get("disk_max_pct") or DEFAULT_DISK_MAX_PCT),
        min_mem_available_mb=float(cfg.get("min_mem_available_mb") or DEFAULT_MIN_MEM_AVAILABLE_MB),
        load5_max_per_cpu=float(cfg.get("load5_max_per_cpu") or 0.0),
    )
    pipe_level, pipe_events = collect_isp_pipeline_issues(cfg, now_utc)
    return [*docker_issues, *systemd_issues, *resource_issues, *pipe_level], pipe_events, new_restarts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Host health Telegram DM watchdog")
    parser.add_argument("--config", required=True, help="Path to JSON config file")
    parser.add_argument("--dry-run", action="store_true", help="Do not send DMs or write state")
    parser.add_argument("--status", action="store_true", help="Print JSON health status without mutating state")
    parser.add_argument("--send-test", action="store_true", help="Send a test DM to chat_id and exit")
    args = parser.parse_args(argv)

    cfg = json.loads(Path(args.config).read_text(encoding="utf-8"))
    host_label = str(cfg.get("host_label") or os.uname().nodename)
    chat_id = cfg["telegram_chat_id"]
    state_file = str(cfg.get("state_file") or DEFAULT_STATE_FILE)

    if args.send_test:
        token = read_bot_token(cfg)
        proxy_url = read_proxy_url(cfg)
        ok, detail = send_telegram_dm(
            token,
            chat_id,
            f"ℹ️ <b>[{html.escape(host_label)}] Тест системы алертов</b>\n• Связь с ботом работает штатно.",
            proxy_url=proxy_url,
        )
        print(json.dumps({"host_label": host_label, "sent": ok, "detail": detail}, ensure_ascii=False))
        return 0 if ok else 1

    now_utc = datetime.now(tz=UTC)
    now_ts = now_utc.timestamp()
    state = load_state(state_file)
    level_issues, event_issues, new_restarts = collect_all(cfg, state, now_utc)

    next_state, notifications = evaluate_and_transition(
        state,
        level_issues,
        event_issues,
        now_ts=now_ts,
        host_label=host_label,
        consecutive_threshold=int(
            cfg.get("consecutive_failures_threshold") or DEFAULT_CONSECUTIVE_THRESHOLD
        ),
        reminder_seconds=int(cfg.get("reminder_seconds") or DEFAULT_REMINDER_SECONDS),
        seen_event_limit=int(cfg.get("seen_event_limit") or DEFAULT_SEEN_EVENT_LIMIT),
        restart_counts=new_restarts,
    )

    if args.status or args.dry_run:
        print(
            json.dumps(
                {
                    "host_label": host_label,
                    "initialized": bool(state.get("initialized", False)),
                    "last_checked_at": state.get("last_checked_at"),
                    "active_incidents": state.get("active_incidents") or {},
                    "level_issues": [
                        {"key": i.key, "summary": i.summary, "immediate": i.immediate}
                        for i in level_issues
                    ],
                    "event_issues_count": len(event_issues),
                    "pending_notifications": [
                        {"kind": n.kind, "text_html": n.text_html} for n in notifications
                    ],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    failed: list[Notification] = []
    if notifications:
        token = read_bot_token(cfg)
        proxy_url = read_proxy_url(cfg)
        for note in notifications:
            ok, detail = send_telegram_dm(token, chat_id, note.text_html, proxy_url=proxy_url)
            if not ok:
                print(
                    f"WARN: failed to send {note.kind} alert for {host_label}: {detail}",
                    file=sys.stderr,
                )
                failed.append(note)

    final_state = apply_delivery_failures(state, next_state, failed)
    save_state(state_file, final_state)
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
