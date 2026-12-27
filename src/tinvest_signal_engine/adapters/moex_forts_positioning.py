"""MOEX OpenOptionService adapter plus Redis & ClickHouse stores for RU FORTS positioning."""

from __future__ import annotations

import json
import logging
import ssl
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from tinvest_signal_engine.adapters.clickhouse_global_venues import (
    clickhouse_http_config,
    format_ch_datetime,
)
from tinvest_signal_engine.adapters.moex_ruble_positions import (
    OPEN_OPTION_SERVICE_URL,
    _parse_spaced_int,
)
from tinvest_signal_engine.domain.moex_forts_positioning import (
    FORTS_ZSCORE_WINDOW_DAYS,
    RU_FORTS_POSITIONING_SPECS,
    FortsAssetPosition,
    FortsAssetSpec,
    FortsPositioningSnapshot,
    FortsPositioningZScores,
    build_redis_positioning_payload,
    compute_rolling_positioning_zscores,
    parse_redis_positioning_payload,
)

logger = logging.getLogger(__name__)

_MSK = ZoneInfo("Europe/Moscow")
KEY_FORTS_POSITIONING_LATEST = "forts:positioning:latest"
KEY_FORTS_POSITIONING_DIGEST_PREFIX = "forts:positioning:digest_sent:"
FORTS_POSITIONING_TTL_SECONDS = 259_200  # 72h
_TABLE_NAME = "moex_forts_positions_daily"
_ENSURED_DBS: set[str] = set()


def _safe_int(value: object) -> int:
    if value is None or value == "":
        return 0
    try:
        return _parse_spaced_int(value)
    except Exception:
        return 0


def parse_open_option_rows(
    rows: object,
) -> dict[str, int] | None:
    """Extract counts, daily deltas, and participant counts from one MOEX OpenOptionService payload."""
    if not isinstance(rows, list) or not rows:
        return None
    row_counts = rows[0] if isinstance(rows[0], dict) else None
    if row_counts is None:
        return None
    fiz_l = _safe_int(row_counts.get("PhysicalLong"))
    fiz_s = _safe_int(row_counts.get("PhysicalShort"))
    jur_l = _safe_int(row_counts.get("JuridicalLong"))
    jur_s = _safe_int(row_counts.get("JuridicalShort"))
    total = _safe_int(row_counts.get("Summary")) or (fiz_l + fiz_s + jur_l + jur_s)
    if total <= 0:
        return None

    row_delta = rows[1] if len(rows) > 1 and isinstance(rows[1], dict) else {}
    # Row 3 (index 3) is typically number of participants; verify heuristically if present
    row_num: dict[str, Any] = {}
    for candidate in rows[2:]:
        if not isinstance(candidate, dict):
            continue
        name = str(candidate.get("Name") or candidate.get("title") or "").lower()
        if "лиц" in name or "участник" in name or "кол-во лиц" in name:
            row_num = candidate
            break
    if not row_num and len(rows) >= 4 and isinstance(rows[3], dict):
        row_num = rows[3]

    return {
        "fiz_long": fiz_l,
        "fiz_short": fiz_s,
        "jur_long": jur_l,
        "jur_short": jur_s,
        "total_oi": total,
        "delta_fiz_long": _safe_int(row_delta.get("PhysicalLong")),
        "delta_fiz_short": _safe_int(row_delta.get("PhysicalShort")),
        "delta_jur_long": _safe_int(row_delta.get("JuridicalLong")),
        "delta_jur_short": _safe_int(row_delta.get("JuridicalShort")),
        "fiz_long_num": _safe_int(row_num.get("PhysicalLong")),
        "fiz_short_num": _safe_int(row_num.get("PhysicalShort")),
        "jur_long_num": _safe_int(row_num.get("JuridicalLong")),
        "jur_short_num": _safe_int(row_num.get("JuridicalShort")),
    }


def _fetch_single_asset_rows(client: httpx.Client, day: date, asset: str) -> dict[str, int] | None:
    url = OPEN_OPTION_SERVICE_URL.format(day=day.strftime("%d.%m.%Y"), asset=asset)
    try:
        resp = client.get(url)
        if resp.status_code != 200 or not resp.text.strip():
            return None
        return parse_open_option_rows(resp.json())
    except Exception as exc:
        logger.debug("MOEX OpenOptionService failed for %s %s: %s", asset, day.isoformat(), type(exc).__name__)
        return None


def _discover_latest_trade_date(
    client: httpx.Client,
    *,
    start_day: date,
    max_lookback_days: int = 7,
) -> date | None:
    probe = start_day
    for _ in range(max_lookback_days):
        if probe.weekday() >= 5:
            probe -= timedelta(days=1)
            continue
        parsed = _fetch_single_asset_rows(client, probe, "SBRF")
        if parsed is not None:
            return probe
        probe -= timedelta(days=1)
    return None


def fetch_moex_forts_positioning(
    *,
    target_date: date | None = None,
    specs: Sequence[FortsAssetSpec] = RU_FORTS_POSITIONING_SPECS,
    max_workers: int = 6,
) -> FortsPositioningSnapshot | None:
    """Fetch completed-day MOEX FORTS positioning for all RU equity, index, commodity & FX specs."""
    ssl_ctx = ssl.create_default_context()
    unique_assets = sorted({asset for spec in specs for asset in spec.moex_assets})
    with httpx.Client(
        verify=ssl_ctx,
        timeout=12.0,
        headers={"User-Agent": "investment-signals-forts-oi/1.0"},
        follow_redirects=True,
    ) as client:
        if target_date is not None:
            trade_day = target_date
        else:
            today_msk = datetime.now(tz=_MSK).date()
            # Previous calendar day is normally the latest completed EOD session
            trade_day = _discover_latest_trade_date(client, start_day=today_msk - timedelta(days=1))
            if trade_day is None:
                trade_day = _discover_latest_trade_date(client, start_day=today_msk)
        if trade_day is None:
            logger.warning("MOEX FORTS positioning: no recent completed trading day found")
            return None

        raw_by_asset: dict[str, dict[str, int]] = {}
        with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(unique_assets)))) as pool:
            futs = {asset: pool.submit(_fetch_single_asset_rows, client, trade_day, asset) for asset in unique_assets}
            for asset, fut in futs.items():
                res = fut.result()
                if res is not None:
                    raw_by_asset[asset] = res

    trade_date_iso = trade_day.isoformat()
    items: list[FortsAssetPosition] = []
    for spec in specs:
        used_sources: list[str] = []
        acc = {
            "fiz_long": 0,
            "fiz_short": 0,
            "jur_long": 0,
            "jur_short": 0,
            "total_oi": 0,
            "delta_fiz_long": 0,
            "delta_fiz_short": 0,
            "delta_jur_long": 0,
            "delta_jur_short": 0,
            "fiz_long_num": 0,
            "fiz_short_num": 0,
            "jur_long_num": 0,
            "jur_short_num": 0,
        }
        for asset in spec.moex_assets:
            parsed = raw_by_asset.get(asset)
            if parsed is None:
                continue
            used_sources.append(asset)
            for k in acc:
                acc[k] += parsed[k]
        if not used_sources or acc["total_oi"] <= 0:
            continue
        items.append(
            FortsAssetPosition(
                canonical_key=spec.canonical_key,
                display_name_ru=spec.display_name_ru,
                category=spec.category,
                source_assets=tuple(used_sources),
                trade_date=trade_date_iso,
                **acc,
            )
        )

    if not items:
        return None
    return FortsPositioningSnapshot(
        trade_date=trade_date_iso,
        updated_at=datetime.now(tz=UTC),
        items=tuple(items),
    )


class RedisFortsPositioningStore:
    """Compact Redis cache for daily MOEX FORTS positioning."""

    def __init__(self, rc: Any, *, key: str = KEY_FORTS_POSITIONING_LATEST) -> None:
        self._rc = rc
        self._key = key

    def save(self, snapshot: FortsPositioningSnapshot) -> None:
        if self._rc is None or not snapshot.items:
            return
        payload = json.dumps(build_redis_positioning_payload(snapshot), ensure_ascii=False)
        self._rc.set(self._key, payload, ex=FORTS_POSITIONING_TTL_SECONDS)

    def load(self) -> FortsPositioningSnapshot | None:
        if self._rc is None:
            return None
        try:
            raw = self._rc.get(self._key)
            if not raw:
                return None
            if isinstance(raw, (bytes, bytearray)):
                raw = raw.decode("utf-8")
            parsed = json.loads(raw)
            return parse_redis_positioning_payload(parsed)
        except Exception as exc:
            logger.debug("Failed loading FORTS positioning from Redis: %s", type(exc).__name__)
            return None

    def is_digest_sent(self, trade_date: str) -> bool:
        if self._rc is None or not trade_date:
            return False
        try:
            return bool(self._rc.exists(f"{KEY_FORTS_POSITIONING_DIGEST_PREFIX}{trade_date}"))
        except Exception:
            return False

    def mark_digest_sent(self, trade_date: str) -> None:
        if self._rc is None or not trade_date:
            return
        try:
            self._rc.set(f"{KEY_FORTS_POSITIONING_DIGEST_PREFIX}{trade_date}", "1", ex=7 * 86_400)
        except Exception as exc:
            logger.debug("Failed marking FORTS digest sent: %s", type(exc).__name__)


class ClickHouseFortsPositioningStore:
    """Durable daily history of MOEX FORTS positioning in ClickHouse."""

    def __init__(self, *, timeout_seconds: float = 15.0, post_fn: Any = None) -> None:
        self._timeout = timeout_seconds
        self._post_fn = post_fn

    def _post(
        self,
        content: bytes,
        *,
        ch_url: str,
        ch_db: str,
        ch_user: str,
        ch_pass: str,
    ) -> httpx.Response:
        params = {"database": ch_db}
        if self._post_fn is not None:
            return self._post_fn(
                ch_url.rstrip("/"),
                params=params,
                content=content,
                auth=(ch_user, ch_pass),
                timeout=self._timeout,
                trust_env=False,
            )
        return httpx.post(
            ch_url.rstrip("/"),
            params=params,
            content=content,
            auth=(ch_user, ch_pass),
            timeout=self._timeout,
            trust_env=False,
        )

    def ensure_table(self, *, force: bool = False) -> bool:
        try:
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            cache_key = f"{ch_url}|{ch_db}"
            if not force and cache_key in _ENSURED_DBS:
                return True
            ddl = (
                f"CREATE TABLE IF NOT EXISTS {ch_db}.{_TABLE_NAME} ("
                "trade_date Date,"
                "canonical_key LowCardinality(String),"
                "category LowCardinality(String),"
                "source_assets String,"
                "fiz_long Int64,"
                "fiz_short Int64,"
                "jur_long Int64,"
                "jur_short Int64,"
                "total_oi Int64,"
                "delta_fiz_long Int64,"
                "delta_fiz_short Int64,"
                "delta_jur_long Int64,"
                "delta_jur_short Int64,"
                "retail_long_pct Float64,"
                "juridical_net Int64,"
                "delta_jur_net Int64,"
                "updated_at DateTime64(3, 'UTC')"
                ") ENGINE = ReplacingMergeTree(updated_at) "
                "PARTITION BY toYYYYMM(trade_date) "
                "ORDER BY (trade_date, canonical_key) "
                "TTL trade_date + INTERVAL 365 DAY"
            )
            resp = self._post(ddl.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
            resp.raise_for_status()
            _ENSURED_DBS.add(cache_key)
        except Exception as exc:
            logger.warning("ClickHouse FORTS positioning ensure_table failed: %s", exc)
            return False
        else:
            return True

    def upsert_snapshot(self, snapshot: FortsPositioningSnapshot) -> int:
        if not snapshot.items:
            return 0
        try:
            if not self.ensure_table():
                return 0
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            upd_str = format_ch_datetime(snapshot.updated_at)
            rows = [
                {
                    "trade_date": item.trade_date,
                    "canonical_key": item.canonical_key,
                    "category": item.category,
                    "source_assets": item.source_label,
                    "fiz_long": item.fiz_long,
                    "fiz_short": item.fiz_short,
                    "jur_long": item.jur_long,
                    "jur_short": item.jur_short,
                    "total_oi": item.total_oi,
                    "delta_fiz_long": item.delta_fiz_long,
                    "delta_fiz_short": item.delta_fiz_short,
                    "delta_jur_long": item.delta_jur_long,
                    "delta_jur_short": item.delta_jur_short,
                    "retail_long_pct": round(item.retail_long_pct, 2),
                    "juridical_net": item.juridical_net,
                    "delta_jur_net": item.delta_jur_net,
                    "updated_at": upd_str,
                }
                for item in snapshot.items
            ]
            body = (
                f"INSERT INTO {ch_db}.{_TABLE_NAME} FORMAT JSONEachRow\n"
                + "\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
                + "\n"
            )
            resp = self._post(body.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
            resp.raise_for_status()
        except Exception as exc:
            logger.warning("ClickHouse FORTS positioning upsert_snapshot failed: %s", exc)
            return 0
        else:
            return len(rows)

    def load_rolling_zscores(
        self,
        *,
        window: int = FORTS_ZSCORE_WINDOW_DAYS,
        lookback_calendar_days: int = 150,
    ) -> dict[str, FortsPositioningZScores]:
        """Load deduplicated daily history from ClickHouse (without FINAL) and compute causal Z-scores."""
        try:
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            sql = (
                "SELECT "
                "trade_date, "
                "canonical_key, "
                "argMax(juridical_net, updated_at) AS jn, "
                "argMax(retail_long_pct, updated_at) AS rl, "
                "argMax(delta_jur_net, updated_at) AS djn "
                f"FROM {ch_db}.{_TABLE_NAME} "
                f"WHERE trade_date >= today() - {int(lookback_calendar_days)} "
                "GROUP BY trade_date, canonical_key "
                "ORDER BY canonical_key ASC, trade_date ASC "
                "FORMAT TabSeparated"
            )
            resp = self._post(sql.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
            resp.raise_for_status()
            by_key: dict[str, list[tuple[str, int, float, int]]] = {}
            for line in resp.text.splitlines():
                parts = line.split("\t")
                if len(parts) != 5:
                    continue
                td, ck, jn_s, rl_s, djn_s = parts
                by_key.setdefault(ck, []).append((td, int(jn_s), float(rl_s), int(djn_s)))
            out: dict[str, FortsPositioningZScores] = {}
            for ck, hist in by_key.items():
                z = compute_rolling_positioning_zscores(ck, hist, window=window)
                if z is not None:
                    out[ck] = z
            return out
        except (httpx.HTTPError, OSError, ValueError, TypeError) as exc:
            logger.warning("ClickHouse FORTS load_rolling_zscores failed: %s", exc)
            return {}

    def load_daily_history(
        self,
        *,
        lookback_calendar_days: int = 160,
    ) -> dict[str, tuple[tuple[str, int, float, int], ...]]:
        """Load deduplicated daily history keyed by upper canonical key.

        Returns ``{canonical_key_upper: ((trade_date_iso, total_oi, retail_long_pct, juridical_net), ...)}``.
        """
        try:
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            sql = (
                "SELECT "
                "trade_date, "
                "canonical_key, "
                "argMax(total_oi, updated_at) AS oi, "
                "argMax(retail_long_pct, updated_at) AS rl, "
                "argMax(juridical_net, updated_at) AS jn "
                f"FROM {ch_db}.{_TABLE_NAME} "
                f"WHERE trade_date >= today() - {int(lookback_calendar_days)} "
                "GROUP BY trade_date, canonical_key "
                "ORDER BY canonical_key ASC, trade_date ASC "
                "FORMAT TabSeparated"
            )
            resp = self._post(sql.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
            resp.raise_for_status()
            by_key: dict[str, list[tuple[str, int, float, int]]] = {}
            for line in resp.text.splitlines():
                parts = line.split("\t")
                if len(parts) != 5:
                    continue
                td, ck, oi_s, rl_s, jn_s = parts
                oi_val = int(oi_s)
                if oi_val <= 0:
                    continue
                by_key.setdefault(ck.upper(), []).append((td, oi_val, float(rl_s), int(jn_s)))
            return {k: tuple(v) for k, v in by_key.items()}
        except (httpx.HTTPError, OSError, ValueError, TypeError) as exc:
            logger.warning("ClickHouse FORTS load_daily_history failed: %s", exc)
            return {}

    def load_daily_history_with_jur_sides(
        self,
        *,
        lookback_calendar_days: int = 160,
    ) -> dict[str, tuple[tuple[str, int, float, int, int, int], ...]]:
        """Load deduplicated daily history including juridical long/short sides.

        Returns ``{canonical_key_upper: ((trade_date_iso, total_oi, retail_long_pct, jur_net, jur_long, jur_short), ...)}``.
        """
        try:
            ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
            sql = (
                "SELECT "
                "trade_date, "
                "canonical_key, "
                "argMax(total_oi, updated_at) AS oi, "
                "argMax(retail_long_pct, updated_at) AS rl, "
                "argMax(juridical_net, updated_at) AS jn, "
                "argMax(jur_long, updated_at) AS jl, "
                "argMax(jur_short, updated_at) AS js "
                f"FROM {ch_db}.{_TABLE_NAME} "
                f"WHERE trade_date >= today() - {int(lookback_calendar_days)} "
                "GROUP BY trade_date, canonical_key "
                "ORDER BY canonical_key ASC, trade_date ASC "
                "FORMAT TabSeparated"
            )
            resp = self._post(sql.encode("utf-8"), ch_url=ch_url, ch_db=ch_db, ch_user=ch_user, ch_pass=ch_pass)
            resp.raise_for_status()
            by_key: dict[str, list[tuple[str, int, float, int, int, int]]] = {}
            for line in resp.text.splitlines():
                parts = line.split("\t")
                if len(parts) != 7:
                    continue
                td, ck, oi_s, rl_s, jn_s, jl_s, js_s = parts
                oi_val = int(oi_s)
                if oi_val <= 0:
                    continue
                by_key.setdefault(ck.upper(), []).append(
                    (td, oi_val, float(rl_s), int(jn_s), int(jl_s), int(js_s))
                )
            return {k: tuple(v) for k, v in by_key.items()}
        except (httpx.HTTPError, OSError, ValueError, TypeError) as exc:
            logger.warning("ClickHouse FORTS load_daily_history_with_jur_sides failed: %s", exc)
            return {}
