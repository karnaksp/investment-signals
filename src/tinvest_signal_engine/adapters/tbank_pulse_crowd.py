"""Adapter polling T-Bank Pulse public instrument feeds for retail crowd telemetry."""

from __future__ import annotations

import contextlib
import json
import logging
import ssl
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.domain.pulse_crowd import (
    PulseCrowdSnapshot,
    score_pulse_crowd_posts,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

PULSE_CROWD_TICKERS: tuple[str, ...] = (
    "SBER",
    "GAZP",
    "LKOH",
    "ROSN",
    "NVTK",
    "YDEX",
    "T",
    "SMLT",
    "GMKN",
    "PLZL",
    "VTBR",
    "MTSS",
)
KEY_PULSE_CROWD = "pulse:crowd:v1"
PULSE_CROWD_TTL_SECONDS = 1800


def _lookup_change_pct(ticker: str, moex_prices: Mapping[str, Any]) -> float | None:
    clean = ticker.upper().strip()
    for key, rec in (moex_prices or {}).items():
        if not isinstance(rec, Mapping):
            continue
        base = str(key).upper().split("_", maxsplit=1)[0]
        if base == clean:
            val = rec.get("change_pct")
            if val is not None:
                try:
                    return float(val)
                except (TypeError, ValueError):
                    return None
    return None


class TBankPulseCrowdAdapter:
    """Polls public T-Bank Pulse instrument feeds (direct OS CA, zero auth)."""

    def __init__(
        self,
        *,
        tickers: Sequence[str] = PULSE_CROWD_TICKERS,
        timeout_seconds: float = 6.0,
        max_workers: int = 4,
        client: httpx.Client | None = None,
    ) -> None:
        self._tickers = tuple(t.upper().strip() for t in tickers if t.strip())
        self._max_workers = max(1, int(max_workers))
        self._owns_client = client is None
        if client is not None:
            self._client = client
        else:
            ssl_ctx = ssl.create_default_context()
            self._client = httpx.Client(
                timeout=httpx.Timeout(timeout_seconds, connect=min(timeout_seconds, 5.0)),
                headers={"User-Agent": "Mozilla/5.0"},
                follow_redirects=True,
                trust_env=False,
                verify=ssl_ctx,
            )

    def close(self) -> None:
        if not self._owns_client:
            return
        with contextlib.suppress(Exception):
            self._client.close()

    def _fetch_ticker_posts(self, ticker: str) -> tuple[str, list[tuple[str, datetime]]]:
        url = (
            f"https://www.tbank.ru/api/invest-gw/social/v1/post/instrument/{ticker}"
            "?limit=20&appName=invest&platform=web"
        )
        try:
            resp = self._client.get(url)
            if resp.status_code != 200:
                logger.debug("Pulse crowd %s HTTP %s", ticker, resp.status_code)
                return ticker, []
            payload = resp.json()
            items = (payload.get("payload") or {}).get("items") or []
        except Exception as exc:
            logger.debug("Pulse crowd fetch failed for %s: %s", ticker, type(exc).__name__)
            return ticker, []

        posts: list[tuple[str, datetime]] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            content = item.get("content") or {}
            text = str(content.get("text") or content.get("title") or "").strip()
            inserted = str(item.get("inserted") or "").strip()
            if not text or not inserted:
                continue
            try:
                iso = datetime.fromisoformat(inserted.replace("Z", "+00:00"))
                ts = iso.replace(tzinfo=UTC) if iso.tzinfo is None else iso.astimezone(UTC)
            except ValueError:
                continue
            posts.append((text, ts))
        return ticker, posts

    def fetch_all(
        self,
        *,
        moex_prices: Mapping[str, Any] | None = None,
        now: datetime | None = None,
    ) -> dict[str, PulseCrowdSnapshot]:
        prices = moex_prices or {}
        if self._owns_client and len(self._tickers) > 1 and self._max_workers > 1:
            with ThreadPoolExecutor(max_workers=min(self._max_workers, len(self._tickers))) as pool:
                raw_results = list(pool.map(self._fetch_ticker_posts, self._tickers))
        else:
            raw_results = [self._fetch_ticker_posts(t) for t in self._tickers]
        out: dict[str, PulseCrowdSnapshot] = {}
        for ticker, posts in raw_results:
            if not posts:
                continue
            chg = _lookup_change_pct(ticker, prices)
            out[ticker] = score_pulse_crowd_posts(
                ticker,
                posts,
                price_change_pct=chg,
                now=now,
            )
        return out

    def refresh_in_redis(self, rc: Any, *, now: datetime | None = None) -> dict[str, PulseCrowdSnapshot]:
        prices: dict[str, Any] = {}
        try:
            raw_px = rc.get("market:moex:prices")
            if raw_px:
                txt = raw_px.decode("utf-8") if isinstance(raw_px, (bytes, bytearray)) else str(raw_px)
                loaded = json.loads(txt)
                if isinstance(loaded, dict):
                    prices = loaded
        except Exception:
            prices = {}
        snapshots = self.fetch_all(moex_prices=prices, now=now)
        if snapshots:
            encoded = json.dumps(
                {k: v.to_dict() for k, v in snapshots.items()},
                ensure_ascii=False,
            )
            with contextlib.suppress(Exception):
                rc.set(KEY_PULSE_CROWD, encoded, ex=PULSE_CROWD_TTL_SECONDS)
        return snapshots


def load_pulse_crowd_from_redis(rc: Any) -> dict[str, PulseCrowdSnapshot]:
    """Read cached Pulse crowd snapshots from Redis (fail-open)."""
    try:
        raw = rc.get(KEY_PULSE_CROWD)
        if not raw:
            return {}
        txt = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        data = json.loads(txt)
        if not isinstance(data, dict):
            return {}
        out: dict[str, PulseCrowdSnapshot] = {}
        for k, v in data.items():
            if isinstance(v, Mapping):
                out[str(k).upper()] = PulseCrowdSnapshot.from_dict(v)
        return out
    except Exception:
        return {}
