"""Causal 2-year historical backtest for SWING strategies across all tracked assets."""

from __future__ import annotations

import json
import logging
import ssl
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING

import httpx

if TYPE_CHECKING:
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

from tinvest_signal_engine.domain.indicators.swing_patterns import backtest_swing_bars
from tinvest_signal_engine.services.market_pulse import build_redis_client
from tinvest_signal_engine.services.shadow_evaluator import _load_json_dict
from tinvest_signal_engine.services.swing_scanner_service import (
    KEY_MOEX_PRICES,
    SWING_PAIR_BENCHMARKS,
    fetch_clickhouse_daily_bars,
    fetch_moex_iss_daily_bars,
    fetch_okx_daily_bars,
    select_swing_universe,
)

logger = logging.getLogger(__name__)


def run_backtest(
    *,
    days: int = 730,
    fee_bps: float = 12.0,
    daily_carry_bps: float = 5.5,
    holding_days: int = 5,
    max_workers: int = 6,
) -> dict[str, object]:
    """Fetch 2y 1D bars across all tracked MOEX/FORTS/crypto assets and run causal backtest."""
    rc = build_redis_client()
    if rc is None:
        return {"error": "redis_unavailable"}
    prices = _load_json_dict(rc, KEY_MOEX_PRICES)
    universe = select_swing_universe(prices)

    def _fetch(item: tuple[str, str, str]) -> tuple[str, str, tuple[DailyBar, ...]]:
        tkr, iid, cls = item
        if cls in {"TQBR", "SPBFUT"}:
            with httpx.Client(timeout=10.0, trust_env=False, verify=ssl.create_default_context()) as http:
                bars = fetch_moex_iss_daily_bars(tkr, cls, days=days, client=http)
            return tkr, cls, bars
        ch_bars = fetch_clickhouse_daily_bars(iid, days=days)
        if len(ch_bars) >= 35:
            return tkr, cls, ch_bars
        okx_bars = fetch_okx_daily_bars(tkr, limit=300)
        return tkr, cls, (okx_bars if len(okx_bars) > len(ch_bars) else ch_bars)

    bars_all: dict[str, tuple[DailyBar, ...]] = {}
    bars_by_class: dict[str, dict[str, tuple[DailyBar, ...]]] = {
        "TQBR": {},
        "SPBFUT": {},
        "SPBDMFUT": {},
    }
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for tkr, cls, bars in pool.map(_fetch, universe):
            if len(bars) >= 30:
                bars_all[tkr] = bars
                bars_by_class.setdefault(cls, {})[tkr] = bars

    with httpx.Client(timeout=10.0, trust_env=False, verify=ssl.create_default_context()) as http:
        imoex_bars = fetch_moex_iss_daily_bars("IMOEX", "SNDX", days=days, client=http)

    overall = backtest_swing_bars(
        bars_all,
        pair_benchmarks=SWING_PAIR_BENCHMARKS,
        benchmark_bars=imoex_bars,
        fee_bps=fee_bps,
        daily_carry_bps=daily_carry_bps,
        holding_days=holding_days,
    )
    by_class = {
        cls: {
            k: v.to_dict()
            for k, v in backtest_swing_bars(
                sub,
                benchmark_bars=imoex_bars if cls == "TQBR" else (),
                fee_bps=fee_bps,
                daily_carry_bps=daily_carry_bps,
                holding_days=holding_days,
            ).items()
        }
        for cls, sub in bars_by_class.items()
        if sub
    }
    return {
        "universe_size": len(universe),
        "instruments_with_bars": len(bars_all),
        "imoex_bars_count": len(imoex_bars),
        "bars_by_class_count": {k: len(v) for k, v in bars_by_class.items()},
        "fee_bps": fee_bps,
        "daily_carry_bps": daily_carry_bps,
        "holding_days": holding_days,
        "overall": {k: v.to_dict() for k, v in overall.items()},
        "by_class": by_class,
    }


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    result = run_backtest()
    text = json.dumps(result, ensure_ascii=False, indent=2)
    out_arg = sys.argv[1] if len(sys.argv) > 1 else ""
    if out_arg:
        Path(out_arg).write_text(text, encoding="utf-8")
    sys.stdout.write(text + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
