"""Composition root for running cross-venue historical backtests and persisting results."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from tinvest_signal_engine.adapters.clickhouse_shadow_store import ClickHouseShadowStore
from tinvest_signal_engine.adapters.historical_venue_bars import (
    load_okx_5m_bars,
    load_tinvest_5m_bars,
    load_yahoo_5m_bars,
)
from tinvest_signal_engine.adapters.okx_venue_adapter import OKX_FAST_CRYPTO_INSTRUMENTS
from tinvest_signal_engine.adapters.tradingview_scanner_adapter import (
    TV_AMERICA_META,
    TV_GLOBAL_META,
)
from tinvest_signal_engine.application.cross_venue_backtest import (
    ExternalSeriesSpec,
    run_cross_venue_backtest,
    summarize_backtest,
)
from tinvest_signal_engine.config import load_secret
from tinvest_signal_engine.services.market_pulse import build_redis_client

logger = logging.getLogger(__name__)

_LOCAL_TINVEST_SPECS: tuple[tuple[str, str, str], ...] = (
    # SPBDMFUT perpetuals (crypto + US Neo)
    ("BTCUSDperpA", "SPBDMFUT", "future"),
    ("ETHUSDperpA", "SPBDMFUT", "future"),
    ("SOLUSDperpA", "SPBDMFUT", "future"),
    ("NVDAperpA", "SPBDMFUT", "future"),
    ("TSLAperpA", "SPBDMFUT", "future"),
    ("AMDperpA", "SPBDMFUT", "future"),
    ("AAPLperpA", "SPBDMFUT", "future"),
    ("AMZNperpA", "SPBDMFUT", "future"),
    ("GOOGLperpA", "SPBDMFUT", "future"),
    ("MSTRperpA", "SPBDMFUT", "future"),
    ("COINperpA", "SPBDMFUT", "future"),
    ("INTCperpA", "SPBDMFUT", "future"),
    ("MUperpA", "SPBDMFUT", "future"),
    ("NBISperpA", "SPBDMFUT", "future"),
    ("HOODperpA", "SPBDMFUT", "future"),
    ("NFLXperpA", "SPBDMFUT", "future"),
    # SPBFUT futures (crypto, index, metals, FX, energy)
    ("BTCUSDF", "SPBFUT", "future"),
    ("ETHUSDF", "SPBFUT", "future"),
    ("SOLUSDF", "SPBFUT", "future"),
    ("SP500F", "SPBFUT", "future"),
    ("QQQF", "SPBFUT", "future"),
    ("GDZ6", "SPBFUT", "future"),
    ("GDH7", "SPBFUT", "future"),
    ("SVZ6", "SPBFUT", "future"),
    ("SVH7", "SPBFUT", "future"),
    ("SiZ6", "SPBFUT", "future"),
    ("SiH7", "SPBFUT", "future"),
    ("GLZ6", "SPBFUT", "future"),
    ("GLH7", "SPBFUT", "future"),
    ("BMZ6", "SPBFUT", "future"),
    ("BMF7", "SPBFUT", "future"),
    ("NGZ6", "SPBFUT", "future"),
    ("NGF7", "SPBFUT", "future"),
    ("MXZ6", "SPBFUT", "future"),
    ("MXH7", "SPBFUT", "future"),
    ("PDH7", "SPBFUT", "future"),
    ("PTH7", "SPBFUT", "future"),
    # TQBR equities
    ("LKOH", "TQBR", "share"),
    ("ROSN", "TQBR", "share"),
    ("PLZL", "TQBR", "share"),
    ("GMKN", "TQBR", "share"),
    ("NVTK", "TQBR", "share"),
)

_METALS_RUB_TINVEST_SPECS: tuple[tuple[str, str, str], ...] = (
    ("GDZ6", "SPBFUT", "future"),
    ("GDH7", "SPBFUT", "future"),
    ("GLZ6", "SPBFUT", "future"),
    ("GLH7", "SPBFUT", "future"),
    ("SiZ6", "SPBFUT", "future"),
    ("SiH7", "SPBFUT", "future"),
)

_YAHOO_GLOBAL_TO_TV: dict[str, str] = {
    "GC=F": "COMEX:GC1!",
    "SI=F": "COMEX:SI1!",
    "PL=F": "NYMEX:PL1!",
    "PA=F": "NYMEX:PA1!",
    "HG=F": "COMEX:HG1!",
    "BZ=F": "TVC:UKOIL",
    "NG=F": "NYMEX:NG1!",
    "ES=F": "CME_MINI:ES1!",
    "NQ=F": "CME_MINI:NQ1!",
    "^GDAXI": "XETR:DAX",
}


def build_external_series_specs() -> tuple[dict[str, ExternalSeriesSpec], frozenset[str], list[str]]:
    """Build external specs keyed by loader symbol (Yahoo ticker / OKX instId)."""
    specs: dict[str, ExternalSeriesSpec] = {}
    us_symbols: set[str] = set()
    yahoo_symbols: list[str] = []

    for tv_sym, (venue, asset_group, label_ru, local_tickers) in TV_AMERICA_META.items():
        y_sym = tv_sym.split(":", maxsplit=1)[-1]
        yahoo_symbols.append(y_sym)
        us_symbols.add(y_sym)
        specs[y_sym] = ExternalSeriesSpec(
            symbol=tv_sym,
            venue=venue,
            asset_group=asset_group,
            label_ru=label_ru,
            local_tickers=local_tickers,
            kind="us_equity",
            exchange_tz="America/New_York",
        )

    for y_sym, tv_sym in _YAHOO_GLOBAL_TO_TV.items():
        meta = TV_GLOBAL_META.get(tv_sym)
        if meta is None:
            continue
        venue, asset_group, label_ru, local_tickers = meta
        yahoo_symbols.append(y_sym)
        specs[y_sym] = ExternalSeriesSpec(
            symbol=tv_sym,
            venue=venue,
            asset_group=asset_group,
            label_ru=label_ru,
            local_tickers=local_tickers,
            kind="futures",
            exchange_tz="Europe/Berlin" if y_sym == "^GDAXI" else "America/New_York",
        )

    for inst_id, asset_group, label_ru, local_tickers, _is_swap in OKX_FAST_CRYPTO_INSTRUMENTS:
        specs[inst_id] = ExternalSeriesSpec(
            symbol=inst_id,
            venue="OKX",
            asset_group=asset_group,
            label_ru=label_ru,
            local_tickers=local_tickers,
            kind="crypto",
            exchange_tz="UTC",
        )

    return specs, frozenset(us_symbols), yahoo_symbols


def run_backtest_job(
    *,
    days: int = 55,
    persist: bool = True,
    gate_window_days: int = 21,
    metals_rub_only: bool = False,
) -> dict[str, Any]:
    now_utc = datetime.now(tz=UTC).replace(second=0, microsecond=0)
    start_utc = now_utc - timedelta(days=max(1, min(int(days), 60)))
    token = (
        os.getenv("TINVEST_TOKEN")
        or load_secret("TINVEST_TOKEN", service_name="dagster")
        or ""
    ).strip()

    if metals_rub_only:
        local_specs = _METALS_RUB_TINVEST_SPECS
        local_bars = load_tinvest_5m_bars(
            local_specs,
            start_utc=start_utc,
            end_utc=now_utc,
            token=token,
        )
        external_specs: dict[str, ExternalSeriesSpec] = {}
        external_bars: dict[str, Any] = {}
        ch_source = "backtest_metals_rub"
        redis_key = "shadow:backtest:metals_rub:latest"
    else:
        local_specs = _LOCAL_TINVEST_SPECS
        external_specs, us_symbols, yahoo_symbols = build_external_series_specs()
        okx_symbols = [inst_id for inst_id, *_ in OKX_FAST_CRYPTO_INSTRUMENTS]
        local_bars = load_tinvest_5m_bars(
            local_specs,
            start_utc=start_utc,
            end_utc=now_utc,
            token=token,
        )
        yahoo_bars = load_yahoo_5m_bars(
            yahoo_symbols,
            include_prepost=True,
            us_equity_symbols=us_symbols,
            range_str="60d",
        )
        okx_bars = load_okx_5m_bars(okx_symbols, start_utc=start_utc)
        external_bars = {**yahoo_bars, **okx_bars}
        ch_source = "backtest"
        redis_key = "shadow:backtest:cross_venue:latest"

    result = run_cross_venue_backtest(
        local_bars=local_bars,
        external_bars=external_bars,
        external_specs=external_specs,
        start_utc=start_utc,
        end_utc=now_utc,
    )
    summary = summarize_backtest(result, now_utc=now_utc, gate_window_days=gate_window_days)
    run_id = uuid.uuid4().hex[:12]

    if persist:
        rows = [
            {
                "observed_at": bo.observed_at.isoformat(),
                "signal_type": bo.observation.signal_type,
                "ticker": bo.observation.ticker,
                "horizon_minutes": bo.observation.horizon_minutes,
                "gross_return_bps": bo.observation.gross_return_bps,
                "cost_bps": bo.observation.cost_bps,
                "regime": bo.observation.regime,
                "run_id": run_id,
            }
            for bo in result.observations
        ]
        ClickHouseShadowStore().replace_backtest_observations(rows, source=ch_source)

    failed_local = [
        f"{tk}_{cc}".upper()
        for tk, cc, _ in local_specs
        if f"{tk}_{cc}".upper() not in local_bars
    ]
    output: dict[str, Any] = {
        "run_id": run_id,
        "source": ch_source,
        "start": start_utc.isoformat(),
        "end": now_utc.isoformat(),
        "coverage": result.coverage,
        "failed_local": failed_local,
        "triggers_total": len(result.triggers),
        "observations_total": len(result.observations),
        "summary": summary,
    }
    rc = build_redis_client()
    if rc is not None:
        try:
            rc.set(redis_key, json.dumps(output, ensure_ascii=False), ex=2_592_000)
        except Exception as exc:
            logger.debug("Could not cache backtest summary in Redis: %s", exc)
    return output


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="Run cross-venue historical backtest.")
    parser.add_argument("--days", type=int, default=55, help="Lookback window in days (max 60).")
    parser.add_argument("--no-persist", action="store_true", help="Do not write observations to ClickHouse.")
    parser.add_argument(
        "--metals-rub-only",
        action="store_true",
        help="Run fast supplement for synthetic RUB gold parity (GD/GL/Si) only.",
    )
    args = parser.parse_args(argv)
    report = run_backtest_job(
        days=args.days,
        persist=not args.no_persist,
        metals_rub_only=args.metals_rub_only,
    )
    sys.stdout.write(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
