"""Idempotent historical backfill for MOEX FORTS positioning (FUTOI bulk + OpenOptionService gap)."""

from __future__ import annotations

import argparse
import json
import logging
import ssl
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import httpx

if TYPE_CHECKING:
    from collections.abc import Sequence

from tinvest_signal_engine.adapters.clickhouse_global_venues import (
    clickhouse_http_config,
    format_ch_datetime,
)
from tinvest_signal_engine.adapters.moex_forts_positioning import (
    _TABLE_NAME,
    ClickHouseFortsPositioningStore,
    _fetch_single_asset_rows,
)
from tinvest_signal_engine.domain.moex_forts_positioning import (
    RU_FORTS_POSITIONING_SPECS,
    FortsAssetPosition,
    FortsAssetSpec,
)

logger = logging.getLogger(__name__)

FUTOI_URL = "https://iss.moex.com/iss/analyticalproducts/futoi/securities/{code}.json"

# Verified 1:1 mapping from RU_FORTS_POSITIONING_SPECS canonical_key to ISS FUTOI codes.
# FX specs intentionally exclude USDRUBF/CNYRUBF/EURRUBF so historical series match live
# OpenOptionService (which currently serves quarterly Si, CNY, Eu only).
FUTOI_CODES_BY_CANONICAL: dict[str, tuple[str, ...]] = {
    "SBER": ("SR", "SBERF"),
    "GAZP": ("GZ", "GAZPF"),
    "VTBR": ("VB",),
    "YDEX": ("YD",),
    "OZON": ("ON",),
    "GMKN": ("GK",),
    "LKOH": ("LK",),
    "ROSN": ("RN",),
    "TATN": ("TT",),
    "NVTK": ("NV",),
    "PLZL": ("PX",),
    "NLMK": ("NM",),
    "MAGN": ("MG",),
    "MGNT": ("MN",),
    "MOEX": ("ME",),
    "ALRS": ("AL",),
    "MTLR": ("MC",),
    "AFLT": ("AF",),
    "AFKS": ("AK",),
    "TRNFP": ("TN",),
    "VKCO": ("VK",),
    "X5": ("X5",),
    "MIX": ("MX", "IMOEXF"),
    "RTS": ("RI",),
    "GOLD": ("GD",),
    "SILV": ("SV",),
    "PLT": ("PT",),
    "PLD": ("PD",),
    "BR": ("BR", "BM"),
    "NG": ("NG",),
    "Si": ("Si",),
    "CR": ("CR",),
    "Eu": ("Eu",),
}

# Specs absent from ISS FUTOI (require OpenOptionService directly).
OOS_ONLY_CANONICALS: tuple[str, ...] = ("T", "CHMF", "PHOR", "FLOT", "POSI", "RTKM", "HEAD")

# Known-active OpenOptionService asset names (skipping empty aliases like USDRUBF/NVTK/PLZL/CHMF).
OOS_ACTIVE_ASSETS_BY_CANONICAL: dict[str, tuple[str, ...]] = {
    "SBER": ("SBRF", "SBERF"),
    "GAZP": ("GAZR", "GAZPF"),
    "VTBR": ("VTBR",),
    "YDEX": ("YDEX",),
    "T": ("T",),
    "OZON": ("OZON",),
    "GMKN": ("GMKN",),
    "LKOH": ("LKOH",),
    "ROSN": ("ROSN",),
    "TATN": ("TATN",),
    "NVTK": ("NOTKM",),
    "PLZL": ("PLZLM",),
    "CHMF": ("CHMFM",),
    "NLMK": ("NLMK",),
    "MAGN": ("MAGN",),
    "MGNT": ("MGNT",),
    "MOEX": ("MOEX",),
    "ALRS": ("ALRS",),
    "MTLR": ("MTLR",),
    "AFLT": ("AFLT",),
    "AFKS": ("AFKS",),
    "PHOR": ("PHOR",),
    "FLOT": ("FLOT",),
    "POSI": ("POSI",),
    "RTKM": ("RTKM", "RTKMP"),
    "TRNFP": ("TRNF",),
    "VKCO": ("VKCO",),
    "X5": ("X5",),
    "HEAD": ("HEAD",),
    "MIX": ("MIX", "IMOEX"),
    "RTS": ("RTS",),
    "GOLD": ("GOLD",),
    "SILV": ("SILV",),
    "PLT": ("PLT",),
    "PLD": ("PLD",),
    "BR": ("BR", "BRM"),
    "NG": ("NG",),
    "Si": ("Si",),
    "CR": ("CNY",),
    "Eu": ("Eu",),
}

_SPEC_BY_KEY: dict[str, FortsAssetSpec] = {s.canonical_key: s for s in RU_FORTS_POSITIONING_SPECS}


def _iter_weekdays(start: date, end: date) -> list[date]:
    days: list[date] = []
    cur = start
    while cur <= end:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    return days


def _fetch_futoi_code_history(
    client: httpx.Client,
    code: str,
    *,
    date_from: date,
    date_till: date,
    pause_seconds: float = 0.10,
) -> dict[str, dict[str, int]]:
    """Fetch EOD (latest=1) weekday-session rows for one ISS FUTOI ticker code in safe date chunks."""
    url = FUTOI_URL.format(code=code)
    by_day: dict[str, dict[str, dict[str, int]]] = {}
    cur_start = date_from
    while cur_start <= date_till:
        # Each chunk <= 180 calendar days (~125 weekday + ~50 weekend sessions = ~350 rows << 1000 cap).
        cur_end = min(date_till, cur_start + timedelta(days=179))
        params = {
            "from": cur_start.isoformat(),
            "till": cur_end.isoformat(),
            "latest": "1",
            "iss.meta": "off",
        }
        resp = None
        for attempt in range(4):
            try:
                r = client.get(url, params=params)
                if r.status_code in {429, 500, 502, 503, 504}:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                r.raise_for_status()
                resp = r
                break
            except (httpx.HTTPError, OSError, ValueError) as exc:
                logger.warning("FUTOI fetch %s %s..%s attempt=%d failed: %s", code, cur_start, cur_end, attempt + 1, exc)
                time.sleep(1.5 * (attempt + 1))
        if resp is not None:
            payload = resp.json()
            block = payload.get("futoi") or {}
            cols = block.get("columns") or []
            rows = block.get("data") or []
            if cols and rows and "ERROR_MESSAGE" not in cols:
                if len(rows) >= 1000:
                    logger.warning("FUTOI %s %s..%s hit 1000 row limit!", code, cur_start, cur_end)
                idx = {str(c): i for i, c in enumerate(cols)}
                for row in rows:
                    td = str(row[idx["tradedate"]] or "").strip()
                    if not td:
                        continue
                    try:
                        if date.fromisoformat(td).weekday() >= 5:
                            continue
                    except ValueError:
                        continue
                    clg = str(row[idx["clgroup"]] or "").strip().upper()
                    if clg not in {"FIZ", "YUR"}:
                        continue
                    by_day.setdefault(td, {})[clg] = {
                        "pos_long": abs(int(row[idx["pos_long"]] or 0)),
                        "pos_short": abs(int(row[idx["pos_short"]] or 0)),
                        "pos_long_num": abs(int(row[idx["pos_long_num"]] or 0)),
                        "pos_short_num": abs(int(row[idx["pos_short_num"]] or 0)),
                    }
        cur_start = cur_end + timedelta(days=1)
        if pause_seconds > 0:
            time.sleep(pause_seconds)

    out: dict[str, dict[str, int]] = {}
    prev: dict[str, int] | None = None
    for td in sorted(by_day):
        grp = by_day[td]
        fiz = grp.get("FIZ")
        jur = grp.get("YUR")
        if fiz is None or jur is None:
            continue
        cur = {
            "fiz_long": fiz["pos_long"],
            "fiz_short": fiz["pos_short"],
            "jur_long": jur["pos_long"],
            "jur_short": jur["pos_short"],
            "total_oi": fiz["pos_long"] + fiz["pos_short"] + jur["pos_long"] + jur["pos_short"],
            "fiz_long_num": fiz["pos_long_num"],
            "fiz_short_num": fiz["pos_short_num"],
            "jur_long_num": jur["pos_long_num"],
            "jur_short_num": jur["pos_short_num"],
        }
        if cur["total_oi"] <= 0:
            continue
        if prev is not None:
            cur["delta_fiz_long"] = cur["fiz_long"] - prev["fiz_long"]
            cur["delta_fiz_short"] = cur["fiz_short"] - prev["fiz_short"]
            cur["delta_jur_long"] = cur["jur_long"] - prev["jur_long"]
            cur["delta_jur_short"] = cur["jur_short"] - prev["jur_short"]
        else:
            cur["delta_fiz_long"] = 0
            cur["delta_fiz_short"] = 0
            cur["delta_jur_long"] = 0
            cur["delta_jur_short"] = 0
        out[td] = cur
        prev = cur
    return out


def fetch_futoi_positions(
    *,
    date_from: date,
    date_till: date,
    max_workers: int = 4,
    pause_seconds: float = 0.15,
) -> list[FortsAssetPosition]:
    """Fetch and aggregate ISS FUTOI history across all 33 FUTOI-covered specs."""
    unique_codes = sorted({c for codes in FUTOI_CODES_BY_CANONICAL.values() for c in codes})
    raw_by_code: dict[str, dict[str, dict[str, int]]] = {}
    with (
        httpx.Client(
            verify=ssl.create_default_context(),
            timeout=20.0,
            headers={"User-Agent": "investment-signals-forts-oi/1.0"},
            follow_redirects=True,
            trust_env=False,
        ) as client,
        ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(unique_codes)))) as pool,
    ):
        futs = {
            code: pool.submit(
                _fetch_futoi_code_history,
                client,
                code,
                date_from=date_from,
                date_till=date_till,
                pause_seconds=pause_seconds,
            )
            for code in unique_codes
        }
        for code, fut in futs.items():
            data = fut.result()
            raw_by_code[code] = data
            logger.info("FUTOI %-8s: %d trading days", code, len(data))

    items: list[FortsAssetPosition] = []
    for canonical_key, codes in FUTOI_CODES_BY_CANONICAL.items():
        spec = _SPEC_BY_KEY[canonical_key]
        all_days = sorted({d for code in codes for d in raw_by_code.get(code, {})})
        for td in all_days:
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
            used: list[str] = []
            for code in codes:
                row = raw_by_code.get(code, {}).get(td)
                if row is None:
                    continue
                used.append(code)
                for k in acc:
                    acc[k] += row[k]
            if not used or acc["total_oi"] <= 0:
                continue
            items.append(
                FortsAssetPosition(
                    canonical_key=spec.canonical_key,
                    display_name_ru=spec.display_name_ru,
                    category=spec.category,
                    source_assets=tuple(used),
                    trade_date=td,
                    **acc,
                )
            )
    return items


def fetch_oos_positions(
    *,
    date_from: date,
    date_till: date,
    canonicals: Sequence[str],
    max_workers: int = 4,
    pause_seconds: float = 0.05,
    probe_holiday: bool = True,
) -> list[FortsAssetPosition]:
    """Fetch historical OpenOptionService rows for specific specs & weekdays with sanity filtering."""
    weekdays = _iter_weekdays(date_from, date_till)
    active_assets_map = {ck: OOS_ACTIVE_ASSETS_BY_CANONICAL[ck] for ck in canonicals if ck in OOS_ACTIVE_ASSETS_BY_CANONICAL}
    unique_assets = sorted({a for assets in active_assets_map.values() for a in assets})

    raw_rows: dict[tuple[str, str], dict[str, int]] = {}
    with httpx.Client(
        verify=ssl.create_default_context(),
        timeout=18.0,
        headers={"User-Agent": "investment-signals-forts-oi/1.0"},
        follow_redirects=True,
        trust_env=False,
    ) as client:
        valid_days: list[date] = []
        for day in weekdays:
            if probe_holiday:
                probe = _fetch_single_asset_rows(client, day, "SBRF")
                if probe is None:
                    logger.info("OOS holiday/empty skip: %s", day.isoformat())
                    continue
                if "SBRF" in unique_assets:
                    raw_rows[(day.isoformat(), "SBRF")] = probe
            valid_days.append(day)

        tasks = [
            (day, asset)
            for day in valid_days
            for asset in unique_assets
            if (day.isoformat(), asset) not in raw_rows
        ]
        logger.info("OOS fetching %d (day, asset) requests across %d trading days", len(tasks), len(valid_days))

        def _fetch_one(pair: tuple[date, str]) -> tuple[str, str, dict[str, int] | None]:
            d, a = pair
            res = _fetch_single_asset_rows(client, d, a)
            if pause_seconds > 0:
                time.sleep(pause_seconds)
            return d.isoformat(), a, res

        done = 0
        with ThreadPoolExecutor(max_workers=max(1, min(max_workers, 8))) as pool:
            for td, asset, res in pool.map(_fetch_one, tasks):
                done += 1
                if res is not None:
                    raw_rows[(td, asset)] = res
                if done % 50 == 0 or done == len(tasks):
                    logger.info("OOS progress: %d/%d", done, len(tasks))

    # Median OI sanity guard per asset (catches MOEX OpenOptionService row-swap bugs like CNY 2026-09-01)
    medians: dict[str, float] = {}
    for asset in unique_assets:
        ois = sorted(v["total_oi"] for (td, a), v in raw_rows.items() if a == asset and v["total_oi"] > 0)
        if ois:
            medians[asset] = float(ois[len(ois) // 2])

    items: list[FortsAssetPosition] = []
    skipped_bad = 0
    for td in sorted({d.isoformat() for d in weekdays}):
        for ck, assets in active_assets_map.items():
            spec = _SPEC_BY_KEY[ck]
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
            used: list[str] = []
            for asset in assets:
                parsed = raw_rows.get((td, asset))
                if parsed is None:
                    continue
                med_oi = medians.get(asset, 0.0)
                if med_oi > 0 and parsed["total_oi"] < med_oi * 0.10:
                    skipped_bad += 1
                    logger.warning("Skipping anomalous OOS row %s %s total_oi=%d median=%.0f", asset, td, parsed["total_oi"], med_oi)
                    continue
                used.append(asset)
                for k in acc:
                    acc[k] += parsed[k]
            if not used or acc["total_oi"] <= 0:
                continue
            items.append(
                FortsAssetPosition(
                    canonical_key=spec.canonical_key,
                    display_name_ru=spec.display_name_ru,
                    category=spec.category,
                    source_assets=tuple(used),
                    trade_date=td,
                    **acc,
                )
            )
    if skipped_bad:
        logger.warning("Skipped %d anomalous OOS rows via median-OI guard", skipped_bad)
    return items


def insert_positions_clickhouse(
    items: Sequence[FortsAssetPosition],
    *,
    min_trade_date: date | None = None,
    batch_size: int = 5000,
) -> int:
    """Batch-insert positions into ClickHouse moex_forts_positions_daily (ReplacingMergeTree)."""
    filtered = [
        i for i in items if (min_trade_date is None or date.fromisoformat(i.trade_date) >= min_trade_date)
    ]
    if not filtered:
        return 0
    store = ClickHouseFortsPositioningStore()
    if not store.ensure_table():
        raise RuntimeError("ClickHouse ensure_table failed")
    ch_url, ch_db, ch_user, ch_pass = clickhouse_http_config()
    upd_str = format_ch_datetime(datetime.now(tz=UTC))
    inserted = 0
    for start in range(0, len(filtered), batch_size):
        chunk = filtered[start : start + batch_size]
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
            for item in chunk
        ]
        body = (
            f"INSERT INTO {ch_db}.{_TABLE_NAME} FORMAT JSONEachRow\n"
            + "\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
            + "\n"
        )
        resp = httpx.post(
            ch_url.rstrip("/"),
            params={"database": ch_db},
            content=body.encode("utf-8"),
            auth=(ch_user, ch_pass),
            timeout=30.0,
            trust_env=False,
        )
        resp.raise_for_status()
        inserted += len(chunk)
    return inserted


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("futoi", "oos-recent", "oos-missing7"), required=True)
    parser.add_argument("--from-date", required=True)
    parser.add_argument("--till-date", required=True)
    parser.add_argument("--min-ch-date", default="")
    parser.add_argument("--max-workers", type=int, default=4)
    parser.add_argument("--pause-seconds", type=float, default=0.10)
    parser.add_argument("--dump-json", default="")
    parser.add_argument("--insert-ch", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    d_from = date.fromisoformat(args.from_date)
    d_till = date.fromisoformat(args.till_date)
    min_ch = date.fromisoformat(args.min_ch_date) if args.min_ch_date else None

    if args.mode == "futoi":
        items = fetch_futoi_positions(
            date_from=d_from,
            date_till=d_till,
            max_workers=args.max_workers,
            pause_seconds=args.pause_seconds,
        )
    elif args.mode == "oos-recent":
        items = fetch_oos_positions(
            date_from=d_from,
            date_till=d_till,
            canonicals=tuple(OOS_ACTIVE_ASSETS_BY_CANONICAL),
            max_workers=args.max_workers,
            pause_seconds=args.pause_seconds,
            probe_holiday=True,
        )
    else:
        items = fetch_oos_positions(
            date_from=d_from,
            date_till=d_till,
            canonicals=OOS_ONLY_CANONICALS,
            max_workers=args.max_workers,
            pause_seconds=args.pause_seconds,
            probe_holiday=True,
        )

    dates = sorted({i.trade_date for i in items})
    keys = sorted({i.canonical_key for i in items})
    logger.info(
        "Fetched mode=%s rows=%d unique_dates=%d (%s..%s) unique_keys=%d",
        args.mode,
        len(items),
        len(dates),
        dates[0] if dates else "-",
        dates[-1] if dates else "-",
        len(keys),
    )

    if args.dump_json:
        out_path = Path(args.dump_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps([i.to_dict() for i in items], ensure_ascii=False), encoding="utf-8")
        logger.info("Dumped %d rows to %s", len(items), out_path)

    if args.insert_ch:
        n = insert_positions_clickhouse(items, min_trade_date=min_ch)
        logger.info("Inserted %d rows into ClickHouse %s", n, _TABLE_NAME)
    return 0


if __name__ == "__main__":
    sys.exit(main())
