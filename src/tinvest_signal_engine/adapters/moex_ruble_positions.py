"""Public MOEX end-of-day website data, not the delayed intraday FUTOI API."""

import gzip
import json
import logging
import os
import re
import ssl
from datetime import UTC, date, datetime, time, timedelta
from hashlib import sha256
from html.parser import HTMLParser
from math import isfinite
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

import httpx

from tinvest_signal_engine.application.ruble_positions import RublePositionBatch
from tinvest_signal_engine.domain.asset_positions import (
    AssetPositionGroup,
    AssetPositionReport,
    AssetPositionSection,
)

logger = logging.getLogger(__name__)
CATALOG_URL = "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json"
OPEN_OPTION_SERVICE_URL = "https://www.moex.com/api/contract/OpenOptionService/{day}/F/{asset}/json"
PAIRS = (("usd_rub", "Si", "Si", "USDRUBF", "USDRUBTOM"),
         ("cny_rub", "CNY", "CR", "CNYRUBF", "CNYRUBTOM"),
         ("eur_rub", "Eu", "Eu", "EURRUBF", "EURRUBTOM"))
_COUNTS = "Кол-во контрактов, шт."
_DELTA = "Изменение к пред. торговому дню, шт."
_PERCENT = "Изменение к пред. торговому дню, %"
_COLUMNS = ("long_fiz", "short_fiz", "long_jur", "short_jur", "total")
_OOS_KEY_MAP = (
    ("long_fiz", "PhysicalLong"),
    ("short_fiz", "PhysicalShort"),
    ("long_jur", "JuridicalLong"),
    ("short_jur", "JuridicalShort"),
    ("total", "Summary"),
)
_SPACED_INT_RE = re.compile(r"^[+-]?\d+$")


class _NextData(HTMLParser):
    def __init__(self):
        super().__init__()
        self.active = False
        self.scripts: list[str] = []

    def handle_starttag(self, tag, attrs):
        if tag == "script" and dict(attrs).get("id") == "__NEXT_DATA__":
            if self.scripts:
                raise ValueError("duplicate public page data")
            self.active = True

    def handle_endtag(self, tag):
        if tag == "script":
            self.active = False

    def handle_data(self, data):
        if self.active:
            self.scripts.append(data)


def _integer(value) -> int:
    if type(value) is not int:
        raise ValueError("MOEX position quantities must be integers")
    return value


def _parse_spaced_int(value: object) -> int:
    if type(value) is int:
        return value
    if not isinstance(value, str):
        raise ValueError("MOEX position quantities must be integers")
    compact = re.sub(r"[\s\u00a0]+", "", value)
    if not _SPACED_INT_RE.fullmatch(compact):
        raise ValueError("MOEX position quantities must be integers")
    return int(compact)


def _parse_ru_float(value: object) -> float:
    if type(value) in (int, float):
        parsed = float(value)
    elif isinstance(value, str):
        compact = re.sub(r"[\s\u00a0]+", "", value).replace(",", ".")
        parsed = float(compact)
    else:
        raise ValueError("MOEX percentage change must be numeric")
    if not isfinite(parsed):
        raise ValueError("MOEX percentage change must be finite")
    return parsed


def _is_completed_futures_trading_day(meta: object) -> bool:
    return (
        isinstance(meta, dict)
        and meta.get("is_traded") == 1
        and meta.get("reason") != "W"
    )


def _extract_moex_page_data(body: bytes, *, security_id: str, asset: str) -> dict:
    parser = _NextData()
    parser.feed(body.decode("utf-8"))
    raw = json.loads("".join(parser.scripts))
    components = raw["props"]["pageProps"]["recursiveComponentContentProps"]
    candidates = []
    for component in components.values():
        initial = component.get("initData") if isinstance(component, dict) else None
        data = initial.get("data") if isinstance(initial, dict) else None
        if isinstance(data, dict) and "openPositions" in data:
            candidates.append(data)
    if len(candidates) != 1:
        raise ValueError("exactly one public position table is required")
    data = candidates[0]
    if data["securityData"]["SECID"] != security_id or data["securityData"]["ASSETCODE"] != asset:
        raise ValueError("MOEX page contains a different contract or asset")
    return data


def _extract_page_row_day(data: dict) -> date | None:
    table = data.get("openPositions")
    if not isinstance(table, dict) or table.get("isError") is not False:
        return None
    rows = table.get("data")
    if not isinstance(rows, list):
        return None
    for row in rows:
        if isinstance(row, dict) and row.get("title") == _COUNTS and isinstance(row.get("tradedate"), str):
            try:
                return date.fromisoformat(row["tradedate"])
            except ValueError:
                return None
    return None


def _resolve_previous_trading_day(calendar: dict, day: date) -> date:
    if calendar:
        prior = [
            date.fromisoformat(k)
            for k, v in calendar.items()
            if k < day.isoformat() and _is_completed_futures_trading_day(v)
        ]
        if not prior:
            raise ValueError("previous MOEX session is unavailable")
        before = max(prior)
    else:
        before = day - timedelta(days=1)
        while before.weekday() >= 5:
            before -= timedelta(days=1)
    if (day - before).days > 14:
        raise ValueError("previous MOEX session is unavailable")
    return before


def _parse_iso_date_or_none(value: object) -> date | None:
    if not isinstance(value, str):
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def select_front_contracts(body: bytes, *, today: date) -> dict[str, str]:
    raw = json.loads(body)["securities"]
    rows = [dict(zip(raw["columns"], row, strict=False)) for row in raw["data"]]
    result = {}
    for _, asset, prefix, _, _ in PAIRS:
        candidates = [
            row
            for row in rows
            if row.get("ASSETCODE") == asset
            and re.fullmatch(re.escape(prefix) + r"[FGHJKMNQUVXZ]\d{1,2}", str(row.get("SECID", "")))
            and (ltd := _parse_iso_date_or_none(row.get("LASTTRADEDATE"))) is not None
            and ltd >= today
        ]
        if candidates:
            result[asset] = min(candidates, key=lambda row: (row["LASTTRADEDATE"], row["SECID"]))["SECID"]
    return result


def parse_moex_position_page(body: bytes, *, security_id: str, asset: str,
                             source_url: str, as_of: datetime) -> AssetPositionSection:
    data = _extract_moex_page_data(body, security_id=security_id, asset=asset)
    table = data["openPositions"]
    if table.get("isError") is not False:
        raise ValueError("MOEX reports a position table error")
    rows = table["data"]
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError("MOEX position rows must be objects")
    selected = {}
    for title in (_COUNTS, _DELTA, _PERCENT):
        matching = [r for r in rows if r.get("title") == title]
        if len(matching) != 1:
            raise ValueError("missing or duplicate MOEX totals/change row")
        selected[title] = matching[0]
    current, changes, percentages = (selected[k] for k in (_COUNTS, _DELTA, _PERCENT))
    day = date.fromisoformat(current["tradedate"])
    if as_of.utcoffset() is None:
        raise ValueError("MOEX collection timestamp must be aware")
    today = as_of.astimezone(ZoneInfo("Europe/Moscow")).date()
    if not 1 <= (today - day).days <= 7:
        raise ValueError("MOEX report is stale, future dated or not a completed day")
    if data["openPositionsPeriod"]["tillDateIso"] != day.isoformat():
        raise ValueError("MOEX latest available date disagrees with its position rows")
    for row in selected.values():
        if row["asset"] != asset or row["type"] != "F" or row["tradedate"] != day.isoformat():
            raise ValueError("MOEX rows mix dates, instruments or futures/options")
    calendar = data["offDays"]
    if not _is_completed_futures_trading_day(calendar.get(day.isoformat())):
        raise ValueError("MOEX calendar does not confirm the report trading day")
    before = _resolve_previous_trading_day(calendar, day)
    counts = {key: _integer(current[key]) for key in _COLUMNS}
    previous = {key: counts[key] - _integer(changes[key]) for key in _COLUMNS}
    if min(*counts.values(), *previous.values()) < 0:
        raise ValueError("MOEX changes imply negative positions")
    for key in _COLUMNS:
        published = percentages[key]
        if previous[key] and (type(published) not in (float, int) or not isfinite(published)
                              or abs(published - changes[key] / previous[key] * 100) > 0.011):
            raise ValueError("MOEX percentage change disagrees with integer positions")
    groups = tuple(AssetPositionGroup(category, counts[long_key], counts[short_key], previous[long_key], previous[short_key])
                   for category, long_key, short_key in (("individuals", "long_fiz", "short_fiz"),
                                                         ("legal_entities", "long_jur", "short_jur")))
    # MOEX publishes the sum of BOTH sides. Normalize to single-count OI and
    # retain the published gross total and the reconstruction method explicitly.
    return AssetPositionSection(
        "MOEX", asset, "daily", day, before, datetime.combine(day, time.min, UTC), groups,
        source_url, sha256(body).hexdigest(), open_interest=counts["long_fiz"] + counts["long_jur"],
        previous_open_interest=previous["long_fiz"] + previous["long_jur"],
        comparison_method="exchange_reported_daily_change", reported_gross_open_positions=counts["total"],
        previous_reported_gross_open_positions=previous["total"],
    )


def parse_moex_open_option_service_json(
    body: bytes,
    *,
    asset: str,
    calendar: dict,
    source_url: str,
    as_of: datetime,
) -> AssetPositionSection:
    """Parse completed-day MOEX positions returned by OpenOptionService JSON."""
    if as_of.utcoffset() is None:
        raise ValueError("MOEX collection timestamp must be aware")
    rows = json.loads(body)
    if not isinstance(rows, list) or len(rows) < 3 or any(not isinstance(r, dict) for r in rows[:3]):
        raise ValueError("MOEX OpenOptionService rows must be at least 3 objects")
    current, changes, percentages = rows[0], rows[1], rows[2]
    row_dates = {
        datetime.strptime(str(r["Date"]).strip(), "%d.%m.%Y").replace(tzinfo=UTC).date()
        for r in (current, changes, percentages)
    }
    if len(row_dates) != 1:
        raise ValueError("MOEX OpenOptionService rows mix dates")
    day = next(iter(row_dates))
    today = as_of.astimezone(ZoneInfo("Europe/Moscow")).date()
    if not 1 <= (today - day).days <= 7:
        raise ValueError("MOEX report is stale, future dated or not a completed day")
    if calendar and not _is_completed_futures_trading_day(calendar.get(day.isoformat())):
        raise ValueError("MOEX calendar does not confirm the report trading day")
    before = _resolve_previous_trading_day(calendar, day)
    counts = {norm: _parse_spaced_int(current[raw_k]) for norm, raw_k in _OOS_KEY_MAP}
    deltas = {norm: _parse_spaced_int(changes[raw_k]) for norm, raw_k in _OOS_KEY_MAP}
    previous = {key: counts[key] - deltas[key] for key in _COLUMNS}
    if min(*counts.values(), *previous.values()) < 0:
        raise ValueError("MOEX changes imply negative positions")
    for norm, raw_k in _OOS_KEY_MAP:
        if previous[norm]:
            published = _parse_ru_float(percentages[raw_k])
            if abs(published - deltas[norm] / previous[norm] * 100) > 0.015:
                raise ValueError("MOEX percentage change disagrees with integer positions")
    groups = tuple(
        AssetPositionGroup(
            category,
            counts[long_key],
            counts[short_key],
            previous[long_key],
            previous[short_key],
        )
        for category, long_key, short_key in (
            ("individuals", "long_fiz", "short_fiz"),
            ("legal_entities", "long_jur", "short_jur"),
        )
    )
    return AssetPositionSection(
        "MOEX",
        asset,
        "daily",
        day,
        before,
        datetime.combine(day, time.min, UTC),
        groups,
        source_url,
        sha256(body).hexdigest(),
        open_interest=counts["long_fiz"] + counts["long_jur"],
        previous_open_interest=previous["long_fiz"] + previous["long_jur"],
        comparison_method="exchange_reported_daily_change",
        reported_gross_open_positions=counts["total"],
        previous_reported_gross_open_positions=previous["total"],
    )


class MoexRublePositionSource:
    def __init__(self, *, cache_dir: Path, client: httpx.Client | None = None):
        self._cache_dir = cache_dir
        self._owns_client = client is None
        self._client = client or httpx.Client(
            timeout=httpx.Timeout(20.0, connect=10.0),
            follow_redirects=True,
            verify=ssl.create_default_context(),
            headers={"User-Agent": "investment-signals-daily-report/1.0"},
        )

    def _get(self, url: str, **kwargs) -> bytes:
        response = self._client.get(url, **kwargs)
        response.raise_for_status()
        return response.content

    def _archive(self, body: bytes, section: AssetPositionSection, *, ext: str = ".html.gz") -> None:
        self._cache_dir.mkdir(parents=True, exist_ok=True)
        path = self._cache_dir / f"{section.trading_day}-{section.market_id}-{section.source_sha256[:16]}{ext}"
        if path.exists():
            return
        with NamedTemporaryFile(dir=self._cache_dir, delete=False) as stream:
            temporary = Path(stream.name)
            try:
                stream.write(gzip.compress(body, mtime=0))
                stream.flush()
                os.fsync(stream.fileno())
                temporary.replace(path)
            finally:
                temporary.unlink(missing_ok=True)

    def _load_completed_day_fallback(
        self,
        *,
        body: bytes,
        security_id: str,
        asset_id: str,
        as_of: datetime,
    ) -> AssetPositionSection:
        today_msk = as_of.astimezone(ZoneInfo("Europe/Moscow")).date()
        data = _extract_moex_page_data(body, security_id=security_id, asset=asset_id)
        if _extract_page_row_day(data) != today_msk:
            raise ValueError("MOEX report is stale, future dated or not a completed day")
        calendar = data.get("offDays") if isinstance(data.get("offDays"), dict) else {}
        target_day = _resolve_previous_trading_day(calendar, today_msk)
        api_url = OPEN_OPTION_SERVICE_URL.format(day=target_day.isoformat(), asset=asset_id)
        api_body = self._get(api_url)
        section = parse_moex_open_option_service_json(
            api_body,
            asset=asset_id,
            calendar=calendar,
            source_url=api_url,
            as_of=as_of,
        )
        self._archive(api_body, section, ext=".json.gz")
        return section

    def load(self, *, as_of: datetime) -> RublePositionBatch:
        if as_of.utcoffset() is None:
            raise ValueError("ruble timestamp must be aware")
        try:
            catalog = self._get(CATALOG_URL, params={"iss.meta": "off", "iss.only": "securities",
                                                   "securities.columns": "SECID,ASSETCODE,LASTTRADEDATE"})
            fronts = select_front_contracts(catalog, today=as_of.astimezone(ZoneInfo("Europe/Moscow")).date())
        except (httpx.HTTPError, OSError, ValueError, KeyError) as error:
            logger.warning("MOEX ruble catalog unavailable (%s)", type(error).__name__)
            return RublePositionBatch((), tuple(p[0] for p in PAIRS))
        reports, unavailable = [], []
        for commodity, asset, _, perpetual, perpetual_asset in PAIRS:
            try:
                security = fronts[asset]
                sources = ((security, asset, "futures-on-currency/" + security.lower()),
                           (perpetual, perpetual_asset, "perpetual-futures/" + perpetual))
                sections = []
                for security_id, asset_id, path in sources:
                    url = "https://www.moex.com/ru/derivatives/" + path
                    body = self._get(url)
                    try:
                        section = parse_moex_position_page(body, security_id=security_id, asset=asset_id,
                                                           source_url=url, as_of=as_of)
                    except ValueError as parse_err:
                        if "not a completed day" not in str(parse_err):
                            raise
                        section = self._load_completed_day_fallback(
                            body=body,
                            security_id=security_id,
                            asset_id=asset_id,
                            as_of=as_of,
                        )
                    else:
                        self._archive(body, section)
                    sections.append(section)
            except (httpx.HTTPError, OSError, ValueError, TypeError, KeyError) as error:
                logger.warning("MOEX ruble pair unavailable: %s (%s)", commodity, type(error).__name__)
                unavailable.append(commodity)
            else:
                if len({(s.trading_day, s.previous_day) for s in sections}) != 1:
                    logger.warning("MOEX ruble pair unavailable: %s (ValueError)", commodity)
                    unavailable.append(commodity)
                else:
                    reports.append(AssetPositionReport(commodity, tuple(sections)))
        return RublePositionBatch(tuple(reports), tuple(unavailable))

    def close(self):
        if self._owns_client:
            self._client.close()
