"""Tests for MOEX FORTS positioning domain, adapter, Dark Pro /oi PNG card, and UI wiring."""

from __future__ import annotations

import io
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from PIL import Image

from tinvest_signal_engine.adapters.moex_forts_positioning import (
    ClickHouseFortsPositioningStore,
    RedisFortsPositioningStore,
    parse_open_option_rows,
)
from tinvest_signal_engine.adapters.visual_cards import render_forts_positioning_png
from tinvest_signal_engine.domain.moex_forts_positioning import (
    FortsAssetPosition,
    FortsPositioningSnapshot,
    build_redis_positioning_payload,
    format_oi_overview_html,
    format_oi_ticker_html,
    format_positioning_badge_ru,
    format_positioning_snap_line_ru,
    parse_redis_positioning_payload,
    resolve_positioning_for_ticker,
)
from tinvest_signal_engine.domain.telegram_commands import (
    ZERO_TOKEN_COMMANDS,
    _COMMAND_ALIASES,
)
from tinvest_signal_engine.domain.ticker_snapshot import (
    TickerSnapshotData,
    format_ticker_snapshot_html,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services.swing_scanner_service import _load_positioning_map
from tinvest_signal_engine.signal_locale import build_telegram_html, format_plain_alert_ru


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}

    def get(self, key: str) -> str | None:
        return self.kv.get(key)

    def set(self, key: str, value: str, ex: int | None = None) -> None:
        self.kv[key] = value

    def exists(self, key: str) -> int:
        return 1 if key in self.kv else 0


def _sample_snapshot() -> FortsPositioningSnapshot:
    now = datetime(2026, 12, 25, 6, 0, tzinfo=UTC)
    return FortsPositioningSnapshot(
        trade_date="2026-12-24",
        updated_at=now,
        items=(
            FortsAssetPosition(
                canonical_key="SBER",
                display_name_ru="Сбер",
                category="equity",
                source_assets=("SBRF", "SBERF"),
                trade_date="2026-12-24",
                fiz_long=190_533,
                fiz_short=61_139,
                jur_long=91_998,
                jur_short=221_392,
                total_oi=565_062,
                delta_fiz_long=4_200,
                delta_fiz_short=-500,
                delta_jur_long=-1_100,
                delta_jur_short=3_600,
                fiz_long_num=12_400,
                fiz_short_num=3_200,
                jur_long_num=85,
                jur_short_num=110,
            ),
            FortsAssetPosition(
                canonical_key="VTBR",
                display_name_ru="ВТБ",
                category="equity",
                source_assets=("VTBR",),
                trade_date="2026-12-24",
                fiz_long=355_625,
                fiz_short=28_289,
                jur_long=2_535,
                jur_short=329_871,
                total_oi=716_320,
                delta_jur_short=12_000,
            ),
            FortsAssetPosition(
                canonical_key="OZON",
                display_name_ru="Ozon",
                category="equity",
                source_assets=("OZON",),
                trade_date="2026-12-24",
                fiz_long=128_641,
                fiz_short=152_485,
                jur_long=88_076,
                jur_short=64_232,
                total_oi=433_434,
            ),
            FortsAssetPosition(
                canonical_key="MIX",
                display_name_ru="Индекс МосБиржи",
                category="index",
                source_assets=("MIX",),
                trade_date="2026-12-24",
                fiz_long=86_708,
                fiz_short=71_124,
                jur_long=40_009,
                jur_short=55_593,
                total_oi=253_434,
            ),
        ),
    )


def test_domain_resolution_roundtrip_and_formatters() -> None:
    snap = _sample_snapshot()
    payload = build_redis_positioning_payload(snap)
    parsed = parse_redis_positioning_payload(payload)
    assert parsed is not None
    assert parsed.trade_date == "2026-12-24"
    assert len(parsed.items) == 4

    # Spot equities, quarterly futures, perpetuals, and roots all resolve
    assert resolve_positioning_for_ticker(parsed, "SBER") is not None
    assert resolve_positioning_for_ticker(parsed, "SRH7").canonical_key == "SBER"  # type: ignore[union-attr]
    assert resolve_positioning_for_ticker(parsed, "SBERF").canonical_key == "SBER"  # type: ignore[union-attr]
    assert resolve_positioning_for_ticker(parsed, "MXH7").canonical_key == "MIX"  # type: ignore[union-attr]
    assert resolve_positioning_for_ticker(parsed, "IMOEXF").canonical_key == "MIX"  # type: ignore[union-attr]
    assert resolve_positioning_for_ticker(parsed, "UNKNOWN_XYZ") is None

    sber = resolve_positioning_for_ticker(parsed, "SBER")
    assert sber is not None
    assert sber.retail_long_pct == pytest.approx(75.7, abs=0.2)
    assert sber.juridical_net == 91_998 - 221_392
    assert sber.is_notable_crowding is True

    badge = format_positioning_badge_ru(sber, signal_direction="short", requested_ticker="SBER")
    assert "фьюч SBRF+SBERF" in badge
    assert "по юрлицам" in badge

    snap_line = format_positioning_snap_line_ru(sber, requested_ticker="SBER")
    assert "MOEX фьюч SBRF+SBERF" in snap_line

    ov = format_oi_overview_html(parsed)
    assert "VTBR" in ov and "/oi SBER" in ov

    detail = format_oi_ticker_html(sber, requested_ticker="SBER")
    assert "прокси по фьючерсам MOEX" in detail
    assert "12400" in detail or "Участники" in detail

    # Swing scanner compatibility via existing _load_positioning_map
    rc = _FakeRedis()
    RedisFortsPositioningStore(rc).save(snap)
    pos_map = _load_positioning_map(rc)
    assert "SBER" in pos_map and "SR" in pos_map and "VTBR" in pos_map and "MX" in pos_map
    assert pos_map["VTBR"][1] == -1


def test_parse_open_option_rows_spaced_ints() -> None:
    rows = [
        {"Name": "Кол-во", "PhysicalLong": "107\u00a0746", "PhysicalShort": "44 639", "JuridicalLong": "55\u00a0888", "JuridicalShort": "118\u00a0995", "Summary": "327\u00a0268"},
        {"Name": "Изм.", "PhysicalLong": "+1\u00a0200", "PhysicalShort": "-300", "JuridicalLong": "-500", "JuridicalShort": "+1\u00a0000"},
        {"Name": "%", "PhysicalLong": "1,1"},
        {"Name": "Кол-во лиц", "PhysicalLong": "5\u00a0100", "PhysicalShort": "1\u00a0200", "JuridicalLong": "40", "JuridicalShort": "55"},
    ]
    parsed = parse_open_option_rows(rows)
    assert parsed is not None
    assert parsed["fiz_long"] == 107_746
    assert parsed["delta_fiz_long"] == 1_200
    assert parsed["jur_short_num"] == 55


def test_clickhouse_forts_positioning_store(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLICKHOUSE_HTTP_URL", "http://ch.local:8123")
    monkeypatch.setenv("CLICKHOUSE_DATABASE", "signal_engine")
    monkeypatch.setenv("CLICKHOUSE_USERNAME", "u")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "p")
    calls: list[str] = []

    def _fake_post(url: str, *, params: Any, content: bytes, auth: Any, timeout: float, trust_env: bool) -> httpx.Response:
        calls.append(content.decode("utf-8"))
        return httpx.Response(200, text="", request=httpx.Request("POST", url))

    ch = ClickHouseFortsPositioningStore(post_fn=_fake_post)
    assert ch.ensure_table(force=True) is True
    n = ch.upsert_snapshot(_sample_snapshot())
    assert n == 4
    assert any("CREATE TABLE IF NOT EXISTS signal_engine.moex_forts_positions_daily" in c for c in calls)
    assert any("INSERT INTO signal_engine.moex_forts_positions_daily FORMAT JSONEachRow" in c for c in calls)


def test_render_forts_positioning_dark_png_and_ui_wiring() -> None:
    snap = _sample_snapshot()
    png = render_forts_positioning_png(snap, updated_label="14:50 МСК")
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    img = Image.open(io.BytesIO(png)).convert("RGB")
    assert img.width == 1280 and img.height > 400
    # Dark Pro background check at corner
    r, g, b = img.getpixel((6, 6))
    assert r < 40 and g < 45 and b < 60

    assert "/oi" in ZERO_TOKEN_COMMANDS
    assert _COMMAND_ALIASES.get("/positions") == "/oi"
    assert _COMMAND_ALIASES.get("/futoi") == "/oi"

    # /snap HTML includes MOEX positioning line
    t_snap = TickerSnapshotData(
        ticker="SBER",
        display_name="Сбер",
        sector="Финансы",
        last_price=270.0,
        change_pct=1.2,
        moex_positioning_ru="MOEX фьюч SBRF+SBERF (2026-12-24): физ 76% Л / 24% Ш · юр шорт -129.4k",
    )
    snap_html = format_ticker_snapshot_html(t_snap)
    assert "Позиции MOEX" in snap_html and "SBRF+SBERF" in snap_html

    # Intraday HTML and plain renderers include moex_positioning_badge_ru
    sig = TriggerSignal(
        signal_id="sig-1",
        detected_at=datetime(2026, 12, 25, 11, 0, tzinfo=UTC),
        instrument_id="SBER_TQBR",
        ticker="SBER",
        class_code="TQBR",
        alias="sber",
        source_event_type="trade",
        signal_type="tqbr_bull_trap_short",
        severity=2,
        metric_value=1.0,
        baseline_value=0.1,
        z_score=3.0,
        window_seconds=60,
        summary="trap",
        payload={
            "direction": "short",
            "moex_positioning_badge_ru": "👥 MOEX (фьюч SBRF+SBERF): физ 76% лонг · юр нетто шорт -129.4k",
        },
    )
    assert "SBRF+SBERF" in build_telegram_html(
        sig,
        {"quality_tier": "high"},
        ticker_terminal_url="https://www.tbank.ru/terminal/",
        instrument_page_url="https://www.tbank.ru/invest/stocks/SBER/",
    )
    assert "SBRF+SBERF" in format_plain_alert_ru(
        sig,
        ticker_terminal_url="https://www.tbank.ru/terminal/",
        instrument_page_url="https://www.tbank.ru/invest/stocks/SBER/",
    )
