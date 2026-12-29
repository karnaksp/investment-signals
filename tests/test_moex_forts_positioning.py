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
from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
    ALPHA_LAB_SHADOW_SIGNAL_TYPES,
)
from tinvest_signal_engine.domain.moex_forts_positioning import (
    FortsAssetPosition,
    FortsPositioningSnapshot,
    FortsPositioningZScores,
    build_redis_positioning_payload,
    compute_rolling_positioning_zscores,
    evaluate_intraday_positioning_multiplier,
    evaluate_swing_positioning_adjustment,
    format_oi_overview_html,
    format_oi_ticker_html,
    format_positioning_badge_ru,
    format_positioning_snap_line_ru,
    parse_redis_positioning_payload,
    resolve_positioning_for_ticker,
    resolve_positioning_zscores_for_ticker,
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


def test_causal_rolling_zscores_and_validated_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    # Build 60 prior sessions alternating -100 / +100 around 0 (mean=0, std=100), plus latest = +200 -> Z=+2.0
    hist = [
        (f"2026-09-{(i // 20) + 1:02d}T{i:02d}", -100 if i % 2 == 0 else 100, 50.0 if i % 2 == 0 else 54.0, -10 if i % 2 == 0 else 10)
        for i in range(60)
    ]
    assert compute_rolling_positioning_zscores("MIX", hist, window=60) is None
    hist_plus = [*hist, ("2026-12-24", 200, 56.0, 30)]
    z = compute_rolling_positioning_zscores("MIX", hist_plus, window=60)
    assert z is not None
    assert z.juridical_net_mean == pytest.approx(0.0, abs=1e-6)
    assert z.juridical_net_std == pytest.approx(100.0, abs=1e-6)
    assert z.juridical_net_zscore == pytest.approx(2.0, abs=1e-6)
    assert z.retail_long_pct_zscore == pytest.approx(2.0, abs=1e-6)
    assert z.delta_jur_net_zscore == pytest.approx(3.0, abs=1e-6)

    # Zero-std baseline returns None for Z instead of ZeroDivisionError
    flat = [(f"2026-10-{i:02d}", 10, 50.0, 0) for i in range(1, 63)]
    z_flat = compute_rolling_positioning_zscores("SBER", flat, window=60)
    assert z_flat is not None
    assert z_flat.juridical_net_zscore is None
    assert evaluate_swing_positioning_adjustment(z_flat, "long") == (0, False, "")

    # SWING +1 / -1 rule on Z_60
    delta_l, aligned_l, reason_l = evaluate_swing_positioning_adjustment(z, "long")
    assert delta_l == 1
    assert aligned_l is True
    assert "Z₆₀" in reason_l
    delta_s, aligned_s, reason_s = evaluate_swing_positioning_adjustment(z, "short")
    assert delta_s == -1
    assert aligned_s is False
    assert "Против" in reason_s
    z_neu = FortsPositioningZScores("MIX", "2026-12-24", 60, 61, 0.0, 100.0, 0.5)
    assert evaluate_swing_positioning_adjustment(z_neu, "long") == (0, False, "")

    # Intraday 1.30x multiplier applies ONLY to validated Alpha Lab cohort when opposed
    sample_alpha = next(iter(ALPHA_LAB_SHADOW_SIGNAL_TYPES))
    mult_op, note_op = evaluate_intraday_positioning_multiplier(z, "short", signal_type=sample_alpha)
    assert mult_op == pytest.approx(1.30)
    assert "против" in note_op
    assert evaluate_intraday_positioning_multiplier(z, "long", signal_type=sample_alpha) == (1.0, "")
    assert evaluate_intraday_positioning_multiplier(z, "short", signal_type="confirmed_impulse_short") == (1.0, "")
    assert evaluate_intraday_positioning_multiplier(z, "short", signal_type="price_jump") == (1.0, "")

    # Redis roundtrip preserves stats_60d and resolves via alias/root
    snap = FortsPositioningSnapshot(
        trade_date="2026-12-24",
        updated_at=datetime(2026, 12, 25, 6, 0, tzinfo=UTC),
        items=_sample_snapshot().items,
        stats_60d=(z,),
    )
    parsed = parse_redis_positioning_payload(build_redis_positioning_payload(snap))
    assert parsed is not None
    resolved_z = resolve_positioning_zscores_for_ticker(parsed, "MXH7")
    assert resolved_z is not None
    assert resolved_z.juridical_net_zscore == pytest.approx(2.0)
    assert resolve_positioning_zscores_for_ticker(parsed, "SBER") is None

    # Badge renders Z_60 even when retail_long_pct is neutral (50%)
    neutral_pos = FortsAssetPosition(
        canonical_key="MIX",
        display_name_ru="Индекс МосБиржи",
        category="index",
        source_assets=("MIX",),
        trade_date="2026-12-24",
        fiz_long=50_000,
        fiz_short=50_000,
        jur_long=50_000,
        jur_short=50_000,
        total_oi=200_000,
    )
    badge = format_positioning_badge_ru(neutral_pos, signal_direction="short", z_scores=z)
    assert "Z₆₀ +2.0" in badge
    assert "против юрлиц" in badge
    card = format_oi_ticker_html(neutral_pos, requested_ticker="MXH7", z_scores=z)
    assert "кэри-поправка" in card
    assert "+2.00" in card

    # ClickHouse load_rolling_zscores uses argMax (no FINAL)
    monkeypatch.setenv("CLICKHOUSE_HTTP_URL", "http://ch.local:8123")
    monkeypatch.setenv("CLICKHOUSE_DATABASE", "signal_engine")
    monkeypatch.setenv("CLICKHOUSE_USERNAME", "u")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "p")
    seen_sql: list[str] = []
    tsv_lines = [
        f"2026-09-{i:02d}\tSBER\t{-100 if i % 2 == 0 else 100}\t50.0\t0" for i in range(1, 31)
    ] + [
        f"2026-10-{i:02d}\tSBER\t{-100 if i % 2 == 0 else 100}\t50.0\t0" for i in range(1, 31)
    ] + ["2026-11-01\tSBER\t250\t52.0\t50"]

    def _fake_post(url: str, *, content: bytes, **_kw: Any) -> httpx.Response:
        seen_sql.append(content.decode("utf-8"))
        return httpx.Response(200, text="\n".join(tsv_lines), request=httpx.Request("POST", url))

    ch = ClickHouseFortsPositioningStore(post_fn=_fake_post)
    out = ch.load_rolling_zscores(window=60)
    assert "FINAL" not in seen_sql[0].upper()
    assert "argMax(juridical_net, updated_at)" in seen_sql[0]
    assert out["SBER"].juridical_net_zscore == pytest.approx(2.5, abs=1e-6)


def test_positioning_badge_and_humanize_resolve_abs_vs_zscore_mismatch() -> None:
    from tinvest_signal_engine.domain.signal_horizon import (
        humanize_swing_positioning_ru,
    )

    net_short_pos = FortsAssetPosition(
        canonical_key="SBER",
        display_name_ru="Сбер",
        category="equity",
        source_assets=("SBRF",),
        trade_date="2026-12-29",
        fiz_long=300_000,
        fiz_short=100_000,
        jur_long=100_000,
        jur_short=300_000,
        total_oi=400_000,
    )
    z_bull = FortsPositioningZScores(
        canonical_key="SBER",
        trade_date="2026-12-29",
        window_days=60,
        n_history=60,
        juridical_net_mean=-260_000.0,
        juridical_net_std=30_000.0,
        juridical_net_zscore=1.8,
    )
    badge_long = format_positioning_badge_ru(net_short_pos, signal_direction="long", z_scores=z_bull)
    assert "юрлица сокращают шорт (Z₆₀)" in badge_long
    assert "по юрлицам" not in badge_long

    text_long = humanize_swing_positioning_ru(badge_long, direction="long")
    assert "держат чистый шорт" in text_long
    assert "но их шорт заметно ниже 60-дневной нормы" in text_long
    assert "в сторону крупного капитала" not in text_long

    # Legacy queued badge with opposite absolute side also resolves without contradiction
    legacy_badge = "👥 MOEX (SBRF): физ 75% лонг · юр нетто шорт -200k, Z₆₀ +1.8 · по юрлицам (Z₆₀)"
    text_legacy = humanize_swing_positioning_ru(legacy_badge, direction="long")
    assert "но их шорт заметно ниже 60-дневной нормы" in text_legacy
    assert "в сторону крупного капитала" not in text_legacy

    # When SHORT matches net SHORT, keeps direct alignment wording
    badge_short_ok = "👥 MOEX (SBRF): физ 75% лонг · юр нетто шорт -200k, Z₆₀ -2.1 · по юрлицам (Z₆₀)"
    text_short = humanize_swing_positioning_ru(badge_short_ok, direction="short")
    assert "в сторону крупного капитала" in text_short

    # Symmetric: net LONG juridicals reducing long on SHORT signal
    net_long_pos = FortsAssetPosition(
        canonical_key="GOLD",
        display_name_ru="Золото",
        category="commodity",
        source_assets=("GOLD",),
        trade_date="2026-12-29",
        fiz_long=100_000,
        fiz_short=200_000,
        jur_long=200_000,
        jur_short=100_000,
        total_oi=300_000,
    )
    z_bear = FortsPositioningZScores(
        canonical_key="GOLD",
        trade_date="2026-12-29",
        window_days=60,
        n_history=60,
        juridical_net_mean=160_000.0,
        juridical_net_std=30_000.0,
        juridical_net_zscore=-1.8,
    )
    badge_short = format_positioning_badge_ru(net_long_pos, signal_direction="short", z_scores=z_bear)
    assert "юрлица сокращают лонг (Z₆₀)" in badge_short
    assert "по юрлицам" not in badge_short
    text_short_div = humanize_swing_positioning_ru(badge_short, direction="short")
    assert "но их лонг заметно ниже 60-дневной нормы" in text_short_div
    assert "в сторону крупного капитала" not in text_short_div
