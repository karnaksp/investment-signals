"""Batch 111 tests: 100% auto-fitted KPI cards, zero legacy _lookup_price in services, & caption polish."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import re
from types import SimpleNamespace

from PIL import Image, ImageDraw

from tinvest_signal_engine.adapters.visual_cards import (
    _draw_kpi_val,
    _load_font,
    render_market_compass_png,
    render_news_board_png,
    render_portfolio_stress_png,
    render_sector_bars_png,
)
from tinvest_signal_engine.domain.chart_models import SectorBarItem, SectorPerformanceData
from tinvest_signal_engine.domain.trader_profile import ManualPosition, TraderProfile
from tinvest_signal_engine.services import trader_copilot_service as tcs

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_visual_cards_has_zero_raw_kpi_val_font_draws() -> None:
    vc_path = Path("src/tinvest_signal_engine/adapters/visual_cards.py")
    raw_hits = [
        f"{i}: {line.strip()[:120]}"
        for i, line in enumerate(vc_path.read_text(encoding="utf-8").splitlines(), 1)
        if re.search(r"\bfont\s*=\s*f_kpi_val\b", line)
    ]
    assert not raw_hits, "Raw font=f_kpi_val draws remain:\n" + "\n".join(raw_hits)


def test_services_have_zero_legacy_lookup_price_references() -> None:
    hits: list[str] = []
    for path in sorted(Path("src/tinvest_signal_engine/services").glob("*.py")):
        for i, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if "_lookup_price" in line:
                hits.append(f"{path}:{i}: {line.strip()}")
    assert not hits, "Legacy _lookup_price reference found in services/:\n" + "\n".join(hits)


def test_draw_kpi_val_shrinks_and_clamps_long_text() -> None:
    img = Image.new("RGBA", (600, 120), (255, 255, 255, 255))
    d = ImageDraw.Draw(img)
    base = _load_font(28, bold=True)
    _draw_kpi_val(
        d,
        20,
        20,
        "Очень длинное значение KPI · 12 контанго / 3 бэкворд. / 1 флэт",
        240,
        (15, 23, 42, 255),
        base_font=base,
    )
    # Non-white pixels should stay strictly inside right edge (x <= 265 accounting for anti-aliasing)
    px = img.load()
    max_x = 0
    for y in range(120):
        for x in range(600):
            if px[x, y][:3] != (255, 255, 255):
                if x > max_x:
                    max_x = x
    assert 40 < max_x <= 265, f"Text overflowed max_width: max_x={max_x}"


def test_pos_close_si_uses_canonical_active_front_month_price(monkeypatch) -> None:
    recorded = []
    pos = ManualPosition(
        ticker="SI",
        side="long",
        entry_price=80_000.0,
        opened_at="2026-12-18T10:00:00+00:00",
        note="test",
    )
    prof = TraderProfile(positions=(pos,))

    class _FakeProfileStore:
        def __init__(self, rc):
            self.saved = None

        def load(self):
            return prof

        def save(self, updated):
            self.saved = updated

    class _FakeJournalStore:
        def __init__(self, rc):
            pass

        def append(self, trade):
            recorded.append(trade)
            return [trade]

    class _FakeRedis:
        def get(self, key):
            return None

    import json

    moex_prices = {
        "SIZ5_SPBFUT": {"last": 99_999.0},  # expired!
        "SIBN_SPBFUT": {"last": 500.0},     # equity distractor!
        "SIH7_SPBFUT": {"last": 82_000.0},  # active front-month!
    }

    class _PricesRedis(_FakeRedis):
        def get(self, key):
            if key == "market:moex:prices":
                return json.dumps(moex_prices)
            return None

    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", lambda: _PricesRedis())
    monkeypatch.setattr("tinvest_signal_engine.adapters.redis_trader_profile.RedisTraderProfileStore", _FakeProfileStore)
    monkeypatch.setattr("tinvest_signal_engine.adapters.redis_trade_journal.RedisTradeJournalStore", _FakeJournalStore)

    reply = tcs._render_zero_token_command("/pos", "/pos close SI")
    assert "journal" in reply.lower()
    assert len(recorded) == 1
    assert recorded[0].exit_price == 82_000.0
    assert recorded[0].pnl_pct > 0


def test_updated_kpi_cards_smoke_render_cleanly() -> None:
    sec_data = SectorPerformanceData(
        bars=(
            SectorBarItem("Финансы и банки (очень длинное)", 1.5, 6, 2, 8, "SBER", 2.5),
            SectorBarItem("Энергетика и пром.", -0.8, 2, 7, 9, "SGZH", -2.1),
        ),
        total_instruments=17,
        session_label="Выходной (пред. сессия)",
        updated_label="00:15 МСК",
    )
    assert render_sector_bars_png(sec_data).startswith(_PNG_MAGIC)

    stress_report = SimpleNamespace(
        source_label="Бумажный портфель (длинное название)",
        total_exposure_rub=1_500_000.0,
        top_risk_ticker="SBER",
        top_risk_share_pct=65.0,
        n_positions=3,
        max_beta=1.42,
        var_1d_rub=42_500.0,
        scenarios=(
            SimpleNamespace(shock_pct=-5.0, pnl_rub=-106_500.0, pnl_pct=-7.1),
            SimpleNamespace(shock_pct=0.0, pnl_rub=0.0, pnl_pct=0.0),
            SimpleNamespace(shock_pct=5.0, pnl_rub=106_500.0, pnl_pct=7.1),
        ),
    )
    assert render_portfolio_stress_png(stress_report, updated_label="00:15 МСК").startswith(_PNG_MAGIC)

    compass = SimpleNamespace(
        regime_ru="Осторожно-бычий режим (пред. сессия)",
        score=62,
        summary_ru="Умеренный рост на спокойном объёме",
        imoex_change_pct=0.85,
        usd_rub_last=78.45,
        usd_rub_change_pct=-0.12,
        brent_last=64.35,
        gold_last=4359.70,
        advancing=42,
        declining=23,
        session_phase_ru="Биржа закрыта",
        fx_contour_ru="Нейтральный",
        drivers=("Фьючерсы в контанго", "Стабильная нефть"),
    )
    assert render_market_compass_png(compass, updated_label="00:15 МСК").startswith(_PNG_MAGIC)

    news_items = (
        SimpleNamespace(
            title="Очень длинный заголовок новости про ставку ЦБ РФ и дивиденды Сбербанка",
            source="Interfax",
            tickers=("SBER", "GAZP"),
            sentiment="positive",
            importance="high",
            published_at=datetime(2026, 12, 19, 18, 0, tzinfo=timezone.utc),
        ),
    )
    assert render_news_board_png(news_items, updated_label="00:15 МСК").startswith(_PNG_MAGIC)
