"""Regression tests for Batch 196 (Stages 791–794) font caches, fast PNG & poller client ownership."""

from __future__ import annotations

import ast
from datetime import UTC, date, datetime
from io import BytesIO
from pathlib import Path

import httpx
from PIL import Image

from tinvest_signal_engine.adapters import (
    asset_position_cards,
    channel_performance_card,
    visual_cards,
)
from tinvest_signal_engine.adapters.news_hub import (
    MultiSourceNewsPoller,
    RedisNewsHubStore,
)
from tinvest_signal_engine.domain.asset_positions import (
    AssetPositionGroup,
    AssetPositionReport,
    AssetPositionSection,
)


def _has_top_level_pil_import(path: Path) -> bool:
    tree = ast.parse(path.read_text())
    for node in tree.body:
        if isinstance(node, ast.Import) and any(a.name == "PIL" or a.name.startswith("PIL.") for a in node.names):
            return True
        if isinstance(node, ast.ImportFrom) and node.module and (node.module == "PIL" or node.module.startswith("PIL.")):
            return True
    return False


def test_visual_cards_load_font_caches_and_returns_same_instance() -> None:
    """visual_cards._load_font caches Truetype font objects and eliminates repeat disk loads."""
    visual_cards._load_font.cache_clear()
    f1 = visual_cards._load_font(18, bold=False)
    f2 = visual_cards._load_font(18, bold=False)
    assert f1 is f2
    assert visual_cards._load_font.cache_info().hits >= 1


def test_channel_performance_font_caches_and_preserves_lazy_pil() -> None:
    """channel_performance_card._font caches fonts and all 3 renderers keep PIL lazy."""
    channel_performance_card._font.cache_clear()
    f1 = channel_performance_card._font(24, bold=True, mono=True)
    f2 = channel_performance_card._font(24, bold=True, mono=True)
    assert f1 is f2
    assert channel_performance_card._font.cache_info().hits >= 1

    root = Path(__file__).resolve().parent.parent
    for rel in (
        "src/tinvest_signal_engine/adapters/visual_cards.py",
        "src/tinvest_signal_engine/adapters/channel_performance_card.py",
        "src/tinvest_signal_engine/adapters/asset_position_cards.py",
    ):
        assert not _has_top_level_pil_import(root / rel), f"Unexpected top-level PIL import in {rel}"


def test_asset_position_cards_font_cache_and_fast_png_roundtrip() -> None:
    """asset_position_cards._font caches fonts and compress_level=3 yields bit-exact PNGs."""
    asset_position_cards._font.cache_clear()
    f1 = asset_position_cards._font(32)
    f2 = asset_position_cards._font(32)
    assert f1 is f2
    assert asset_position_cards._font.cache_info().hits >= 1

    section = AssetPositionSection(
        source="MOEX",
        market_id="SiZ6",
        period="daily",
        trading_day=date(2026, 12, 18),
        previous_day=date(2026, 12, 17),
        source_event_at=datetime(2026, 12, 18, 0, 0, tzinfo=UTC),
        groups=(
            AssetPositionGroup("individuals", 1200, 800, 1100, 900),
            AssetPositionGroup("legal_entities", 800, 1200, 900, 1100),
        ),
        source_url="https://www.moex.com/ru/derivatives/futures-on-currency/siz6",
        source_sha256="a" * 64,
        open_interest=2000,
        previous_open_interest=2000,
        comparison_method="exchange_reported_daily_change",
        reported_gross_open_positions=4000,
        previous_reported_gross_open_positions=4000,
    )
    payload = asset_position_cards.asset_report_payload(AssetPositionReport("usd_rub", (section,)))
    png1 = asset_position_cards.render_asset_positions_png(payload)
    png2 = asset_position_cards.render_asset_positions_png(payload)
    img1 = Image.open(BytesIO(png1)).convert("RGB")
    img2 = Image.open(BytesIO(png2)).convert("RGB")
    assert img1.width == 1080
    assert img1.tobytes() == img2.tobytes()


def test_multisource_news_poller_does_not_close_external_client() -> None:
    """Caller-provided httpx.Client remains open after MultiSourceNewsPoller.close()."""
    client = httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(304)))
    poller = MultiSourceNewsPoller(
        store=RedisNewsHubStore(None),
        feeds=(),
        client=client,
    )
    poller.close()
    assert not client.is_closed
    client.close()


def test_multisource_news_poller_closes_owned_client() -> None:
    """Internally created httpx.Client is closed by MultiSourceNewsPoller.close()."""
    poller = MultiSourceNewsPoller(store=RedisNewsHubStore(None), feeds=())
    poller.close()
    assert poller._direct_client.is_closed
