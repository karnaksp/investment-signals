"""Batch 124 tests: visual engine speedup — PNG compress_level=3, cached L-mask shadows, hero glow, & parallel CH fetch."""

from __future__ import annotations

import io
import threading

from tinvest_signal_engine.adapters.visual_cards import (
    _cached_shadow_mask,
    _draw_hero_card,
    _draw_shadow_card,
    _to_png_bytes,
)
from tinvest_signal_engine.services.visual_card_service import (
    _fetch_intraday_series_batch,
)

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_to_png_bytes_bit_exact_round_trip() -> None:
    from PIL import Image, ImageDraw

    img = Image.new("RGBA", (240, 140), (242, 245, 249, 255))
    d = ImageDraw.Draw(img)
    d.rounded_rectangle((20, 20, 220, 120), radius=18, fill=(255, 255, 255, 255), outline=(226, 232, 240, 255), width=2)
    d.ellipse((60, 45, 110, 95), fill=(16, 185, 129, 255))

    png = _to_png_bytes(img)
    assert png.startswith(_PNG_MAGIC)
    decoded = Image.open(io.BytesIO(png)).convert("RGB")
    assert decoded.tobytes() == img.convert("RGB").tobytes()


def test_cached_shadow_mask_reuses_and_clips_safely() -> None:
    from PIL import Image

    _cached_shadow_mask.cache_clear()
    base = Image.new("RGBA", (600, 300), (242, 245, 249, 255))
    _draw_shadow_card(base, (40, 40, 240, 160), radius=20, shadow_alpha=22)
    _draw_shadow_card(base, (280, 40, 480, 160), radius=20, shadow_alpha=22)
    info = _cached_shadow_mask.cache_info()
    assert info.hits >= 1
    assert base.getpixel((100, 100)) == (255, 255, 255, 255)

    # Edge clip where x0 - pad < 0 and y0 - pad < 0 must not raise
    _draw_shadow_card(base, (8, 8, 120, 80), radius=14, shadow_alpha=22)
    assert base.getpixel((60, 40)) == (255, 255, 255, 255)


def test_draw_hero_card_opaque_with_ambient_glow() -> None:
    from PIL import Image

    base = Image.new("RGBA", (1080, 300), (242, 245, 249, 255))
    _draw_hero_card(base, (40, 40, 1040, 260), radius=26, glow_rgb=(16, 185, 129))
    left_px = base.getpixel((120, 150))
    right_px = base.getpixel((860, 95))
    assert left_px[3] == 255
    assert right_px[3] == 255
    # Right-upper corner should carry noticeable green ambient glow vs left side
    assert right_px[1] > left_px[1]


def test_fetch_intraday_series_batch_empty_single_and_parallel_order() -> None:
    class _StubAdapter:
        def __init__(self) -> None:
            self._lock = threading.Lock()
            self.calls: list[str] = []

        def fetch_intraday_series(
            self,
            ticker: str,
            *,
            hours: int,
            bucket_minutes: int,
            limit: int,
        ) -> tuple[str, list[dict[str, object]]]:
            with self._lock:
                self.calls.append(ticker)
            return f"{ticker}_TQBR", [{"close_px": float(hours + bucket_minutes + limit)}]

    stub = _StubAdapter()
    assert _fetch_intraday_series_batch(stub, (), hours=24, bucket_minutes=15, limit=10) == {}

    single = _fetch_intraday_series_batch(stub, ("SBER",), hours=24, bucket_minutes=15, limit=10)
    assert list(single.keys()) == ["SBER"]
    assert single["SBER"][0] == "SBER_TQBR"

    multi = _fetch_intraday_series_batch(
        stub,
        ("SBER", "GAZP", "SBER", "LKOH", "GMKN", "YDEX"),
        hours=72,
        bucket_minutes=30,
        limit=120,
    )
    assert list(multi.keys()) == ["SBER", "GAZP", "LKOH", "GMKN", "YDEX"]
    assert multi["YDEX"][0] == "YDEX_TQBR"
    assert len(stub.calls) == 6
