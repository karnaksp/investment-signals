"""Mobile-first dark PNG visual card renderer using Pillow (0 LLM tokens, no temp files)."""

from __future__ import annotations

import io
import os
from typing import Sequence

from tinvest_signal_engine.domain.chart_models import (
    EquityCurveData,
    IntradayChartSeries,
    MarketPulseCardData,
    SectorHeatmapData,
)

# Unified dark slate palette optimized for smartphone OLED readability
_BG = (11, 16, 28)
_CARD = (20, 27, 45)
_CARD_ALT = (26, 35, 57)
_BORDER = (44, 58, 88)
_TEXT = (241, 245, 249)
_MUTED = (148, 163, 184)
_GREEN = (16, 185, 129)
_GREEN_SOFT = (16, 185, 129, 48)
_RED = (244, 63, 94)
_RED_SOFT = (244, 63, 94, 48)
_AMBER = (245, 158, 11)
_BLUE = (56, 189, 248)
_VIOLET = (167, 139, 250)

_FONT_REG_PATHS = (
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/System/Library/Fonts/Supplemental/Arial.ttf",
    "/System/Library/Fonts/Helvetica.ttc",
)
_FONT_BOLD_PATHS = (
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/System/Library/Fonts/Supplemental/Arial Bold.ttf",
    "/System/Library/Fonts/Helvetica.ttc",
)


def _load_font(size: int, *, bold: bool = False):
    from PIL import ImageFont

    candidates = _FONT_BOLD_PATHS if bold else _FONT_REG_PATHS
    for path in candidates:
        if os.path.isfile(path):
            try:
                return ImageFont.truetype(path, size=size)
            except Exception:
                continue
    return ImageFont.load_default()


def _to_png_bytes(img) -> bytes:
    buf = io.BytesIO()
    img.convert("RGB").save(buf, format="PNG", optimize=True)
    return buf.getvalue()


def _tile_color(change_pct: float) -> tuple[int, int, int]:
    if change_pct >= 2.0:
        return (6, 95, 70)
    if change_pct >= 0.8:
        return (10, 79, 66)
    if change_pct > 0.05:
        return (17, 57, 58)
    if change_pct <= -2.0:
        return (136, 19, 55)
    if change_pct <= -0.8:
        return (107, 24, 52)
    if change_pct < -0.05:
        return (68, 30, 50)
    return (35, 44, 66)


def _fmt_price(val: float) -> str:
    if val >= 1000:
        return f"{val:,.1f}".replace(",", " ")
    if val >= 10:
        return f"{val:.2f}"
    return f"{val:.4f}"


def render_ticker_chart_png(series: IntradayChartSeries) -> bytes:
    """Render a crisp 1080x680 mobile intraday price chart with VWAP, PDH/PDL, and /pos overlay."""
    from PIL import Image, ImageDraw

    w, h = 1080, 680
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img, "RGBA")

    f_title = _load_font(42, bold=True)
    f_price = _load_font(46, bold=True)
    f_sub = _load_font(22)
    f_badge = _load_font(22, bold=True)
    f_axis = _load_font(19)

    accent = _GREEN if series.change_pct >= 0 else _RED
    accent_soft = _GREEN_SOFT if series.change_pct >= 0 else _RED_SOFT

    # Header card
    draw.rounded_rectangle([28, 24, w - 28, 128], radius=22, fill=_CARD, outline=_BORDER, width=2)
    draw.text((54, 42), series.ticker, font=f_title, fill=_TEXT)
    sub_parts = [series.session_label]
    if series.spread_bps is not None and series.spread_bps > 0:
        sub_parts.append(f"спред {series.spread_bps:.1f} б.п.")
    draw.text((54, 90), " · ".join(sub_parts), font=f_sub, fill=_MUTED)

    price_str = _fmt_price(series.last_price)
    chg_str = f"{series.change_pct:+.2f}%"
    pw = draw.textlength(price_str, font=f_price)
    cw = draw.textlength(chg_str, font=f_badge)
    draw.text((w - 54 - pw - cw - 36, 48), price_str, font=f_price, fill=_TEXT)
    draw.rounded_rectangle(
        [w - 54 - cw - 24, 52, w - 54, 98],
        radius=14,
        fill=accent_soft,
        outline=accent,
        width=2,
    )
    draw.text((w - 54 - cw - 12, 62), chg_str, font=f_badge, fill=accent)

    # Chart panel
    cx0, cy0, cx1, cy1 = 28, 148, w - 28, 578
    draw.rounded_rectangle([cx0, cy0, cx1, cy1], radius=22, fill=_CARD, outline=_BORDER, width=2)

    pts = list(series.points)
    if len(pts) < 2:
        msg = "Недостаточно внутридневных тиков — график появится при активных торгах"
        tw = draw.textlength(msg, font=f_sub)
        draw.text(((w - tw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_sub, fill=_MUTED)
    else:
        px0, py0, px1, py1 = cx0 + 28, cy0 + 28, cx1 - 128, cy1 - 46
        vals = [p.price for p in pts if p.price > 0]
        vals.extend(p.vwap for p in pts if p.vwap > 0)
        for lvl in (series.pdh, series.pdl, series.position_entry):
            if lvl is not None and lvl > 0:
                # Include level only if within reasonable 8% window so chart isn't flattened
                if abs(lvl - series.last_price) / max(series.last_price, 1e-9) <= 0.08:
                    vals.append(lvl)
        vmin, vmax = min(vals), max(vals)
        pad = max((vmax - vmin) * 0.14, series.last_price * 0.0015)
        vmin -= pad
        vmax += pad
        span = max(vmax - vmin, 1e-9)

        def _xy(idx: int, val: float) -> tuple[float, float]:
            x = px0 + (idx / max(len(pts) - 1, 1)) * (px1 - px0)
            y = py1 - ((val - vmin) / span) * (py1 - py0)
            return x, y

        # Horizontal grid
        for i in range(5):
            gy = py0 + (i / 4) * (py1 - py0)
            gval = vmax - (i / 4) * span
            draw.line([(px0, gy), (px1, gy)], fill=(36, 48, 74), width=1)
            draw.text((px1 + 12, gy - 10), _fmt_price(gval), font=f_axis, fill=_MUTED)

        # Reference levels (PDH / PDL / Position)
        def _draw_level(val: float | None, label: str, color: tuple[int, int, int]) -> None:
            if val is None or val < vmin or val > vmax:
                return
            _, ly = _xy(0, val)
            for sx in range(int(px0), int(px1), 18):
                draw.line([(sx, ly), (min(sx + 10, px1), ly)], fill=color, width=2)
            draw.text((px0 + 8, max(py0, ly - 24)), f"{label} {_fmt_price(val)}", font=f_axis, fill=color)

        _draw_level(series.pdh, "PDH", _AMBER)
        _draw_level(series.pdl, "PDL", _BLUE)
        if series.position_entry is not None and series.position_side:
            p_lbl = f"POS {series.position_side.upper()}"
            _draw_level(series.position_entry, p_lbl, _VIOLET)
        for apx in series.alert_prices[:3]:
            _draw_level(apx, "ALERT", (251, 191, 36))

        # Subtle high/low range wicks per bucket
        for i, p in enumerate(pts):
            if p.high > p.low > 0:
                wx, hy = _xy(i, p.high)
                _, ly_w = _xy(i, p.low)
                draw.line([(wx, hy), (wx, ly_w)], fill=(100, 116, 139, 110), width=2)

        # Price line + area fill
        line_coords = [_xy(i, p.price) for i, p in enumerate(pts)]
        area_coords = [(px0, py1)] + line_coords + [(px1, py1)]
        draw.polygon(area_coords, fill=(accent[0], accent[1], accent[2], 34))
        draw.line(line_coords, fill=accent, width=4, joint="curve")

        # VWAP line
        vwap_coords = [_xy(i, p.vwap) for i, p in enumerate(pts) if p.vwap > 0]
        if len(vwap_coords) >= 2:
            draw.line(vwap_coords, fill=_BLUE, width=2)

        # Last dot
        lx, ly = line_coords[-1]
        draw.ellipse([lx - 7, ly - 7, lx + 7, ly + 7], fill=accent, outline=_TEXT, width=2)

        # X-axis labels
        step = max(1, len(pts) // 5)
        for i in range(0, len(pts), step):
            xx, _ = _xy(i, pts[i].price)
            draw.text((xx - 22, py1 + 10), pts[i].label, font=f_axis, fill=_MUTED)

    # Bottom pills bar
    draw.rounded_rectangle([28, 596, w - 28, h - 22], radius=18, fill=_CARD, outline=_BORDER, width=2)
    pills: list[tuple[str, tuple[int, int, int]]] = [
        ("● Цена", accent),
        ("● VWAP", _BLUE),
    ]
    if series.pdh is not None:
        pills.append((f"PDH {_fmt_price(series.pdh)}", _AMBER))
    if series.pdl is not None:
        pills.append((f"PDL {_fmt_price(series.pdl)}", _BLUE))
    if series.position_pnl_pct is not None and series.position_side:
        pc = _GREEN if series.position_pnl_pct >= 0 else _RED
        pills.append((f"POS {series.position_side.upper()} {series.position_pnl_pct:+.2f}%", pc))
    xp = 52
    for text, color in pills:
        draw.text((xp, 616), text, font=f_axis, fill=color)
        xp += int(draw.textlength(text, font=f_axis)) + 34

    return _to_png_bytes(img)


def render_moex_heatmap_png(heatmap: SectorHeatmapData) -> bytes:
    """Render a crisp 1080px-wide mobile MOEX sector heatmap card."""
    from PIL import Image, ImageDraw

    w = 1080
    sector_count = max(1, len(heatmap.sectors))
    row_h = 128
    h = 240 + sector_count * row_h + 96
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img, "RGBA")

    f_title = _load_font(36, bold=True)
    f_sub = _load_font(21)
    f_sec = _load_font(22, bold=True)
    f_tile = _load_font(22, bold=True)
    f_pct = _load_font(20)

    # Header
    draw.rounded_rectangle([28, 24, w - 28, 126], radius=22, fill=_CARD, outline=_BORDER, width=2)
    draw.text((54, 42), "Карта рынка MOEX", font=f_title, fill=_TEXT)
    summary = (
        f"{heatmap.session_label} · {heatmap.total_instruments} инстр. · "
        f"▲ {heatmap.advancing}  ▼ {heatmap.declining}"
    )
    draw.text((54, 88), summary, font=f_sub, fill=_MUTED)

    y = 148
    for sector_name, tiles in heatmap.sectors:
        draw.rounded_rectangle([28, y, w - 28, y + row_h - 14], radius=20, fill=_CARD, outline=_BORDER, width=2)
        draw.text((48, y + 12), sector_name, font=f_sec, fill=_MUTED)
        cols = min(len(tiles), 8)
        avail_w = w - 28 - 28 - 40
        gap = 8
        tw = max(84, (avail_w - gap * (cols - 1)) // max(cols, 1))
        tx = 48
        ty = y + 44
        for tile in tiles[:8]:
            bg = _tile_color(tile.change_pct)
            draw.rounded_rectangle([tx, ty, tx + tw, ty + 58], radius=12, fill=bg)
            lbl = tile.ticker[:7]
            lw = draw.textlength(lbl, font=f_tile)
            draw.text((tx + (tw - lw) / 2, ty + 6), lbl, font=f_tile, fill=_TEXT)
            p_str = f"{tile.change_pct:+.1f}%"
            pw = draw.textlength(p_str, font=f_pct)
            p_col = (167, 243, 208) if tile.change_pct >= 0 else (254, 205, 211)
            draw.text((tx + (tw - pw) / 2, ty + 32), p_str, font=f_pct, fill=p_col)
            tx += tw + gap
        y += row_h

    # Leaders & Laggards footer
    draw.rounded_rectangle([28, y + 4, w - 28, h - 24], radius=20, fill=_CARD_ALT, outline=_BORDER, width=2)
    gain_txt = "  ".join(f"{t.ticker} {t.change_pct:+.1f}%" for t in heatmap.top_gainers) or "—"
    lose_txt = "  ".join(f"{t.ticker} {t.change_pct:+.1f}%" for t in heatmap.top_losers) or "—"
    draw.text((52, y + 20), f"▲ Лидеры:  {gain_txt}", font=f_sub, fill=_GREEN)
    draw.text((52, y + 54), f"▼ Аутсайдеры:  {lose_txt}", font=f_sub, fill=_RED)

    return _to_png_bytes(img)


def render_market_pulse_png(pulse: MarketPulseCardData) -> bytes:
    """Render a bold 1080x660 mobile Market Pulse & Mood Index card (0..100)."""
    from PIL import Image, ImageDraw

    w, h = 1080, 660
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img, "RGBA")

    f_title = _load_font(36, bold=True)
    f_score = _load_font(78, bold=True)
    f_mood = _load_font(32, bold=True)
    f_sub = _load_font(22)
    f_val = _load_font(32, bold=True)
    f_small = _load_font(20)

    if pulse.score <= 35:
        mood_color = _RED
    elif pulse.score <= 58:
        mood_color = _AMBER
    else:
        mood_color = _GREEN

    # Header card
    draw.rounded_rectangle([28, 24, w - 28, 290], radius=24, fill=_CARD, outline=_BORDER, width=2)
    draw.text((56, 46), "Пульс рынка MOEX", font=f_title, fill=_TEXT)
    draw.text((56, 94), f"{pulse.session_label}  {pulse.updated_label}".strip(), font=f_sub, fill=_MUTED)

    sc_str = str(pulse.score)
    draw.text((56, 134), sc_str, font=f_score, fill=mood_color)
    sw = draw.textlength(sc_str, font=f_score)
    draw.text((56 + sw + 22, 148), pulse.mood_label, font=f_mood, fill=_TEXT)
    draw.text((56 + sw + 22, 190), pulse.persona_title, font=f_sub, fill=_MUTED)

    # Progress meter bar (0..100)
    bx0, by0, bx1, by1 = 56, 244, w - 56, 266
    draw.rounded_rectangle([bx0, by0, bx1, by1], radius=11, fill=(35, 44, 66))
    seg_w = (bx1 - bx0) / 3
    draw.rounded_rectangle([bx0, by0, bx0 + seg_w, by1], radius=11, fill=(136, 19, 55, 170))
    draw.rectangle([bx0 + seg_w, by0, bx0 + 2 * seg_w, by1], fill=(146, 64, 14, 170))
    draw.rounded_rectangle([bx0 + 2 * seg_w, by0, bx1, by1], radius=11, fill=(6, 95, 70, 170))
    kx = bx0 + (max(0, min(100, pulse.score)) / 100.0) * (bx1 - bx0)
    draw.ellipse([kx - 14, by0 - 3, kx + 14, by1 + 3], fill=_TEXT, outline=mood_color, width=4)

    # 4 barometer tiles
    tiles = [
        ("IMOEX", f"{pulse.imoex_change_pct:+.2f}%" if pulse.imoex_change_pct is not None else "—", pulse.imoex_change_pct),
        ("Ширина (рост)", f"{pulse.breadth_pct:.0f}%" if pulse.breadth_pct is not None else "—", (pulse.breadth_pct - 50) if pulse.breadth_pct is not None else None),
        ("Brent", f"{pulse.brent_change_pct:+.2f}%" if pulse.brent_change_pct is not None else "—", pulse.brent_change_pct),
        ("Золото", f"{pulse.gold_change_pct:+.2f}%" if pulse.gold_change_pct is not None else "—", pulse.gold_change_pct),
    ]
    gap = 18
    tw = (w - 56 - gap * 3) // 4
    ty = 314
    for i, (label, val_txt, sign_val) in enumerate(tiles):
        tx = 28 + i * (tw + gap)
        draw.rounded_rectangle([tx, ty, tx + tw, ty + 126], radius=20, fill=_CARD, outline=_BORDER, width=2)
        draw.text((tx + 22, ty + 20), label, font=f_small, fill=_MUTED)
        vc = _TEXT if sign_val is None else (_GREEN if sign_val >= 0 else _RED)
        draw.text((tx + 22, ty + 58), val_txt, font=f_val, fill=vc)

    # News tone & discipline tip card
    draw.rounded_rectangle([28, 464, w - 28, h - 26], radius=22, fill=_CARD_ALT, outline=_BORDER, width=2)
    draw.text((54, 486), f"Совет по дисциплине:  {pulse.discipline_tip}", font=f_sub, fill=_TEXT)
    news_line = f"Новостной фон: +{pulse.news_positive} позитив / -{pulse.news_negative} негатив"
    draw.text((54, 528), news_line, font=f_small, fill=_MUTED)
    if pulse.top_headline:
        draw.text((54, 564), f"«{pulse.top_headline}»", font=f_small, fill=_BLUE)

    return _to_png_bytes(img)


def render_equity_curve_png(data: EquityCurveData) -> bytes:
    """Reusable mobile 1080x620 PNG equity curve card for /journal and /whatif."""
    from PIL import Image, ImageDraw

    w, h = 1080, 620
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img, "RGBA")

    f_title = _load_font(34, bold=True)
    f_sub = _load_font(21)
    f_stat = _load_font(26, bold=True)
    f_axis = _load_font(18)

    vals = list(data.values)
    is_pos = len(vals) < 2 or vals[-1] >= vals[0]
    accent = _GREEN if is_pos else _RED

    draw.rounded_rectangle([28, 24, w - 28, 120], radius=22, fill=_CARD, outline=_BORDER, width=2)
    draw.text((54, 40), data.title, font=f_title, fill=_TEXT)
    draw.text((54, 84), data.subtitle, font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 28, 140, w - 28, 466
    draw.rounded_rectangle([cx0, cy0, cx1, cy1], radius=22, fill=_CARD, outline=_BORDER, width=2)

    if len(vals) >= 2:
        px0, py0, px1, py1 = cx0 + 28, cy0 + 26, cx1 - 130, cy1 - 36
        vmin, vmax = min(vals), max(vals)
        pad = max((vmax - vmin) * 0.14, max(abs(vmax), 1.0) * 0.01)
        vmin -= pad
        vmax += pad
        span = max(vmax - vmin, 1e-9)

        def _xy(i: int, v: float) -> tuple[float, float]:
            return (
                px0 + (i / max(len(vals) - 1, 1)) * (px1 - px0),
                py1 - ((v - vmin) / span) * (py1 - py0),
            )

        for i in range(5):
            gy = py0 + (i / 4) * (py1 - py0)
            gv = vmax - (i / 4) * span
            draw.line([(px0, gy), (px1, gy)], fill=(36, 48, 74), width=1)
            lbl = f"{gv:,.0f}{data.unit}".replace(",", " ")
            draw.text((px1 + 10, gy - 9), lbl, font=f_axis, fill=_MUTED)

        # Baseline
        if vmin <= vals[0] <= vmax:
            _, by = _xy(0, vals[0])
            draw.line([(px0, by), (px1, by)], fill=_MUTED, width=1)

        coords = [_xy(i, v) for i, v in enumerate(vals)]
        draw.polygon([(px0, py1)] + coords + [(px1, py1)], fill=(accent[0], accent[1], accent[2], 32))
        draw.line(coords, fill=accent, width=4)
        lx, ly = coords[-1]
        draw.ellipse([lx - 6, ly - 6, lx + 6, ly + 6], fill=accent, outline=_TEXT, width=2)
    else:
        draw.text((cx0 + 40, cy0 + 140), "Недостаточно сделок для кривой (нужно от 2).", font=f_sub, fill=_MUTED)

    # Stats strip
    draw.rounded_rectangle([28, 486, w - 28, h - 24], radius=20, fill=_CARD_ALT, outline=_BORDER, width=2)
    stats = list(data.summary_stats)[:4]
    if stats:
        col_w = (w - 104) // len(stats)
        for i, (k, v) in enumerate(stats):
            sx = 52 + i * col_w
            draw.text((sx, 504), k, font=f_axis, fill=_MUTED)
            draw.text((sx, 532), v, font=f_stat, fill=_TEXT)
    if data.best_line or data.worst_line:
        note = " · ".join(x for x in (data.best_line, data.worst_line) if x)
        draw.text((52, 568), note[:110], font=f_axis, fill=_BLUE)

    return _to_png_bytes(img)
