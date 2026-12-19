"""Mobile-first PNG visual card renderer in Margincot's obsidian-crimson brand style."""

from __future__ import annotations

import io
import os

from tinvest_signal_engine.domain.chart_models import (
    EquityCurveData,
    IntradayChartSeries,
    MarketPulseCardData,
    SectorHeatmapData,
    format_session_phase_ru,
)

# Margincot brand palette (matched to the group avatar: obsidian-crimson + scarlet + warm ivory)
_BG = (18, 4, 6, 255)
_BG_TOP = (36, 7, 11, 255)
_CARD = (30, 8, 12, 255)
_CARD_ALT = (40, 12, 16, 255)
_BORDER = (88, 28, 34, 255)
_GRID = (64, 22, 28, 255)
_TEXT = (245, 237, 228, 255)       # warm ivory
_MUTED = (186, 162, 148, 255)      # warm taupe
_SCARLET = (232, 28, 37)           # Margincot signature red
_GREEN = (34, 197, 94)             # crisp bullish emerald
_GOLD = (245, 176, 65)             # previous high / alert
_CYAN = (56, 189, 248)             # VWAP / previous low
_VIOLET = (192, 132, 252)          # open position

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


def _new_canvas(w: int, h: int):
    """Create an obsidian-crimson canvas with a subtle vertical studio glow."""
    from PIL import Image, ImageDraw

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)
    for y in range(min(h, 280)):
        t = 1.0 - (y / 280.0)
        r = int(_BG[0] + (_BG_TOP[0] - _BG[0]) * t)
        g = int(_BG[1] + (_BG_TOP[1] - _BG[1]) * t)
        b = int(_BG[2] + (_BG_TOP[2] - _BG[2]) * t)
        draw.line([(0, y), (w, y)], fill=(r, g, b, 255))
    return img


def _draw_rounded_translucent(base_img, box, *, radius: int, fill_rgba, outline_rgba=None, width: int = 2):
    from PIL import Image, ImageDraw

    overlay = Image.new("RGBA", base_img.size, (0, 0, 0, 0))
    od = ImageDraw.Draw(overlay)
    od.rounded_rectangle(box, radius=radius, fill=fill_rgba, outline=outline_rgba, width=width)
    return Image.alpha_composite(base_img, overlay)


def _draw_area_gradient(base_img, coords: list[tuple[float, float]], bottom_y: float, rgb: tuple[int, int, int]):
    """Properly alpha-composited vertical gradient fill beneath a chart line (top alpha 96 -> bottom 0)."""
    from PIL import Image, ImageDraw

    w, h = base_img.size
    mask = Image.new("L", (w, h), 0)
    md = ImageDraw.Draw(mask)
    poly = [(coords[0][0], bottom_y)] + coords + [(coords[-1][0], bottom_y)]
    md.polygon(poly, fill=255)

    top_y = int(min(y for _, y in coords))
    bot_y = int(bottom_y)
    span = max(bot_y - top_y, 1)

    grad = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    gd = ImageDraw.Draw(grad)
    for y in range(max(0, top_y), min(h, bot_y + 1)):
        t = 1.0 - (y - top_y) / span
        alpha = int(102 * (t ** 1.45))
        gd.line([(0, y), (w, y)], fill=(rgb[0], rgb[1], rgb[2], alpha))

    clipped = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    clipped.paste(grad, (0, 0), mask)
    return Image.alpha_composite(base_img, clipped)


def _to_png_bytes(img) -> bytes:
    buf = io.BytesIO()
    img.convert("RGB").save(buf, format="PNG", optimize=True)
    return buf.getvalue()


def _fmt_price(val: float) -> str:
    if val >= 1000:
        return f"{val:,.1f}".replace(",", " ")
    if val >= 10:
        return f"{val:.2f}"
    return f"{val:.4f}"


def _tile_color(change_pct: float) -> tuple[int, int, int, int]:
    if change_pct >= 2.0:
        return (10, 96, 56, 255)
    if change_pct >= 0.8:
        return (14, 72, 46, 255)
    if change_pct > 0.05:
        return (18, 50, 36, 255)
    if change_pct <= -2.0:
        return (156, 20, 32, 255)
    if change_pct <= -0.8:
        return (116, 18, 28, 255)
    if change_pct < -0.05:
        return (72, 16, 24, 255)
    return (42, 16, 20, 255)


def render_ticker_chart_png(series: IntradayChartSeries) -> bytes:
    """Render a sleek 1080x740 mobile chart in Margincot style with full Russian labels & legend."""
    from PIL import Image, ImageDraw

    w, h = 1080, 740
    img = _new_canvas(w, h)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(40, bold=True)
    f_name = _load_font(22)
    f_price = _load_font(44, bold=True)
    f_badge = _load_font(23, bold=True)
    f_sub = _load_font(19)
    f_axis = _load_font(18)
    f_brand = _load_font(15, bold=True)
    f_leg_b = _load_font(18, bold=True)
    f_leg = _load_font(17)

    chg_val = 0.0 if abs(series.change_pct) < 0.005 else series.change_pct
    accent = _GREEN if chg_val >= 0 else _SCARLET
    accent_rgba = (*accent, 255)
    accent_soft = (*accent, 46)

    # Header card
    draw.rounded_rectangle([28, 24, w - 28, 138], radius=22, fill=_CARD, outline=_BORDER, width=2)
    # Subtle left accent bar matching avatar's bold red line feel
    draw.rounded_rectangle([28, 42, 36, 120], radius=4, fill=accent_rgba)

    title_str = series.ticker
    draw.text((54, 38), title_str, font=f_title, fill=_TEXT)
    if series.display_name:
        tw = draw.textlength(title_str, font=f_title)
        draw.text((54 + tw + 16, 52), f"·  {series.display_name}", font=f_name, fill=_MUTED)

    phase_ru = format_session_phase_ru(series.session_label)
    sub_parts = [phase_ru]
    if series.period_label:
        sub_parts.append(series.period_label)
    if series.spread_bps is not None and series.spread_bps > 0:
        sub_parts.append(f"спред {series.spread_bps:.1f} б.п.")
    draw.text((54, 92), "  ·  ".join(sub_parts), font=f_sub, fill=_MUTED)

    # Right side: brand tag + price + translucent % badge
    brand_txt = "MARGINCOT"
    bw = draw.textlength(brand_txt, font=f_brand)
    draw.text((w - 54 - bw, 33), brand_txt, font=f_brand, fill=(180, 62, 70, 255))

    price_str = _fmt_price(series.last_price)
    chg_str = f"{chg_val:+.2f}%"
    cw = draw.textlength(chg_str, font=f_badge)
    pill_w = int(cw) + 28
    pill_x1 = w - 54
    pill_x0 = pill_x1 - pill_w
    pw = draw.textlength(price_str, font=f_price)
    draw.text((pill_x0 - 18 - pw, 54), price_str, font=f_price, fill=_TEXT)
    img = _draw_rounded_translucent(
        img,
        [pill_x0, 58, pill_x1, 102],
        radius=12,
        fill_rgba=accent_soft,
        outline_rgba=accent_rgba,
        width=2,
    )
    draw = ImageDraw.Draw(img)
    draw.text((pill_x0 + 14, 67), chg_str, font=f_badge, fill=accent_rgba)

    # Main chart panel
    cx0, cy0, cx1, cy1 = 28, 156, w - 28, 578
    draw.rounded_rectangle([cx0, cy0, cx1, cy1], radius=22, fill=_CARD, outline=_BORDER, width=2)

    pts = list(series.points)
    if len(pts) < 2:
        msg = "Недостаточно живых тиков — график обновится при сделках"
        tw = draw.textlength(msg, font=f_name)
        draw.text(((w - tw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_name, fill=_MUTED)
    else:
        px0, py0, px1, py1 = cx0 + 28, cy0 + 34, cx1 - 126, cy1 - 48
        vals = [p.price for p in pts if p.price > 0]
        vals.extend(p.vwap for p in pts if p.vwap > 0)
        for lvl in (series.pdh, series.pdl, series.position_entry, *series.alert_prices[:3]):
            if lvl is not None and lvl > 0:
                if abs(lvl - series.last_price) / max(series.last_price, 1e-9) <= 0.08:
                    vals.append(lvl)
        vmin, vmax = min(vals), max(vals)
        pad = max((vmax - vmin) * 0.16, series.last_price * 0.0018)
        vmin -= pad
        vmax += pad
        span = max(vmax - vmin, 1e-9)

        def _xy(idx: int, val: float) -> tuple[float, float]:
            x = px0 + (idx / max(len(pts) - 1, 1)) * (px1 - px0)
            y = py1 - ((val - vmin) / span) * (py1 - py0)
            return x, y

        # Subtle grid + Y-axis labels
        for i in range(5):
            gy = py0 + (i / 4) * (py1 - py0)
            gval = vmax - (i / 4) * span
            draw.line([(px0, gy), (px1, gy)], fill=_GRID, width=1)
            draw.text((px1 + 14, gy - 10), _fmt_price(gval), font=f_axis, fill=_MUTED)

        # Signature Margincot vertical accent drop-lines (local peak + current live point)
        line_coords = [_xy(i, p.price) for i, p in enumerate(pts)]
        peak_i = max(range(len(pts)), key=lambda i: pts[i].price)
        trough_i = min(range(len(pts)), key=lambda i: pts[i].price)

        drop_layer = Image.new("RGBA", img.size, (0, 0, 0, 0))
        dd = ImageDraw.Draw(drop_layer)
        for idx in (peak_i, trough_i, len(pts) - 1):
            dx, dy = line_coords[idx]
            dd.line([(dx, dy), (dx, py1)], fill=(*accent, 52), width=2)
        # Subtle high/low range wicks
        for i, p in enumerate(pts):
            if p.high > p.low > 0:
                wx, hy = _xy(i, p.high)
                _, ly_w = _xy(i, p.low)
                dd.line([(wx, hy), (wx, ly_w)], fill=(186, 162, 148, 56), width=2)
        img = Image.alpha_composite(img, drop_layer)

        # Smooth vertical gradient fill under price line (NEVER opaque!)
        img = _draw_area_gradient(img, line_coords, py1, accent)
        draw = ImageDraw.Draw(img)

        # Average VWAP curve (dashed icy cyan for clear distinction)
        vwap_coords = [_xy(i, p.vwap) for i, p in enumerate(pts) if p.vwap > 0]
        if len(vwap_coords) >= 2:
            draw.line(vwap_coords, fill=(*_CYAN, 215), width=2)

        # Bold Margincot price curve
        draw.line(line_coords, fill=accent_rgba, width=5, joint="curve")

        # Signature Margincot hollow ring on local peak + filled-glow ring on current live point
        pk_x, pk_y = line_coords[peak_i]
        draw.ellipse([pk_x - 8, pk_y - 8, pk_x + 8, pk_y + 8], fill=_CARD, outline=accent_rgba, width=3)
        lx, ly = line_coords[-1]
        draw.ellipse([lx - 11, ly - 11, lx + 11, ly + 11], fill=(*accent, 75))
        draw.ellipse([lx - 7, ly - 7, lx + 7, ly + 7], fill=_CARD, outline=_TEXT, width=3)

        # Reference level lines drawn ON TOP with Russian labels & simple collision avoidance
        drawn_label_ys: list[float] = []

        def _draw_level(val: float | None, label: str, rgb: tuple[int, int, int]) -> None:
            if val is None or val < vmin or val > vmax:
                return
            _, ly_lvl = _xy(0, val)
            for sx in range(int(px0), int(px1), 16):
                draw.line([(sx, ly_lvl), (min(sx + 9, px1), ly_lvl)], fill=(*rgb, 215), width=2)
            txt = f"{label}: {_fmt_price(val)}"
            ty = ly_lvl - 24
            if ty < py0 + 2:
                ty = ly_lvl + 6
            for prev_y in drawn_label_ys:
                if abs(ty - prev_y) < 22:
                    ty = ly_lvl + 6 if ty < ly_lvl else max(py0 + 2, ly_lvl - 24)
            drawn_label_ys.append(ty)
            tw_l = draw.textlength(txt, font=f_axis)
            draw.rounded_rectangle([px0 + 4, ty - 2, px0 + tw_l + 18, ty + 20], radius=6, fill=(24, 6, 10, 230))
            draw.text((px0 + 11, ty), txt, font=f_axis, fill=(*rgb, 255))

        _draw_level(series.pdh, "Макс. вчера", _GOLD)
        _draw_level(series.pdl, "Мин. вчера", _CYAN)
        if series.position_entry is not None and series.position_side:
            side_ru = "ЛОНГ" if series.position_side.lower() == "long" else "ШОРТ"
            _draw_level(series.position_entry, f"Позиция {side_ru}", _VIOLET)
        for apx in series.alert_prices[:3]:
            _draw_level(apx, "Алерт", (251, 191, 36))

        # X-axis timestamps (MSK)
        step = max(1, len(pts) // 5)
        shown_idxs = list(range(0, len(pts), step))
        if (len(pts) - 1) - shown_idxs[-1] >= max(2, step // 2):
            shown_idxs.append(len(pts) - 1)
        for i in shown_idxs:
            xx, _ = _xy(i, pts[i].price)
            lbl = pts[i].label
            lw_t = draw.textlength(lbl, font=f_axis)
            x_draw = max(px0 - 4, min(xx - lw_t / 2, px1 - lw_t + 4))
            draw.text((x_draw, py1 + 12), lbl, font=f_axis, fill=_MUTED)

    # Clear Russian legend card explaining EVERY curve & abbreviation
    draw.rounded_rectangle([28, 594, w - 28, h - 22], radius=20, fill=_CARD_ALT, outline=_BORDER, width=2)
    col1_x, col2_x = 54, 548
    def _legend_item(x: float, y: float, label: str, desc: str, color_rgba) -> None:
        draw.text((x, y), label, font=f_leg_b, fill=color_rgba)
        lw_leg = draw.textlength(label, font=f_leg_b)
        draw.text((x + lw_leg + 10, y + 1), desc, font=f_leg, fill=_MUTED)

    draw.ellipse([col1_x, 616, col1_x + 12, 628], fill=accent_rgba)
    _legend_item(col1_x + 22, 611, "Цена", "— живые сделки (осн. + вечер + вых.)", accent_rgba)

    draw.line([(col2_x, 622), (col2_x + 22, 622)], fill=(*_CYAN, 255), width=3)
    _legend_item(col2_x + 30, 611, "Средняя (VWAP)", "— средняя цена дня", (*_CYAN, 255))

    draw.line([(col1_x, 660), (col1_x + 22, 660)], fill=(*_GOLD, 255), width=3)
    _legend_item(col1_x + 30, 649, "Макс. / Мин. вчера", "— границы прошлого дня", (*_GOLD, 255))

    if series.position_pnl_pct is not None and series.position_side:
        side_ru = "ЛОНГ" if series.position_side.lower() == "long" else "ШОРТ"
        pc = (*_GREEN, 255) if series.position_pnl_pct >= 0 else (*_SCARLET, 255)
        draw.text((col2_x, 649), f"Позиция {side_ru}: {series.position_pnl_pct:+.2f}%", font=f_leg_b, fill=pc)
    else:
        draw.ellipse([col2_x + 4, 654, col2_x + 16, 666], fill=_CARD, outline=accent_rgba, width=2)
        _legend_item(col2_x + 26, 649, "Кольцо", "— пик окна и текущая точка", _TEXT)

    return _to_png_bytes(img)


def render_moex_heatmap_png(heatmap: SectorHeatmapData) -> bytes:
    """Render a crisp 1080px-wide mobile MOEX sector heatmap in Margincot obsidian-crimson style."""
    from PIL import ImageDraw

    w = 1080
    sector_count = max(1, len(heatmap.sectors))
    row_h = 128
    h = 148 + sector_count * row_h + 124
    img = _new_canvas(w, h)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_sub = _load_font(20)
    f_sec = _load_font(21, bold=True)
    f_tile = _load_font(21, bold=True)
    f_pct = _load_font(19)
    f_brand = _load_font(15, bold=True)

    draw.rounded_rectangle([28, 24, w - 28, 126], radius=22, fill=_CARD, outline=_BORDER, width=2)
    draw.text((54, 40), "Карта рынка MOEX", font=f_title, fill=_TEXT)
    bw = draw.textlength("MARGINCOT", font=f_brand)
    draw.text((w - 54 - bw, 36), "MARGINCOT", font=f_brand, fill=(180, 62, 70, 255))
    summary = (
        f"{format_session_phase_ru(heatmap.session_label)}  ·  {heatmap.total_instruments} инстр.  ·  "
        f"▲ {heatmap.advancing} в плюсе   ▼ {heatmap.declining} в минусе"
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
            p_col = (187, 247, 208, 255) if tile.change_pct >= 0 else (254, 202, 202, 255)
            draw.text((tx + (tw - pw) / 2, ty + 32), p_str, font=f_pct, fill=p_col)
            tx += tw + gap
        y += row_h

    draw.rounded_rectangle([28, y + 4, w - 28, h - 24], radius=20, fill=_CARD_ALT, outline=_BORDER, width=2)
    gain_txt = "   ".join(f"{t.ticker} {t.change_pct:+.1f}%" for t in heatmap.top_gainers) or "—"
    lose_txt = "   ".join(f"{t.ticker} {t.change_pct:+.1f}%" for t in heatmap.top_losers) or "—"
    draw.text((52, y + 20), f"▲ Лидеры роста:   {gain_txt}", font=f_sub, fill=(*_GREEN, 255))
    draw.text((52, y + 54), f"▼ Лидеры падения:   {lose_txt}", font=f_sub, fill=(*_SCARLET, 255))

    return _to_png_bytes(img)


def render_market_pulse_png(pulse: MarketPulseCardData) -> bytes:
    """Render a bold 1080x660 mobile Market Pulse & Mood Index card in Margincot style."""
    from PIL import ImageDraw

    w, h = 1080, 660
    img = _new_canvas(w, h)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_score = _load_font(78, bold=True)
    f_mood = _load_font(32, bold=True)
    f_sub = _load_font(21)
    f_val = _load_font(32, bold=True)
    f_small = _load_font(19)
    f_brand = _load_font(15, bold=True)

    mood_color = _SCARLET if pulse.score <= 35 else (_GOLD if pulse.score <= 58 else _GREEN)

    draw.rounded_rectangle([28, 24, w - 28, 290], radius=24, fill=_CARD, outline=_BORDER, width=2)
    draw.text((56, 44), "Пульс рынка MOEX", font=f_title, fill=_TEXT)
    bw = draw.textlength("MARGINCOT", font=f_brand)
    draw.text((w - 56 - bw, 40), "MARGINCOT", font=f_brand, fill=(180, 62, 70, 255))
    draw.text((56, 94), f"{format_session_phase_ru(pulse.session_label)}  ·  {pulse.updated_label}".strip(" ·"), font=f_sub, fill=_MUTED)

    sc_str = str(pulse.score)
    draw.text((56, 134), sc_str, font=f_score, fill=(*mood_color, 255))
    sw = draw.textlength(sc_str, font=f_score)
    draw.text((56 + sw + 22, 148), pulse.mood_label, font=f_mood, fill=_TEXT)
    draw.text((56 + sw + 22, 192), pulse.persona_title, font=f_sub, fill=_MUTED)

    bx0, by0, bx1, by1 = 56, 244, w - 56, 266
    draw.rounded_rectangle([bx0, by0, bx1, by1], radius=11, fill=(44, 16, 20, 255))
    seg_w = (bx1 - bx0) / 3
    draw.rounded_rectangle([bx0, by0, bx0 + seg_w, by1], radius=11, fill=(156, 20, 32, 255))
    draw.rectangle([bx0 + seg_w, by0, bx0 + 2 * seg_w, by1], fill=(166, 96, 18, 255))
    draw.rounded_rectangle([bx0 + 2 * seg_w, by0, bx1, by1], radius=11, fill=(14, 108, 60, 255))
    kx = bx0 + (max(0, min(100, pulse.score)) / 100.0) * (bx1 - bx0)
    draw.ellipse([kx - 14, by0 - 3, kx + 14, by1 + 3], fill=_CARD, outline=_TEXT, width=4)

    tiles = [
        ("Индекс IMOEX", f"{pulse.imoex_change_pct:+.2f}%" if pulse.imoex_change_pct is not None else "—", pulse.imoex_change_pct),
        ("Акции в плюсе", f"{pulse.breadth_pct:.0f}%" if pulse.breadth_pct is not None else "—", (pulse.breadth_pct - 50) if pulse.breadth_pct is not None else None),
        ("Нефть Brent", f"{pulse.brent_change_pct:+.2f}%" if pulse.brent_change_pct is not None else "—", pulse.brent_change_pct),
        ("Золото", f"{pulse.gold_change_pct:+.2f}%" if pulse.gold_change_pct is not None else "—", pulse.gold_change_pct),
    ]
    gap = 18
    tw = (w - 56 - gap * 3) // 4
    ty = 314
    for i, (label, val_txt, sign_val) in enumerate(tiles):
        tx = 28 + i * (tw + gap)
        draw.rounded_rectangle([tx, ty, tx + tw, ty + 126], radius=20, fill=_CARD, outline=_BORDER, width=2)
        draw.text((tx + 22, ty + 20), label, font=f_small, fill=_MUTED)
        vc = _TEXT if sign_val is None else ((*_GREEN, 255) if sign_val >= 0 else (*_SCARLET, 255))
        draw.text((tx + 22, ty + 58), val_txt, font=f_val, fill=vc)

    draw.rounded_rectangle([28, 464, w - 28, h - 26], radius=22, fill=_CARD_ALT, outline=_BORDER, width=2)
    draw.text((54, 488), f"Дисциплина:  {pulse.discipline_tip}", font=_load_font(19), fill=_TEXT)
    news_line = f"Тон новостей:  +{pulse.news_positive} позитив  /  -{pulse.news_negative} негатив"
    draw.text((54, 530), news_line, font=f_small, fill=_MUTED)
    if pulse.top_headline:
        draw.text((54, 566), f"«{pulse.top_headline}»", font=f_small, fill=(*_GOLD, 255))

    return _to_png_bytes(img)


def render_equity_curve_png(data: EquityCurveData) -> bytes:
    """Reusable mobile 1080x620 PNG equity curve card in Margincot style."""
    from PIL import ImageDraw

    w, h = 1080, 620
    img = _new_canvas(w, h)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(34, bold=True)
    f_sub = _load_font(20)
    f_stat = _load_font(25, bold=True)
    f_axis = _load_font(18)
    f_brand = _load_font(15, bold=True)

    vals = list(data.values)
    is_pos = len(vals) < 2 or vals[-1] >= vals[0]
    accent = _GREEN if is_pos else _SCARLET

    draw.rounded_rectangle([28, 24, w - 28, 120], radius=22, fill=_CARD, outline=_BORDER, width=2)
    draw.text((54, 40), data.title, font=f_title, fill=_TEXT)
    bw = draw.textlength("MARGINCOT", font=f_brand)
    draw.text((w - 54 - bw, 36), "MARGINCOT", font=f_brand, fill=(180, 62, 70, 255))
    draw.text((54, 84), data.subtitle, font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 28, 140, w - 28, 466
    draw.rounded_rectangle([cx0, cy0, cx1, cy1], radius=22, fill=_CARD, outline=_BORDER, width=2)

    if len(vals) >= 2:
        px0, py0, px1, py1 = cx0 + 28, cy0 + 28, cx1 - 134, cy1 - 36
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
            draw.line([(px0, gy), (px1, gy)], fill=_GRID, width=1)
            lbl = f"{gv:,.0f}{data.unit}".replace(",", " ")
            draw.text((px1 + 12, gy - 9), lbl, font=f_axis, fill=_MUTED)

        if vmin <= vals[0] <= vmax:
            _, by = _xy(0, vals[0])
            draw.line([(px0, by), (px1, by)], fill=_MUTED, width=1)

        coords = [_xy(i, v) for i, v in enumerate(vals)]
        img = _draw_area_gradient(img, coords, py1, accent)
        draw = ImageDraw.Draw(img)
        draw.line(coords, fill=(*accent, 255), width=5)
        lx, ly = coords[-1]
        draw.ellipse([lx - 7, ly - 7, lx + 7, ly + 7], fill=_CARD, outline=_TEXT, width=3)
    else:
        draw.text((cx0 + 40, cy0 + 140), "Недостаточно сделок для кривой (нужно от 2).", font=f_sub, fill=_MUTED)

    draw.rounded_rectangle([28, 486, w - 28, h - 24], radius=20, fill=_CARD_ALT, outline=_BORDER, width=2)
    stats = list(data.summary_stats)[:4]
    if stats:
        col_w = (w - 104) // len(stats)
        for i, (k, v) in enumerate(stats):
            sx = 52 + i * col_w
            draw.text((sx, 502), k, font=f_axis, fill=_MUTED)
            draw.text((sx, 530), v, font=f_stat, fill=_TEXT)
    if data.best_line or data.worst_line:
        note = " · ".join(x for x in (data.best_line, data.worst_line) if x)
        draw.text((52, 566), note[:110], font=f_axis, fill=(*_GOLD, 255))

    return _to_png_bytes(img)
