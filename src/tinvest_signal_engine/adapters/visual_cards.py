"""Mobile-first PNG card renderer using the unified Dark Pro Cockpit palette."""

from __future__ import annotations

import io
import logging
import math
from collections.abc import Mapping, Sequence
from datetime import UTC, date
from functools import lru_cache
from pathlib import Path

from tinvest_signal_engine.domain.chart_models import (
    EquityCurveData,
    IntradayChartSeries,
    MarketPulseCardData,
    SectorHeatmapData,
    format_session_phase_ru,
)

logger = logging.getLogger(__name__)

# Unified Dark Pro Cockpit palette (matches render_ticker_chart_png and render_preopen_gaps_png)
_BG = (10, 15, 30, 255)
_CARD = (16, 24, 43, 255)
_BORDER = (30, 41, 59, 255)
_GRID = (25, 35, 58, 255)
_PILL_BG = (30, 41, 59, 255)
_INK = (248, 250, 252, 255)
_MUTED = (148, 163, 184, 255)
_SUBTLE = (114, 132, 158, 255)

_GREEN = (16, 185, 129)
_GREEN_DARK = (52, 211, 153)
_GREEN_BG = (14, 52, 46, 255)

_RED = (244, 63, 94)
_RED_DARK = (251, 113, 133)
_RED_BG = (64, 22, 36, 255)

_AMBER = (251, 191, 36)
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


@lru_cache(maxsize=64)
def _load_font(size: int, *, bold: bool = False):
    from PIL import ImageFont

    candidates = _FONT_BOLD_PATHS if bold else _FONT_REG_PATHS
    for path in candidates:
        if Path(path).is_file():
            try:
                return ImageFont.truetype(path, size=size)
            except Exception as exc:
                logger.debug("Font candidate %s unavailable: %s", path, exc)
                continue
    return ImageFont.load_default()


def _clip_text_px(draw, text: str, font, max_px: float) -> str:
    """Truncate text cleanly with '...' so rendered width never exceeds max_px."""
    if not text or max_px <= 0:
        return ""
    if draw.textlength(text, font=font) <= max_px:
        return text
    ellipsis = "..."
    if draw.textlength(ellipsis, font=font) > max_px:
        return ""
    lo, hi = 0, len(text)
    best = ellipsis
    while lo <= hi:
        mid = (lo + hi) // 2
        candidate = text[:mid].rstrip() + ellipsis
        if draw.textlength(candidate, font=font) <= max_px:
            best = candidate
            lo = mid + 1
        else:
            hi = mid - 1
    return best


def _fmt_pct_1(val: float) -> str:
    """Format 1-decimal percentage without IEEE -0.0% / +0.0%."""
    return "0.0%" if abs(val) < 0.05 else f"{val:+.1f}%"


def _fmt_pct_2(val: float) -> str:
    """Format 2-decimal percentage without IEEE -0.00% / +0.00%."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def _sign_fg(val: float, eps: float = 0.005) -> tuple[int, int, int, int]:
    """Return neutral muted foreground for exact zero, emerald for positive, red for negative."""
    if abs(val) < eps:
        return _MUTED
    return (*_GREEN_DARK, 255) if val > 0 else (*_RED_DARK, 255)


def _sign_pill(
    val: float, eps: float = 0.005
) -> tuple[tuple[int, int, int, int], tuple[int, int, int, int]]:
    """Return (bg, fg) pill colors with neutral slate on zero."""
    if abs(val) < eps:
        return _PILL_BG, _MUTED
    return (_GREEN_BG, (*_GREEN_DARK, 255)) if val > 0 else (_RED_BG, (*_RED_DARK, 255))


def _canvas_sign_pill(
    val: float, eps: float = 0.005
) -> tuple[tuple[int, int, int, int], tuple[int, int, int, int]]:
    """Return high-contrast dark-cockpit pill colors for #0A0F1E canvas headers, slate on zero."""
    if abs(val) < eps:
        return _PILL_BG, _MUTED
    if val > 0:
        return (16, 62, 54, 255), (*_GREEN_DARK, 255)
    return (76, 24, 42, 255), (*_RED_DARK, 255)


def _session_phase_pill(
    phase_ru: str,
) -> tuple[tuple[int, int, int, int], tuple[int, int, int, int]]:
    """Return semantic (bg, fg) RGBA pair for MOEX session-phase header pills."""
    low = (phase_ru or "").lower()
    if "праздник" in low:
        return (64, 22, 36, 255), (*_RED_DARK, 255)
    if "закрыт" in low or "off" in low:
        return _PILL_BG, _MUTED
    if "основн" in low:
        return (14, 52, 46, 255), (*_GREEN_DARK, 255)
    if any(k in low for k in ("утрен", "вечер", "выходн", "клиринг", "аукцион", "тонк", "премаркет")):
        return (56, 42, 18, 255), (252, 211, 77, 255)
    return (18, 42, 68, 255), (56, 189, 248, 255)


def _fmt_pp_2(val: float) -> str:
    """Format 2-decimal percentage-point delta without negative zero."""
    return "0.00 п.п." if abs(val) < 0.005 else f"{val:+.2f} п.п."


def _fmt_bps_1(val: float) -> str:
    """Format 1-decimal basis points without negative zero."""
    return "0.0" if abs(val) < 0.05 else f"{val:+.1f}"


def _fmt_bps_0(val: float) -> str:
    """Format 0-decimal basis points without negative zero."""
    return "0 б.п." if abs(val) < 0.5 else f"{val:+.0f} б.п."


def _fmt_num_2(val: float) -> str:
    """Format 2-decimal signed scalar (correlation / z-score) without negative zero."""
    return "0.00" if abs(val) < 0.005 else f"{val:+.2f}"


def _fmt_r_2(val: float) -> str:
    """Format 2-decimal R-multiple without +0.00R / -0.00R."""
    return "0.00R" if abs(val) < 0.005 else f"{val:+.2f}R"


def _fmt_pct_0(val: float) -> str:
    """Format 0-decimal percentage without -0% / +0%."""
    return "0%" if abs(val) < 0.5 else f"{val:+.0f}%"


def _fmt_rub_s0(val: float) -> str:
    """Format signed 0-decimal RUB without -0 ₽ / +0 ₽."""
    return "0 ₽" if abs(val) < 0.5 else f"{val:+,.0f} ₽".replace(",", " ")


def _fmt_rub_s2(val: float) -> str:
    """Format signed 2-decimal RUB without -0.00 ₽ / +0.00 ₽."""
    return "0.00 ₽" if abs(val) < 0.005 else f"{val:+,.2f} ₽".replace(",", " ")


@lru_cache(maxsize=64)
def _cached_shadow_mask(w: int, h: int, radius: int, shadow_alpha: int, pad: int = 32):
    """Build a soft Gaussian drop-shadow alpha mask at half resolution and upscale bilinearly."""
    from PIL import Image, ImageDraw, ImageFilter

    sw, sh = w + pad * 2, h + pad * 2
    hw, hh = max(1, sw // 2), max(1, sh // 2)
    mask = Image.new("L", (hw, hh), 0)
    md = ImageDraw.Draw(mask)
    md.rounded_rectangle(
        (pad // 2, (pad + 8) // 2, (w + pad) // 2, (h + pad + 8) // 2),
        radius=max(1, radius // 2),
        fill=max(0, min(255, int(shadow_alpha))),
    )
    return mask.filter(ImageFilter.GaussianBlur(7)).resize((sw, sh), Image.Resampling.BILINEAR)


def _draw_shadow_card(
    base,
    box: tuple[int, int, int, int],
    *,
    radius: int = 24,
    fill=_CARD,
    outline=_BORDER,
    shadow_alpha: int = 44,
) -> None:
    """Draw a rounded card with a soft Gaussian drop shadow."""
    from PIL import ImageDraw

    x0, y0, x1, y1 = box
    pad = 32
    mask = _cached_shadow_mask(max(1, x1 - x0), max(1, y1 - y0), int(radius), int(shadow_alpha), pad)
    base.paste((2, 6, 16, 255), (x0 - pad, y0 - pad), mask)
    draw = ImageDraw.Draw(base)
    draw.rounded_rectangle(box, radius=radius, fill=fill, outline=outline, width=2)


def _draw_hero_card(base, box: tuple[int, int, int, int], *, radius: int = 26, glow_rgb=_GREEN) -> None:
    """Draw a dark slate gradient hero card matching channel_performance_curve.png."""
    from PIL import Image, ImageDraw, ImageFilter

    x0, y0, x1, y1 = box
    w, h = x1 - x0, y1 - y0
    _draw_shadow_card(base, box, radius=radius, fill=(15, 23, 42, 255), outline=(30, 41, 59, 255), shadow_alpha=44)

    card = Image.new("RGBA", (w, h), (15, 23, 42, 255))
    cd = ImageDraw.Draw(card)
    for step in range(h):
        t = step / max(1, h - 1)
        r = round(15 + (28 - 15) * t)
        g = round(23 + (39 - 23) * t)
        b = round(42 + (66 - 42) * t)
        cd.line((0, step, w, step), fill=(r, g, b, 255))

    gw, gh = max(1, w // 4), max(1, h // 4)
    glow_mask = Image.new("L", (gw, gh), 0)
    gd = ImageDraw.Draw(glow_mask)
    gd.ellipse(
        (int(gw * 0.45), -int(gh * 0.45), int(gw * 1.15), int(gh * 0.65)),
        fill=42,
    )
    glow_mask = glow_mask.filter(ImageFilter.GaussianBlur(18)).resize((w, h), Image.Resampling.BILINEAR)
    card.paste((*glow_rgb, 255), (0, 0), glow_mask)

    mask = Image.new("L", (w, h), 0)
    md = ImageDraw.Draw(mask)
    md.rounded_rectangle((0, 0, w, h), radius=radius, fill=255)
    base.paste(card, (x0, y0), mask)

    ImageDraw.Draw(base).rounded_rectangle(box, radius=radius, outline=(51, 65, 85, 255), width=2)


def _draw_area_gradient(base_img, coords: list[tuple[float, float]], bottom_y: float, rgb: tuple[int, int, int]):
    """Soft translucent vertical gradient fill under a chart line (top alpha 56 -> bottom 0)."""
    from PIL import Image, ImageDraw

    w, h = base_img.size
    mask = Image.new("L", (w, h), 0)
    md = ImageDraw.Draw(mask)
    poly = [(coords[0][0], bottom_y), *coords, (coords[-1][0], bottom_y)]
    md.polygon(poly, fill=255)

    top_y = int(min(y for _, y in coords))
    bot_y = int(bottom_y)
    span = max(bot_y - top_y, 1)

    grad = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    gd = ImageDraw.Draw(grad)
    for y in range(max(0, top_y), min(h, bot_y + 1)):
        t = 1.0 - (y - top_y) / span
        alpha = int(58 * (t ** 1.2))
        gd.line([(0, y), (w, y)], fill=(rgb[0], rgb[1], rgb[2], alpha))

    clipped = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    clipped.paste(grad, (0, 0), mask)
    return Image.alpha_composite(base_img, clipped)


def _to_png_bytes(img) -> bytes:
    buf = io.BytesIO()
    img.convert("RGB").save(buf, format="PNG", compress_level=3)
    return buf.getvalue()


def _fmt_price(val: float) -> str:
    if val >= 1000:
        return f"{val:,.1f}".replace(",", " ")
    if val >= 10:
        return f"{val:.2f}"
    return f"{val:.4f}"


def _tile_color(change_pct: float) -> tuple[int, int, int, int]:
    if change_pct >= 2.0:
        return (5, 150, 105, 255)
    if change_pct >= 0.8:
        return (16, 185, 129, 255)
    if change_pct >= 0.05:
        return (52, 211, 153, 255)
    if change_pct <= -2.0:
        return (185, 28, 28, 255)
    if change_pct <= -0.8:
        return (220, 38, 38, 255)
    if change_pct <= -0.05:
        return (248, 113, 113, 255)
    return (30, 41, 59, 255)


_DARK_CHART_BG = (10, 15, 30, 255)
_DARK_CHART_PANE = (16, 24, 43, 255)
_DARK_CHART_BORDER = (30, 41, 59, 255)
_DARK_CHART_GRID = (25, 35, 58, 255)
_DARK_CHART_INK = (248, 250, 252, 255)
_DARK_CHART_MUTED = (148, 163, 184, 255)
_DARK_CHART_SUBTLE = (100, 116, 139, 255)
_DARK_CHART_UP = (16, 185, 129, 255)
_DARK_CHART_UP_TEXT = (52, 211, 153, 255)
_DARK_CHART_DN = (244, 63, 94, 255)
_DARK_CHART_DN_TEXT = (251, 113, 133, 255)
_DARK_CHART_AMBER = (245, 158, 11, 255)
_DARK_CHART_CYAN = (56, 189, 248, 255)
_DARK_CHART_INDIGO = (129, 140, 248, 255)

_CHART_FONT_LINUX_SANS = (
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
)
_CHART_FONT_LINUX_MONO = (
    "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf",
)


@lru_cache(maxsize=128)
def _load_chart_font(size: int, *, bold: bool = False, mono: bool = False):
    """Cross-platform Cyrillic + ₽ capable sans/mono font loader for 2x dual-pane charts."""
    from PIL import ImageFont

    linux_pair = _CHART_FONT_LINUX_MONO if mono else _CHART_FONT_LINUX_SANS
    linux_path = linux_pair[1] if bold else linux_pair[0]
    if Path(linux_path).is_file():
        try:
            return ImageFont.truetype(linux_path, size=size)
        except Exception as exc:
            logger.debug("Linux chart font %s unavailable: %s", linux_path, exc)

    mac_path = "/System/Library/Fonts/SFNSMono.ttf" if mono else "/System/Library/Fonts/SFNS.ttf"
    if Path(mac_path).is_file():
        try:
            font = ImageFont.truetype(mac_path, size=size)
            try:
                font.set_variation_by_name("Bold" if bold else "Regular")
            except Exception as exc:
                logger.debug("SFNS variation fallback: %s", exc)
        except Exception as exc:
            logger.debug("macOS chart font %s unavailable: %s", mac_path, exc)
        else:
            return font

    return _load_font(size, bold=bold)


def _ticker_currency_suffix(instrument_id: str, ticker: str) -> str:
    inst = (instrument_id or "").upper().strip()
    if inst.endswith("_TQBR"):
        return " ₽"
    if inst.endswith(("_SPBFUT", "_SPBDMFUT")):
        return ""
    tk = (ticker or "").upper().strip()
    if tk in {"IMOEX", "IMOEXF", "RTS", "RTSI"}:
        return ""
    return ""


def _catmull_rom_pts(points: Sequence[tuple[float, float]], steps: int = 6) -> list[tuple[float, float]]:
    if len(points) < 3:
        return list(points)
    ext = [points[0], *points, points[-1]]
    out: list[tuple[float, float]] = []
    for i in range(1, len(ext) - 2):
        p0, p1, p2, p3 = ext[i - 1], ext[i], ext[i + 1], ext[i + 2]
        for step_i in range(steps):
            t = step_i / steps
            t2 = t * t
            t3 = t2 * t
            x = 0.5 * (
                2 * p1[0]
                + (-p0[0] + p2[0]) * t
                + (2 * p0[0] - 5 * p1[0] + 4 * p2[0] - p3[0]) * t2
                + (-p0[0] + 3 * p1[0] - 3 * p2[0] + p3[0]) * t3
            )
            y = 0.5 * (
                2 * p1[1]
                + (-p0[1] + p2[1]) * t
                + (2 * p0[1] - 5 * p1[1] + 4 * p2[1] - p3[1]) * t2
                + (-p0[1] + 3 * p1[1] - 3 * p2[1] + p3[1]) * t3
            )
            out.append((x, y))
    out.append(points[-1])
    return out


def _draw_dashed_hline_rgba(
    draw,
    x0: float,
    x1: float,
    y: float,
    color: tuple[int, int, int, int],
    *,
    width: int = 2,
    dash: int = 10,
    gap: int = 8,
) -> None:
    x = x0
    while x < x1:
        xe = min(x + dash, x1)
        draw.line([(x, y), (xe, y)], fill=color, width=width)
        x += dash + gap


def _draw_chart_right_tag(
    draw,
    text: str,
    x_left: float,
    y_center: float,
    *,
    font,
    bg: tuple[int, int, int, int],
    fg: tuple[int, int, int, int],
    scale: int,
    width_min: float = 0.0,
    radius: int = 6,
) -> None:
    tb = draw.textbbox((0, 0), text, font=font)
    tw = tb[2] - tb[0]
    th = tb[3] - tb[1]
    pw = max(width_min, tw + 18 * scale)
    ph = th + 12 * scale
    draw.rounded_rectangle(
        (x_left, y_center - ph / 2, x_left + pw, y_center + ph / 2),
        radius=radius * scale,
        fill=bg,
    )
    draw.text((x_left + pw / 2, y_center), text, anchor="mm", font=font, fill=fg)


def _draw_chart_callout(
    draw,
    text: str,
    anchor_x: float,
    anchor_y: float,
    *,
    above: bool,
    font,
    bg: tuple[int, int, int, int],
    fg: tuple[int, int, int, int],
    border: tuple[int, int, int, int],
    bounds: tuple[float, float, float, float],
    scale: int,
    dot_color: tuple[int, int, int, int],
) -> None:
    px0, py0, px1, py1 = bounds
    tb = draw.textbbox((0, 0), text, font=font)
    pw = (tb[2] - tb[0]) + 18 * scale
    ph = (tb[3] - tb[1]) + 8 * scale
    gap = 10 * scale
    rx = max(px0 + 4 * scale, min(anchor_x - pw / 2, px1 - pw - 4 * scale))
    if above:
        ry = max(py0 + 4 * scale, anchor_y - gap - ph)
        draw.line([(anchor_x, anchor_y), (anchor_x, ry + ph)], fill=(*dot_color[:3], 185), width=2)
    else:
        ry = min(py1 - ph - 4 * scale, anchor_y + gap)
        draw.line([(anchor_x, anchor_y), (anchor_x, ry)], fill=(*dot_color[:3], 185), width=2)
    draw.rounded_rectangle((rx, ry, rx + pw, ry + ph), radius=6 * scale, fill=bg, outline=border, width=2)
    draw.text((rx + pw / 2, ry + ph / 2), text, anchor="mm", font=font, fill=fg)
    r = 3.5 * scale
    draw.ellipse((anchor_x - r, anchor_y - r, anchor_x + r, anchor_y + r), fill=dot_color)


def _fmt_chart_tick(val: float) -> str:
    if val >= 10000:
        return f"{val:,.0f}".replace(",", " ")
    if val >= 1000:
        return f"{val:,.1f}".replace(",", " ")
    if val >= 10:
        return f"{val:.2f}"
    return f"{val:.4f}"


def _build_chart_xaxis_labels(
    pts,
    to_x,
    scale: int,
) -> list[tuple[int, str, bool]]:
    """Return non-overlapping (bar_idx, text, is_date_marker) X-axis labels for 1d/3d/7d charts."""
    n = len(pts)
    if n == 0:
        return []
    unique_dates = list(dict.fromkeys(p.date_label for p in pts if p.date_label))
    selected: list[tuple[int, str, bool]] = []

    def _try_add(idx: int, text: str, min_dx: float, *, is_date: bool) -> None:
        if not text:
            return
        xx = to_x(idx)
        if any(abs(to_x(prev_i) - xx) < min_dx for prev_i, _, _ in selected):
            return
        selected.append((idx, text, is_date))

    if len(unique_dates) <= 1:
        step = max(1, round((n - 1) / 6))
        idxs = list(range(0, n, step))
        if idxs[-1] != n - 1:
            if to_x(n - 1) - to_x(idxs[-1]) >= 62 * scale:
                idxs.append(n - 1)
            else:
                idxs[-1] = n - 1
        selected.extend((i, pts[i].label, False) for i in idxs)
        return selected

    if len(unique_dates) <= 3:
        min_dx = 68 * scale
        prev_date = ""
        for i, p in enumerate(pts):
            if p.date_label and p.date_label != prev_date:
                _try_add(i, p.date_label, min_dx, is_date=True)
                prev_date = p.date_label
        # Fill remaining wide gaps with HH:MM ticks
        step = max(1, round((n - 1) / 7))
        for i in range(0, n, step):
            _try_add(i, pts[i].label, min_dx, is_date=False)
        _try_add(n - 1, pts[n - 1].label, 58 * scale, is_date=False)
        selected.sort(key=lambda item: item[0])
        return selected

    # 4+ days: prefer clean DD.MM markers at day boundaries
    min_dx = 62 * scale
    prev_date = ""
    for i, p in enumerate(pts):
        if p.date_label and p.date_label != prev_date:
            _try_add(i, p.date_label, min_dx, is_date=True)
            prev_date = p.date_label
    if pts[-1].date_label:
        _try_add(n - 1, pts[-1].date_label, min_dx, is_date=True)
    selected.sort(key=lambda item: item[0])
    return selected


def _resolve_vertical_tags(
    tags: list[tuple[float, str, tuple[int, int, int, int], tuple[int, int, int, int]]],
    min_y: float,
    max_y: float,
    min_gap: float,
) -> list[tuple[float, str, tuple[int, int, int, int], tuple[int, int, int, int]]]:
    """Push right-axis tags apart minimally so adjacent pills never overlap."""
    ordered = sorted(tags, key=lambda item: item[0])
    ys = [item[0] for item in ordered]
    for i in range(1, len(ys)):
        if ys[i] - ys[i - 1] < min_gap:
            ys[i] = ys[i - 1] + min_gap
    if ys and ys[-1] > max_y:
        ys[-1] = max_y
        for i in range(len(ys) - 2, -1, -1):
            if ys[i + 1] - ys[i] < min_gap:
                ys[i] = ys[i + 1] - min_gap
    if ys and ys[0] < min_y:
        ys[0] = min_y
        for i in range(1, len(ys)):
            if ys[i] - ys[i - 1] < min_gap:
                ys[i] = ys[i - 1] + min_gap
    return [(ys[i], ordered[i][1], ordered[i][2], ordered[i][3]) for i in range(len(ordered))]


def _fmt_pro_delta(val: float) -> str:
    sign = "+" if val > 0 else ("-" if val < 0 else "")
    av = abs(val)
    if av >= 1_000_000:
        return f"{sign}{av / 1_000_000:.2f}M"
    if av >= 10_000:
        return f"{sign}{av / 1_000:.1f}K"
    return f"{sign}{round(av):,}".replace(",", " ")


def _render_ticker_chart_pro_png(series: IntradayChartSeries, of) -> bytes:
    """Variant 2 + Variant 3 hybrid: 3-pane Pro Cockpit (1080x940, 2x supersampled)."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.chart_models import compute_rsi_series

    s = 2
    out_w, out_h = 1080, 940
    w, h = out_w * s, out_h * s
    img = Image.new("RGB", (w, h), _DARK_CHART_BG[:3])
    d = ImageDraw.Draw(img, "RGBA")
    pad = 28 * s
    hy = 42 * s

    chg_val = 0.0 if abs(series.change_pct) < 0.005 else series.change_pct
    if chg_val > 0:
        badge_bg = (16, 185, 129, 44)
        badge_border = (16, 185, 129, 130)
        badge_fg = _DARK_CHART_UP_TEXT
        price_pill_bg = _DARK_CHART_UP
        price_pill_fg = (5, 20, 15, 255)
    elif chg_val < 0:
        badge_bg = (244, 63, 94, 44)
        badge_border = (244, 63, 94, 130)
        badge_fg = _DARK_CHART_DN_TEXT
        price_pill_bg = _DARK_CHART_DN
        price_pill_fg = (255, 241, 242, 255)
    else:
        badge_bg = (51, 65, 85, 160)
        badge_border = (71, 85, 105, 180)
        badge_fg = (203, 213, 225, 255)
        price_pill_bg = (71, 85, 105, 255)
        price_pill_fg = _DARK_CHART_INK

    amber_text = (252, 211, 77, 255)
    cyan_text = (125, 211, 252, 255)
    indigo_text = (165, 180, 252, 255)

    # 1. Header right block FIRST
    f_chg = _load_chart_font(15 * s, bold=True)
    f_price = _load_chart_font(27 * s, bold=True)
    chg_txt = _fmt_pct_2(chg_val)
    cw = d.textlength(chg_txt, font=f_chg) + 22 * s
    pill_x0 = w - pad - cw
    d.rounded_rectangle((pill_x0, hy - 15 * s, w - pad, hy + 15 * s), radius=8 * s, fill=badge_bg, outline=badge_border, width=2)
    d.text((pill_x0 + cw / 2, hy), chg_txt, anchor="mm", font=f_chg, fill=badge_fg)

    cur_sfx = _ticker_currency_suffix(series.instrument_id, series.ticker)
    price_txt = f"{_fmt_chart_tick(series.last_price)}{cur_sfx}"
    price_w = d.textlength(price_txt, font=f_price)
    price_x0 = pill_x0 - 14 * s - price_w
    d.text((pill_x0 - 14 * s, hy), price_txt, anchor="rm", font=f_price, fill=_DARK_CHART_INK)

    # 2. Header left block
    f_pill = _load_chart_font(12 * s, bold=True)
    tf_badge = series.timeframe_label.strip() or (f"{series.bar_label} OHLC" if series.bar_label else "")
    extra_pills: list[tuple[str, tuple[int, int, int, int], tuple[int, int, int, int]]] = []
    if series.display_name:
        extra_pills.append((series.ticker, (30, 41, 59, 255), (226, 232, 240, 255)))
    if tf_badge:
        extra_pills.append((tf_badge, (14, 116, 144, 52), _DARK_CHART_CYAN))
    if series.source_badge:
        extra_pills.append((series.source_badge, (16, 185, 129, 46), _DARK_CHART_UP_TEXT))
    extra_w = sum(d.textlength(pt, font=f_pill) + 18 * s + 8 * s for pt, _, _ in extra_pills)
    headline = f"{series.ticker} · {series.display_name}" if series.display_name else series.ticker
    f_title = _load_chart_font(23 * s, bold=True)
    max_head_w = max(120 * s, price_x0 - 24 * s - pad - extra_w)
    headline_fit = _clamp_text(d, headline, f_title, max_head_w)
    d.text((pad, hy - 2 * s), headline_fit, anchor="lm", font=f_title, fill=_DARK_CHART_INK)
    tx = pad + d.textlength(headline_fit, font=f_title) + 12 * s
    for pt, pbg, pfg in extra_pills:
        pw_p = d.textlength(pt, font=f_pill) + 18 * s
        if tx + pw_p <= price_x0 - 18 * s:
            d.rounded_rectangle((tx, hy - 13 * s, tx + pw_p, hy + 11 * s), radius=7 * s, fill=pbg)
            d.text((tx + pw_p / 2, hy - 1 * s), pt, anchor="mm", font=f_pill, fill=pfg)
            tx += pw_p + 8 * s

    sub_parts = [p for p in (series.session_label, series.period_label) if p]
    if series.global_parity_note:
        sub_parts.append(f"Мир: {series.global_parity_note}")
    if sub_parts:
        dot_col = _DARK_CHART_UP if "закрыт" not in series.session_label.lower() else _DARK_CHART_SUBTLE
        d.ellipse((pad, hy + 18 * s, pad + 7 * s, hy + 25 * s), fill=dot_col)
        f_sub_pro = _load_chart_font(11 * s)
        sub_fit = _clamp_text(d, " · ".join(sub_parts), f_sub_pro, max(180 * s, w - 2 * pad - 18 * s))
        d.text((pad + 13 * s, hy + 21 * s), sub_fit, anchor="lm", font=f_sub_pro, fill=_DARK_CHART_SUBTLE)

    # 3. Three panes
    p1_box = (pad, 78 * s, w - pad, 492 * s)
    p2_box = (pad, 504 * s, w - pad, 672 * s)
    p3_box = (pad, 684 * s, w - pad, 858 * s)
    d.rounded_rectangle(p1_box, radius=16 * s, fill=_DARK_CHART_PANE, outline=_DARK_CHART_BORDER, width=2)
    d.rounded_rectangle(p2_box, radius=16 * s, fill=_DARK_CHART_PANE, outline=_DARK_CHART_BORDER, width=2)
    d.rounded_rectangle(p3_box, radius=16 * s, fill=_DARK_CHART_PANE, outline=_DARK_CHART_BORDER, width=2)

    pts = series.points
    n = len(pts)
    axis_w = 108 * s
    px0 = p1_box[0] + 18 * s
    px1 = p1_box[2] - axis_w
    vp_w = 128 * s
    plot_right = px1 - vp_w - 10 * s
    slot_w = (plot_right - px0) / max(1, n)

    def _to_x(i: int) -> float:
        return px0 + (i + 0.5) * slot_w

    # Pane 1 bounds (include candles & VWAP ±1σ, plus close reference lines)
    py0 = p1_box[1] + 44 * s
    py1 = p1_box[3] - 18 * s
    p_lo = min(p.low if p.low > 0 else p.price for p in pts)
    p_hi = max(p.high if p.high > 0 else p.price for p in pts)
    for vw, sd in zip(of.vwap, of.vwap_sd1, strict=False):
        p_lo = min(p_lo, vw - sd)
        p_hi = max(p_hi, vw + sd)
    if p_hi <= p_lo:
        p_hi = p_lo + max(abs(p_lo) * 0.005, 0.01)
    pad_v = (p_hi - p_lo) * 0.11
    p_lo -= pad_v
    p_hi += pad_v

    def _to_y_px(v: float) -> float:
        return py1 - (v - p_lo) / (p_hi - p_lo) * (py1 - py0)

    # Precompute collision-free Pane 1 right-axis pills so subtle grid ticks skip colliding lines
    f_tag = _load_chart_font(10 * s, bold=True, mono=True)
    p1_tags: list[tuple[float, str, tuple[int, int, int, int], tuple[int, int, int, int]]] = [
        (_to_y_px(series.last_price), _fmt_chart_tick(series.last_price), price_pill_bg, price_pill_fg),
        (_to_y_px(of.vwap[-1]), f"VWAP {_fmt_chart_tick(of.vwap[-1])}", _DARK_CHART_AMBER, _DARK_CHART_BG),
    ]
    if p_lo <= of.poc_price <= p_hi:
        p1_tags.append((_to_y_px(of.poc_price), f"POC {_fmt_chart_tick(of.poc_price)}", (180, 120, 20, 255), _DARK_CHART_INK))
    resolved_p1_tags = _resolve_vertical_tags(p1_tags, py0 + 10 * s, py1 - 10 * s, 23 * s)

    # Grid & right-axis ticks (skip tick text if within 16px of any right pill)
    f_ax = _load_chart_font(10 * s, mono=True)
    for gi in range(5):
        gval = p_lo + (p_hi - p_lo) * gi / 4.0
        gy = _to_y_px(gval)
        d.line(((px0, gy), (px1, gy)), fill=_DARK_CHART_GRID, width=1)
        if not any(abs(gy - ty) < 17 * s for ty, _, _, _ in resolved_p1_tags):
            d.text((px1 + 10 * s, gy), _fmt_chart_tick(gval), anchor="lm", font=f_ax, fill=_DARK_CHART_SUBTLE)

    # VPVR Buy/Sell profile anchored at px1
    tot_bins = [of.vp_buy_bins[i] + of.vp_sell_bins[i] for i in range(len(of.vp_buy_bins))]
    max_b = max(tot_bins) if tot_bins else 1.0
    if max_b <= 0:
        max_b = 1.0
    for bi, btot in enumerate(tot_bins):
        if btot <= 0:
            continue
        b_lo = of.vp_lo + bi * of.vp_step
        b_hi = b_lo + of.vp_step
        yt = _to_y_px(b_hi) + 1 * s
        yb = _to_y_px(b_lo) - 1 * s
        if yb <= yt:
            yb = yt + 2 * s
        blen = max(2 * s, (btot / max_b) * vp_w)
        buy_len = blen * (of.vp_buy_bins[bi] / btot)
        alpha = 92 if bi in of.vp_va_indices else 36
        d.rectangle((px1 - blen, yt, px1 - buy_len, yb), fill=(244, 63, 94, alpha))
        d.rectangle((px1 - buy_len, yt, px1, yb), fill=(16, 185, 129, alpha))

    # VAH / VAL dashed subtle lines (labels drawn after candles with dark pill backdrop)
    f_va = _load_chart_font(9 * s, mono=True)
    for va_px, _va_lbl in ((of.vah_price, "VAH"), (of.val_price, "VAL")):
        if p_lo <= va_px <= p_hi:
            vy = _to_y_px(va_px)
            _draw_dashed_hline_rgba(d, px0, px1, vy, (148, 163, 184, 58), width=1, dash=4, gap=6)

    # VWAP ±1σ band
    upper = [(_to_x(i), _to_y_px(of.vwap[i] + of.vwap_sd1[i])) for i in range(n)]
    lower = [(_to_x(i), _to_y_px(of.vwap[i] - of.vwap_sd1[i])) for i in range(n)]
    if len(upper) >= 2:
        d.polygon([*upper, *reversed(lower)], fill=(245, 158, 11, 24))
        d.line(upper, fill=(245, 158, 11, 88), width=2)
        d.line(lower, fill=(245, 158, 11, 88), width=2)

    # Optional contextual levels (PDH/PDL/Alert/Position) when inside visible bounds
    for opt_px, opt_lbl, opt_col in (
        (series.pdh, "PDH", _DARK_CHART_CYAN),
        (series.pdl, "PDL", _DARK_CHART_CYAN),
        (series.position_entry, "Вход", _DARK_CHART_UP_TEXT),
        *((apx, "Алерт", _DARK_CHART_AMBER) for apx in series.alert_prices[:2]),
    ):
        if opt_px is not None and opt_px > 0 and p_lo <= opt_px <= p_hi:
            oy = _to_y_px(opt_px)
            _draw_dashed_hline_rgba(d, px0, plot_right, oy, (*opt_col[:3], 130), width=1, dash=6, gap=6)
            d.text((px0 + 4 * s, oy - 7 * s), f"{opt_lbl} {_fmt_chart_tick(opt_px)}", anchor="lm", font=f_va, fill=(*opt_col[:3], 195))

    # POC dashed amber line
    if p_lo <= of.poc_price <= p_hi:
        _draw_dashed_hline_rgba(d, px0, px1, _to_y_px(of.poc_price), (251, 191, 36, 195), width=2, dash=8, gap=6)

    # OHLC candlesticks
    cw = max(2.5 * s, min(14 * s, slot_w * 0.58))
    for i, p in enumerate(pts):
        cx = _to_x(i)
        op = p.open_price if p.open_price > 0 else p.price
        hi = max(p.high if p.high > 0 else p.price, op, p.price)
        lo = min(p.low if p.low > 0 else p.price, op, p.price)
        col = _DARK_CHART_UP if p.price >= op else _DARK_CHART_DN
        d.line(((cx, _to_y_px(hi)), (cx, _to_y_px(lo))), fill=col, width=max(1, round(1.6 * s)))
        yt = _to_y_px(max(op, p.price))
        yb = _to_y_px(min(op, p.price))
        if yb - yt < 2.0 * s:
            yb = yt + 2.0 * s
        d.rounded_rectangle((cx - cw / 2, yt, cx + cw / 2, yb), radius=1.4 * s, fill=col)

    # VWAP line
    if n >= 2:
        vwap_pts = [(_to_x(i), _to_y_px(of.vwap[i])) for i in range(n)]
        d.line(vwap_pts, fill=_DARK_CHART_AMBER, width=round(2.3 * s), joint="curve")

    # Draw VAH / VAL labels cleanly ON TOP of candles with dark pill backdrop
    for va_px, va_lbl in ((of.vah_price, "VAH"), (of.val_price, "VAL")):
        if p_lo <= va_px <= p_hi:
            vy = _to_y_px(va_px) - 9 * s
            vt = f"{va_lbl} {_fmt_chart_tick(va_px)}"
            vw_t = d.textlength(vt, font=f_va) + 8 * s
            d.rounded_rectangle((px0 + 2 * s, vy - 7 * s, px0 + 2 * s + vw_t, vy + 7 * s), radius=3 * s, fill=(16, 24, 43, 215))
            d.text((px0 + 6 * s, vy), vt, anchor="lm", font=f_va, fill=(148, 163, 184, 210))

    # Variant 3 absorption & delta-spike markers with dark pill backdrops & collision filtering
    f_mk = _load_chart_font(9 * s, bold=True, mono=True)
    placed_top_x: list[float] = []
    placed_bot_x: list[float] = []
    for idx, kind, lbl in of.absorption_markers:
        if not (0 <= idx < n):
            continue
        p = pts[idx]
        cx = _to_x(idx)
        is_top = kind in {"sell_abs", "spike_dn"}
        placed_list = placed_top_x if is_top else placed_bot_x
        if any(abs(cx - px_prev) < 42 * s for px_prev in placed_list):
            continue
        placed_list.append(cx)
        hi = max(p.high if p.high > 0 else p.price, p.open_price if p.open_price > 0 else p.price, p.price)
        lo = min(p.low if p.low > 0 else p.price, p.open_price if p.open_price > 0 else p.price, p.price)
        sz = 5.5 * s
        tw = d.textlength(lbl, font=f_mk)
        pw_m = tw + 10 * s
        ph_m = 14 * s
        if kind == "buy_abs":
            my = min(py1 - 24 * s, _to_y_px(lo) + 12 * s)
            d.polygon(((cx, my - sz), (cx - sz * 0.85, my), (cx, my + sz), (cx + sz * 0.85, my)), fill=_DARK_CHART_CYAN, outline=_DARK_CHART_BG)
            ly = min(py1 - 7 * s, my + 16 * s)
            d.rounded_rectangle((cx - pw_m / 2, ly - ph_m / 2, cx + pw_m / 2, ly + ph_m / 2), radius=4 * s, fill=(10, 15, 30, 220))
            d.text((cx, ly), lbl, anchor="mm", font=f_mk, fill=cyan_text)
        elif kind == "sell_abs":
            my = max(py0 + 24 * s, _to_y_px(hi) - 12 * s)
            d.polygon(((cx, my - sz), (cx - sz * 0.85, my), (cx, my + sz), (cx + sz * 0.85, my)), fill=_DARK_CHART_AMBER, outline=_DARK_CHART_BG)
            ly = max(py0 + 7 * s, my - 16 * s)
            d.rounded_rectangle((cx - pw_m / 2, ly - ph_m / 2, cx + pw_m / 2, ly + ph_m / 2), radius=4 * s, fill=(10, 15, 30, 220))
            d.text((cx, ly), lbl, anchor="mm", font=f_mk, fill=amber_text)
        elif kind == "spike_up":
            my = min(py1 - 24 * s, _to_y_px(lo) + 13 * s)
            d.polygon(((cx, my - sz), (cx - sz * 0.85, my + sz * 0.7), (cx + sz * 0.85, my + sz * 0.7)), fill=_DARK_CHART_UP, outline=_DARK_CHART_BG)
            ly = min(py1 - 7 * s, my + 18 * s)
            d.rounded_rectangle((cx - pw_m / 2, ly - ph_m / 2, cx + pw_m / 2, ly + ph_m / 2), radius=4 * s, fill=(10, 15, 30, 220))
            d.text((cx, ly), lbl, anchor="mm", font=f_mk, fill=_DARK_CHART_UP_TEXT)
        else:
            my = max(py0 + 24 * s, _to_y_px(hi) - 13 * s)
            d.polygon(((cx, my + sz), (cx - sz * 0.85, my - sz * 0.7), (cx + sz * 0.85, my - sz * 0.7)), fill=_DARK_CHART_DN, outline=_DARK_CHART_BG)
            ly = max(py0 + 7 * s, my - 18 * s)
            d.rounded_rectangle((cx - pw_m / 2, ly - ph_m / 2, cx + pw_m / 2, ly + ph_m / 2), radius=4 * s, fill=(10, 15, 30, 220))
            d.text((cx, ly), lbl, anchor="mm", font=f_mk, fill=_DARK_CHART_DN_TEXT)

    # Pane 1 legend
    leg_y = p1_box[1] + 20 * s
    f_leg = _load_chart_font(11 * s, bold=True)
    bar_lbl = series.bar_label or "OHLC"
    leg_items = [
        (f"{bar_lbl} OHLC" if bar_lbl != "OHLC" else "OHLC", _DARK_CHART_UP, "bar"),
        (f"VWAP {_fmt_chart_tick(of.vwap[-1])}", _DARK_CHART_AMBER, "line"),
        ("±1σ", (245, 158, 11, 150), "band"),
        (f"POC {_fmt_chart_tick(of.poc_price)}", amber_text, "dash"),
        ("VPVR Buy/Sell", _DARK_CHART_UP_TEXT, "bar"),
        ("Поглощение", cyan_text, "diamond"),
    ]
    lx = px0
    for l_txt, l_col, l_kind in leg_items:
        if l_kind == "line":
            d.line(((lx, leg_y), (lx + 14 * s, leg_y)), fill=l_col, width=3)
            lx += 19 * s
        elif l_kind == "dash":
            _draw_dashed_hline_rgba(d, lx, lx + 14 * s, leg_y, l_col, width=2, dash=4, gap=3)
            lx += 19 * s
        elif l_kind == "band":
            d.rectangle((lx, leg_y - 4 * s, lx + 14 * s, leg_y + 4 * s), fill=(245, 158, 11, 70), outline=l_col)
            lx += 19 * s
        elif l_kind == "diamond":
            d.polygon(((lx + 5 * s, leg_y - 5 * s), (lx, leg_y), (lx + 5 * s, leg_y + 5 * s), (lx + 10 * s, leg_y)), fill=_DARK_CHART_CYAN)
            lx += 15 * s
        else:
            d.rounded_rectangle((lx, leg_y - 5 * s, lx + 8 * s, leg_y + 5 * s), radius=2 * s, fill=l_col)
            lx += 13 * s
        d.text((lx, leg_y), l_txt, anchor="lm", font=f_leg, fill=_DARK_CHART_MUTED)
        lx += d.textlength(l_txt, font=f_leg) + 14 * s
    if series.prev_close is not None and series.prev_close > 0:
        d.text((px1, leg_y), f"Пред. {_fmt_chart_tick(series.prev_close)}", anchor="rm", font=_load_chart_font(10 * s, mono=True), fill=_DARK_CHART_SUBTLE)

    # Collision-free right axis pills for Pane 1
    for ty, ttxt, tbg, tfg in resolved_p1_tags:
        _draw_chart_right_tag(d, ttxt, px1 + 8 * s, ty, font=f_tag, bg=tbg, fg=tfg, scale=s, width_min=92 * s)

    # Pane 2: Bipolar Delta + CVD
    d_y0 = p2_box[1] + 34 * s
    d_y1 = p2_box[3] - 14 * s
    max_d = max((abs(v) for v in of.deltas), default=1.0) * 1.15 or 1.0
    cvd_lo = min(0.0, min(of.cvd))
    cvd_hi = max(0.0, max(of.cvd))
    cvd_pad = (cvd_hi - cvd_lo) * 0.16 or 1.0
    cvd_lo -= cvd_pad
    cvd_hi += cvd_pad

    def _to_y_delta(v: float) -> float:
        return d_y1 - ((v + max_d) / (2.0 * max_d)) * (d_y1 - d_y0)

    def _to_y_cvd(v: float) -> float:
        return d_y1 - ((v - cvd_lo) / (cvd_hi - cvd_lo)) * (d_y1 - d_y0)

    yz = _to_y_delta(0.0)
    _draw_dashed_hline_rgba(d, px0, px1, yz, (100, 116, 139, 115), width=1, dash=6, gap=6)
    d_bw = max(2.2 * s, min(13 * s, slot_w * 0.56))
    for i, dv in enumerate(of.deltas):
        cx = _to_x(i)
        col = (16, 185, 129, 140) if dv >= 0 else (244, 63, 94, 140)
        yt = min(yz, _to_y_delta(dv))
        yb = max(yz, _to_y_delta(dv))
        if yb - yt < 1.8 * s:
            yb = yt + 1.8 * s
        d.rounded_rectangle((cx - d_bw / 2, yt, cx + d_bw / 2, yb), radius=1.5 * s, fill=col)

    if len(of.cvd) >= 2:
        cvd_pts = [(_to_x(i), _to_y_cvd(v)) for i, v in enumerate(of.cvd)]
        d.line(cvd_pts, fill=_DARK_CHART_CYAN, width=round(2.3 * s), joint="curve")
        ex, ey = cvd_pts[-1]
        d.ellipse((ex - 4 * s, ey - 4 * s, ex + 4 * s, ey + 4 * s), fill=_DARK_CHART_CYAN, outline=_DARK_CHART_PANE, width=2)
        _draw_chart_right_tag(d, f"CVD {_fmt_pro_delta(of.cvd[-1])}", px1 + 8 * s, ey, font=f_tag, bg=(14, 116, 144, 255), fg=_DARK_CHART_INK, scale=s, width_min=92 * s)

    d.text((px0, p2_box[1] + 17 * s), "Дельта (Buy − Sell)  ·  CVD", anchor="lm", font=_load_chart_font(11 * s, bold=True), fill=_DARK_CHART_MUTED)
    d.text((px1, p2_box[1] + 17 * s), f"Покупки {of.buy_pct:.0f}% / Продажи {100.0 - of.buy_pct:.0f}%", anchor="rm", font=_load_chart_font(10 * s, mono=True), fill=_DARK_CHART_SUBTLE)

    # Pane 3: OI + ΔOI (futures) OR RSI(14) + Volume (stocks)
    p3_y0 = p3_box[1] + 34 * s
    p3_y1 = p3_box[3] - 28 * s
    rsi_vals: tuple[float, ...] = ()
    if of.has_oi:
        valid_oi = [v for v in of.oi_values if v is not None and v > 0]
        olo, ohi = min(valid_oi), max(valid_oi)
        opad = (ohi - olo) * 0.16 or max(ohi * 0.005, 1.0)
        olo -= opad
        ohi += opad
        ymid = (p3_y0 + p3_y1) / 2.0
        _draw_dashed_hline_rgba(d, px0, px1, ymid, _DARK_CHART_GRID, width=1, dash=5, gap=5)
        max_doi = max((abs(v) for v in of.delta_oi), default=1.0) * 1.3 or 1.0
        o_bw = max(2.2 * s, min(12 * s, slot_w * 0.50))
        for i, dv in enumerate(of.delta_oi):
            if i == 0 or dv == 0:
                continue
            cx = _to_x(i)
            bh = (abs(dv) / max_doi) * (p3_y1 - p3_y0) * 0.42
            col = (16, 185, 129, 100) if dv > 0 else (245, 158, 11, 100)
            yt = ymid - bh if dv > 0 else ymid
            yb = ymid if dv > 0 else ymid + bh
            d.rounded_rectangle((cx - o_bw / 2, yt, cx + o_bw / 2, yb), radius=1.5 * s, fill=col)

        oi_pts = [
            (_to_x(i), p3_y1 - ((float(v) - olo) / (ohi - olo)) * (p3_y1 - p3_y0))
            for i, v in enumerate(of.oi_values)
            if v is not None and v > 0
        ]
        if len(oi_pts) >= 2:
            d.line(oi_pts, fill=_DARK_CHART_INDIGO, width=round(2.3 * s), joint="curve")
            ox_e, oy_e = oi_pts[-1]
            d.ellipse((ox_e - 4 * s, oy_e - 4 * s, ox_e + 4 * s, oy_e + 4 * s), fill=_DARK_CHART_INDIGO, outline=_DARK_CHART_PANE, width=2)
            last_oi_v = valid_oi[-1]
            oi_lbl = f"OI {last_oi_v / 1_000_000:.2f}M" if last_oi_v >= 1_000_000 else f"OI {last_oi_v / 1_000:.1f}K"
            _draw_chart_right_tag(d, oi_lbl, px1 + 8 * s, oy_e, font=f_tag, bg=(79, 70, 229, 255), fg=_DARK_CHART_INK, scale=s, width_min=92 * s)
        d.text((px0, p3_box[1] + 17 * s), "Открытый интерес (OI)  ·  ΔOI: набор / сброс позиций", anchor="lm", font=_load_chart_font(11 * s, bold=True), fill=_DARK_CHART_MUTED)
    else:
        closes = [p.price for p in pts]
        rsi_vals = compute_rsi_series(closes, period=14)
        vols = [max(0.0, p.buy_volume) + max(0.0, p.sell_volume) for p in pts]
        max_v = max(vols, default=1.0) or 1.0
        v_bw = max(2.2 * s, min(12 * s, slot_w * 0.56))
        for i, p in enumerate(pts):
            if vols[i] <= 0:
                continue
            cx = _to_x(i)
            bh = (vols[i] / max_v) * (p3_y1 - p3_y0) * 0.55
            op = p.open_price if p.open_price > 0 else p.price
            col = (16, 185, 129, 88) if p.price >= op else (244, 63, 94, 88)
            d.rounded_rectangle((cx - v_bw / 2, p3_y1 - bh, cx + v_bw / 2, p3_y1), radius=1.5 * s, fill=col)

        def _to_y_rsi(v: float) -> float:
            return p3_y1 - (max(10.0, min(90.0, v)) - 10.0) / 80.0 * (p3_y1 - p3_y0)

        y70, y30 = _to_y_rsi(70.0), _to_y_rsi(30.0)
        d.rectangle((px0, y70, px1, y30), fill=(99, 102, 241, 26))
        _draw_dashed_hline_rgba(d, px0, px1, y70, (129, 140, 248, 120), width=1, dash=7, gap=7)
        _draw_dashed_hline_rgba(d, px0, px1, y30, (129, 140, 248, 120), width=1, dash=7, gap=7)
        if len(rsi_vals) >= 2:
            r_pts = [(_to_x(i), _to_y_rsi(v)) for i, v in enumerate(rsi_vals)]
            d.line(r_pts, fill=_DARK_CHART_INDIGO, width=round(2.3 * s), joint="curve")
            rx_e, ry_e = r_pts[-1]
            d.ellipse((rx_e - 4 * s, ry_e - 4 * s, rx_e + 4 * s, ry_e + 4 * s), fill=_DARK_CHART_INDIGO, outline=_DARK_CHART_PANE, width=2)
            _draw_chart_right_tag(d, f"RSI {rsi_vals[-1]:.0f}", px1 + 8 * s, ry_e, font=f_tag, bg=(79, 70, 229, 255), fg=_DARK_CHART_INK, scale=s, width_min=92 * s)
        d.text((px0, p3_box[1] + 17 * s), "RSI (14)  ·  Объём сделок", anchor="lm", font=_load_chart_font(11 * s, bold=True), fill=_DARK_CHART_MUTED)

    # Bottom time/date axis labels on Pane 3
    f_time = _load_chart_font(10 * s, mono=True)
    x_ticks = _build_chart_xaxis_labels(pts, _to_x, s)
    for ti, t_lbl, is_date in x_ticks:
        d.text((_to_x(ti), p3_box[3] - 12 * s), t_lbl, anchor="mm", font=f_time, fill=(203, 213, 225, 255) if is_date else _DARK_CHART_SUBTLE)

    # 4. Sleek 5-column footer bar
    fb = (pad, 870 * s, w - pad, 928 * s)
    d.rounded_rectangle(fb, radius=14 * s, fill=_DARK_CHART_PANE, outline=_DARK_CHART_BORDER, width=2)

    m1 = ("CVD СЕССИИ", f"{_fmt_pro_delta(of.cvd[-1])} ({of.buy_pct:.0f}% buy)", cyan_text)
    if of.has_oi:
        valid_oi = [v for v in of.oi_values if v is not None and v > 0]
        doi_tot = valid_oi[-1] - valid_oi[0]
        m2_lbl = "набор" if doi_tot > 0 else ("сброс" if doi_tot < 0 else "ровно")
        m2 = ("ΔOI", f"{_fmt_pro_delta(doi_tot)} ({m2_lbl})", _DARK_CHART_UP_TEXT if doi_tot > 0 else amber_text)
    elif rsi_vals:
        r_last = rsi_vals[-1]
        r_col = _DARK_CHART_DN_TEXT if r_last >= 70 else (_DARK_CHART_UP_TEXT if r_last <= 30 else indigo_text)
        m2 = ("RSI (14)", f"{r_last:.0f}", r_col)
    else:
        m2 = ("ПОГЛОЩЕНИЙ", f"{len(of.absorption_markers)}", cyan_text)

    m3 = ("POC (VA 70%)", _fmt_chart_tick(of.poc_price), amber_text)

    if series.position_pnl_pct is not None and series.position_side:
        pcol = _DARK_CHART_MUTED if abs(series.position_pnl_pct) < 0.005 else (_DARK_CHART_UP_TEXT if series.position_pnl_pct > 0 else _DARK_CHART_DN_TEXT)
        side_lbl = "ЛОНГ" if series.position_side.lower() == "long" else "ШОРТ"
        m4 = (f"ПОЗИЦИЯ ({side_lbl})", _fmt_pct_2(series.position_pnl_pct), pcol)
    else:
        vdev = ((series.last_price - of.vwap[-1]) / of.vwap[-1]) * 100.0 if of.vwap[-1] > 0 else 0.0
        vcol = _DARK_CHART_MUTED if abs(vdev) < 0.005 else (_DARK_CHART_UP_TEXT if vdev > 0 else _DARK_CHART_DN_TEXT)
        m4 = ("К VWAP", _fmt_pct_2(vdev), vcol)

    period_lo = min(p.low if p.low > 0 else p.price for p in pts)
    period_hi = max(p.high if p.high > 0 else p.price for p in pts)
    m5 = ("ДИАПАЗОН", f"{_fmt_chart_tick(period_lo)} – {_fmt_chart_tick(period_hi)}", _DARK_CHART_INK)

    f_fl = _load_chart_font(10 * s, bold=True)
    f_fv = _load_chart_font(13 * s, bold=True, mono=True)
    cols = (m1, m2, m3, m4, m5)
    col_w = (fb[2] - fb[0]) / len(cols)
    for ci, (flbl, fval, fcol) in enumerate(cols):
        cx = fb[0] + col_w * ci + 16 * s
        if ci > 0:
            d.line(((fb[0] + col_w * ci, fb[1] + 12 * s), (fb[0] + col_w * ci, fb[3] - 12 * s)), fill=_DARK_CHART_GRID, width=1)
        d.text((cx, fb[1] + 19 * s), flbl, anchor="lm", font=f_fl, fill=_DARK_CHART_SUBTLE)
        d.text((cx, fb[1] + 40 * s), _clamp_text(d, fval, f_fv, col_w - 24 * s), anchor="lm", font=f_fv, fill=fcol)

    out = img.resize((out_w, out_h), Image.Resampling.LANCZOS)
    return _to_png_bytes(out)


def render_ticker_chart_png(series: IntradayChartSeries) -> bytes:
    """Variant D: 3-pane Pro Cockpit when order-flow is available, else 2-pane (1080x760)."""
    from tinvest_signal_engine.domain.chart_models import compute_orderflow_chart_metrics

    of_metrics = compute_orderflow_chart_metrics(series.points)
    if of_metrics is not None:
        return _render_ticker_chart_pro_png(series, of_metrics)

    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.chart_models import (
        compute_ema_series,
        compute_rsi_series,
    )

    s = 2
    out_w, out_h = 1080, 760
    w, h = out_w * s, out_h * s
    img = Image.new("RGB", (w, h), _DARK_CHART_BG[:3])
    d = ImageDraw.Draw(img, "RGBA")
    pad = 32 * s
    hy = 44 * s

    chg_val = 0.0 if abs(series.change_pct) < 0.005 else series.change_pct
    if chg_val > 0:
        badge_bg = (16, 185, 129, 44)
        badge_border = (16, 185, 129, 130)
        badge_fg = _DARK_CHART_UP_TEXT
        price_guide_col = (16, 185, 129, 160)
        price_pill_bg = _DARK_CHART_UP
        price_pill_fg = (5, 20, 15, 255)
    elif chg_val < 0:
        badge_bg = (244, 63, 94, 44)
        badge_border = (244, 63, 94, 130)
        badge_fg = _DARK_CHART_DN_TEXT
        price_guide_col = (244, 63, 94, 160)
        price_pill_bg = _DARK_CHART_DN
        price_pill_fg = (255, 241, 242, 255)
    else:
        badge_bg = (51, 65, 85, 160)
        badge_border = (71, 85, 105, 180)
        badge_fg = (203, 213, 225, 255)
        price_guide_col = (148, 163, 184, 150)
        price_pill_bg = (71, 85, 105, 255)
        price_pill_fg = _DARK_CHART_INK

    # 1. Header right block FIRST so left headline/pills never collide with price
    f_chg = _load_chart_font(16 * s, bold=True)
    f_price = _load_chart_font(29 * s, bold=True)
    chg_txt = _fmt_pct_2(chg_val)
    cw = d.textlength(chg_txt, font=f_chg) + 22 * s
    pill_x0 = w - pad - cw
    d.rounded_rectangle(
        (pill_x0, hy - 16 * s, w - pad, hy + 16 * s),
        radius=8 * s,
        fill=badge_bg,
        outline=badge_border,
        width=2,
    )
    d.text((pill_x0 + cw / 2, hy), chg_txt, anchor="mm", font=f_chg, fill=badge_fg)

    cur_sfx = _ticker_currency_suffix(series.instrument_id, series.ticker)
    price_txt = f"{_fmt_chart_tick(series.last_price)}{cur_sfx}"
    price_w = d.textlength(price_txt, font=f_price)
    price_x0 = pill_x0 - 14 * s - price_w
    d.text((pill_x0 - 14 * s, hy), price_txt, anchor="rm", font=f_price, fill=_DARK_CHART_INK)

    # 2. Header left block with strict >= 24px (at 1x) pure-bg reserve before price_x0
    f_pill = _load_chart_font(13 * s, bold=True)
    tf_badge = series.timeframe_label.strip() or (f"{series.bar_label} OHLC" if series.bar_label else "")
    extra_pills: list[tuple[str, tuple[int, int, int, int], tuple[int, int, int, int]]] = []
    if series.display_name:
        extra_pills.append((series.ticker, (30, 41, 59, 255), (226, 232, 240, 255)))
    if tf_badge:
        extra_pills.append((tf_badge, (14, 116, 144, 52), _DARK_CHART_CYAN))
    if series.source_badge:
        extra_pills.append((series.source_badge, (16, 185, 129, 46), _DARK_CHART_UP_TEXT))

    pills_reserve = sum(d.textlength(t, font=f_pill) + 18 * s + 8 * s for t, _, _ in extra_pills)
    min_gap = 26 * s
    avail_title = max(90.0, price_x0 - pad - min_gap - pills_reserve - (10 * s if extra_pills else 0))
    headline = series.display_name or series.ticker
    f_title = _load_chart_font(20 * s, bold=True)
    for sz in (28, 25, 22, 20, 18):
        cand = _load_chart_font(sz * s, bold=True)
        if d.textlength(headline, font=cand) <= avail_title:
            f_title = cand
            break
    headline_fit = _clamp_text(d, headline, f_title, avail_title)
    d.text((pad, hy), headline_fit, anchor="lm", font=f_title, fill=_DARK_CHART_INK)

    tx = pad + d.textlength(headline_fit, font=f_title) + 12 * s
    for p_txt, p_bg, p_fg in extra_pills:
        pw = d.textlength(p_txt, font=f_pill) + 18 * s
        if tx + pw > price_x0 - min_gap:
            break
        d.rounded_rectangle((tx, hy - 13 * s, tx + pw, hy + 13 * s), radius=7 * s, fill=p_bg)
        d.text((tx + pw / 2, hy), p_txt, anchor="mm", font=f_pill, fill=p_fg)
        tx += pw + 8 * s

    # Optional inline period_label ONLY when generous gap remains before price_x0
    f_sub = _load_chart_font(13 * s)
    period_inline = False
    if series.period_label and not series.global_parity_note:
        pl_w = d.textlength(series.period_label, font=f_sub)
        if tx + 20 * s + pl_w <= price_x0 - 28 * s:
            dot_col = _DARK_CHART_UP if "закрыт" not in series.session_label.lower() else _DARK_CHART_SUBTLE
            d.ellipse((tx + 4 * s, hy - 4 * s, tx + 12 * s, hy + 4 * s), fill=dot_col)
            d.text((tx + 18 * s, hy), series.period_label, anchor="lm", font=f_sub, fill=_DARK_CHART_SUBTLE)
            period_inline = True

    if series.global_parity_note:
        sub_bits = [p for p in (series.session_label, series.period_label, series.global_parity_note) if p]
        sub_txt = _clamp_text(d, " · ".join(sub_bits), _load_chart_font(11 * s), max(180 * s, w - 2 * pad - 18 * s))
        d.ellipse((pad, hy + 21 * s, pad + 7 * s, hy + 28 * s), fill=_DARK_CHART_UP)
        d.text((pad + 13 * s, hy + 24 * s), sub_txt, anchor="lm", font=_load_chart_font(11 * s), fill=_DARK_CHART_SUBTLE)
        period_inline = True

    # Panes geometry
    p1_box = (pad, 84 * s, w - pad, 492 * s)
    p2_box = (pad, 506 * s, w - pad, 666 * s)
    d.rounded_rectangle(p1_box, radius=16 * s, fill=_DARK_CHART_PANE, outline=_DARK_CHART_BORDER, width=2)
    d.rounded_rectangle(p2_box, radius=16 * s, fill=_DARK_CHART_PANE, outline=_DARK_CHART_BORDER, width=2)

    pts = [p for p in series.points if p.price > 0]
    f_axis = _load_chart_font(13 * s, mono=True)
    f_tag = _load_chart_font(12 * s, bold=True, mono=True)
    f_leg = _load_chart_font(12 * s, bold=True)

    # Normalize OHLC bars safely
    ohlc_bars: list[tuple[float, float, float, float, float, int]] = []
    prev_c = pts[0].price if pts else series.last_price
    for p in pts:
        op = p.open_price if p.open_price > 0 else prev_c
        cl = p.price
        hi = max(p.high if p.high > 0 else max(op, cl), op, cl)
        lo_cand = p.low if p.low > 0 else min(op, cl)
        lo = min(lo_cand, op, cl)
        ohlc_bars.append((op, hi, lo, cl, p.vwap, max(0, int(p.activity))))
        prev_c = cl

    closes = [b[3] for b in ohlc_bars]
    ema9 = compute_ema_series(closes, 9)
    rsi14 = compute_rsi_series(closes, 14)

    period_lo = min((b[2] for b in ohlc_bars), default=series.last_price)
    period_hi = max((b[1] for b in ohlc_bars), default=series.last_price)
    amp_pct = ((period_hi - period_lo) / period_lo * 100.0) if period_lo > 0 and len(ohlc_bars) >= 2 else 0.0
    last_vwap = ohlc_bars[-1][4] if ohlc_bars and ohlc_bars[-1][4] > 0 else 0.0
    bar_lbl = series.bar_label or "OHLC"

    if len(ohlc_bars) < 2:
        msg = "Недостаточно живых сделок — график обновится при торгах"
        d.text(
            ((p1_box[0] + p1_box[2]) / 2, (p1_box[1] + p1_box[3]) / 2),
            msg,
            anchor="mm",
            font=_load_chart_font(17 * s),
            fill=_DARK_CHART_MUTED,
        )
        d.text(
            ((p2_box[0] + p2_box[2]) / 2, (p2_box[1] + p2_box[3]) / 2),
            "Индикаторы RSI и активность появятся после накопления свечей",
            anchor="mm",
            font=_load_chart_font(14 * s),
            fill=_DARK_CHART_SUBTLE,
        )
    else:
        px0 = p1_box[0] + 20 * s
        px1 = p1_box[2] - 102 * s
        py0 = p1_box[1] + 46 * s
        py1 = p1_box[3] - 20 * s
        bx = px1 + 8 * s
        bw = p1_box[2] - bx - 8 * s

        # Scale Y tightly to actual OHLC bars (+ close reference levels that won't squash chart)
        raw_span = max(period_hi - period_lo, series.last_price * 0.002)
        mid_px = (period_hi + period_lo) / 2.0
        max_lvl_dist = max(raw_span * 1.15, mid_px * 0.025)
        vmin, vmax = period_lo, period_hi
        for ref_lvl in (series.prev_close, series.pdh, series.pdl):
            if ref_lvl is not None and ref_lvl > 0 and abs(ref_lvl - mid_px) <= max_lvl_dist:
                vmin = min(vmin, ref_lvl)
                vmax = max(vmax, ref_lvl)
        pad_v = max((vmax - vmin) * 0.14, series.last_price * 0.0008)
        vmin -= pad_v
        vmax += pad_v
        span = max(vmax - vmin, 1e-9)

        n = len(ohlc_bars)
        slot_w = (px1 - px0) / n

        def _to_x(i: int) -> float:
            return px0 + (i + 0.5) * slot_w

        def _to_y1(val: float) -> float:
            return py1 - ((val - vmin) / span) * (py1 - py0)

        # Top legend strip inside upper pane
        leg_items: list[tuple[str, tuple[int, int, int, int], str]] = [
            (f"{bar_lbl} OHLC" if bar_lbl != "OHLC" else "OHLC", _DARK_CHART_UP, "bar")
        ]
        if last_vwap > 0:
            leg_items.append((f"VWAP {_fmt_chart_tick(last_vwap)}", _DARK_CHART_AMBER, "line"))
        if ema9:
            leg_items.append((f"EMA9 {_fmt_chart_tick(ema9[-1])}", _DARK_CHART_CYAN, "line"))
        if series.pdh is not None and vmin <= series.pdh <= vmax:
            leg_items.append((f"PDH {_fmt_chart_tick(series.pdh)}", (96, 165, 250, 255), "dash"))
        if series.prev_close is not None and vmin <= series.prev_close <= vmax and len(leg_items) < 4:
            leg_items.append((f"Пред. {_fmt_chart_tick(series.prev_close)}", _DARK_CHART_SUBTLE, "dash"))

        cur_lx = p1_box[0] + 20 * s
        leg_y = p1_box[1] + 22 * s
        for l_txt, l_col, l_style in leg_items:
            if l_style == "bar":
                d.rounded_rectangle((cur_lx, leg_y - 6 * s, cur_lx + 8 * s, leg_y + 6 * s), radius=2 * s, fill=l_col)
                cur_lx += 14 * s
            elif l_style == "line":
                d.line([(cur_lx, leg_y), (cur_lx + 18 * s, leg_y)], fill=l_col, width=3 * s)
                cur_lx += 24 * s
            else:
                d.line([(cur_lx, leg_y), (cur_lx + 8 * s, leg_y)], fill=l_col, width=2 * s)
                d.line([(cur_lx + 12 * s, leg_y), (cur_lx + 20 * s, leg_y)], fill=l_col, width=2 * s)
                cur_lx += 26 * s
            d.text((cur_lx, leg_y), l_txt, anchor="lm", font=f_leg, fill=_DARK_CHART_MUTED)
            cur_lx += d.textlength(l_txt, font=f_leg) + 20 * s

        # If period didn't fit inline in header, render it cleanly at top-right of upper pane
        if not period_inline and series.period_label:
            p_right_avail = px1 - cur_lx - 12 * s
            if p_right_avail > 110 * s:
                p_fit = _clamp_text(d, series.period_label, _load_chart_font(12 * s), p_right_avail)
                d.text((px1, leg_y), p_fit, anchor="rm", font=_load_chart_font(12 * s), fill=_DARK_CHART_SUBTLE)

        # Smart X-axis grid & labels (shared across both panes)
        x_ticks = _build_chart_xaxis_labels(pts, _to_x, s)
        for idx, lbl_txt, is_date in x_ticks:
            xx = _to_x(idx)
            grid_col = (34, 47, 74, 255) if is_date else (22, 32, 54, 255)
            d.line([(xx, py0), (xx, py1)], fill=grid_col, width=2)
            d.line([(xx, p2_box[1] + 22 * s), (xx, p2_box[3] - 30 * s)], fill=grid_col, width=2)
            t_fill = (203, 213, 225, 255) if is_date else _DARK_CHART_SUBTLE
            d.text((xx, p2_box[3] - 15 * s), lbl_txt, anchor="mm", font=_load_chart_font(12 * s, bold=is_date, mono=True), fill=t_fill)

        # Horizontal grid
        for i in range(5):
            gy = py0 + (i / 4) * (py1 - py0)
            d.line([(px0, gy), (px1, gy)], fill=_DARK_CHART_GRID, width=2)

        # Compute right-axis tags & blocked Y zones to prevent overlaps
        last_y = _to_y1(series.last_price)
        pdh_in = series.pdh is not None and vmin <= series.pdh <= vmax
        prev_in = series.prev_close is not None and vmin <= series.prev_close <= vmax
        pdl_in = series.pdl is not None and vmin <= series.pdl <= vmax
        blocked: list[tuple[float, float]] = [(last_y - 17 * s, last_y + 17 * s)]

        pdh_y = _to_y1(series.pdh) if pdh_in and series.pdh is not None else 0.0
        prev_y = _to_y1(series.prev_close) if prev_in and series.prev_close is not None else 0.0
        pdl_y = _to_y1(series.pdl) if pdl_in and series.pdl is not None else 0.0

        pdh_tag_y = pdh_y
        last_tag_y = max(py0 + 13 * s, min(py1 - 13 * s, last_y))
        if pdh_in:
            if abs(pdh_y - last_tag_y) < 30 * s:
                if pdh_y <= last_tag_y:
                    pdh_tag_y = max(py0 + 12 * s, last_tag_y - 30 * s)
                else:
                    pdh_tag_y = min(py1 - 12 * s, last_tag_y + 30 * s)
            blocked.append((pdh_tag_y - 14 * s, pdh_tag_y + 14 * s))
        if prev_in:
            blocked.append((prev_y - 14 * s, prev_y + 14 * s))
        blocked.append((last_tag_y - 17 * s, last_tag_y + 17 * s))

        for i in range(5):
            gy = py0 + (i / 4) * (py1 - py0)
            gval = vmax - (i / 4) * span
            if not any(lo <= gy <= hi for lo, hi in blocked):
                d.text((px1 + 12 * s, gy), _fmt_chart_tick(gval), anchor="lm", font=f_axis, fill=_DARK_CHART_SUBTLE)

        # Horizontal reference lines
        if pdh_in:
            _draw_dashed_hline_rgba(d, px0, px1, pdh_y, (96, 165, 250, 145), width=2, dash=12, gap=9)
        if pdl_in:
            _draw_dashed_hline_rgba(d, px0, px1, pdl_y, (148, 163, 184, 115), width=2, dash=9, gap=9)
        if prev_in:
            _draw_dashed_hline_rgba(d, px0, px1, prev_y, (100, 116, 139, 140), width=2, dash=8, gap=8)

        # Optional position / alert lines when inside natural window
        def _draw_opt_line(val: float | None, lbl: str, col: tuple[int, int, int, int]) -> None:
            if val is None or not (vmin <= val <= vmax):
                return
            ly = _to_y1(val)
            _draw_dashed_hline_rgba(d, px0, px1, ly, (*col[:3], 195), width=2, dash=10, gap=8)
            d.text((px0 + 6 * s, max(py0 + 10 * s, ly - 11 * s)), f"{lbl} {_fmt_chart_tick(val)}", anchor="lm", font=_load_chart_font(11 * s, bold=True), fill=col)

        if series.position_entry is not None and series.position_side:
            side_ru = "Лонг" if series.position_side.lower() == "long" else "Шорт"
            _draw_opt_line(series.position_entry, side_ru, (167, 139, 250, 255))
        for apx in series.alert_prices[:2]:
            _draw_opt_line(apx, "Алерт", _DARK_CHART_AMBER)

        # Current price horizontal guide
        if vmin <= series.last_price <= vmax:
            _draw_dashed_hline_rgba(d, px0, px1, last_y, price_guide_col, width=2, dash=6, gap=7)

        # Crisp OHLC Candlesticks
        body_w = max(2.2 * s, min(12 * s, slot_w * 0.62))
        wick_w = max(1, round(1.25 * s))
        for i, (op, hi, lo, cl, _, _) in enumerate(ohlc_bars):
            cx = _to_x(i)
            col = _DARK_CHART_UP if cl >= op else _DARK_CHART_DN
            yh, yl = _to_y1(hi), _to_y1(lo)
            yo, yc = _to_y1(op), _to_y1(cl)
            d.line([(cx, yh), (cx, yl)], fill=col, width=wick_w)
            top, bot = min(yo, yc), max(yo, yc)
            if bot - top < 2 * s:
                mid_y = (top + bot) / 2.0
                top, bot = mid_y - s, mid_y + s
            d.rounded_rectangle(
                (cx - body_w / 2, top, cx + body_w / 2, bot),
                radius=max(1, round(1.2 * s)),
                fill=col,
            )

        # Smooth VWAP & EMA(9) overlays
        if all(b[4] > 0 for b in ohlc_bars) and len(ohlc_bars) >= 3:
            vwap_pts = _catmull_rom_pts([(_to_x(i), _to_y1(b[4])) for i, b in enumerate(ohlc_bars)], steps=5)
            d.line(vwap_pts, fill=_DARK_CHART_AMBER, width=round(2.3 * s), joint="curve")
        if len(ema9) >= 3:
            ema_pts = _catmull_rom_pts([(_to_x(i), _to_y1(v)) for i, v in enumerate(ema9)], steps=5)
            d.line(ema_pts, fill=_DARK_CHART_CYAN, width=round(1.9 * s), joint="curve")

        # Max / Min callouts
        hi_i = max(range(n), key=lambda i: ohlc_bars[i][1])
        lo_i = min(range(n), key=lambda i: ohlc_bars[i][2])
        f_call = _load_chart_font(12 * s, bold=True, mono=True)
        _draw_chart_callout(
            d,
            f"Макс {_fmt_chart_tick(ohlc_bars[hi_i][1])}",
            _to_x(hi_i),
            _to_y1(ohlc_bars[hi_i][1]),
            above=True,
            font=f_call,
            bg=(10, 15, 30, 235),
            fg=_DARK_CHART_UP_TEXT,
            border=(16, 185, 129, 160),
            bounds=(px0, py0, px1, py1),
            scale=s,
            dot_color=_DARK_CHART_UP,
        )
        _draw_chart_callout(
            d,
            f"Мин {_fmt_chart_tick(ohlc_bars[lo_i][2])}",
            _to_x(lo_i),
            _to_y1(ohlc_bars[lo_i][2]),
            above=False,
            font=f_call,
            bg=(10, 15, 30, 235),
            fg=_DARK_CHART_DN_TEXT,
            border=(244, 63, 94, 160),
            bounds=(px0, py0, px1, py1),
            scale=s,
            dot_color=_DARK_CHART_DN,
        )

        # Right-axis pills
        if prev_in and abs(prev_y - last_tag_y) >= 28 * s and (not pdh_in or abs(prev_y - pdh_tag_y) >= 24 * s):
            _draw_chart_right_tag(
                d, _fmt_chart_tick(series.prev_close), bx, prev_y,
                font=f_tag, bg=(51, 65, 85, 255), fg=(226, 232, 240, 255), scale=s, width_min=bw,
            )
        if pdh_in:
            _draw_chart_right_tag(
                d, f"PDH {_fmt_chart_tick(series.pdh)}", bx, pdh_tag_y,
                font=_load_chart_font(10 * s, bold=True, mono=True),
                bg=(30, 64, 175, 225), fg=(219, 234, 254, 255), scale=s, width_min=bw,
            )
        _draw_chart_right_tag(
            d, _fmt_chart_tick(series.last_price), bx, last_tag_y,
            font=f_tag, bg=price_pill_bg, fg=price_pill_fg, scale=s, width_min=bw,
        )

        # Lower Sub-Pane: Activity bars (bg) + RSI(14) line (fg)
        r_y0 = p2_box[1] + 34 * s
        r_y1 = p2_box[3] - 32 * s

        def _to_y_rsi(v: float) -> float:
            return r_y1 - (max(10.0, min(90.0, v)) - 10.0) / 80.0 * (r_y1 - r_y0)

        y70, y30 = _to_y_rsi(70.0), _to_y_rsi(30.0)
        d.rectangle((px0, y70, px1, y30), fill=(99, 102, 241, 28))
        _draw_dashed_hline_rgba(d, px0, px1, y70, (129, 140, 248, 125), width=2, dash=8, gap=8)
        _draw_dashed_hline_rgba(d, px0, px1, y30, (129, 140, 248, 125), width=2, dash=8, gap=8)

        max_act = max((b[5] for b in ohlc_bars), default=0)
        if max_act > 0:
            bar_w = max(2.2 * s, min(12 * s, slot_w * 0.56))
            for i, (op, _, _, cl, _, act) in enumerate(ohlc_bars):
                if act <= 0:
                    continue
                cx = _to_x(i)
                bh = (act / max_act) * (r_y1 - r_y0) * 0.58
                col = (16, 185, 129, 86) if cl >= op else (244, 63, 94, 86)
                d.rounded_rectangle((cx - bar_w / 2, r_y1 - bh, cx + bar_w / 2, r_y1), radius=2 * s, fill=col)

        if series.source_badge:
            sub_lbl = "Глобальный объём  ·  RSI (14)" if max_act > 0 else "RSI (14) · Глобальный импульс"
        else:
            sub_lbl = "Активность сделок  ·  RSI (14)" if max_act > 0 else "RSI (14) · Импульс"
        d.text((px0 + 2 * s, p2_box[1] + 17 * s), sub_lbl, anchor="lm", font=_load_chart_font(12 * s, bold=True), fill=_DARK_CHART_MUTED)

        if len(rsi14) >= 2:
            rsi_pts = _catmull_rom_pts([(_to_x(i), _to_y_rsi(v)) for i, v in enumerate(rsi14)], steps=5)
            d.line(rsi_pts, fill=_DARK_CHART_INDIGO, width=round(2.3 * s), joint="curve")
            rx_end, ry_end = rsi_pts[-1]
            d.ellipse((rx_end - 4.5 * s, ry_end - 4.5 * s, rx_end + 4.5 * s, ry_end + 4.5 * s), fill=_DARK_CHART_INDIGO, outline=_DARK_CHART_PANE, width=2 * s)
            last_rsi = rsi14[-1]
            rsi_pill_y = _to_y_rsi(last_rsi)
            if abs(y70 - rsi_pill_y) > 18 * s:
                d.text((px1 + 12 * s, y70), "70", anchor="lm", font=f_axis, fill=_DARK_CHART_SUBTLE)
            if abs(y30 - rsi_pill_y) > 18 * s:
                d.text((px1 + 12 * s, y30), "30", anchor="lm", font=f_axis, fill=_DARK_CHART_SUBTLE)
            _draw_chart_right_tag(
                d, f"RSI {last_rsi:.0f}", bx, rsi_pill_y,
                font=f_tag, bg=(79, 70, 229, 255), fg=(255, 255, 255, 255), scale=s, width_min=bw,
            )

    # 3. Sleek 1-row 5-column footer bar
    fb = (pad, 682 * s, w - pad, 740 * s)
    d.rounded_rectangle(fb, radius=14 * s, fill=_DARK_CHART_PANE, outline=_DARK_CHART_BORDER, width=2)

    m1 = ("ДИАПАЗОН", f"{_fmt_chart_tick(period_lo)} – {_fmt_chart_tick(period_hi)}", _DARK_CHART_INK)
    if last_vwap > 0:
        vdev = ((series.last_price - last_vwap) / last_vwap) * 100.0
        vcol = _DARK_CHART_MUTED if abs(vdev) < 0.005 else (_DARK_CHART_UP_TEXT if vdev > 0 else _DARK_CHART_DN_TEXT)
        m2 = ("К VWAP", _fmt_pct_2(vdev), vcol)
    else:
        m2 = ("АМПЛИТУДА", f"{amp_pct:.2f}%", _DARK_CHART_INK)

    if series.position_pnl_pct is not None and series.position_side:
        pcol = _DARK_CHART_MUTED if abs(series.position_pnl_pct) < 0.005 else (_DARK_CHART_UP_TEXT if series.position_pnl_pct > 0 else _DARK_CHART_DN_TEXT)
        side_lbl = "ЛОНГ" if series.position_side.lower() == "long" else "ШОРТ"
        m3 = (f"ПОЗИЦИЯ ({side_lbl})", _fmt_pct_2(series.position_pnl_pct), pcol)
    elif series.pdh is not None and series.pdh > 0 and series.last_price > 0:
        dist_pdh = ((series.pdh - series.last_price) / series.last_price) * 100.0
        m3 = ("ДО PDH", f"{_fmt_chart_tick(series.pdh)} ({_fmt_pct_2(dist_pdh)})", _DARK_CHART_CYAN)
    else:
        m3 = ("АМПЛИТУДА", f"{amp_pct:.2f}%", _DARK_CHART_INK)

    if series.spread_bps is not None and series.spread_bps > 0:
        m4 = ("СПРЕД", f"{series.spread_bps:.1f} б.п.", _DARK_CHART_INK)
    elif series.prev_close is not None and series.prev_close > 0:
        m4 = ("ПРЕД. ЗАКР.", _fmt_chart_tick(series.prev_close), _DARK_CHART_MUTED)
    else:
        m4 = ("АМПЛИТУДА", f"{amp_pct:.2f}%", _DARK_CHART_INK)

    if series.obi is not None:
        buy_pct = max(0, min(100, round((series.obi + 1.0) * 50.0)))
        ocol = _DARK_CHART_MUTED if abs(series.obi) < 0.02 else (_DARK_CHART_UP_TEXT if series.obi > 0 else _DARK_CHART_DN_TEXT)
        m5 = ("СТАКАН (OBI)", f"{_fmt_num_2(series.obi)} · {buy_pct}%", ocol)
    elif series.pdl is not None and series.pdl > 0 and series.last_price > 0:
        dist_pdl = ((series.pdl - series.last_price) / series.last_price) * 100.0
        m5 = ("ДО PDL", f"{_fmt_chart_tick(series.pdl)} ({_fmt_pct_2(dist_pdl)})", _DARK_CHART_MUTED)
    else:
        m5 = ("СВЕЧЕЙ", f"{len(ohlc_bars)} ({bar_lbl})" if ohlc_bars else "—", _DARK_CHART_MUTED)

    metrics = (m1, m2, m3, m4, m5)
    seg_w = (fb[2] - fb[0]) / len(metrics)
    f_flbl = _load_chart_font(10 * s, bold=True)
    for i, (lbl, val, vcol) in enumerate(metrics):
        sx = fb[0] + i * seg_w
        if i > 0:
            d.line([(sx, fb[1] + 12 * s), (sx, fb[3] - 12 * s)], fill=_DARK_CHART_BORDER, width=2)
        d.text((sx + seg_w / 2, fb[1] + 19 * s), lbl, anchor="mm", font=f_flbl, fill=_DARK_CHART_SUBTLE)
        max_vw = seg_w - 16 * s
        f_fval = _load_chart_font(11 * s, bold=True)
        for sz in (15, 14, 13, 12, 11):
            cand = _load_chart_font(sz * s, bold=True)
            if d.textlength(val, font=cand) <= max_vw:
                f_fval = cand
                break
        val_fit = _clamp_text(d, val, f_fval, max_vw)
        d.text((sx + seg_w / 2, fb[1] + 39 * s), val_fit, anchor="mm", font=f_fval, fill=vcol)

    final = img.resize((out_w, out_h), Image.Resampling.LANCZOS)
    return _to_png_bytes(final)


def render_moex_heatmap_png(heatmap: SectorHeatmapData) -> bytes:
    """Clean light fintech 1080px-wide mobile MOEX sector heatmap with soft-shadow white cards."""
    from PIL import Image, ImageDraw

    w = 1080
    sector_count = max(1, len(heatmap.sectors))
    row_h = 136
    h = 128 + sector_count * row_h + 114
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(20)
    f_sec = _load_font(21, bold=True)
    f_tile = _load_font(21, bold=True)
    f_pct = _load_font(19)

    phase_ru = _clamp_text(draw, format_session_phase_ru(heatmap.session_label), f_pill, 340)
    pw = draw.textlength(phase_ru, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    sp_bg, sp_fg = _session_phase_pill(phase_ru)
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=sp_bg)
    draw.text((px0 + 14, 44), phase_ru, font=f_pill, fill=sp_fg)
    draw.text((40, 34), _clamp_text(draw, "Карта рынка MOEX", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)
    summary = f"{heatmap.total_instruments} инстр. · в плюсе: {heatmap.advancing} · в минусе: {heatmap.declining}"
    upd = str(getattr(heatmap, "updated_label", "") or "").strip()
    if upd:
        summary = f"{summary} · {upd}"
    draw.text((40, 86), _clamp_text(draw, summary, f_sub, w - 80), font=f_sub, fill=_MUTED)

    y = 130
    for sector_name, tiles in heatmap.sectors:
        _draw_shadow_card(img, (40, y, w - 40, y + row_h - 18), radius=22)
        draw = ImageDraw.Draw(img)
        draw.text((64, y + 14), sector_name, font=f_sec, fill=_INK)
        cols = min(len(tiles), 8)
        avail_w = w - 80 - 48
        gap = 8
        tw = max(84, (avail_w - gap * (cols - 1)) // max(cols, 1))
        tx = 64
        ty = y + 48
        for tile in tiles[:8]:
            bg = _tile_color(tile.change_pct)
            is_neutral = bg == _PILL_BG
            txt_col = _INK if is_neutral else (255, 255, 255, 255)
            pct_col = _MUTED if is_neutral else (255, 255, 255, 235)
            draw.rounded_rectangle([tx, ty, tx + tw, ty + 56], radius=12, fill=bg)
            lbl = tile.ticker[:7]
            lw = draw.textlength(lbl, font=f_tile)
            draw.text((tx + (tw - lw) / 2, ty + 6), lbl, font=f_tile, fill=txt_col)
            p_str = _fmt_pct_1(tile.change_pct)
            pw = draw.textlength(p_str, font=f_pct)
            draw.text((tx + (tw - pw) / 2, ty + 31), p_str, font=f_pct, fill=pct_col)
            tx += tw + gap
        y += row_h

    _draw_shadow_card(img, (40, y + 4, w - 40, h - 28), radius=22)
    draw = ImageDraw.Draw(img)
    gain_txt = "   ".join(f"{t.ticker} {_fmt_pct_1(t.change_pct)}" for t in heatmap.top_gainers) or "—"
    lose_txt = "   ".join(f"{t.ticker} {_fmt_pct_1(t.change_pct)}" for t in heatmap.top_losers) or "—"
    gain_col = (*_GREEN_DARK, 255) if heatmap.top_gainers else _MUTED
    lose_col = (*_RED_DARK, 255) if heatmap.top_losers else _MUTED
    draw.text((66, y + 20), _clamp_text(draw, f"▲ Лидеры роста: {gain_txt}", f_sub, w - 132), font=f_sub, fill=gain_col)
    draw.text((66, y + 52), _clamp_text(draw, f"▼ Лидеры падения: {lose_txt}", f_sub, w - 132), font=f_sub, fill=lose_col)

    return _to_png_bytes(img)


def _pulse_basis_short_sfx(pulse: MarketPulseCardData) -> str:
    """Return short Russian weekday suffix matching data_basis_note on weekends/holidays."""
    if not pulse.is_weekend_basis:
        return ""
    note = (pulse.data_basis_note or "").lower()
    for gen, short in (
        ("понедельника", "пн"),
        ("вторника", "вт"),
        ("среды", "ср"),
        ("четверга", "чт"),
        ("пятницы", "пт"),
    ):
        if gen in note:
            return f" ({short})"
    return " (пт)"


def render_market_pulse_png(pulse: MarketPulseCardData) -> bytes:
    """Clean light fintech 1080x640 Market Pulse card with dark slate hero matching channel_performance_card."""
    from PIL import Image, ImageDraw

    w = 1080
    extra_y = 38 if (pulse.is_weekend_basis and pulse.data_basis_note) else 0
    h = 650 + extra_y
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_sub = _load_font(20)
    f_score = _load_font(74, bold=True)
    f_mood = _load_font(32, bold=True)
    f_hero_sub = _load_font(20)
    f_val = _load_font(32, bold=True)
    f_small = _load_font(18)

    mood_rgb = _RED if pulse.score <= 35 else (_AMBER if pulse.score <= 58 else _GREEN)

    # Header directly on dark cockpit canvas
    draw.rounded_rectangle((24, 34, 28, 76), radius=2, fill=_DARK_CHART_CYAN)
    draw.text((40, 32), "Пульс рынка MOEX", font=f_title, fill=_INK)
    sub = f"{format_session_phase_ru(pulse.session_label)}  ·  {pulse.updated_label}".strip(" ·")
    draw.text((40, 82), sub, font=f_sub, fill=_MUTED)

    if pulse.is_weekend_basis and pulse.data_basis_note:
        f_note = _load_font(17, bold=True)
        nw = draw.textlength(pulse.data_basis_note, font=f_note)
        draw.rounded_rectangle([40, 114, 40 + int(nw) + 28, 148], radius=10, fill=(66, 48, 20, 255), outline=(245, 158, 11, 255), width=1)
        draw.text((54, 121), pulse.data_basis_note, font=f_note, fill=(252, 211, 77, 255))

    # Dark slate gradient hero card (exact visual signature of channel_performance_curve.png)
    hy0 = 126 + extra_y
    _draw_hero_card(img, (40, hy0, w - 40, hy0 + 198), radius=26, glow_rgb=mood_rgb)
    draw = ImageDraw.Draw(img)
    f_kicker = _load_font(16, bold=True)
    draw.text((74, hy0 + 22), "ИНДЕКС НАСТРОЕНИЯ  ·  0–100", font=f_kicker, fill=(148, 163, 184, 255))
    sc_str = str(pulse.score)
    draw.text((74, hy0 + 46), sc_str, font=f_score, fill=(*mood_rgb, 255))
    sw = draw.textlength(sc_str, font=f_score)
    of_str = "/ 100"
    draw.text((74 + sw + 8, hy0 + 82), of_str, font=_load_font(26, bold=True), fill=(148, 163, 184, 255))
    of_w = draw.textlength(of_str, font=_load_font(26, bold=True))
    draw.text((74 + sw + of_w + 34, hy0 + 50), pulse.mood_label, font=f_mood, fill=(255, 255, 255, 255))
    draw.text((74 + sw + of_w + 34, hy0 + 92), pulse.persona_title, font=f_hero_sub, fill=(148, 163, 184, 255))

    # Clean meter bar inside hero
    bx0, by0, bx1, by1 = 74, hy0 + 152, w - 74, hy0 + 168
    seg_w = (bx1 - bx0) / 3
    draw.rounded_rectangle([bx0, by0, bx0 + seg_w, by1], radius=8, fill=(239, 68, 68, 255))
    draw.rectangle([bx0 + seg_w, by0, bx0 + 2 * seg_w, by1], fill=(245, 158, 11, 255))
    draw.rounded_rectangle([bx0 + 2 * seg_w, by0, bx1, by1], radius=8, fill=(16, 185, 129, 255))
    kx = bx0 + (max(0, min(100, pulse.score)) / 100.0) * (bx1 - bx0)
    draw.ellipse([kx - 12, by0 - 4, kx + 12, by1 + 4], fill=(15, 23, 42, 255), outline=(255, 255, 255, 255), width=4)

    # 4 crisp white shadowed metric cards (marked with actual prior weekday on weekends/holidays)
    sfx = _pulse_basis_short_sfx(pulse)
    tiles = [
        (f"IMOEX{sfx}" if sfx else "Индекс IMOEX", _fmt_pct_2(pulse.imoex_change_pct) if pulse.imoex_change_pct is not None else "—", pulse.imoex_change_pct),
        (f"Акции в плюсе{sfx}", f"{pulse.breadth_pct:.0f}%" if pulse.breadth_pct is not None else "—", (pulse.breadth_pct - 50) if pulse.breadth_pct is not None else None),
        (f"Brent{sfx}" if sfx else "Нефть Brent", _fmt_pct_2(pulse.brent_change_pct) if pulse.brent_change_pct is not None else "—", pulse.brent_change_pct),
        (f"Золото{sfx}", _fmt_pct_2(pulse.gold_change_pct) if pulse.gold_change_pct is not None else "—", pulse.gold_change_pct),
    ]
    gap = 18
    tw = (w - 80 - gap * 3) // 4
    ty = 348 + extra_y
    for i, (label, val_txt, sign_val) in enumerate(tiles):
        tx = 40 + i * (tw + gap)
        _draw_shadow_card(img, (tx, ty, tx + tw, ty + 118), radius=20)
        d = ImageDraw.Draw(img)
        d.text((tx + 22, ty + 20), label, font=f_small, fill=_MUTED)
        vc = _MUTED if sign_val is None else _sign_fg(sign_val)
        d.text((tx + 22, ty + 54), val_txt, font=f_val, fill=vc)

    # Clean white discipline / headline card
    fy0 = 490 + extra_y
    _draw_shadow_card(img, (40, fy0, w - 40, h - 30), radius=22)
    draw = ImageDraw.Draw(img)
    f_disc = _load_font(19)
    draw.text((66, fy0 + 22), _clamp_text(draw, f"Дисциплина: {pulse.discipline_tip}", f_disc, w - 132), font=f_disc, fill=_INK)
    pos_s = f"+{pulse.news_positive}" if pulse.news_positive > 0 else "0"
    neg_s = f"−{pulse.news_negative}" if pulse.news_negative > 0 else "0"
    news_line = f"Тон новостей: {pos_s} позитив · {neg_s} негатив"
    draw.text((66, fy0 + 58), news_line, font=f_small, fill=_MUTED)
    if pulse.top_headline:
        draw.text((66, fy0 + 88), _clamp_text(draw, f"«{pulse.top_headline}»", f_small, w - 132), font=f_small, fill=(56, 189, 248, 255))

    return _to_png_bytes(img)


def render_equity_curve_png(data: EquityCurveData) -> bytes:
    """Clean light fintech 1080x620 PNG equity curve card for /journal and /whatif."""
    from PIL import Image, ImageDraw

    w, h = 1080, 620
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_sub = _load_font(20)
    f_stat = _load_font(25, bold=True)
    f_axis = _load_font(18)

    vals = list(data.values)
    is_flat = len(vals) < 2 or abs(vals[-1] - vals[0]) < 1e-6
    accent = (100, 116, 139) if is_flat else (_GREEN if vals[-1] > vals[0] else _RED)

    draw.text((40, 32), _clamp_text(draw, data.title, f_title, w - 80), font=f_title, fill=_INK)
    draw.text((40, 80), _clamp_text(draw, data.subtitle, f_sub, w - 80), font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 40, 126, w - 40, 464
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=24)
    draw = ImageDraw.Draw(img)

    if len(vals) >= 2:
        px0, py0, px1, py1 = cx0 + 28, cy0 + 28, cx1 - 134, cy1 - 40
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

        for i in range(4):
            gy = py0 + (i / 3) * (py1 - py0)
            gv = vmax - (i / 3) * span
            draw.line([(px0, gy), (px1, gy)], fill=_GRID, width=2)
            unit_txt = " ₽" if data.unit == "₽" else data.unit
            lbl_num = "0" if abs(gv) < 0.5 else f"{gv:,.0f}".replace(",", " ")
            lbl = f"{lbl_num}{unit_txt}"
            draw.text((px1 + 12, gy - 9), _clamp_text(draw, lbl, f_axis, cx1 - px1 - 16), font=f_axis, fill=_SUBTLE)

        if vmin <= vals[0] <= vmax:
            _, by = _xy(0, vals[0])
            draw.line([(px0, by), (px1, by)], fill=_SUBTLE, width=1)

        coords = [_xy(i, v) for i, v in enumerate(vals)]
        img = _draw_area_gradient(img, coords, py1, accent)
        draw = ImageDraw.Draw(img)
        draw.line(coords, fill=(*accent, 255), width=4)
        lx, ly = coords[-1]
        draw.ellipse([lx - 7, ly - 7, lx + 7, ly + 7], fill=(*accent, 255), outline=_CARD, width=2)
    else:
        draw.text((cx0 + 40, cy0 + 140), "Недостаточно сделок для кривой (нужно от 2).", font=f_sub, fill=_MUTED)

    _draw_shadow_card(img, (40, 486, w - 40, h - 26), radius=22)
    draw = ImageDraw.Draw(img)
    stats = list(data.summary_stats)[:4]
    if stats:
        col_w = (w - 130) // len(stats)
        for i, (k, v) in enumerate(stats):
            sx = 66 + i * col_w
            draw.text((sx, 502), _clamp_text(draw, k, f_axis, col_w - 18), font=f_axis, fill=_MUTED)
            vs = str(v).strip()
            if vs in {"0%", "0.0%", "0.00%", "+0%", "+0.0%", "+0.00%", "-0%", "-0.0%", "-0.00%", "−0%", "−0.0%", "−0.00%", "0 ₽", "0.00 ₽"}:
                v_col = _MUTED
            elif vs.startswith("+"):
                v_col = (*_GREEN_DARK, 255)
            elif vs.startswith(("-", "−")):
                v_col = (*_RED_DARK, 255)
            else:
                v_col = _INK
            _draw_kpi_val(draw, sx, 528, v, col_w - 18, v_col, base_font=f_stat)
    if data.best_line or data.worst_line:
        note = " · ".join(x for x in (data.best_line, data.worst_line) if x)
        draw.text((66, 562), _clamp_text(draw, note, f_axis, w - 132), font=f_axis, fill=_MUTED)

    return _to_png_bytes(img)


def render_weekly_scorecard_png(data) -> bytes:
    """Clean light fintech 1080x620 personal weekly scorecard PNG (/week)."""
    from PIL import Image, ImageDraw

    w, h = 1080, 620
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_sub = _load_font(20)
    f_kicker = _load_font(16, bold=True)
    f_hero = _load_font(56, bold=True)
    f_hsub = _load_font(20)
    f_lbl = _load_font(18)
    f_small = _load_font(17)

    draw.text((40, 32), _clamp_text(draw, f"Ваша неделя · {data.user_name}", f_title, w - 80), font=f_title, fill=_INK)
    draw.text((40, 82), _clamp_text(draw, data.period_label, f_sub, w - 80), font=f_sub, fill=_MUTED)

    hero_val = data.journal_total_pct if data.journal_trades > 0 else data.paper_return_pct
    hero_glow = (148, 163, 184) if abs(hero_val) < 0.005 else (_GREEN if hero_val > 0 else _RED)
    _draw_hero_card(img, (40, 126, w - 40, 294), radius=26, glow_rgb=hero_glow)
    draw = ImageDraw.Draw(img)
    draw.text((74, 148), "ЛИЧНЫЙ ПРОГРЕСС  ·  ИТОГИ 7 ДНЕЙ", font=f_kicker, fill=(148, 163, 184, 255))
    main_val = _fmt_pct_2(data.journal_total_pct) if data.journal_trades > 0 else _fmt_pct_2(data.paper_return_pct)
    main_lbl = "доходность в дневнике /journal" if data.journal_trades > 0 else "результат тренажёра /paper"
    m_rgb = hero_glow
    draw.text((74, 178), main_val, font=f_hero, fill=(*m_rgb, 255))
    mv_w = draw.textlength(main_val, font=f_hero)
    draw.text((74 + mv_w + 26, 202), main_lbl, font=f_hsub, fill=(203, 213, 225, 255))
    hero_line = f"Очки игр и квиза: {data.game_points} · Серия дуэлей: {data.bet_streak} · {data.paper_rank_label}"
    draw.text((74, 252), _clamp_text(draw, hero_line, f_small, w - 148), font=f_small, fill=(148, 163, 184, 255))

    cards = (
        ("Дневник (7 дн.)", f"{data.journal_trades} {_ru_plural(data.journal_trades, 'сделка', 'сделки', 'сделок')}", f"в плюс {data.journal_win_rate_pct:.0f}%" if data.journal_trades else "пока пусто", _MUTED if data.journal_trades == 0 else _INK),
        ("Paper Trading", f"{data.paper_equity_rub:,.0f} ₽".replace(",", " "), f"{_fmt_pct_2(data.paper_return_pct)} от 1 млн", _sign_fg(data.paper_return_pct)),
        ("Квиз MOEX", f"{data.quiz_accuracy_pct:.0f}%", "точность ответов", _MUTED if data.quiz_accuracy_pct <= 0 else _INK),
        ("Наблюдение", f"{data.watchlist_count} / {data.active_alerts}", "избранное / алерты", _MUTED if (data.watchlist_count == 0 and data.active_alerts == 0) else _INK),
    )
    gap = 18
    cw = (w - 80 - gap * 3) // 4
    cy0, cy1 = 318, 464
    f_card_v = _load_font(28, bold=True)
    for i, (lbl, val, sub, vcol) in enumerate(cards):
        cx = 40 + i * (cw + gap)
        _draw_shadow_card(img, (cx, cy0, cx + cw, cy1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((cx + 22, cy0 + 22), _clamp_text(d, lbl, f_lbl, cw - 44), font=f_lbl, fill=_MUTED)
        _draw_kpi_val(d, cx + 22, cy0 + 58, val, cw - 44, vcol, base_font=f_card_v)
        d.text((cx + 22, cy0 + 104), _clamp_text(d, sub, f_small, cw - 44), font=f_small, fill=_SUBTLE)

    _draw_shadow_card(img, (40, 488, w - 40, h - 32), radius=22)
    draw = ImageDraw.Draw(img)
    v_txt = f"Вывод: {data.verdict_line}"
    f_verd = _fit_font(draw, v_txt, w - 132, bold=False, start_size=20, min_size=14)
    draw.text((66, 518 + max(0, (20 - f_verd.size) // 2)), _clamp_text(draw, v_txt, f_verd, w - 132), font=f_verd, fill=_INK)

    return _to_png_bytes(img)


def render_compare_chart_png(data) -> bytes:
    """Clean light fintech 1080x670 dual-ticker normalized comparison PNG (/compare A B)."""
    from PIL import Image, ImageDraw

    w, h = 1080, 670
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_leg = _load_font(19, bold=True)
    f_axis = _load_font(18)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(30, bold=True)
    f_kpi_sub = _load_font(17)

    col_a = _GREEN_DARK  # emerald
    col_b = (37, 99, 235)  # royal blue

    # Session pill on right first so left title never collides
    phase_ru = _clamp_text(draw, format_session_phase_ru(data.session_label), f_pill, 340)
    pw = draw.textlength(phase_ru, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    sp_bg, sp_fg = _session_phase_pill(phase_ru)
    draw.rounded_rectangle([px0, 40, px1, 76], radius=14, fill=sp_bg)
    draw.text((px0 + 14, 46), phase_ru, font=f_pill, fill=sp_fg)

    title = f"{data.ticker_a} vs {data.ticker_b}"
    draw.text((40, 34), _clamp_text(draw, title, f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)

    sub_parts: list[str] = []
    if data.name_a and data.name_b:
        sub_parts.append(f"{data.name_a} и {data.name_b}")
    elif data.name_a or data.name_b:
        sub_parts.append(data.name_a or data.name_b)
    if data.period_label:
        sub_parts.append(data.period_label)
    sub_parts.append("нормировано к 0.00%")
    draw.text((40, 88), _clamp_text(draw, " · ".join(sub_parts), f_sub, w - 80), font=f_sub, fill=_MUTED)

    # Chart card
    cx0, cy0, cx1, cy1 = 40, 132, w - 40, 504
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    # Top-left inline legend inside card
    lx = cx0 + 30
    ly = cy0 + 22
    draw.ellipse([lx, ly + 5, lx + 14, ly + 19], fill=(*col_a, 255))
    lbl_a = f"{data.ticker_a} ({_fmt_pct_2(data.change_a)})"
    draw.text((lx + 22, ly), lbl_a, font=f_leg, fill=_INK)
    lx += int(draw.textlength(lbl_a, font=f_leg)) + 48
    draw.ellipse([lx, ly + 5, lx + 14, ly + 19], fill=(*col_b, 255))
    lbl_b = f"{data.ticker_b} ({_fmt_pct_2(data.change_b)})"
    draw.text((lx + 22, ly), lbl_b, font=f_leg, fill=_INK)

    n = min(len(data.pct_a), len(data.pct_b))
    if n < 2:
        msg = "Недостаточно общих точек для сравнения"
        tw = draw.textlength(msg, font=f_sub)
        draw.text(((w - tw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_sub, fill=_MUTED)
    else:
        gx0, gy0, gx1, gy1 = cx0 + 30, cy0 + 68, cx1 - 102, cy1 - 52
        all_vals = list(data.pct_a[:n]) + list(data.pct_b[:n]) + [0.0]
        vmin, vmax = min(all_vals), max(all_vals)
        pad = max((vmax - vmin) * 0.16, 0.15)
        vmin -= pad
        vmax += pad
        span = max(vmax - vmin, 1e-6)

        def _xy(idx: int, val: float) -> tuple[float, float]:
            x = gx0 + (idx / max(n - 1, 1)) * (gx1 - gx0)
            y = gy1 - ((val - vmin) / span) * (gy1 - gy0)
            return x, y

        # Horizontal gridlines + right axis % labels
        for i in range(5):
            gy = gy0 + (i / 4) * (gy1 - gy0)
            gval = vmax - (i / 4) * span
            draw.line([(gx0, gy), (gx1, gy)], fill=_GRID, width=2)
            draw.text((gx1 + 14, gy - 10), _clamp_text(draw, _fmt_pct_2(gval), f_axis, cx1 - gx1 - 18), font=f_axis, fill=_SUBTLE)

        # Dashed 0.0% baseline
        _, zero_y = _xy(0, 0.0)
        for dx in range(int(gx0), int(gx1), 16):
            draw.line([(dx, zero_y), (min(dx + 8, gx1), zero_y)], fill=(148, 163, 184, 200), width=2)

        coords_a = [_xy(i, data.pct_a[i]) for i in range(n)]
        coords_b = [_xy(i, data.pct_b[i]) for i in range(n)]

        draw.line(coords_b, fill=(*col_b, 255), width=4, joint="curve")
        draw.line(coords_a, fill=(*col_a, 255), width=4, joint="curve")

        # End-point dots
        for coords, rgb in ((coords_b, col_b), (coords_a, col_a)):
            ex, ey = coords[-1]
            draw.ellipse([ex - 7, ey - 7, ex + 7, ey + 7], fill=_CARD, outline=(*rgb, 255), width=3)

        # Bottom time labels (start, mid, end)
        if data.labels:
            t_idxs = sorted({0, n // 2, n - 1})
            for ti in t_idxs:
                tx, _ = _xy(ti, 0.0)
                tlbl = str(data.labels[min(ti, len(data.labels) - 1)])
                tw = draw.textlength(tlbl, font=f_axis)
                if ti == 0:
                    lx_pos = gx0
                elif ti == n - 1:
                    lx_pos = gx1 - tw
                else:
                    lx_pos = tx - tw / 2
                draw.text((lx_pos, gy1 + 14), tlbl, font=f_axis, fill=_SUBTLE)

    # Bottom 3 KPI cards
    gap = 18
    kw = (w - 80 - gap * 2) // 3
    ky0, ky1 = 526, 642
    corr_sub = f"Корр. {_fmt_num_2(data.correlation)}" if data.correlation is not None else "разные сессии"
    kpis = (
        (
            data.ticker_a,
            _fmt_pct_2(data.change_a),
            f"цена {_fmt_price(data.last_a)}",
            _sign_fg(data.change_a),
            col_a,
        ),
        (
            data.ticker_b,
            _fmt_pct_2(data.change_b),
            f"цена {_fmt_price(data.last_b)}",
            _sign_fg(data.change_b),
            col_b,
        ),
        (
            f"Разница ({data.ticker_a} − {data.ticker_b})",
            _fmt_pct_2(data.spread_pct),
            corr_sub,
            _sign_fg(data.spread_pct),
            (100, 116, 139),
        ),
    )
    for i, (klbl, kval, ksub, vcol, dot_rgb) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.ellipse([kx + 22, ky0 + 24, kx + 32, ky0 + 34], fill=(*dot_rgb, 255))
        d.text((kx + 40, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 80), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 22, ky0 + 48, kval, kw - 44, vcol, base_font=f_kpi_val)
        d.text((kx + 22, ky0 + 88), _clamp_text(d, ksub, f_kpi_sub, kw - 44), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _corr_tile_style(val: float | None, *, is_diag: bool) -> tuple[tuple[int, int, int, int], tuple[int, int, int, int]]:
    if is_diag:
        return (38, 52, 76, 255), (176, 190, 210, 255)
    if val is None:
        return (28, 39, 64, 255), (148, 163, 184, 255)
    if val >= 0.75:
        return (5, 150, 105, 255), (255, 255, 255, 255)
    if val >= 0.55:
        return (16, 185, 129, 255), (255, 255, 255, 255)
    if val >= 0.35:
        return (16, 108, 82, 255), (248, 250, 252, 255)
    if val >= 0.15:
        return (16, 62, 54, 255), (52, 211, 153, 255)
    if val <= -0.75:
        return (190, 18, 60, 255), (255, 255, 255, 255)
    if val <= -0.50:
        return (244, 63, 94, 255), (255, 255, 255, 255)
    if val <= -0.35:
        return (138, 36, 56, 255), (248, 250, 252, 255)
    if val <= -0.15:
        return (76, 24, 42, 255), (251, 113, 133, 255)
    return (28, 39, 64, 255), (176, 190, 210, 255)


def render_correlation_matrix_png(data) -> bytes:
    """Clean light fintech 1080x760 MOEX correlation matrix PNG (/corr)."""
    from PIL import Image, ImageDraw

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_hdr = _load_font(20, bold=True)
    f_val = _load_font(22, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(28, bold=True)
    f_kpi_sub = _load_font(17)

    phase_ru = _clamp_text(draw, format_session_phase_ru(data.session_label), f_pill, 340)
    pw = draw.textlength(phase_ru, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    sp_bg, sp_fg = _session_phase_pill(phase_ru)
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=sp_bg)
    draw.text((px0 + 14, 44), phase_ru, font=f_pill, fill=sp_fg)
    draw.text((40, 32), _clamp_text(draw, "Корреляция MOEX", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)

    sub_parts = ["По доходностям 30-мин интервалов"]
    if data.period_label:
        sub_parts.append(data.period_label)
    draw.text((40, 86), _clamp_text(draw, " · ".join(sub_parts), f_sub, w - 80), font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 40, 128, w - 40, 594
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    tickers = list(data.tickers)
    n = len(tickers)
    if n >= 2:
        label_w = 112
        header_h = 46
        pad_x, pad_y = 28, 22
        grid_x0 = cx0 + pad_x + label_w
        grid_y0 = cy0 + pad_y + header_h
        grid_w = (cx1 - pad_x) - grid_x0
        grid_h = (cy1 - pad_y) - grid_y0
        gap = 8
        cell_w = (grid_w - gap * (n - 1)) / n
        cell_h = (grid_h - gap * (n - 1)) / n

        for idx, t in enumerate(tickers):
            # Column header
            tw = draw.textlength(t, font=f_hdr)
            hx = grid_x0 + idx * (cell_w + gap) + (cell_w - tw) / 2
            draw.text((hx, cy0 + pad_y + 10), t, font=f_hdr, fill=_MUTED)
            # Row header
            rw = draw.textlength(t, font=f_hdr)
            ry = grid_y0 + idx * (cell_h + gap) + (cell_h - 22) / 2
            draw.text((grid_x0 - 16 - rw, ry), t, font=f_hdr, fill=_MUTED)

        for r in range(n):
            for c in range(n):
                val = data.matrix[r][c]
                is_diag = r == c
                bg_c, fg_c = _corr_tile_style(val, is_diag=is_diag)
                tx0 = int(grid_x0 + c * (cell_w + gap))
                ty0 = int(grid_y0 + r * (cell_h + gap))
                tx1 = int(tx0 + cell_w)
                ty1 = int(ty0 + cell_h)
                draw.rounded_rectangle([tx0, ty0, tx1, ty1], radius=12, fill=bg_c)
                txt = (
                    "1.00"
                    if is_diag
                    else (
                        "—"
                        if val is None
                        else ("0.00" if abs(val) < 0.005 else f"{val:+.2f}")
                    )
                )
                vw = draw.textlength(txt, font=f_val)
                draw.text((tx0 + (cell_w - vw) / 2, ty0 + (cell_h - 24) / 2), txt, font=f_val, fill=fg_c)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    ky0, ky1 = 616, 732
    if data.strongest_pair is not None:
        sa, sb, sc = data.strongest_pair
        s_val = f"{sa} ↔ {sb}"
        s_sub = f"Корреляция {_fmt_num_2(sc)} (двигаются вместе)"
        s_col = (*_GREEN_DARK, 255) if sc >= 0.005 else ((*_RED_DARK, 255) if sc <= -0.005 else _MUTED)
    else:
        s_val, s_sub, s_col = "Нет данных", "нужно больше общих свечей", _MUTED

    if data.weakest_pair is not None:
        wa, wb, wc = data.weakest_pair
        w_val = f"{wa} ↔ {wb}"
        w_sub = f"Корреляция {_fmt_num_2(wc)} (лучше для диверсификации)"
        w_col = (*_RED_DARK, 255) if wc <= -0.005 else (_MUTED if abs(wc) < 0.005 else _INK)
    else:
        w_val, w_sub, w_col = "Нет данных", "нужно больше общих свечей", _MUTED

    summary_cards = (
        ("Самая сильная связка", s_val, s_sub, s_col),
        ("Наименьшая связь / хедж", w_val, w_sub, w_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(summary_cards):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 48, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 86), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_sector_bars_png(data) -> bytes:
    """Clean light fintech 1080x680 diverging sector performance bar chart PNG (/sectors)."""
    from PIL import Image, ImageDraw

    w, h = 1080, 680
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_name = _load_font(21, bold=True)
    f_meta = _load_font(16)
    f_val = _load_font(21, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(28, bold=True)
    f_kpi_sub = _load_font(17)

    draw.text((40, 32), "Секторы MOEX", font=f_title, fill=_INK)
    phase_ru = _clamp_text(draw, format_session_phase_ru(data.session_label), f_pill, 340)
    pw = draw.textlength(phase_ru, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    sp_bg, sp_fg = _session_phase_pill(phase_ru)
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=sp_bg)
    draw.text((px0 + 14, 44), phase_ru, font=f_pill, fill=sp_fg)

    sub_parts = [f"Среднее изменение ({data.total_instruments} инстр.)"]
    if data.updated_label:
        sub_parts.append(data.updated_label)
    draw.text((40, 86), "  ·  ".join(sub_parts), font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 40, 128, w - 40, 516
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    bars = list(data.bars)
    if bars:
        label_right = cx0 + 268
        plot_x0 = label_right + 16
        plot_x1 = cx1 - 220
        plot_w = plot_x1 - plot_x0
        max_abs = max(0.25, *(abs(b.avg_change_pct) for b in bars))

        # Position 0% axis nicely inside plot area (handles all-negative / all-positive gracefully)
        has_pos = any(b.avg_change_pct > 0.01 for b in bars)
        has_neg = any(b.avg_change_pct < -0.01 for b in bars)
        if has_pos and has_neg:
            zero_x = plot_x0 + plot_w * 0.5
            half_span = plot_w * 0.46
        elif has_pos:
            zero_x = plot_x0 + 6
            half_span = plot_w * 0.94
        else:
            zero_x = plot_x1 - 6
            half_span = plot_w * 0.94

        row_h = (cy1 - cy0 - 52) / max(len(bars), 1)
        bar_h = min(32, int(row_h * 0.52))

        # Vertical 0% axis
        draw.line([(zero_x, cy0 + 24), (zero_x, cy1 - 24)], fill=(148, 163, 184, 210), width=2)

        for i, b in enumerate(bars):
            cy = cy0 + 26 + i * row_h + row_h / 2
            # Left sector name + breadth (clamped with breathing room before plot_x0)
            draw.text(
                (cx0 + 28, cy - 22),
                _clamp_text(draw, b.name, f_name, label_right - (cx0 + 28)),
                font=f_name,
                fill=_INK,
            )
            draw.text(
                (cx0 + 28, cy + 4),
                _clamp_text(
                    draw,
                    _format_sector_breadth_meta(b.advancing, b.declining, b.total),
                    f_meta,
                    label_right - (cx0 + 28),
                ),
                font=f_meta,
                fill=_SUBTLE,
            )

            # Horizontal diverging bar (neutral empty track on exact 0.00%)
            if abs(b.avg_change_pct) >= 0.005:
                frac = min(1.0, abs(b.avg_change_pct) / max_abs)
                blen = max(6.0, frac * half_span)
                is_pos = b.avg_change_pct > 0
                bar_col = (*_GREEN, 255) if is_pos else (239, 68, 68, 255)
                bx0 = zero_x if is_pos else zero_x - blen
                bx1 = zero_x + blen if is_pos else zero_x
                draw.rounded_rectangle([int(bx0), int(cy - bar_h / 2), int(bx1), int(cy + bar_h / 2)], radius=10, fill=bar_col)

            # Right % + top mover
            val_txt = _fmt_pct_2(b.avg_change_pct)
            val_col = _sign_fg(b.avg_change_pct)
            draw.text((plot_x1 + 20, cy - 21), val_txt, font=f_val, fill=val_col)
            draw.text((plot_x1 + 20, cy + 5), f"{b.leader_ticker} {_fmt_pct_2(b.leader_pct)}", font=f_meta, fill=_MUTED)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    ky0, ky1 = 536, 650
    best = bars[0] if bars else None
    worst = bars[-1] if bars else None
    kpis = (
        (
            _sector_kpi_label(best.avg_change_pct, is_best=True) if best else "Сектор-лидер",
            best.name if best else "—",
            f"{_fmt_pct_2(best.avg_change_pct)} · {best.leader_ticker} ({_fmt_pct_2(best.leader_pct)})" if best else "",
            _sign_fg(best.avg_change_pct) if best else _MUTED,
        ),
        (
            _sector_kpi_label(worst.avg_change_pct, is_best=False) if worst else "Под давлением",
            worst.name if worst else "—",
            f"{_fmt_pct_2(worst.avg_change_pct)} · {worst.leader_ticker} ({_fmt_pct_2(worst.leader_pct)})" if worst else "",
            _sign_fg(worst.avg_change_pct) if worst else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 82), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _sector_kpi_label(avg_change_pct: float, *, is_best: bool) -> str:
    if is_best:
        if avg_change_pct >= 0.005:
            return "Сектор-лидер"
        if avg_change_pct <= -0.005:
            return "Устойчивее всех"
        return "Без движения"
    if avg_change_pct <= -0.005:
        return "Под давлением"
    if avg_change_pct >= 0.005:
        return "Сдержанный рост"
    return "Без снижения"


def _format_sector_breadth_meta(advancing: int, declining: int, total: int) -> str:
    flat_cnt = max(0, int(total) - int(advancing) - int(declining))
    if flat_cnt > 0:
        return f"▲{advancing} / ={flat_cnt} / ▼{declining} ({total})"
    return f"▲{advancing} / ▼{declining} ({total})"


def _with_updated_label(base: str, updated_label: str) -> str:
    label = (updated_label or "").strip()
    return f"{base} · {label}" if label else base


def _format_movers_breadth_subtitle(
    advancing: int,
    declining: int,
    total_instruments: int,
) -> str:
    flat_cnt = max(0, int(total_instruments) - int(advancing) - int(declining))
    if flat_cnt > 0:
        return f"▲ {advancing} / = {flat_cnt} / ▼ {declining} из {total_instruments} инстр."
    return f"▲ {advancing} / ▼ {declining} из {total_instruments} инстр."


def render_movers_chart_png(data) -> bytes:
    """Clean light fintech 1080x680 side-by-side top gainers & losers PNG (/leaders)."""
    from PIL import Image, ImageDraw

    w, h = 1080, 680
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_hdr = _load_font(22, bold=True)
    f_tkr = _load_font(21, bold=True)
    f_px = _load_font(16)
    f_pct = _load_font(21, bold=True)
    f_note = _load_font(20)

    phase_ru = _clamp_text(draw, format_session_phase_ru(data.session_label), f_pill, 340)
    pw = draw.textlength(phase_ru, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    sp_bg, sp_fg = _session_phase_pill(phase_ru)
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=sp_bg)
    draw.text((px0 + 14, 44), phase_ru, font=f_pill, fill=sp_fg)
    draw.text((40, 32), _clamp_text(draw, "Лидеры рынка MOEX", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)

    sub_parts = [_format_movers_breadth_subtitle(data.advancing, data.declining, data.total_instruments)]
    if data.updated_label:
        sub_parts.append(data.updated_label)
    draw.text((40, 86), _clamp_text(draw, " · ".join(sub_parts), f_sub, w - 80), font=f_sub, fill=_MUTED)

    gap = 20
    cw = (w - 80 - gap) // 2
    cy0, cy1 = 130, 562

    def _draw_side_card(x0: int, title: str, items, *, is_gain: bool) -> None:
        _draw_shadow_card(img, (x0, cy0, x0 + cw, cy1), radius=26)
        d = ImageDraw.Draw(img)
        hdr_col = (*(_GREEN_DARK if is_gain else _RED_DARK), 255)
        bar_bg = _GREEN_BG if is_gain else _RED_BG
        bar_fg = (*_GREEN, 255) if is_gain else (239, 68, 68, 255)
        d.text((x0 + 28, cy0 + 24), title, font=f_hdr, fill=hdr_col)

        list_items = list(items)[:5]
        if not list_items:
            d.text((x0 + 28, cy0 + 100), "Нет данных", font=f_sub, fill=_MUTED)
            return
        max_abs = max(0.25, *(abs(it.change_pct) for it in list_items))
        row_h = (cy1 - cy0 - 86) / 5
        bar_max_w = cw - 56
        for i, it in enumerate(list_items):
            ry = cy0 + 74 + i * row_h
            # Ticker + price on left, % on right
            d.text((x0 + 28, ry + 2), it.ticker, font=f_tkr, fill=_INK)
            tw = d.textlength(it.ticker, font=f_tkr)
            d.text((x0 + 38 + tw, ry + 6), _fmt_price(it.price), font=f_px, fill=_SUBTLE)
            is_zero = abs(it.change_pct) < 0.005
            pct_str = "0.00%" if is_zero else _fmt_pct_2(it.change_pct)
            pw_t = d.textlength(pct_str, font=f_pct)
            d.text((x0 + cw - 28 - pw_t, ry + 2), pct_str, font=f_pct, fill=_MUTED if is_zero else hdr_col)

            # Clean subtle progress bar underneath
            by0 = int(ry + 36)
            by1 = by0 + 14
            d.rounded_rectangle([x0 + 28, by0, x0 + cw - 28, by1], radius=7, fill=(28, 39, 64, 255) if is_zero else bar_bg)
            if not is_zero:
                frac = min(1.0, abs(it.change_pct) / max_abs)
                fw = max(14, int(frac * bar_max_w))
                d.rounded_rectangle([x0 + 28, by0, x0 + 28 + fw, by1], radius=7, fill=bar_fg)

    _draw_side_card(40, "▲ Топ-5 роста", data.gainers, is_gain=True)
    _draw_side_card(40 + cw + gap, "▼ Топ-5 падения", data.losers, is_gain=False)

    # Bottom summary pill card
    _draw_shadow_card(img, (40, 586, w - 40, h - 26), radius=22)
    draw = ImageDraw.Draw(img)
    parts: list[str] = []
    if data.gainers:
        g0 = data.gainers[0]
        parts.append(f"Лидер: {g0.ticker} ({_fmt_pct_2(g0.change_pct)})")
    if data.losers:
        l0 = data.losers[0]
        parts.append(f"Аутсайдер: {l0.ticker} ({_fmt_pct_2(l0.change_pct)})")
    if data.gainers and data.losers:
        spread = data.gainers[0].change_pct - data.losers[0].change_pct
        parts.append(f"Размах: {spread:.2f}%")
    if parts:
        draw.text((68, 608), _clamp_text(draw, " · ".join(parts), f_note, w - 136), font=f_note, fill=_INK)
    else:
        draw.text(
            (68, 608),
            _clamp_text(draw, "Ожидание торгов — лидеры и аутсайдеры появятся с первыми сделками", f_note, w - 136),
            font=f_note,
            fill=_MUTED,
        )

    return _to_png_bytes(img)


def render_parity_chart_png(data) -> bytes:
    """Clean light fintech 1080x680 paired horizontal Global vs MOEX parity chart PNG (/parity)."""
    from PIL import Image, ImageDraw

    w, h = 1080, 680
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_leg = _load_font(18, bold=True)
    f_name = _load_font(20, bold=True)
    f_meta = _load_font(16)
    f_val = _load_font(19, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(17)

    col_global = (37, 99, 235)  # royal blue

    phase_ru = _clamp_text(draw, format_session_phase_ru(data.session_label), f_pill, 340)
    pw = draw.textlength(phase_ru, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    sp_bg, sp_fg = _session_phase_pill(phase_ru)
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=sp_bg)
    draw.text((px0 + 14, 44), phase_ru, font=f_pill, fill=sp_fg)
    draw.rounded_rectangle((24, 34, 28, 76), radius=2, fill=_DARK_CHART_CYAN)
    draw.text((40, 32), _clamp_text(draw, "Паритет Global vs MOEX", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)

    sub_parts = ["Сырьё и металлы: сравнение дневного хода"]
    if data.updated_label:
        sub_parts.append(data.updated_label)
    draw.text((40, 84), _clamp_text(draw, " · ".join(sub_parts), f_sub, w - 80), font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 40, 126, w - 40, 514
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    # Top inline legend inside card
    lx = cx0 + 28
    ly = cy0 + 20
    draw.ellipse([lx, ly + 4, lx + 14, ly + 18], fill=(*col_global, 255))
    draw.text((lx + 22, ly), "Мир (Global)", font=f_leg, fill=_INK)
    lx += 168
    draw.ellipse([lx, ly + 4, lx + 14, ly + 18], fill=(*_GREEN, 255))
    draw.text((lx + 22, ly), "MOEX (рост)", font=f_leg, fill=_INK)
    lx += 164
    draw.ellipse([lx, ly + 4, lx + 14, ly + 18], fill=(239, 68, 68, 255))
    draw.text((lx + 22, ly), "MOEX (снижение)", font=f_leg, fill=_INK)

    items = list(data.items)[:6]
    if items:
        plot_x0 = cx0 + 236
        plot_x1 = cx1 - 220
        plot_w = plot_x1 - plot_x0
        all_pcts = [v for it in items for v in (it.global_pct, it.moex_pct)]
        max_abs = max(0.35, *(abs(v) for v in all_pcts))
        has_pos = any(v > 0.01 for v in all_pcts)
        has_neg = any(v < -0.01 for v in all_pcts)
        if has_pos and has_neg:
            zero_x = plot_x0 + plot_w * 0.5
            half_span = plot_w * 0.46
        elif has_pos:
            zero_x = plot_x0 + 8
            half_span = plot_w * 0.92
        else:
            zero_x = plot_x1 - 8
            half_span = plot_w * 0.92

        top_y = cy0 + 58
        row_h = (cy1 - top_y - 20) / max(len(items), 1)
        draw.line([(zero_x, top_y), (zero_x, cy1 - 20)], fill=(148, 163, 184, 210), width=2)

        for i, it in enumerate(items):
            ry = top_y + i * row_h
            cy = ry + row_h / 2
            draw.text((cx0 + 28, cy - 20), _clamp_text(draw, it.label_ru, f_name, plot_x0 - (cx0 + 28) - 10), font=f_name, fill=_INK)
            draw.text((cx0 + 28, cy + 5), f"{it.global_symbol} vs {it.moex_ticker}", font=f_meta, fill=_SUBTLE)

            # Top thin bar = Global
            for val, dy, rgb in (
                (it.global_pct, -12, col_global),
                (it.moex_pct, 4, _MUTED[:3] if abs(it.moex_pct) < 0.005 else (_GREEN if it.moex_pct > 0 else (239, 68, 68))),
            ):
                if abs(val) < 0.005:
                    continue
                frac = min(1.0, abs(val) / max_abs)
                blen = max(6.0, frac * half_span)
                bx0 = zero_x if val >= 0 else zero_x - blen
                bx1 = zero_x + blen if val >= 0 else zero_x
                by0 = int(cy + dy)
                draw.rounded_rectangle([int(bx0), by0, int(bx1), by0 + 11], radius=5, fill=(*rgb, 255))

            # Right lag summary
            lag_lbl = "паритет" if abs(it.lag_pct) < 0.10 else f"Δ {_fmt_pct_2(it.lag_pct)}"
            lag_col = (*_GREEN_DARK, 255) if it.lag_pct >= 0.10 else ((*(_RED_DARK), 255) if it.lag_pct <= -0.10 else _MUTED)
            draw.text((plot_x1 + 20, cy - 20), lag_lbl, font=f_val, fill=lag_col)
            draw.text((plot_x1 + 20, cy + 4), f"{_fmt_pct_2(it.global_pct)} / {_fmt_pct_2(it.moex_pct)}", font=f_meta, fill=_MUTED)
    else:
        empty_txt = (
            "Мировые площадки закрыты — паритет обновится при открытии"
            if data.updated_label
            else "Данные глобального паритета обновляются"
        )
        msg = _clamp_text(draw, empty_txt, f_sub, w - 132)
        tw = draw.textlength(msg, font=f_sub)
        draw.text(((w - tw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_sub, fill=_MUTED)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    ky0, ky1 = 536, 650
    top_catchup = max(items, key=lambda x: x.lag_pct) if items else None
    top_overheat = min(items, key=lambda x: x.lag_pct) if items else None
    kpis = (
        (
            "Макс. потенциал догона",
            f"{top_catchup.label_ru} ({top_catchup.moex_ticker})" if top_catchup and top_catchup.lag_pct > 0 else "Нет явного лага",
            f"Мир опережает MOEX на {_fmt_pct_2(top_catchup.lag_pct)}" if top_catchup and top_catchup.lag_pct > 0 else "цены близки к мировым",
            (*_GREEN_DARK, 255) if top_catchup and top_catchup.lag_pct > 0 else _MUTED,
        ),
        (
            "Макс. опережение MOEX",
            f"{top_overheat.label_ru} ({top_overheat.moex_ticker})" if top_overheat and top_overheat.lag_pct < 0 else "Без перегрева",
            f"MOEX сильнее мира на {abs(top_overheat.lag_pct):.2f}%" if top_overheat and top_overheat.lag_pct < 0 else "локальной премии нет",
            (*_RED_DARK, 255) if top_overheat and top_overheat.lag_pct < 0 else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 82), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _calendar_cat_style(cat: str) -> tuple[str, tuple[int, int, int, int], tuple[int, int, int, int]]:
    c = (cat or "").upper()
    if "HOLIDAY" in c or "ПРАЗДН" in c or "ВЫХОДН" in c:
        return "Выходной", (76, 24, 42, 255), (251, 113, 133, 255)
    if "CBR" in c or "ЦБ" in c or "RATE" in c:
        return "ЦБ РФ", (44, 28, 72, 255), (167, 139, 250, 255)
    if "ROSSTAT" in c or "INFL" in c or "CPI" in c:
        return "Росстат", (16, 48, 72, 255), (56, 189, 248, 255)
    if "MACRO" in c:
        return "Макро", (20, 48, 78, 255), (56, 189, 248, 255)
    if "TAX" in c or "НАЛОГ" in c:
        return "Налог", (14, 52, 46, 255), (52, 211, 153, 255)
    if "EXP" in c or "ЭКСПИР" in c:
        return "FORTS", (66, 48, 20, 255), (252, 211, 77, 255)
    if "DIV" in c or "ДИВ" in c:
        return "Дивиденд", (14, 54, 56, 255), (45, 212, 191, 255)
    return "Событие", (28, 39, 64, 255), (176, 190, 210, 255)


def render_calendar_card_png(data) -> bytes:
    """Clean light fintech dynamic-height 7-day MOEX & macro calendar PNG (/events)."""
    from PIL import Image, ImageDraw

    rows = list(data.rows)[:7]
    card_h = min(438, max(190, max(len(rows), 1) * 78 + 36))
    w = 1080
    h = 128 + card_h + 114
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_dt = _load_font(18, bold=True)
    f_tm = _load_font(15)
    f_tag = _load_font(15, bold=True)
    f_evt = _load_font(20, bold=False)
    f_note = _load_font(19)

    phase_ru = _clamp_text(draw, format_session_phase_ru(data.session_label), f_pill, 340)
    pw = draw.textlength(phase_ru, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    sp_bg, sp_fg = _session_phase_pill(phase_ru)
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=sp_bg)
    draw.text((px0 + 14, 44), phase_ru, font=f_pill, fill=sp_fg)
    draw.text((40, 32), _clamp_text(draw, "Календарь MOEX и макро РФ", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)

    sub_parts = ["Ближайшие 14 дней"]
    if data.updated_label:
        sub_parts.append(data.updated_label)
    draw.text((40, 84), _clamp_text(draw, " · ".join(sub_parts), f_sub, w - 80), font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 40, 128, w - 40, 128 + card_h
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    if not rows:
        msg = _clamp_text(draw, "Ближайшие события календаря загружаются", f_sub, w - 132)
        tw = draw.textlength(msg, font=f_sub)
        draw.text(((w - tw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_sub, fill=_MUTED)
    else:
        row_h = (cy1 - cy0 - 32) / max(len(rows), 1)
        for i, r in enumerate(rows):
            ry = cy0 + 16 + i * row_h
            cy = ry + row_h / 2
            if i > 0:
                draw.line([(cx0 + 28, int(ry)), (cx1 - 28, int(ry))], fill=_GRID, width=2)

            # Generous 48px rounded date + time pill
            draw.rounded_rectangle([cx0 + 26, int(cy - 24), cx0 + 166, int(cy + 24)], radius=12, fill=_PILL_BG)
            d_disp = r.date_str[5:] if len(r.date_str) == 10 else r.date_str
            dt_text = f"{d_disp[3:5]}.{d_disp[0:2]}" if len(d_disp) == 5 and d_disp[2] == "-" else r.date_str
            if r.time_msk:
                draw.text((cx0 + 42, int(cy - 19)), dt_text, font=f_dt, fill=_INK)
                draw.text((cx0 + 42, int(cy + 3)), f"{r.time_msk} МСК", font=f_tm, fill=_SUBTLE)
            else:
                tw_d = draw.textlength(dt_text, font=f_dt)
                draw.text((cx0 + 26 + (140 - tw_d) / 2, int(cy - 11)), dt_text, font=f_dt, fill=_INK)

            # Category tag pill
            tag_lbl, tag_bg, tag_fg = _calendar_cat_style(r.category)
            draw.rounded_rectangle([cx0 + 184, int(cy - 17), cx0 + 292, int(cy + 17)], radius=10, fill=tag_bg)
            tl_w = draw.textlength(tag_lbl, font=f_tag)
            draw.text((cx0 + 184 + (108 - tl_w) / 2, int(cy - 9)), tag_lbl, font=f_tag, fill=tag_fg)

            # Event title
            title_txt = _clamp_text(draw, r.title_ru, f_evt, cx1 - 28 - (cx0 + 314))
            draw.text((cx0 + 314, int(cy - 12)), title_txt, font=f_evt, fill=_INK)

    fy0 = cy1 + 22
    _draw_shadow_card(img, (40, fy0, w - 40, h - 26), radius=22)
    draw = ImageDraw.Draw(img)
    if rows:
        d0_parts = rows[0].date_str.split("-")
        d0_ru = f"{d0_parts[2]}.{d0_parts[1]}" if len(d0_parts) == 3 else rows[0].date_str
        foot = f"Всего событий: {len(rows)} · Ближайшее: {d0_ru} — {rows[0].title_ru}"
        f_col = _INK
    else:
        foot = "Календарь обновляется автоматически вместе с режимом рынка"
        f_col = _MUTED
    draw.text((66, fy0 + 22), _clamp_text(draw, foot, f_note, w - 132), font=f_note, fill=f_col)

    return _to_png_bytes(img)


def render_spread_chart_png(data) -> bytes:
    """Clean light fintech 1080x670 pairs-trading ratio A/B and z-score chart PNG (/spread)."""
    from PIL import Image, ImageDraw

    w, h = 1080, 670
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_axis = _load_font(17)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(29, bold=True)
    f_kpi_sub = _load_font(16)

    col_blue = (37, 99, 235)
    abs_z = abs(data.z_score)
    if abs_z < 0.005:
        z_col, z_bg = _MUTED, _PILL_BG
    elif abs_z >= 2.0:
        z_col, z_bg = (*_RED_DARK, 255), _RED_BG
    elif abs_z >= 1.0:
        z_col, z_bg = (*_AMBER, 255), (66, 48, 20, 255)
    else:
        z_col, z_bg = (*_GREEN_DARK, 255), _GREEN_BG

    # Right z-score badge first so left title never collides
    z_txt = f"z = {_fmt_num_2(data.z_score)}σ"
    zw = draw.textlength(z_txt, font=f_pill)
    zx1 = w - 40
    zx0 = zx1 - int(zw) - 28
    draw.rounded_rectangle([zx0, 38, zx1, 76], radius=14, fill=z_bg)
    draw.text((zx0 + 14, 46), z_txt, font=f_pill, fill=z_col)

    draw.text(
        (40, 32),
        _clamp_text(draw, f"Спред {data.ticker_a} / {data.ticker_b}", f_title, max(200.0, zx0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    phase_ru = format_session_phase_ru(data.session_label)
    sub_parts = [phase_ru]
    if data.period_label:
        sub_parts.append(data.period_label)
    sub_parts.append(data.verdict_ru)
    draw.text((40, 86), _clamp_text(draw, " · ".join(sub_parts), f_sub, w - 80), font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 40, 130, w - 40, 504
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    ratios = list(data.ratios)
    n = len(ratios)
    if n >= 2:
        gx0, gy0, gx1, gy1 = cx0 + 30, cy0 + 36, cx1 - 122, cy1 - 52
        lo_band = data.mean_ratio - data.std_ratio
        hi_band = data.mean_ratio + data.std_ratio
        vals = [*ratios, lo_band, hi_band]
        vmin, vmax = min(vals), max(vals)
        pad = max((vmax - vmin) * 0.16, data.mean_ratio * 0.001, 1e-6)
        vmin -= pad
        vmax += pad
        span = max(vmax - vmin, 1e-9)

        def _xy(idx: int, val: float) -> tuple[float, float]:
            x = gx0 + (idx / max(n - 1, 1)) * (gx1 - gx0)
            y = gy1 - ((val - vmin) / span) * (gy1 - gy0)
            return x, y

        # Translucent +-1 sigma band via alpha_composite
        if data.std_ratio > 1e-12:
            _, y_hi = _xy(0, hi_band)
            _, y_lo = _xy(0, lo_band)
            band_layer = Image.new("RGBA", (w, h), (0, 0, 0, 0))
            bd = ImageDraw.Draw(band_layer)
            bd.rectangle([int(gx0), int(y_hi), int(gx1), int(y_lo)], fill=(37, 99, 235, 22))
            img = Image.alpha_composite(img, band_layer)
            draw = ImageDraw.Draw(img)

        # Horizontal gridlines + right axis ratio labels
        def _fmt_ratio(v: float) -> str:
            return f"{v:.4f}" if abs(v) < 10 else f"{v:.2f}"

        for i in range(4):
            gy = gy0 + (i / 3) * (gy1 - gy0)
            gval = vmax - (i / 3) * span
            draw.line([(gx0, gy), (gx1, gy)], fill=_GRID, width=2)
            draw.text((gx1 + 14, gy - 10), _clamp_text(draw, _fmt_ratio(gval), f_axis, cx1 - gx1 - 18), font=f_axis, fill=_SUBTLE)

        # Dashed mean line
        _, y_mean = _xy(0, data.mean_ratio)
        for dx in range(int(gx0), int(gx1), 16):
            draw.line([(dx, y_mean), (min(dx + 8, gx1), y_mean)], fill=(100, 116, 139, 200), width=2)

        coords = [_xy(i, ratios[i]) for i in range(n)]
        draw.line(coords, fill=(*col_blue, 255), width=4, joint="curve")
        ex, ey = coords[-1]
        draw.ellipse([ex - 7, ey - 7, ex + 7, ey + 7], fill=_CARD, outline=(*col_blue, 255), width=3)

        if data.labels:
            for ti in sorted({0, n // 2, n - 1}):
                tx, _ = _xy(ti, data.mean_ratio)
                tlbl = str(data.labels[min(ti, len(data.labels) - 1)])
                tw = draw.textlength(tlbl, font=f_axis)
                lx = gx0 if ti == 0 else (gx1 - tw if ti == n - 1 else tx - tw / 2)
                draw.text((lx, gy1 + 14), tlbl, font=f_axis, fill=_SUBTLE)
    else:
        msg = _clamp_text(draw, "Недостаточно общих свечей для графика спреда", f_sub, w - 132)
        tw = draw.textlength(msg, font=f_sub)
        draw.text(((w - tw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_sub, fill=_MUTED)

    # Bottom 3 KPI cards
    gap = 18
    kw = (w - 80 - gap * 2) // 3
    ky0, ky1 = 526, 642
    r_disp = f"{data.last_ratio:.4f}" if abs(data.last_ratio) < 10 else f"{data.last_ratio:.2f}"
    m_disp = f"{data.mean_ratio:.4f}" if abs(data.mean_ratio) < 10 else f"{data.mean_ratio:.2f}"
    kpi_verdict = (
        "Сильное растяжение"
        if abs_z >= 2.0
        else ("Умеренное отклонение" if abs_z >= 1.0 else "В норме (±1σ)")
    )
    kpis = (
        (f"Коэфф. {data.ticker_a} / {data.ticker_b}", r_disp, f"среднее {m_disp} (±1σ зона)", _INK),
        ("Z-Score", f"{_fmt_num_2(data.z_score)}σ", "отклонение в сигмах", z_col),
        ("Отклонение от среднего", _fmt_pct_2(data.dev_from_mean_pct), kpi_verdict, _sign_fg(data.dev_from_mean_pct)),
    )
    max_text_w = kw - 44
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 22, ky0 + 18), _clip_text_px(d, klbl, f_kpi_lbl, max_text_w), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 22, ky0 + 48, kval, kw - 44, vcol, base_font=f_kpi_val)
        d.text((kx + 22, ky0 + 88), _clip_text_px(d, ksub, f_kpi_sub, max_text_w), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_top_spreads_png(data) -> bytes:
    """Clean light fintech 1080x660 multi-pair 3-day Z-Score screener PNG (/topspreads)."""
    import math

    from PIL import Image, ImageDraw

    w, h = 1080, 660
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_pair = _load_font(21, bold=True)
    f_meta = _load_font(16)
    f_val = _load_font(20, bold=True)
    f_note = _load_font(19)

    phase_ru = _clamp_text(draw, format_session_phase_ru(data.session_label), f_pill, 340)
    pw = draw.textlength(phase_ru, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    sp_bg, sp_fg = _session_phase_pill(phase_ru)
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=sp_bg)
    draw.text((px0 + 14, 44), phase_ru, font=f_pill, fill=sp_fg)
    draw.text((40, 32), _clamp_text(draw, "Спреды пар MOEX", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)

    sub_parts = ["3-дневный Z-Score (норма: от -1σ до +1σ)"]
    if data.updated_label:
        sub_parts.append(data.updated_label)
    draw.text((40, 84), _clamp_text(draw, " · ".join(sub_parts), f_sub, w - 80), font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 40, 126, w - 40, 560
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    items = list(data.items)[:6]
    if items:
        plot_x0 = cx0 + 245
        plot_x1 = cx1 - 215
        zero_x = (plot_x0 + plot_x1) / 2
        half_span = (plot_x1 - plot_x0) / 2
        raw_max_z = max(abs(it.z_score) for it in items)
        axis_max = max(2, min(6, math.ceil(raw_max_z)))
        if axis_max <= 3:
            max_z = float(axis_max)
            tick_values = list(range(-axis_max, axis_max + 1))
        else:
            top_even = axis_max if axis_max % 2 == 0 else axis_max + 1
            max_z = float(top_even)
            tick_values = list(range(-top_even, top_even + 1, 2))

        # Symmetric integer Z-score guide lines + 0σ axis
        for tick_z in tick_values:
            if tick_z == 0:
                col = (148, 163, 184, 220)
            elif abs(tick_z) == 1:
                col = (25, 35, 58, 255)
            else:
                col = (38, 52, 76, 220)
            tx = zero_x + (tick_z / max_z) * half_span
            draw.line([(tx, cy0 + 26), (tx, cy1 - 32)], fill=col, width=2)
            lbl = f"{tick_z:+d}σ" if tick_z != 0 else "0σ"
            lw = draw.textlength(lbl, font=f_meta)
            draw.text((tx - lw / 2, cy1 - 28), lbl, font=f_meta, fill=_SUBTLE)

        row_h = (cy1 - cy0 - 60) / max(len(items), 1)
        bar_h = min(28, int(row_h * 0.56))
        for i, it in enumerate(items):
            cy = cy0 + 26 + i * row_h + row_h / 2
            r_disp = f"{it.last_ratio:.4f}" if abs(it.last_ratio) < 10 else f"{it.last_ratio:.2f}"
            draw.text((cx0 + 28, cy - 20), f"{it.ticker_a} / {it.ticker_b}", font=f_pair, fill=_INK)
            draw.text((cx0 + 28, cy + 5), f"коэфф. {r_disp}", font=f_meta, fill=_SUBTLE)

            az = abs(it.z_score)
            if az < 0.005:
                txt_col = _MUTED
                z_disp = "0.00"
            else:
                bar_col = (244, 63, 94, 255) if az >= 2.0 else ((251, 191, 36, 255) if az >= 1.0 else (*_GREEN, 255))
                txt_col = (*(_RED_DARK if az >= 2.0 else (_AMBER if az >= 1.0 else _GREEN_DARK)), 255)
                blen = max(6.0, (min(az, max_z) / max_z) * half_span)
                bx0 = zero_x if it.z_score >= 0 else zero_x - blen
                bx1 = zero_x + blen if it.z_score >= 0 else zero_x
                draw.rounded_rectangle([int(bx0), int(cy - bar_h / 2), int(bx1), int(cy + bar_h / 2)], radius=9, fill=bar_col)
                z_disp = _fmt_num_2(it.z_score)

            draw.text((plot_x1 + 18, cy - 20), f"z = {z_disp}σ", font=f_val, fill=txt_col)
            draw.text((plot_x1 + 18, cy + 5), f"{_fmt_pct_2(it.dev_from_mean_pct)} от ср.", font=f_meta, fill=_MUTED)
    else:
        msg = _clamp_text(draw, "Недостаточно общих свечей для расчёта спредов", f_sub, w - 132)
        tw = draw.textlength(msg, font=f_sub)
        draw.text(((w - tw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_sub, fill=_MUTED)

    _draw_shadow_card(img, (40, 582, w - 40, h - 26), radius=22)
    draw = ImageDraw.Draw(img)
    if items:
        top = items[0]
        foot = f"Макс. растяжение: {top.ticker_a} / {top.ticker_b} ({_fmt_num_2(top.z_score)}σ) · График пары: /spread {top.ticker_a} {top.ticker_b}"
        f_col = _INK
    else:
        foot = "Недостаточно общих свечей для расчёта спредов"
        f_col = _MUTED
    draw.text((66, 602), _clamp_text(draw, foot, f_note, w - 132), font=f_note, fill=f_col)

    return _to_png_bytes(img)


def _weak_bucket_style(
    bucket: object | None,
    *,
    default_label: str,
    mild_label: str,
) -> tuple[str, tuple[int, int, int, int]]:
    """Use warm amber when the weakest bucket is still strongly positive (>=55% win rate & >=0% avg)."""
    if bucket is None:
        return default_label, _MUTED
    if float(bucket.win_rate_pct) >= 55.0 and float(bucket.avg_return_pct) >= 0.0:
        return mild_label, (252, 211, 77, 255)
    return default_label, (*_RED_DARK, 255)


def render_hourly_stats_png(data) -> bytes:
    """Clean light fintech 1080x680 MOEX hourly signal win-rate PNG (/hours)."""
    from PIL import Image, ImageDraw

    w, h = 1080, 680
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_pct = _load_font(14, bold=True)
    f_hr = _load_font(16, bold=True)
    f_cnt = _load_font(13)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(28, bold=True)
    f_kpi_sub = _load_font(17)

    phase_ru = _clamp_text(draw, format_session_phase_ru(data.session_label), f_pill, 340)
    pw = draw.textlength(phase_ru, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    sp_bg, sp_fg = _session_phase_pill(phase_ru)
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=sp_bg)
    draw.text((px0 + 14, 44), phase_ru, font=f_pill, fill=sp_fg)
    draw.text((40, 32), _clamp_text(draw, "Лучшие часы MOEX", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)

    sub_parts = [f"Доля сигналов в плюс по часам МСК ({data.days} дн. · {data.total_signals} сигн.)"]
    if data.updated_label:
        sub_parts.append(data.updated_label)
    draw.text((40, 86), _clamp_text(draw, " · ".join(sub_parts), f_sub, w - 80), font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 40, 130, w - 40, 514
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    buckets = list(data.buckets)
    if buckets:
        plot_x0, plot_y0 = cx0 + 66, cy0 + 48
        plot_x1, plot_y1 = cx1 - 42, cy1 - 66
        plot_w = plot_x1 - plot_x0
        plot_h = plot_y1 - plot_y0
        max_wr = max(65.0, *(b.win_rate_pct for b in buckets))
        y_cap = min(100.0, max(70.0, max_wr + 10.0))

        # Horizontal dashed 50% benchmark line
        y_50 = plot_y1 - (50.0 / y_cap) * plot_h
        for dx in range(int(plot_x0), int(plot_x1), 16):
            draw.line([(dx, y_50), (min(dx + 8, plot_x1), y_50)], fill=(148, 163, 184, 210), width=2)
        lw50 = draw.textlength("50%", font=f_cnt)
        draw.text((plot_x0 - lw50 - 8, y_50 - 8), "50%", font=f_cnt, fill=_SUBTLE)

        n = len(buckets)
        slot_w = plot_w / max(n, 1)
        bar_w = min(44, max(16, int(slot_w * 0.64)))

        for i, b in enumerate(buckets):
            bx_mid = plot_x0 + i * slot_w + slot_w / 2
            bx0 = int(bx_mid - bar_w / 2)
            bx1 = int(bx_mid + bar_w / 2)
            bh = max(6.0, (min(y_cap, max(0.0, b.win_rate_pct)) / y_cap) * plot_h)
            by0 = int(plot_y1 - bh)

            if b.win_rate_pct >= 45.0:
                col = (*_GREEN, 255)
                tcol = (*_GREEN_DARK, 255)
            elif b.win_rate_pct >= 25.0:
                col = (251, 191, 36, 255)
                tcol = (252, 211, 77, 255)
            else:
                col = (239, 68, 68, 255)
                tcol = (*_RED_DARK, 255)

            draw.rounded_rectangle([bx0, by0, bx1, plot_y1], radius=7, fill=col)

            # % label above bar
            pct_txt = f"{b.win_rate_pct:.0f}%"
            pw_t = draw.textlength(pct_txt, font=f_pct)
            draw.text((bx_mid - pw_t / 2, max(cy0 + 16, by0 - 20)), pct_txt, font=f_pct, fill=tcol)

            # Hour + n below axis
            hr_txt = f"{b.hour_msk:02d}"
            hw = draw.textlength(hr_txt, font=f_hr)
            draw.text((bx_mid - hw / 2, plot_y1 + 10), hr_txt, font=f_hr, fill=_INK)
            n_txt = f"n={b.count}"
            nw = draw.textlength(n_txt, font=f_cnt)
            draw.text((bx_mid - nw / 2, plot_y1 + 32), n_txt, font=f_cnt, fill=_SUBTLE)
    else:
        msg = _clamp_text(draw, "Оценённых сигналов по часам пока нет", f_sub, w - 132)
        tw = draw.textlength(msg, font=f_sub)
        draw.text(((w - tw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_sub, fill=_MUTED)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    ky0, ky1 = 536, 650
    best = data.best_hour
    worst = data.noisiest_hour
    worst_lbl, worst_col = _weak_bucket_style(
        worst,
        default_label="Шумный час (осторожно)",
        mild_label="Сдержанный час",
    )
    kpis = (
        (
            "Золотой час MOEX",
            f"{best.hour_msk:02d}:00 МСК" if best else "—",
            f"{best.win_rate_pct:.0f}% в плюс · ср. {_fmt_pct_2(best.avg_return_pct)} (n={best.count})" if best else "ожидание оценок",
            (*_GREEN_DARK, 255) if best else _MUTED,
        ),
        (
            worst_lbl,
            f"{worst.hour_msk:02d}:00 МСК" if worst else "—",
            f"{worst.win_rate_pct:.0f}% в плюс · ср. {_fmt_pct_2(worst.avg_return_pct)} (n={worst.count})" if worst else "ожидание оценок",
            worst_col,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 82), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_weekday_stats_png(data) -> bytes:
    """Render clean light fintech 1080x680 MOEX day-of-week signal performance PNG."""
    from PIL import Image, ImageDraw

    w, h = 1080, 680
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_pct = _load_font(18, bold=True)
    f_day = _load_font(19, bold=True)
    f_cnt = _load_font(14)
    f_ret = _load_font(14, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(28, bold=True)
    f_kpi_sub = _load_font(17)

    badge_txt = data.updated_label or format_session_phase_ru(data.session_label)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text((40, 32), _clamp_text(draw, "Сигналы по дням недели", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)

    phase_ru = format_session_phase_ru(data.session_label)
    sub_txt = f"Последние {data.days} дн. · {data.total_signals} {_ru_plural(data.total_signals, 'оценка', 'оценки', 'оценок')} · {phase_ru}"
    draw.text((40, 86), _clamp_text(draw, sub_txt, f_sub, w - 80), font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 40, 130, w - 40, 514
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    buckets = list(data.buckets)
    if buckets:
        plot_x0, plot_y0 = cx0 + 54, cy0 + 48
        plot_x1, plot_y1 = cx1 - 44, cy1 - 88
        plot_w = plot_x1 - plot_x0
        plot_h = plot_y1 - plot_y0
        max_wr = max((b.win_rate_pct for b in buckets if b.count > 0), default=60.0)
        y_cap = min(100.0, max(72.0, max_wr + 14.0))

        # Horizontal dashed 50% benchmark line
        y_50 = plot_y1 - (50.0 / y_cap) * plot_h
        for dx in range(int(plot_x0), int(plot_x1), 16):
            draw.line([(dx, y_50), (min(dx + 8, plot_x1), y_50)], fill=(148, 163, 184, 210), width=2)
        draw.text((cx0 + 16, y_50 - 9), "50%", font=f_cnt, fill=_SUBTLE)

        # Baseline
        draw.line([(plot_x0, plot_y1), (plot_x1, plot_y1)], fill=(38, 52, 76, 255), width=2)

        n = len(buckets)
        slot_w = plot_w / max(n, 1)
        bar_w = min(76, max(44, int(slot_w * 0.56)))

        for i, b in enumerate(buckets):
            bx_mid = plot_x0 + i * slot_w + slot_w / 2
            bx0 = int(bx_mid - bar_w / 2)
            bx1 = int(bx_mid + bar_w / 2)

            if b.count <= 0:
                col = (38, 52, 76, 255)
                tcol = _SUBTLE
                by0 = plot_y1 - 8
                pct_txt = "—"
            else:
                bh = max(10.0, (min(y_cap, max(0.0, b.win_rate_pct)) / y_cap) * plot_h)
                by0 = int(plot_y1 - bh)
                if b.win_rate_pct >= 55.0:
                    col = (52, 211, 153, 255)
                    tcol = (*_GREEN_DARK, 255)
                elif b.win_rate_pct >= 45.0:
                    col = (56, 189, 248, 255)
                    tcol = (56, 189, 248, 255)
                elif b.win_rate_pct >= 35.0:
                    col = (251, 191, 36, 255)
                    tcol = (252, 211, 77, 255)
                else:
                    col = (244, 63, 94, 255)
                    tcol = (*_RED_DARK, 255)
                pct_txt = f"{b.win_rate_pct:.0f}%"

            draw.rounded_rectangle([bx0, by0, bx1, plot_y1], radius=10, fill=col)

            # % label above bar (white halo prevents dashed 50% line collision)
            pw_t = draw.textlength(pct_txt, font=f_pct)
            ty = max(cy0 + 16, by0 - 26)
            draw.rounded_rectangle(
                [bx_mid - pw_t / 2 - 4, ty - 1, bx_mid + pw_t / 2 + 4, ty + 20],
                radius=5,
                fill=_CARD,
            )
            draw.text((bx_mid - pw_t / 2, ty), pct_txt, font=f_pct, fill=tcol)

            # Day label, count, and avg return below axis
            day_col = (252, 211, 77, 255) if b.isodow in (6, 7) else _INK
            dw = draw.textlength(b.label_ru, font=f_day)
            draw.text((bx_mid - dw / 2, plot_y1 + 10), b.label_ru, font=f_day, fill=day_col)

            n_txt = f"n={b.count}"
            nw = draw.textlength(n_txt, font=f_cnt)
            draw.text((bx_mid - nw / 2, plot_y1 + 36), n_txt, font=f_cnt, fill=_SUBTLE)

            if b.count > 0:
                ret_txt = _fmt_pct_2(b.avg_return_pct)
                rcol = _sign_fg(b.avg_return_pct)
            else:
                ret_txt = "—"
                rcol = _SUBTLE
            rw = draw.textlength(ret_txt, font=f_ret)
            draw.text((bx_mid - rw / 2, plot_y1 + 56), ret_txt, font=f_ret, fill=rcol)
    else:
        msg = _clamp_text(draw, "Оценённых сигналов по дням недели пока нет", f_sub, w - 132)
        tw = draw.textlength(msg, font=f_sub)
        draw.text(((w - tw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_sub, fill=_MUTED)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    ky0, ky1 = 536, 650
    best = data.best_day
    worst = data.weakest_day
    worst_lbl, worst_col = _weak_bucket_style(
        worst,
        default_label="Слабый день (осторожно)",
        mild_label="Сдержанный день",
    )
    kpis = (
        (
            "Лучший день MOEX",
            best.full_name_ru if best else "—",
            f"{best.win_rate_pct:.0f}% в плюс · ср. {_fmt_pct_2(best.avg_return_pct)} (n={best.count})" if best else "ожидание оценок",
            (*_GREEN_DARK, 255) if best else _MUTED,
        ),
        (
            worst_lbl,
            worst.full_name_ru if worst else "—",
            f"{worst.win_rate_pct:.0f}% в плюс · ср. {_fmt_pct_2(worst.avg_return_pct)} (n={worst.count})" if worst else "ожидание оценок",
            worst_col,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 82), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _clamp_text(draw, text: str, font, max_width: float) -> str:
    if draw.textlength(text, font=font) <= max_width:
        return text
    out = text
    while len(out) > 4 and draw.textlength(out + "…", font=font) > max_width:
        out = out[:-1]
    return out.rstrip() + "…"


def _fit_font(
    draw,
    text: str,
    max_width: float,
    *,
    bold: bool = True,
    start_size: int = 26,
    min_size: int = 16,
):
    """Return the largest font in [min_size, start_size] where text fits within max_width."""
    for sz in range(start_size, min_size - 1, -1):
        f = _load_font(sz, bold=bold)
        if draw.textlength(text, font=f) <= max_width:
            return f
    return _load_font(min_size, bold=bold)


def _draw_kpi_val(
    draw,
    x: float,
    y: float,
    text: str,
    max_width: float,
    fill,
    *,
    base_font=None,
    start_size: int | None = None,
    min_size: int = 15,
) -> None:
    """Auto-fit and clamp a KPI value inside max_width with balanced vertical centering."""
    sz = int(start_size if start_size is not None else getattr(base_font, "size", 26))
    f_kv = _fit_font(draw, text, max_width, bold=True, start_size=sz, min_size=min_size)
    y_off = max(0, (sz - getattr(f_kv, "size", sz)) // 2)
    draw.text((x, y + y_off), _clamp_text(draw, text, f_kv, max_width), font=f_kv, fill=fill)


def render_signal_types_png(data) -> bytes:
    """Render clean light fintech horizontal bar card for /types signal performance."""
    from PIL import Image, ImageDraw

    items = list(data.items)
    row_h = 62
    cx0, cy0, cx1 = 40, 130, 1040
    cy1 = max(360, cy0 + 44 + len(items) * row_h + 26)
    ky0 = cy1 + 22
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_lbl = _load_font(17, bold=True)
    f_cnt = _load_font(14)
    f_pct = _load_font(18, bold=True)
    f_ret = _load_font(14, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_sub = _load_font(16)

    badge_txt = data.updated_label or format_session_phase_ru(data.session_label)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text((40, 32), _clamp_text(draw, "Эффективность типов сигналов", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)

    phase_ru = format_session_phase_ru(data.session_label)
    sub_txt = f"Последние {data.days} дн. · {data.total_signals} {_ru_plural(data.total_signals, 'оценка', 'оценки', 'оценок')} · {phase_ru}"
    draw.text((40, 86), _clamp_text(draw, sub_txt, f_sub, w - 80), font=f_sub, fill=_MUTED)

    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    track_x0, track_x1 = 444, 814
    track_w = track_x1 - track_x0
    bar_h = 24
    x_50 = track_x0 + int(track_w * 0.5)

    if items:
        # First pass: row dividers, labels, and light tracks
        for i, it in enumerate(items):
            ry_mid = cy0 + 44 + i * row_h + row_h // 2
            by0 = ry_mid - bar_h // 2
            by1 = by0 + bar_h
            if i > 0:
                draw.line([(cx0 + 28, cy0 + 44 + i * row_h), (cx1 - 28, cy0 + 44 + i * row_h)], fill=(28, 39, 64, 255), width=1)
            short_lbl = _clamp_text(draw, it.label_ru, f_lbl, 356.0)
            draw.text((cx0 + 32, ry_mid - 20), short_lbl, font=f_lbl, fill=_INK)
            draw.text((cx0 + 32, ry_mid + 4), f"n={it.count}", font=f_cnt, fill=_SUBTLE)
            draw.rounded_rectangle([track_x0, by0, track_x1, by1], radius=8, fill=(28, 39, 64, 255))

        # Vertical dashed 50% benchmark drawn behind colored fill bars
        guide_y0 = cy0 + 28
        guide_y1 = cy1 - 24
        for dy in range(guide_y0, guide_y1, 14):
            draw.line([(x_50, dy), (x_50, min(dy + 7, guide_y1))], fill=(148, 163, 184, 190), width=2)
        lbl50 = "50%"
        lw50 = draw.textlength(lbl50, font=f_cnt)
        draw.text((x_50 - lw50 / 2, cy0 + 10), lbl50, font=f_cnt, fill=_SUBTLE)

        # Second pass: solid fill bars and right-side metrics on top
        for i, it in enumerate(items):
            ry_mid = cy0 + 44 + i * row_h + row_h // 2
            by0 = ry_mid - bar_h // 2
            by1 = by0 + bar_h

            wr = max(0.0, min(100.0, float(it.win_rate_pct)))
            if wr >= 55.0:
                col = (52, 211, 153, 255)
                tcol = (*_GREEN_DARK, 255)
            elif wr >= 45.0:
                col = (56, 189, 248, 255)
                tcol = (56, 189, 248, 255)
            elif wr >= 35.0:
                col = (251, 191, 36, 255)
                tcol = (252, 211, 77, 255)
            else:
                col = (244, 63, 94, 255)
                tcol = (*_RED_DARK, 255)

            fill_w = max(8, int((wr / 100.0) * track_w)) if wr > 0 else 0
            if fill_w > 0:
                draw.rounded_rectangle([track_x0, by0, track_x0 + fill_w, by1], radius=8, fill=col)

            draw.text((834, ry_mid - 20), f"{it.win_rate_pct:.0f}% в плюс", font=f_pct, fill=tcol)
            rcol = _sign_fg(it.avg_return_pct)
            draw.text((834, ry_mid + 4), f"ср. {_fmt_pct_2(it.avg_return_pct)}", font=f_ret, fill=rcol)
    else:
        msg = _clamp_text(draw, "Оценённых типов сигналов пока нет", f_sub, w - 132)
        tw = draw.textlength(msg, font=f_sub)
        draw.text(((w - tw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_sub, fill=_MUTED)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    best = data.best_item
    kpis = (
        (
            "Лучший тип сигнала",
            best.label_ru if best else "—",
            f"{best.win_rate_pct:.0f}% в плюс · ср. {_fmt_pct_2(best.avg_return_pct)} (n={best.count})" if best else "ожидание оценок",
            (*_GREEN_DARK, 255) if best else _MUTED,
        ),
        (
            "Общая выборка",
            f"{data.overall_win_rate_pct:.1f}% в плюс" if data.total_signals > 0 else "—",
            f"{data.total_signals} {_ru_plural(data.total_signals, 'оценка', 'оценки', 'оценок')} · {len(items)} {_ru_plural(len(items), 'активный тип', 'активных типа', 'активных типов')} за {data.days} дн.",
            (56, 189, 248, 255) if data.total_signals > 0 else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        f_kv = _fit_font(d, kval, kw - 48, bold=True, start_size=25, min_size=16)
        y_off = max(0, (25 - getattr(f_kv, "size", 25)) // 2)
        d.text((kx + 24, ky0 + 48 + y_off), _clamp_text(d, kval, f_kv, kw - 48), font=f_kv, fill=vcol)
        d.text((kx + 24, ky0 + 82), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _draw_segmented_bar(
    draw,
    x0: int,
    y0: int,
    x1: int,
    y1: int,
    segments: list[tuple[float, tuple[int, int, int, int]]],
) -> None:
    """Draw a clean rounded horizontal 3-segment bar skipping zero-value segments."""
    non_zero = [(val, col) for val, col in segments if val > 0]
    if not non_zero:
        draw.rounded_rectangle([x0, y0, x1, y1], radius=12, fill=(38, 52, 76, 255))
        return
    total_w = x1 - x0
    total_v = sum(val for val, _ in non_zero)
    gap = 3 if len(non_zero) > 1 else 0
    usable_w = max(1, total_w - gap * (len(non_zero) - 1))
    cur_x = float(x0)
    for idx, (val, col) in enumerate(non_zero):
        is_last = idx == len(non_zero) - 1
        seg_w = (x1 - cur_x) if is_last else max(6.0, usable_w * (val / total_v))
        sx0 = round(cur_x)
        sx1 = x1 if is_last else min(x1, round(cur_x + seg_w))
        if sx1 > sx0:
            draw.rounded_rectangle([sx0, y0, sx1, y1], radius=10, fill=col)
        cur_x += seg_w + gap


def render_breadth_card_png(data) -> bytes:
    """Render clean light fintech 1080x680 MOEX market breadth & PDH/PDL card."""
    from PIL import Image, ImageDraw

    w, h = 1080, 680
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_sec = _load_font(21, bold=True)
    f_sec_r = _load_font(19, bold=True)
    f_leg = _load_font(18, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(28, bold=True)
    f_kpi_sub = _load_font(17)

    badge_txt = data.updated_label or format_session_phase_ru(data.session_label)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text((40, 32), _clamp_text(draw, "Ширина рынка MOEX", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)

    phase_ru = format_session_phase_ru(data.session_label)
    sub_txt = f"{data.total} {_ru_plural(data.total, 'инструмент', 'инструмента', 'инструментов')} · {data.regime_label_ru} · {phase_ru}"
    draw.text((40, 86), _clamp_text(draw, sub_txt, f_sub, w - 80), font=f_sub, fill=_MUTED)

    cx0, cy0, cx1, cy1 = 40, 130, w - 40, 514
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    bx0, bx1 = 76, 1004
    em = (52, 211, 153, 255)
    bl = (56, 189, 248, 255)
    sl = (203, 213, 225, 255)
    rd = (244, 63, 94, 255)

    # Section 1: Advance / Flat / Decline
    draw.text((bx0, 166), "Рост / Боковик / Падение", font=f_sec, fill=_INK)
    ad_txt = f"A/D: {data.advancing} : {data.declining}"
    ad_w = draw.textlength(ad_txt, font=f_sec_r)
    draw.text((bx1 - ad_w, 168), ad_txt, font=f_sec_r, fill=_MUTED)

    _draw_segmented_bar(
        draw, bx0, 208, bx1, 248,
        [(float(data.advancing), em), (float(data.unchanged), sl), (float(data.declining), rd)],
    )

    leg1 = (
        (
            em if data.advancing > 0 else sl,
            f"Рост: {data.advancing} ({data.adv_pct:.0f}%)",
            (*_GREEN_DARK, 255) if data.advancing > 0 else _MUTED,
        ),
        (sl, f"Боковик: {data.unchanged} ({data.flat_pct:.0f}%)", _MUTED),
        (
            rd if data.declining > 0 else sl,
            f"Падение: {data.declining} ({data.dec_pct:.0f}%)",
            (*_RED_DARK, 255) if data.declining > 0 else _MUTED,
        ),
    )
    for idx, (dot_c, txt, txt_c) in enumerate(leg1):
        lx = bx0 + idx * 316
        draw.ellipse([lx, 272, lx + 14, 286], fill=dot_c)
        draw.text((lx + 22, 267), txt, font=f_leg, fill=txt_c)

    # Divider
    draw.line([(bx0, 322), (bx1, 322)], fill=(38, 52, 76, 255), width=2)

    # Section 2: PDH / Inside / PDL
    draw.text((bx0, 348), "Позиция к уровням пред. сессии (PDH / PDL)", font=f_sec, fill=_INK)
    lv_txt = f"{data.levels_total} {_ru_plural(data.levels_total, 'бумага', 'бумаги', 'бумаг')}"
    lv_w = draw.textlength(lv_txt, font=f_sec_r)
    draw.text((bx1 - lv_w, 350), lv_txt, font=f_sec_r, fill=_MUTED)

    _draw_segmented_bar(
        draw, bx0, 390, bx1, 430,
        [(float(data.above_pdh), em), (float(data.inside_range), bl), (float(data.below_pdl), rd)],
    )

    lv_tot = max(1, data.levels_total)
    leg2 = (
        (
            em if data.above_pdh > 0 else sl,
            f"Выше PDH: {data.above_pdh} ({data.above_pdh / lv_tot * 100.0:.0f}%)",
            (*_GREEN_DARK, 255) if data.above_pdh > 0 else _MUTED,
        ),
        (
            bl if data.inside_range > 0 else sl,
            f"В диапазоне: {data.inside_range} ({data.inside_range / lv_tot * 100.0:.0f}%)",
            (56, 189, 248, 255) if data.inside_range > 0 else _MUTED,
        ),
        (
            rd if data.below_pdl > 0 else sl,
            f"Ниже PDL: {data.below_pdl} ({data.below_pdl / lv_tot * 100.0:.0f}%)",
            (*_RED_DARK, 255) if data.below_pdl > 0 else _MUTED,
        ),
    )
    for idx, (dot_c, txt, txt_c) in enumerate(leg2):
        lx = bx0 + idx * 316
        draw.ellipse([lx, 454, lx + 14, 468], fill=dot_c)
        draw.text((lx + 22, 449), txt, font=f_leg, fill=txt_c)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    ky0, ky1 = 536, 650
    med_col = _sign_fg(data.median_change_pct)
    kpis = (
        (
            "Медиана и среднее MOEX",
            f"Медиана {_fmt_pct_2(data.median_change_pct)}",
            f"Среднее {_fmt_pct_2(data.mean_change_pct)} по {data.total} {_ru_plural(data.total, 'бумаге', 'бумагам', 'бумагам')}",
            med_col,
        ),
        (
            "Сильные движения (±1%)",
            f"↑ {data.strong_up_count}   /   ↓ {data.strong_down_count}",
            f"Пробой PDH: {data.above_pdh} · Пробой PDL: {data.below_pdl}",
            _MUTED if (data.strong_up_count == 0 and data.strong_down_count == 0) else _INK,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 82), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _ru_plural(n: int, one: str, few: str, many: str) -> str:
    m100 = abs(n) % 100
    m10 = abs(n) % 10
    if 11 <= m100 <= 19:
        return many
    if m10 == 1:
        return one
    if 2 <= m10 <= 4:
        return few
    return many


def _fmt_curve_price(value: float, *, decimals: int | None = None) -> str:
    if decimals is not None:
        if value >= 1000:
            return f"{value:,.{decimals}f}".replace(",", " ")
        return f"{value:.{decimals}f}"
    if value >= 1000:
        return f"{value:,.0f}".replace(",", " ")
    if value >= 100:
        return f"{value:,.2f}".replace(",", " ")
    return f"{value:.3f}".rstrip("0").rstrip(".")


def render_futures_curve_png(data) -> bytes:
    """Render clean light fintech 1080x680 MOEX FORTS futures term-structure PNG."""
    from PIL import Image, ImageDraw

    w, h = 1080, 680
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    title_txt = f"Кривая фьючерсов · {data.title_ru}"
    is_long_title = len(title_txt) > 34
    f_title = _load_font(32 if is_long_title else 35, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_axis = _load_font(14)
    f_val = _load_font(17, bold=True)
    f_step = _load_font(14, bold=True)
    f_ctr = _load_font(18, bold=True)
    f_exp = _load_font(14)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(27, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = data.updated_label or format_session_phase_ru(data.session_label)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 34 if is_long_title else 32),
        _clamp_text(draw, title_txt, f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    phase_ru = format_session_phase_ru(data.session_label)
    sub_txt = f"{data.structure_label_ru} · {len(data.points)} {_ru_plural(len(data.points), 'контракт', 'контракта', 'контрактов')} · {phase_ru}"
    draw.text(
        (40, 86),
        _clamp_text(draw, sub_txt, f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    cx0, cy0, cx1, cy1 = 40, 130, w - 40, 514
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    pts = list(data.points)
    if pts:
        if data.structure_label_ru == "Контанго":
            line_rgb = (5, 150, 105)
        elif data.structure_label_ru == "Бэквордация":
            line_rgb = (220, 38, 38)
        else:
            line_rgb = (37, 99, 235)

        plot_x0, plot_x1 = 196, 964
        plot_y0, plot_y1 = 196, 424
        prices = [p.price for p in pts]
        p_min, p_max = min(prices), max(prices)
        if p_max < 100:
            pt_dec: int | None = (
                3
                if any(abs(p.price * 100.0 - round(p.price * 100.0)) >= 0.05 for p in pts)
                else 2
            )
        else:
            pt_dec = None
        span = p_max - p_min
        if span <= max(1e-9, p_max * 1e-5):
            pad = max(0.01, p_max * 0.01)
            lo_y, hi_y = p_min - pad, p_max + pad
        else:
            pad = span * 0.22
            lo_y, hi_y = p_min - pad, p_max + pad

        # Horizontal grid lines (3 levels)
        for g_idx in range(3):
            gy = int(plot_y0 + (plot_y1 - plot_y0) * (g_idx / 2.0))
            g_val = hi_y - (hi_y - lo_y) * (g_idx / 2.0)
            draw.line([(160, gy), (998, gy)], fill=(38, 52, 76, 255), width=2)
            glbl = _fmt_curve_price(g_val)
            gw = draw.textlength(glbl, font=f_axis)
            draw.text((148 - gw, gy - 8), glbl, font=f_axis, fill=_SUBTLE)

        coords: list[tuple[float, float]] = []
        n = len(pts)
        for i, p in enumerate(pts):
            x = (plot_x0 + plot_x1) / 2.0 if n == 1 else plot_x0 + (plot_x1 - plot_x0) * (i / (n - 1))
            y = plot_y1 - ((p.price - lo_y) / (hi_y - lo_y)) * (plot_y1 - plot_y0)
            coords.append((x, y))

        # Soft translucent area fill under curve
        if len(coords) >= 2:
            area_layer = Image.new("RGBA", (w, h), (0, 0, 0, 0))
            ad = ImageDraw.Draw(area_layer)
            poly = [(coords[0][0], plot_y1), *coords, (coords[-1][0], plot_y1)]
            ad.polygon(poly, fill=(*line_rgb, 28))
            img = Image.alpha_composite(img, area_layer)
            draw = ImageDraw.Draw(img)

            # Main line
            draw.line(coords, fill=(*line_rgb, 255), width=5, joint="curve")

            # Midpoint spread pills
            for i in range(1, len(pts)):
                sp = pts[i].step_spread_pct
                if sp is None:
                    continue
                mx = 0.5 * (coords[i - 1][0] + coords[i][0])
                my = 0.5 * (coords[i - 1][1] + coords[i][1]) - 22
                sp_txt = _fmt_pct_2(sp)
                sw = draw.textlength(sp_txt, font=f_step)
                draw.rounded_rectangle(
                    [mx - sw / 2 - 8, my - 10, mx + sw / 2 + 8, my + 12],
                    radius=10,
                    fill=(22, 33, 56, 255),
                    outline=(38, 52, 76, 255),
                    width=1,
                )
                sp_c = _sign_fg(sp)
                draw.text((mx - sw / 2, my - 8), sp_txt, font=f_step, fill=sp_c)

        # Nodes, prices above, contract & expiry below
        for i, p in enumerate(pts):
            x, y = coords[i]
            draw.ellipse([x - 10, y - 10, x + 10, y + 10], fill=(*line_rgb, 255))
            draw.ellipse([x - 5, y - 5, x + 5, y + 5], fill=(255, 255, 255, 255))

            p_txt = _fmt_curve_price(p.price, decimals=pt_dec)
            ptw = draw.textlength(p_txt, font=f_val)
            draw.text((x - ptw / 2, max(cy0 + 18, y - 34)), p_txt, font=f_val, fill=_INK)

            cw = draw.textlength(p.contract, font=f_ctr)
            draw.text((x - cw / 2, 444), p.contract, font=f_ctr, fill=_INK)
            ew = draw.textlength(p.expiry_label, font=f_exp)
            draw.text((x - ew / 2, 469), p.expiry_label, font=f_exp, fill=_SUBTLE)
    else:
        empty_msg = "Недостаточно контрактов для построения кривой"
        ew = draw.textlength(empty_msg, font=f_sub)
        draw.text(((cx0 + cx1 - ew) / 2, (cy0 + cy1) / 2 - 12), empty_msg, font=f_sub, fill=_MUTED)

    # Bottom 2 KPI cards
    from tinvest_signal_engine.domain.futures_curve_view import (
        format_curve_carry_kpi_ru,
    )

    gap = 18
    kw = (w - 80 - gap) // 2
    ky0, ky1 = 536, 650
    if not pts:
        mode_col = _MUTED
    elif data.structure_label_ru == "Контанго":
        mode_col = (*_GREEN_DARK, 255)
    elif data.structure_label_ru == "Бэквордация":
        mode_col = (*_RED_DARK, 255)
    else:
        mode_col = (56, 189, 248, 255)
    carry_val = float(data.implied_annual_carry_pct)
    carry_col = _MUTED if (not pts or abs(carry_val) < 0.05) else _INK
    if pts:
        carry_lbl, carry_sub = format_curve_carry_kpi_ru(
            data.root,
            carry_val,
            interpretation_ru=data.interpretation_ru,
        )
    else:
        carry_lbl, carry_sub = "Вменённая ставка кэри", "ожидание котировок"
    kpis = (
        (
            "Режим кривой",
            data.structure_label_ru if pts else "—",
            f"{data.points[0].contract} → {data.points[-1].contract}: {_fmt_pct_2(data.total_curve_pct)}" if pts else "ожидание котировок",
            mode_col,
        ),
        (
            carry_lbl,
            f"{_fmt_pct_1(data.implied_annual_carry_pct)} годовых" if pts else "—",
            carry_sub,
            carry_col,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _fx_contour_anchor_rows(
    snap,
) -> list[tuple[str, str, float | None, tuple[int, int, int, int]]]:
    """Build the 3 canonical closed-contour USD/RUB anchor rows with waiting placeholders."""
    anchors: list[tuple[str, str, float | None, tuple[int, int, int, int]]] = []
    if snap.si_usdrub is not None:
        anchors.append((
            f"Прямой FORTS ({snap.si_contract or 'Si'})",
            "Базовый ориентир",
            float(snap.si_usdrub),
            (56, 189, 248, 255),
        ))
    else:
        anchors.append((
            "Прямой FORTS (Si)",
            "Ожидание котировок FORTS",
            None,
            _MUTED,
        ))
    if snap.cross_usdrub_via_cny is not None:
        from tinvest_signal_engine.domain.fx_contour import cross_vs_si_spread_pct

        cross_vs_si = cross_vs_si_spread_pct(snap.spread_si_vs_cny_pct)
        cny_lbl = f"Кросс юаня (CR × {snap.global_usdcny:.4f})" if snap.global_usdcny else "Кросс юаня (CR × CNY)"
        sp_txt = f"{_fmt_pct_2(cross_vs_si)} к Si" if cross_vs_si is not None else ""
        c_col = (52, 211, 153, 255) if (cross_vs_si is not None and abs(cross_vs_si) <= 0.8) else (251, 191, 36, 255)
        anchors.append((cny_lbl, sp_txt, float(snap.cross_usdrub_via_cny), c_col))
    else:
        anchors.append((
            "Кросс юаня (CR × CNY)",
            "Ожидание котировок CR / CNY",
            None,
            _MUTED,
        ))
    if snap.gold_implied_usdrub is not None:
        sp_g = f"{_fmt_pct_2(snap.spread_gold_vs_si_pct)} к Si" if snap.spread_gold_vs_si_pct is not None else ""
        if snap.spread_gold_vs_si_pct is not None and snap.spread_gold_vs_si_pct > 1.0:
            g_col = (251, 191, 36, 255)
        elif snap.spread_gold_vs_si_pct is not None and snap.spread_gold_vs_si_pct < -1.0:
            g_col = (244, 63, 94, 255)
        else:
            g_col = (52, 211, 153, 255)
        anchors.append((
            f"Золотой курс ({snap.gl_contract or 'GL'} / COMEX)",
            sp_g,
            float(snap.gold_implied_usdrub),
            g_col,
        ))
    else:
        anchors.append((
            "Золотой курс (GL / COMEX)",
            "Ожидание котировок GL / COMEX",
            None,
            _MUTED,
        ))
    return anchors


def render_fx_contour_png(
    snap,
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech 1080x680 closed Russian-contour FX parity PNG."""
    from PIL import Image, ImageDraw

    w, h = 1080, 680
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_lbl = _load_font(19, bold=True)
    f_note = _load_font(14)
    f_val = _load_font(22, bold=True)
    f_chip = _load_font(15, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(28, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or format_session_phase_ru(session_label)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.rounded_rectangle((24, 34, 28, 76), radius=2, fill=_DARK_CHART_CYAN)
    draw.text(
        (40, 32),
        _clamp_text(draw, "Валютный паритет РФ · USD/RUB", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    phase_ru = format_session_phase_ru(session_label)
    draw.text(
        (40, 86),
        _clamp_text(draw, f"Сравнение 3 якорей закрытого контура · {phase_ru}", f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    cx0, cy0, cx1, cy1 = 40, 130, w - 40, 514
    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    anchors = _fx_contour_anchor_rows(snap)
    vals = [v for _, _, v, _ in anchors if v is not None]

    if vals:
        lo = min(vals) * 0.985
        hi = max(vals) * 1.015
        if hi <= lo:
            lo, hi = vals[0] - 1.0, vals[0] + 1.0
        track_x0, track_x1 = 430, 838
        track_w = track_x1 - track_x0
        bar_h = 30
        row_step = 86

        for i, (lbl, note, val, col) in enumerate(anchors):
            ry_mid = cy0 + 82 + i * row_step
            if i > 0:
                draw.line([(cx0 + 32, ry_mid - 43), (cx1 - 32, ry_mid - 43)], fill=(28, 39, 64, 255), width=2)
            draw.text((cx0 + 34, ry_mid - 22), _clamp_text(draw, lbl, f_lbl, 330), font=f_lbl, fill=_INK if val is not None else _MUTED)
            if note:
                draw.text((cx0 + 34, ry_mid + 6), _clamp_text(draw, note, f_note, 330), font=f_note, fill=_MUTED if val is not None else _SUBTLE)

            draw.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x1, ry_mid + bar_h // 2], radius=10, fill=(28, 39, 64, 255))
            if val is not None:
                ratio = max(0.08, min(1.0, (val - lo) / (hi - lo)))
                fw = max(14, int(track_w * ratio))
                draw.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x0 + fw, ry_mid + bar_h // 2], radius=10, fill=col)
                draw.text((862, ry_mid - 14), f"{val:.2f} ₽", font=f_val, fill=_INK)
            else:
                wait_txt = "нет котировки"
                ww = draw.textlength(wait_txt, font=f_note)
                draw.text(((track_x0 + track_x1 - ww) / 2, ry_mid - 8), wait_txt, font=f_note, fill=_SUBTLE)
                draw.text((862, ry_mid - 14), "—", font=f_val, fill=_MUTED)

    # Secondary quotes pills row inside main card footer
    pills: list[str] = []
    if snap.cr_cnyrub is not None:
        pills.append(f"CNY/RUB ({snap.cr_contract or 'CR'}): {snap.cr_cnyrub:.4f} ₽")
    if snap.eu_eurrub is not None:
        pills.append(f"EUR/RUB ({snap.eu_contract or 'Eu'}): {snap.eu_eurrub:.2f} ₽")
    if snap.global_gold_usd_oz is not None:
        gold_fmt = f"{snap.global_gold_usd_oz:,.1f}".replace(",", " ")
        pills.append(f"COMEX Gold: ${gold_fmt}")

    if not vals:
        empty_msg = "Якоря валютного паритета обновляются"
        ew = draw.textlength(empty_msg, font=f_sub)
        area_bot = cy1 - 84 if pills else cy1
        draw.text(((cx0 + cx1 - ew) / 2, (cy0 + area_bot) / 2 - 12), empty_msg, font=f_sub, fill=_MUTED)

    if pills:
        px = cx0 + 34
        py = cy1 - 66
        draw.line([(cx0 + 32, py - 18), (cx1 - 32, py - 18)], fill=(38, 52, 76, 255), width=2)
        for ptxt in pills:
            ptw = draw.textlength(ptxt, font=f_chip)
            pw_box = int(ptw) + 28
            if px + pw_box > cx1 - 24:
                break
            draw.rounded_rectangle([px, py, px + pw_box, py + 36], radius=12, fill=_PILL_BG)
            draw.text((px + 14, py + 9), ptxt, font=f_chip, fill=(203, 213, 225, 255))
            px += pw_box + 14

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    ky0, ky1 = 536, 650
    cny_sp_txt = _fmt_pct_2(snap.spread_si_vs_cny_pct) if snap.spread_si_vs_cny_pct is not None else "—"
    cny_sub = (
        f"Si {snap.si_usdrub:.2f} ₽ vs кросс {snap.cross_usdrub_via_cny:.2f} ₽"
        if (snap.si_usdrub is not None and snap.cross_usdrub_via_cny is not None)
        else "ожидание котировок"
    )
    if snap.spread_si_vs_cny_pct is None:
        cny_col = _MUTED
    elif abs(snap.spread_si_vs_cny_pct) <= 0.8:
        cny_col = (*_GREEN_DARK, 255)
    else:
        cny_col = (252, 211, 77, 255)

    g_sp_txt = _fmt_pct_2(snap.spread_gold_vs_si_pct) if snap.spread_gold_vs_si_pct is not None else "—"
    if snap.spread_gold_vs_si_pct is None:
        g_col = _MUTED
    elif snap.spread_gold_vs_si_pct > 1.0:
        g_col = (252, 211, 77, 255)
    elif snap.spread_gold_vs_si_pct < -1.0:
        g_col = (*_RED_DARK, 255)
    else:
        g_col = (*_GREEN_DARK, 255)

    kpis = (
        ("Спред Si к юаню (CR×CNY)", cny_sp_txt, cny_sub, cny_col),
        ("Золотая премия (GL к Si)", g_sp_txt, snap.verdict_ru or "ожидание котировок", g_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_basis_card_png(
    rows,
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech diverging bar PNG card for /basis."""
    from PIL import Image, ImageDraw

    items = list(rows)[:10]
    row_h = 62
    cx0, cy0, cx1 = 40, 130, 1040
    cy1 = max(360, cy0 + 44 + len(items) * row_h + 26)
    ky0 = cy1 + 22
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_lbl = _load_font(17, bold=True)
    f_cnt = _load_font(13)
    f_pct = _load_font(18, bold=True)
    f_bps = _load_font(13, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or format_session_phase_ru(session_label)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, "Базис фьючерсов MOEX", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    phase_ru = format_session_phase_ru(session_label)
    sub_txt = f"Фьючерс vs спот · {len(items)} {_ru_plural(len(items), 'пара', 'пары', 'пар')} · {phase_ru}"
    draw.text(
        (40, 86),
        _clamp_text(draw, sub_txt, f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    track_x0, track_x1 = 434, 824
    x_mid = (track_x0 + track_x1) // 2
    half_w = (track_x1 - track_x0) // 2
    bar_h = 24
    max_abs = max((abs(float(r.basis_bps)) for r in items), default=100.0)
    max_abs = max(max_abs, 100.0)

    if items:
        # 0% header label
        lw0 = draw.textlength("0%", font=f_cnt)
        draw.text((x_mid - lw0 / 2, cy0 + 12), "0%", font=f_cnt, fill=_SUBTLE)

        for i, r in enumerate(items):
            ry_mid = cy0 + 44 + i * row_h + row_h // 2
            by0 = ry_mid - bar_h // 2
            by1 = by0 + bar_h
            if i > 0:
                draw.line([(cx0 + 28, cy0 + 44 + i * row_h), (cx1 - 28, cy0 + 44 + i * row_h)], fill=(28, 39, 64, 255), width=1)

            short_lbl = _clamp_text(draw, str(r.label), f_lbl, 340.0)
            draw.text((cx0 + 32, ry_mid - 20), short_lbl, font=f_lbl, fill=_INK)
            sub_line = f"{r.front_ticker} vs {r.ref_ticker} · {r.note}" if r.note else f"{r.front_ticker} vs {r.ref_ticker}"
            draw.text((cx0 + 32, ry_mid + 4), _clamp_text(draw, sub_line, f_cnt, 340.0), font=f_cnt, fill=_SUBTLE)

            # Track
            draw.rounded_rectangle([track_x0, by0, track_x1, by1], radius=8, fill=(28, 39, 64, 255))

            bps = float(r.basis_bps)
            bar_len = int((abs(bps) / max_abs) * half_w)
            if bps > 0 and bar_len >= 1:
                bw = max(6, bar_len)
                draw.rounded_rectangle([x_mid, by0, min(track_x1, x_mid + bw), by1], radius=6, fill=(52, 211, 153, 255))
                tcol = (*_GREEN_DARK, 255)
            elif bps < 0 and bar_len >= 1:
                bw = max(6, bar_len)
                draw.rounded_rectangle([max(track_x0, x_mid - bw), by0, x_mid, by1], radius=6, fill=(244, 63, 94, 255))
                tcol = (*_RED_DARK, 255)
            else:
                tcol = _MUTED

            pct_str = _fmt_pct_2(bps / 100.0)
            draw.text((846, ry_mid - 20), pct_str, font=f_pct, fill=tcol)
            draw.text((846, ry_mid + 4), _fmt_bps_0(bps), font=f_bps, fill=_SUBTLE)

        # Vertical zero axis drawn cleanly across rows
        draw.line([(x_mid, cy0 + 30), (x_mid, cy1 - 24)], fill=(148, 163, 184, 210), width=2)
    else:
        empty_msg = "Данные базиса фьючерсов обновляются"
        ew = draw.textlength(empty_msg, font=f_sub)
        draw.text(((cx0 + cx1 - ew) / 2, (cy0 + cy1) / 2 - 12), empty_msg, font=f_sub, fill=_MUTED)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    pos_rows = sorted([r for r in items if float(r.basis_bps) > 0], key=lambda x: float(x.basis_bps), reverse=True)
    real_neg_rows = sorted([r for r in items if float(r.basis_bps) < 0 and "(Δ%)" not in str(r.label)], key=lambda x: float(x.basis_bps))
    delta_neg_rows = sorted([r for r in items if float(r.basis_bps) < 0 and "(Δ%)" in str(r.label)], key=lambda x: float(x.basis_bps))
    best_pos = pos_rows[0] if pos_rows else None
    if real_neg_rows:
        best_neg = real_neg_rows[0]
        neg_title = "Макс. бэквордация"
        neg_col = (*_RED_DARK, 255)
    elif delta_neg_rows:
        best_neg = delta_neg_rows[0]
        neg_title = "Валютный спред (Δ%)"
        neg_col = (*_RED_DARK, 255)
    else:
        best_neg = pos_rows[1] if len(pos_rows) > 1 else None
        neg_title = "Второй по величине базис"
        neg_col = (*_GREEN_DARK, 255)

    kpis = (
        (
            "Макс. контанго",
            _fmt_pct_2(best_pos.basis_bps / 100.0) if best_pos else "—",
            f"{best_pos.front_ticker} vs {best_pos.ref_ticker} ({_fmt_bps_0(best_pos.basis_bps)})"
            if best_pos
            else ("ожидание котировок" if not items else "Нет положительного базиса"),
            (*_GREEN_DARK, 255) if best_pos else _MUTED,
        ),
        (
            neg_title,
            _fmt_pct_2(best_neg.basis_bps / 100.0) if best_neg else "—",
            f"{best_neg.front_ticker} vs {best_neg.ref_ticker} ({_fmt_bps_0(best_neg.basis_bps)})"
            if best_neg
            else ("ожидание котировок" if not items else "Нет отрицательного базиса"),
            neg_col if best_neg else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_pairs_card_png(
    rows,
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech diverging bar PNG card for /pairs."""
    from PIL import Image, ImageDraw

    items = sorted(rows, key=lambda r: abs(float(r.divergence_bps)), reverse=True)[:8]
    row_h = 68
    cx0, cy0, cx1 = 40, 130, 1040
    cy1 = max(360, cy0 + 44 + len(items) * row_h + 26)
    ky0 = cy1 + 22
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_lbl = _load_font(17, bold=True)
    f_cnt = _load_font(13)
    f_bps = _load_font(18, bold=True)
    f_pct = _load_font(13, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or format_session_phase_ru(session_label)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, "Спреды обычка / преф MOEX", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    phase_ru = format_session_phase_ru(session_label)
    sub_txt = f"Внутридневное расхождение · {len(items)} {_ru_plural(len(items), 'пара', 'пары', 'пар')} · {phase_ru}"
    draw.text(
        (40, 86),
        _clamp_text(draw, sub_txt, f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    track_x0, track_x1 = 434, 824
    x_mid = (track_x0 + track_x1) // 2
    half_w = (track_x1 - track_x0) // 2
    bar_h = 26
    max_abs = max((abs(float(r.divergence_bps)) for r in items), default=50.0)
    max_abs = max(max_abs, 50.0)

    if items:
        lw0 = draw.textlength("0 б.п.", font=f_cnt)
        draw.text((x_mid - lw0 / 2, cy0 + 12), "0 б.п.", font=f_cnt, fill=_SUBTLE)

        for i, r in enumerate(items):
            ry_mid = cy0 + 44 + i * row_h + row_h // 2
            by0 = ry_mid - bar_h // 2
            by1 = by0 + bar_h
            if i > 0:
                draw.line([(cx0 + 28, cy0 + 44 + i * row_h), (cx1 - 28, cy0 + 44 + i * row_h)], fill=(28, 39, 64, 255), width=1)

            title_lbl = f"{r.common_ticker} / {r.pref_ticker} · {r.pair_label}"
            draw.text((cx0 + 32, ry_mid - 20), _clamp_text(draw, title_lbl, f_lbl, 344.0), font=f_lbl, fill=_INK)
            sub_txt = f"коэф. {r.ratio:.4f} · {_fmt_pct_2(r.common_chg_pct)} / {_fmt_pct_2(r.pref_chg_pct)}"
            draw.text((cx0 + 32, ry_mid + 5), _clamp_text(draw, sub_txt, f_cnt, 344.0), font=f_cnt, fill=_SUBTLE)

            draw.rounded_rectangle([track_x0, by0, track_x1, by1], radius=8, fill=(28, 39, 64, 255))

            bps = float(r.divergence_bps)
            bar_len = int((abs(bps) / max_abs) * half_w)
            if bps > 0 and bar_len >= 1:
                bw = max(6, bar_len)
                draw.rounded_rectangle([x_mid, by0, min(track_x1, x_mid + bw), by1], radius=6, fill=(52, 211, 153, 255))
                tcol = (*_GREEN_DARK, 255)
            elif bps < 0 and bar_len >= 1:
                bw = max(6, bar_len)
                draw.rounded_rectangle([max(track_x0, x_mid - bw), by0, x_mid, by1], radius=6, fill=(244, 63, 94, 255))
                tcol = (*_RED_DARK, 255)
            else:
                tcol = _MUTED

            draw.text((846, ry_mid - 20), _fmt_bps_0(bps), font=f_bps, fill=tcol)
            draw.text((846, ry_mid + 5), _fmt_pct_2(bps / 100.0), font=f_pct, fill=_SUBTLE)

        draw.line([(x_mid, cy0 + 30), (x_mid, cy1 - 24)], fill=(148, 163, 184, 210), width=2)
    else:
        empty_msg = "Данные пар обычка / преф обновляются"
        ew = draw.textlength(empty_msg, font=f_sub)
        draw.text(((cx0 + cx1 - ew) / 2, (cy0 + cy1) / 2 - 12), empty_msg, font=f_sub, fill=_MUTED)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    widest = items[0] if items else None
    tightest = items[-1] if len(items) > 1 else widest
    if not widest:
        w_col = _MUTED
    elif abs(float(widest.divergence_bps)) >= 40.0:
        w_col = (252, 211, 77, 255)
    else:
        w_col = (56, 189, 248, 255)
    kpis = (
        (
            "Макс. расхождение",
            f"{widest.common_ticker}/{widest.pref_ticker}" if widest else "—",
            f"{_fmt_bps_0(widest.divergence_bps)} · коэф. {widest.ratio:.4f}" if widest else "ожидание котировок",
            w_col,
        ),
        (
            "Ближе к паритету",
            f"{tightest.common_ticker}/{tightest.pref_ticker}" if tightest else "—",
            f"{_fmt_bps_0(tightest.divergence_bps)} · коэф. {tightest.ratio:.4f}" if tightest else "ожидание котировок",
            (*_GREEN_DARK, 255) if tightest else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_volatility_card_png(
    snap,
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech 1080x680 MOEX volatility & tight-coil scanner PNG."""
    from PIL import Image, ImageDraw

    w, h = 1080, 680
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_sec = _load_font(20, bold=True)
    f_tkr = _load_font(17, bold=True)
    f_pct = _load_font(16, bold=True)
    f_chg = _load_font(12)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or format_session_phase_ru(session_label)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, "Волатильность и сжатие MOEX", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    phase_ru = format_session_phase_ru(session_label)
    sub_txt = f"Размах PDH–PDL · {snap.total_scanned} {_ru_plural(snap.total_scanned, 'инструмент', 'инструмента', 'инструментов')} · {phase_ru}"
    draw.text(
        (40, 86),
        _clamp_text(draw, sub_txt, f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    widest = list(snap.widest_range)[:5]
    coils = list(snap.tightest_coil)[:5]
    max_wide = max((float(x.range_pct) for x in widest), default=3.0)
    max_wide = max(max_wide, 3.0)
    max_coil = max((float(x.range_pct) for x in coils), default=1.5)
    max_coil = max(max_coil, 1.5)

    panels = (
        (40, 531, "Самые волатильные", widest, max_wide, (251, 191, 36, 255), (252, 211, 77, 255)),
        (549, 1040, "Сжатие (пружина)", coils, max_coil, (56, 189, 248, 255), (56, 189, 248, 255)),
    )
    for lx, rx, title_txt, rows_list, scale_max, bar_col, txt_col in panels:
        _draw_shadow_card(img, (lx, 130, rx, 514), radius=24)
        d = ImageDraw.Draw(img)
        d.text((lx + 24, 154), title_txt, font=f_sec, fill=_INK)
        d.line([(lx + 24, 192), (rx - 24, 192)], fill=(38, 52, 76, 255), width=2)

        if not rows_list:
            empty_msg = "Недостаточно данных"
            ew = d.textlength(empty_msg, font=f_sub)
            d.text(((lx + rx - ew) / 2, (192 + 514) / 2 - 12), empty_msg, font=f_sub, fill=_MUTED)
            continue

        for idx, item in enumerate(rows_list):
            ry = 224 + idx * 56
            if idx > 0:
                d.line([(lx + 24, ry - 12), (rx - 24, ry - 12)], fill=(28, 39, 64, 255), width=1)
            d.text((lx + 24, ry + 2), _clamp_text(d, str(item.ticker), f_tkr, 92.0), font=f_tkr, fill=_INK)
            tx0, tx1 = lx + 122, lx + 350
            d.rounded_rectangle([tx0, ry + 4, tx1, ry + 24], radius=7, fill=(28, 39, 64, 255))
            ratio = max(0.08, min(1.0, float(item.range_pct) / scale_max))
            fw = max(10, int((tx1 - tx0) * ratio))
            d.rounded_rectangle([tx0, ry + 4, tx0 + fw, ry + 24], radius=7, fill=bar_col)
            d.text((lx + 366, ry - 4), f"{float(item.range_pct):.2f}%", font=f_pct, fill=txt_col)
            chg_val = float(item.change_pct)
            chg_col = _sign_fg(chg_val)
            d.text((lx + 366, ry + 16), _fmt_pct_2(chg_val), font=f_chg, fill=chg_col)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    ky0, ky1 = 536, 650
    total_up = int(getattr(snap, "total_breakouts_up", 0) or len(snap.breakouts_up))
    total_dn = int(getattr(snap, "total_breakouts_down", 0) or len(snap.breakouts_down))
    br_names = [b.ticker for b in (list(snap.breakouts_up)[:3] + list(snap.breakouts_down)[:3])]
    hidden_br = max(0, (total_up + total_dn) - len(br_names))
    if br_names:
        br_sub = ", ".join(br_names) + (f" (+{hidden_br})" if hidden_br > 0 else "")
    else:
        br_sub = "Все инструменты в диапазоне пред. сессии"
    kpis = (
        (
            "Пробои PDH / PDL",
            f"▲ {total_up} / ▼ {total_dn}",
            br_sub,
            _MUTED if (total_up == 0 and total_dn == 0) else _INK,
        ),
        (
            "Топ размах и пружина",
            f"{widest[0].ticker} {widest[0].range_pct:.2f}%" if widest else "—",
            f"Узкая пружина: {coils[0].ticker} ({coils[0].range_pct:.2f}%)" if coils else "ожидание котировок",
            (252, 211, 77, 255) if widest else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


_SHADOW_DETECTOR_LABELS_RU: dict[str, str] = {
    "evening_thin_dislocation_long": "Вечерний перекос (лонг)",
    "evening_thin_dislocation_short": "Вечерний перекос (шорт)",
    "dual_class_spread_dislocation_long_common": "Спред обычка/преф (обычка)",
    "dual_class_spread_dislocation_long_pref": "Спред обычка/преф (преф)",
    "clearing_trap_rebound_long": "Отбой после клиринга (лонг)",
    "clearing_trap_rebound_short": "Отбой после клиринга (шорт)",
    "clearing_momentum_long": "Импульс клиринга (лонг)",
    "clearing_momentum_short": "Импульс клиринга (шорт)",
    "morning_open_gap_play_long": "Гэп открытия MOEX (лонг)",
    "morning_open_gap_play_short": "Гэп открытия MOEX (шорт)",
    "morning_gap_continuation_long": "Продолжение гэпа (лонг)",
    "morning_gap_continuation_short": "Продолжение гэпа (шорт)",
    "sector_leader_follower_lag_long": "Лидер/ведомый сектора (лонг)",
    "sector_leader_follower_lag_short": "Лидер/ведомый сектора (шорт)",
    "cross_asset_catchup_long": "Догон FX/металлы (лонг)",
    "cross_asset_catchup_short": "Догон FX/металлы (шорт)",
    "gold_miner_catchup_long": "Золото → майнеры (лонг)",
    "gold_miner_catchup_short": "Золото → майнеры (шорт)",
    "energy_fx_exporter_catchup_long": "Нефть/FX → экспорт (лонг)",
    "energy_fx_exporter_catchup_short": "Нефть/FX → экспорт (шорт)",
    "global_crypto_lead_lag_long": "Крипто OKX → MOEX/Neo: догон вверх (лонг)",
    "global_crypto_lead_lag_short": "Крипто OKX → MOEX/Neo: догон вниз (шорт)",
    "us_close_anchor_reversion_long": "Возврат Neo к якорю США (лонг)",
    "us_close_anchor_reversion_short": "Возврат Neo к якорю США (шорт)",
    "global_metal_anchor_divergence_long": "Расхождение металла Global → MOEX (лонг)",
    "global_metal_anchor_divergence_short": "Расхождение металла Global → MOEX (шорт)",
    "neo_basis_zscore_reversion_long": "Отклонение базиса Neo ниже нормы Z-score (лонг)",
    "neo_basis_zscore_reversion_short": "Отклонение базиса Neo выше нормы Z-score (шорт)",
    "local_crypto_venue_spread_long": "Тройной спред OKX/Neo/MOEX крипто (лонг)",
    "local_crypto_venue_spread_short": "Тройной спред OKX/Neo/MOEX крипто (шорт)",
    "okx_funding_crowding_fade_long": "Разгрузка шортов OKX по фандингу (лонг)",
    "okx_funding_crowding_fade_short": "Разгрузка лонгов OKX по фандингу (шорт)",
    "synthetic_rub_metal_parity_long": "Синтетика рублёвого золота/серебра ниже паритета (лонг)",
    "synthetic_rub_metal_parity_short": "Синтетика рублёвого золота/серебра выше паритета (шорт)",
    "us_premarket_neo_lead_lag_long": "Премаркет США → Neo: догон вверх (лонг)",
    "us_premarket_neo_lead_lag_short": "Премаркет США → Neo: догон вниз (шорт)",
    "us_cash_open_convergence_long": "Открытие США: сведение к VWAP/кэшу (лонг)",
    "us_cash_open_convergence_short": "Открытие США: сведение к VWAP/кэшу (шорт)",
    "asia_eu_handover_long": "Эстафета Азия/ЕС → MOEX (лонг)",
    "asia_eu_handover_short": "Эстафета Азия/ЕС → MOEX (шорт)",
    "post_clearing_us_catchup_long": "После клиринга: догон за миром (лонг)",
    "post_clearing_us_catchup_short": "После клиринга: догон за миром (шорт)",
    "weekend_neo_anchor_fade_long": "Выходной дрейф Neo ниже якоря США (лонг)",
    "weekend_neo_anchor_fade_short": "Выходной дрейф Neo выше якоря США (шорт)",
}


def render_shadow_lab_png(
    payload: dict,
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech PNG dashboard for /shadow candidate detectors."""
    from PIL import Image, ImageDraw

    raw_dets = list(payload.get("detectors") or [])

    def _gate_rank(row: dict) -> tuple[int, float]:
        st = str(row.get("gate_status") or "SHADOW").upper()
        pri = 0 if st in {"CANDIDATE", "READY_FOR_REVIEW", "PROMOTE"} else (1 if st == "SHADOW" else 2)
        return (pri, -float(row.get("avg_return_bps") or 0.0))

    items = sorted(raw_dets, key=_gate_rank)[:18]
    window_days = int(payload.get("window_days") or 14)
    scanned = int(payload.get("instruments_scanned") or 0)

    row_h = 62
    cx0, cy0, cx1 = 40, 130, 1040
    cy1 = max(360, cy0 + 44 + len(items) * row_h + 26)
    ky0 = cy1 + 22
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_lbl = _load_font(17, bold=True)
    f_cnt = _load_font(13)
    f_pct = _load_font(17, bold=True)
    f_badge = _load_font(12, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or format_session_phase_ru(session_label)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, "Shadow Lab · Детекторы РФ", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    sub_txt = f"Окно {window_days} дн. · {scanned} {_ru_plural(scanned, 'инструмент', 'инструмента', 'инструментов')} · {len(raw_dets)} {_ru_plural(len(raw_dets), 'детектор', 'детектора', 'детекторов')}"
    draw.text(
        (40, 86),
        _clamp_text(draw, sub_txt, f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    track_x0, track_x1 = 428, 748
    track_w = track_x1 - track_x0
    x_50 = track_x0 + track_w // 2
    bar_h = 22

    if items:
        # Pass 1: dividers, labels, and light tracks
        for i, row in enumerate(items):
            ry_mid = cy0 + 44 + i * row_h + row_h // 2
            if i > 0:
                draw.line([(cx0 + 28, cy0 + 44 + i * row_h), (cx1 - 28, cy0 + 44 + i * row_h)], fill=(28, 39, 64, 255), width=1)
            st_name = str(row.get("signal_type") or "")
            lbl_ru = _SHADOW_DETECTOR_LABELS_RU.get(st_name, st_name.replace("_", " ").capitalize())
            n_val = int(row.get("n") or 0)
            avg_bps = float(row.get("avg_return_bps") or 0.0)
            draw.text((cx0 + 32, ry_mid - 20), _clamp_text(draw, lbl_ru, f_lbl, 336.0), font=f_lbl, fill=_INK)
            draw.text((cx0 + 32, ry_mid + 4), f"n={n_val} · ср. {_fmt_bps_1(avg_bps)} б.п.", font=f_cnt, fill=_SUBTLE)
            draw.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x1, ry_mid + bar_h // 2], radius=8, fill=(28, 39, 64, 255))

        # Dashed 50% benchmark behind solid fill bars
        for dy in range(cy0 + 30, cy1 - 22, 14):
            draw.line([(x_50, dy), (x_50, min(dy + 7, cy1 - 22))], fill=(148, 163, 184, 190), width=2)
        lw50 = draw.textlength("50%", font=f_cnt)
        draw.text((x_50 - lw50 / 2, cy0 + 10), "50%", font=f_cnt, fill=_SUBTLE)

        # Pass 2: solid fill bars, win%, and status pill
        for i, row in enumerate(items):
            ry_mid = cy0 + 44 + i * row_h + row_h // 2
            win = max(0.0, min(100.0, float(row.get("positive_rate_pct") or 0.0)))
            if win >= 50.0:
                col = (52, 211, 153, 255)
                tcol = (*_GREEN_DARK, 255)
            elif win >= 35.0:
                col = (251, 191, 36, 255)
                tcol = (252, 211, 77, 255)
            else:
                col = (244, 63, 94, 255)
                tcol = (*_RED_DARK, 255)

            fw = max(8, int((win / 100.0) * track_w)) if win > 0 else 0
            if fw > 0:
                draw.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x0 + fw, ry_mid + bar_h // 2], radius=8, fill=col)

            draw.text((770, ry_mid - 11), f"{win:.0f}%", font=f_pct, fill=tcol)

            gate = str(row.get("gate_status") or "SHADOW").upper()
            if gate in {"CANDIDATE", "READY_FOR_REVIEW", "PROMOTE"}:
                p_txt, p_bg, p_fg = "КАНДИДАТ", (14, 52, 46, 255), (*_GREEN_DARK, 255)
            elif gate in {"REJECTED", "FAIL"}:
                p_txt, p_bg, p_fg = "ОТКЛОНЁН", (64, 22, 36, 255), (*_RED_DARK, 255)
            else:
                p_txt, p_bg, p_fg = "ТЕСТ", (56, 42, 18, 255), (252, 211, 77, 255)
            stw = draw.textlength(p_txt, font=f_badge)
            bx0 = 842
            bx1 = bx0 + int(stw) + 22
            draw.rounded_rectangle([bx0, ry_mid - 13, bx1, ry_mid + 13], radius=9, fill=p_bg)
            draw.text((bx0 + 11, ry_mid - 7), p_txt, font=f_badge, fill=p_fg)
    else:
        empty_msg = "Данные Shadow Lab собираются"
        ew = draw.textlength(empty_msg, font=f_sub)
        draw.text(((cx0 + cx1 - ew) / 2, (cy0 + cy1) / 2 - 12), empty_msg, font=f_sub, fill=_MUTED)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    candidates = sorted(
        [r for r in raw_dets if str(r.get("gate_status") or "").upper() in {"CANDIDATE", "READY_FOR_REVIEW", "PROMOTE"}],
        key=lambda r: float(r.get("avg_return_bps") or 0.0),
        reverse=True,
    )
    best_row = max(raw_dets, key=lambda r: float(r.get("avg_return_bps") or -9999.0)) if raw_dets else None
    top_cand_sub = (
        f"Топ: {_SHADOW_DETECTOR_LABELS_RU.get(str(candidates[0].get('signal_type') or ''), str(candidates[0].get('signal_type') or ''))} ({_fmt_bps_1(float(candidates[0].get('avg_return_bps') or 0.0))} б.п.)"
        if candidates
        else "Перевод только после подтверждения"
    )
    if best_row is not None:
        b_name = _SHADOW_DETECTOR_LABELS_RU.get(str(best_row.get("signal_type") or ""), str(best_row.get("signal_type") or ""))
        b_bps = float(best_row.get("avg_return_bps") or 0.0)
        b_win = float(best_row.get("positive_rate_pct") or 0.0)
        b_n = int(best_row.get("n") or 0)
        if abs(b_bps) < 0.05:
            b_col = _MUTED
        elif b_bps > 0:
            b_col = (*_GREEN_DARK, 255)
        else:
            b_col = (*_RED_DARK, 255)
        b_val, b_sub = f"{_fmt_bps_1(b_bps)} б.п.", f"{b_name} · в плюс {b_win:.0f}% (n={b_n})"
    else:
        b_val, b_sub, b_col = "—", "ожидание оценок", _MUTED

    cand_col = (*_GREEN_DARK, 255) if candidates else (_MUTED if not raw_dets else _INK)
    kpis = (
        ("Кандидаты в канал", f"{len(candidates)} из {len(raw_dets)}", top_cand_sub, cand_col),
        ("Лучший средний доход", b_val, b_sub, b_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_system_health_png(
    data: dict,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech system health & LLM budget PNG (/health)."""
    from datetime import datetime, timedelta

    from PIL import Image, ImageDraw

    feeds = dict(data.get("feed_health") or {})
    feed_items = sorted(feeds.items())[:12]
    n_rows = max(1, (len(feed_items) + 2) // 3)
    pill_gap_x, pill_gap_y = 18, 14
    pill_h = 50
    cx0, cy0, cx1 = 40, 130, 1040
    cy1 = 374 + n_rows * pill_h + (n_rows - 1) * pill_gap_y + 28
    ky0 = cy1 + 22
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(38, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_sec = _load_font(21, bold=True)
    f_sec_r = _load_font(19, bold=True)
    f_note = _load_font(15)
    f_feed = _load_font(17, bold=True)
    f_kpi_lbl = _load_font(16)
    f_kpi_sub = _load_font(14)

    badge_txt = updated_label or "LIVE"
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, "Состояние системы", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    phase_ru = format_session_phase_ru(str(data.get("session_phase") or "MOEX"))
    draw.text(
        (40, 86),
        _clamp_text(draw, f"Фаза MOEX: {phase_ru} · Все подсистемы", f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    bx0, bx1 = 76, 1004
    # Section 1: LLM Budget
    used = int(data.get("llm_used") or 0)
    limit = max(1, int(data.get("llm_limit") or 150000))
    remaining = max(0, limit - used)
    util_pct = min(100.0, (used / limit) * 100.0)
    bar_col = (52, 211, 153, 255) if util_pct < 70.0 else ((251, 191, 36, 255) if util_pct < 90.0 else (244, 63, 94, 255))

    draw.text((bx0, 166), "Дневной бюджет LLM", font=f_sec, fill=_INK)
    b_txt = f"{used:,} / {limit:,} ({util_pct:.1f}%)".replace(",", " ")
    bw_t = draw.textlength(b_txt, font=f_sec_r)
    draw.text((bx1 - bw_t, 168), b_txt, font=f_sec_r, fill=_MUTED)

    draw.rounded_rectangle([bx0, 210, bx1, 244], radius=12, fill=(28, 39, 64, 255))
    fw = max(12, int((bx1 - bx0) * (util_pct / 100.0))) if used > 0 else 0
    if fw > 0:
        draw.rounded_rectangle([bx0, 210, bx0 + fw, 244], radius=12, fill=bar_col)
    rem_txt = f"Остаток на сегодня: {remaining:,} токенов".replace(",", " ")
    draw.text((bx0, 260), rem_txt, font=f_note, fill=_SUBTLE)

    # Divider
    draw.line([(bx0, 304), (bx1, 304)], fill=(38, 52, 76, 255), width=2)

    # Section 2: News Feeds dynamic 3xN grid (up to 12 feeds)
    feeds_ok = sum(1 for v in feeds.values() if str(v).startswith("ok"))
    news_cnt = int(data.get("news_count") or 0)
    draw.text((bx0, 326), "Новостные ленты РФ", font=f_sec, fill=_INK)
    f_stat = f"{feeds_ok}/{len(feeds)} ОК · {news_cnt} {_ru_plural(news_cnt, 'кластер', 'кластера', 'кластеров')}"
    f_sw = draw.textlength(f_stat, font=f_sec_r)
    draw.text((bx1 - f_sw, 328), f_stat, font=f_sec_r, fill=(*_GREEN_DARK, 255) if (feeds and feeds_ok == len(feeds)) else _MUTED)

    pill_w = (bx1 - bx0 - 2 * pill_gap_x) // 3
    if feed_items:
        for idx, (fname, fval) in enumerate(feed_items):
            col_i = idx % 3
            row_i = idx // 3
            px = bx0 + col_i * (pill_w + pill_gap_x)
            py = 374 + row_i * (pill_h + pill_gap_y)
            fv_s = str(fval)
            is_ok = fv_s.startswith("ok")
            is_backoff = fv_s == "backoff"
            if is_ok:
                p_bg, dot_c, txt_c = (14, 52, 46, 255), (52, 211, 153, 255), (*_GREEN_DARK, 255)
                status_lbl = "кэш" if fv_s == "ok_304" else (fv_s.split(":", 1)[1] if ":" in fv_s else "OK")
            elif is_backoff:
                p_bg, dot_c, txt_c = (56, 42, 18, 255), (251, 191, 36, 255), (252, 211, 77, 255)
                status_lbl = "пауза"
            else:
                p_bg, dot_c, txt_c = (64, 22, 36, 255), (244, 63, 94, 255), (*_RED_DARK, 255)
                status_lbl = "ERR"
            draw.rounded_rectangle([px, py, px + pill_w, py + pill_h], radius=14, fill=p_bg)
            draw.ellipse([px + 18, py + 18, px + 32, py + 32], fill=dot_c)
            label_str = f"{fname} · {status_lbl}"
            draw.text((px + 44, py + 14), _clamp_text(draw, label_str, f_feed, pill_w - 58), font=f_feed, fill=txt_c)
    else:
        empty_feeds = "Ленты новостей обновляются"
        efw = draw.textlength(empty_feeds, font=f_note)
        draw.text(((bx0 + bx1 - efw) / 2, 374 + (pill_h - 15) / 2), empty_feeds, font=f_note, fill=_MUTED)

    # Bottom 3 KPI cards
    gap = 16
    kw = (w - 80 - 2 * gap) // 3
    prices_cnt = int(data.get("prices_count") or 0)
    active_cnt = int(data.get("active_prices_count") or 0)
    levels_cnt = int(data.get("levels_count") or 0)
    alerts_cnt = int(data.get("alerts_count") or 0)
    notes_cnt = int(data.get("notes_count") or 0)
    pos_cnt = int(data.get("positions_count") or 0)
    cand_cnt = int(data.get("shadow_candidates") or 0)
    det_cnt = int(data.get("shadow_detectors") or 0)
    stats_ttl = int(data.get("stats_cache_30d_ttl", -2))
    wd_raw = str(data.get("watchdog_checked_at") or "").strip()
    wd_sub = "Watchdog: ожидание цикла"
    if wd_raw:
        try:
            wd_dt = datetime.fromisoformat(wd_raw)
            if wd_dt.tzinfo is None:
                wd_dt = wd_dt.replace(tzinfo=UTC)
            wd_hhmm = (wd_dt.astimezone(UTC) + timedelta(hours=3)).strftime("%H:%M")
            wd_sub = f"Пульс Watchdog: {wd_hhmm} МСК"
        except ValueError:
            wd_sub = "Watchdog: ожидание цикла"

    cache_val = f"Тёплый ({stats_ttl / 3600:.1f} ч)" if stats_ttl > 0 else "Холодный"
    cache_col = (*_GREEN_DARK, 255) if stats_ttl > 0 else (252, 211, 77, 255)
    moex_val = (
        f"{active_cnt} актив. · {levels_cnt} ур."
        if "active_prices_count" in data and active_cnt > 0
        else f"{prices_cnt} цен · {levels_cnt} ур."
    )

    moex_col = _MUTED if (prices_cnt == 0 and active_cnt == 0 and levels_cnt == 0) else (56, 189, 248, 255)
    shadow_col = (*_GREEN_DARK, 255) if cand_cnt > 0 else (_MUTED if det_cnt == 0 else _INK)
    kpis = (
        (
            "Кэш рынка MOEX",
            moex_val,
            f"Алерты: {alerts_cnt} · Зам.: {notes_cnt} · Поз.: {pos_cnt}",
            moex_col,
        ),
        (
            "Shadow Lab (14 дн.)",
            f"{cand_cnt} {_ru_plural(cand_cnt, 'кандидат', 'кандидата', 'кандидатов')}",
            f"Детекторов в аудите: {det_cnt}",
            shadow_col,
        ),
        (
            "Watchdog и кэш 30д",
            cache_val,
            wd_sub,
            cache_col,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 18, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 36), font=f_kpi_lbl, fill=_MUTED)
        f_kv = _fit_font(d, kval, kw - 36, bold=True, start_size=22, min_size=15)
        y_off = max(0, (22 - getattr(f_kv, "size", 22)) // 2)
        d.text((kx + 18, ky0 + 48 + y_off), _clamp_text(d, kval, f_kv, kw - 36), font=f_kv, fill=vcol)
        d.text((kx + 18, ky0 + 84), _clamp_text(d, ksub, f_kpi_sub, kw - 36), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_divergence_card_png(
    snap: object,
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech diverging-bar PNG card for /divergence."""
    from PIL import Image, ImageDraw

    global_items = tuple(getattr(snap, "global_moex", ()) or ())
    fx_items = tuple(getattr(snap, "fx_exporters", ()) or ())
    op_items = tuple(getattr(snap, "ord_pref", ()) or ())
    all_items = sorted(
        global_items + fx_items + op_items,
        key=lambda x: abs(float(getattr(x, "gap_pct", 0.0))),
        reverse=True,
    )[:8]

    row_h = 68
    cx0, cy0, cx1 = 40, 130, 1040
    body_rows = max(1, len(all_items))
    cy1 = max(290, cy0 + 48 + body_rows * row_h + 24)
    ky0 = cy1 + 22
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_cat = _load_font(12, bold=True)
    f_lbl = _load_font(18, bold=True)
    f_hint = _load_font(14)
    f_val = _load_font(18, bold=True)
    f_axis = _load_font(13)
    f_empty = _load_font(20)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or format_session_phase_ru(session_label)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.rounded_rectangle((24, 34, 28, 76), radius=2, fill=_DARK_CHART_CYAN)
    draw.text(
        (40, 32),
        _clamp_text(draw, "Радар расхождений MOEX", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    total_found = len(global_items) + len(fx_items) + len(op_items)
    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            f"Мир vs MOEX · Валюта vs экспортёры · Обычка vs преф · Найдено: {total_found}",
            f_sub,
            w - 80,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    if not all_items:
        msg = "Значимых расхождений сейчас нет"
        mw = draw.textlength(msg, font=f_empty)
        draw.text(((cx0 + cx1 - mw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_empty, fill=_MUTED)
    else:
        track_x0, track_x1 = 520, 880
        zero_x = (track_x0 + track_x1) // 2  # 700
        half_w = (track_x1 - track_x0) // 2 - 8
        max_abs = max(1.5, *(abs(float(it.gap_pct)) for it in all_items))

        # Dashed vertical 0% axis behind bars
        for dy in range(cy0 + 36, cy1 - 20, 14):
            draw.line([(zero_x, dy), (zero_x, min(dy + 7, cy1 - 20))], fill=(148, 163, 184, 180), width=2)
        z_lbl = "0%"
        zw = draw.textlength(z_lbl, font=f_axis)
        draw.text((zero_x - zw / 2, cy0 + 12), z_lbl, font=f_axis, fill=_SUBTLE)

        cat_styles = {
            "global_moex": ("Мир/MOEX", (18, 42, 68, 255), (56, 189, 248, 255)),
            "fx_exporter": ("Валюта", (56, 42, 18, 255), (252, 211, 77, 255)),
            "ord_pref": ("Обыч/Преф", (40, 26, 66, 255), (167, 139, 250, 255)),
        }

        for i, it in enumerate(all_items):
            ry_top = cy0 + 48 + i * row_h
            ry_mid = ry_top + row_h // 2
            if i > 0:
                draw.line([(cx0 + 28, ry_top), (cx1 - 28, ry_top)], fill=(28, 39, 64, 255), width=1)

            cat_txt, cat_bg, cat_fg = cat_styles.get(str(it.category), ("Рынок", _PILL_BG, _INK))
            cw = int(draw.textlength(cat_txt, font=f_cat)) + 16
            bx0 = cx0 + 28
            draw.rounded_rectangle([bx0, ry_mid - 24, bx0 + cw, ry_mid - 2], radius=7, fill=cat_bg)
            draw.text((bx0 + 8, ry_mid - 20), cat_txt, font=f_cat, fill=cat_fg)

            pair_x = bx0 + cw + 10
            max_pair_w = 496 - pair_x
            draw.text((pair_x, ry_mid - 23), _clamp_text(draw, str(it.pair_label), f_lbl, max_pair_w), font=f_lbl, fill=_INK)

            sub_line = f"{_fmt_pct_2(float(it.left_pct))} / {_fmt_pct_2(float(it.right_pct))} · {it.hint}"
            draw.text((bx0, ry_mid + 6), _clamp_text(draw, sub_line, f_hint, 464.0), font=f_hint, fill=_SUBTLE)

            # Subtle horizontal track + diverging bar
            draw.rounded_rectangle([track_x0, ry_mid - 11, track_x1, ry_mid + 11], radius=7, fill=(28, 39, 64, 255))
            gap_v = float(it.gap_pct)
            if abs(gap_v) < 0.005:
                val_col = _MUTED
            else:
                bar_len = max(8, int((abs(gap_v) / max_abs) * half_w))
                if gap_v > 0:
                    draw.rounded_rectangle([zero_x, ry_mid - 11, zero_x + bar_len, ry_mid + 11], radius=6, fill=(52, 211, 153, 255))
                    val_col = (*_GREEN_DARK, 255)
                else:
                    draw.rounded_rectangle([zero_x - bar_len, ry_mid - 11, zero_x, ry_mid + 11], radius=6, fill=(220, 38, 38, 255))
                    val_col = (*_RED_DARK, 255)

            # Re-draw crisp zero tick over bar edge
            draw.line([(zero_x, ry_mid - 13), (zero_x, ry_mid + 13)], fill=(100, 116, 139, 220), width=2)

            v_txt = _fmt_pct_2(gap_v)
            vw = draw.textlength(v_txt, font=f_val)
            draw.text((cx1 - 28 - vw, ry_mid - 11), v_txt, font=f_val, fill=val_col)

    # Bottom 2 KPI cards
    gap = 18
    kw = (w - 80 - gap) // 2
    if all_items:
        top = all_items[0]
        top_v = float(top.gap_pct)
        left_val = _fmt_pct_2(top_v)
        left_sub = f"{top.pair_label} · {top.hint}"
        left_col = _sign_fg(top_v)
    else:
        left_val, left_sub, left_col = "0.00%", "Все контуры в равновесии", _MUTED

    kpis = (
        ("Макс. расхождение", left_val, left_sub, left_col),
        (
            "Разбивка по контурам",
            f"{total_found} {_ru_plural(total_found, 'пара', 'пары', 'пар')}",
            f"Мир: {len(global_items)} · Валюта: {len(fx_items)} · Префы: {len(op_items)}",
            (56, 189, 248, 255) if total_found > 0 else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_breakout_radar_png(
    scan: object,
    *,
    session_label: str = "MOEX",
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech dual-column PNG radar for /breakouts (PDH / PDL)."""
    from PIL import Image, ImageDraw

    above = tuple(getattr(scan, "above_pdh", ()) or ())[:5]
    below = tuple(getattr(scan, "below_pdl", ()) or ())[:5]
    near = tuple(getattr(scan, "near_levels", ()) or ())[:5]
    total_above = int(getattr(scan, "total_above_pdh", 0) or len(above))
    total_below = int(getattr(scan, "total_below_pdl", 0) or len(below))
    total_near = int(getattr(scan, "total_near_levels", 0) or len(near))
    scanned = int(getattr(scan, "scanned_count", 0) or 0)

    def _fmt_p(val: float) -> str:
        if val >= 100:
            return f"{val:,.2f}".replace(",", " ")
        return f"{val:.4f}".rstrip("0").rstrip(".")

    row_h = 58
    n_rows = max(3, len(above), len(below))
    top_y0 = 130
    top_y1 = top_y0 + 62 + n_rows * row_h + 18
    near_y0 = top_y1 + 22
    near_y1 = near_y0 + 148
    w, h = 1080, near_y1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_sec = _load_font(20, bold=True)
    f_cnt = _load_font(15, bold=True)
    f_tkr = _load_font(18, bold=True)
    f_meta = _load_font(13)
    f_val = _load_font(17, bold=True)
    f_chip_tkr = _load_font(17, bold=True)
    f_chip_b = _load_font(12, bold=True)
    f_chip_v = _load_font(18, bold=True)
    f_empty = _load_font(17)

    badge_txt = updated_label or format_session_phase_ru(session_label)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, "Радар пробоев PDH / PDL", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            f"Проверено {scanned} {_ru_plural(scanned, 'инструмент', 'инструмента', 'инструментов')} MOEX · Пробои и подходы < 0.4%",
            f_sub,
            w - 80,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    col_w = 490
    gap = 20
    cols = (
        (40, "Пробой PDH вверх", above, total_above, (52, 211, 153, 255), (14, 52, 46, 255), (*_GREEN_DARK, 255), "PDH"),
        (40 + col_w + gap, "Пробой PDL вниз", below, total_below, (244, 63, 94, 255), (64, 22, 36, 255), (*_RED_DARK, 255), "PDL"),
    )
    max_diff = max([
        0.5,
        *(abs(float(it.diff_pct)) for it in (above + below)),
    ])

    for cx0, c_title, items, total_cnt, bar_col, pill_bg, txt_col, lvl_tag in cols:
        cx1 = cx0 + col_w
        _draw_shadow_card(img, (cx0, top_y0, cx1, top_y1), radius=24)
        d = ImageDraw.Draw(img)
        d.text((cx0 + 24, top_y0 + 18), c_title, font=f_sec, fill=_INK)
        c_txt = str(total_cnt)
        cw = max(32, int(d.textlength(c_txt, font=f_cnt)) + 20)
        c_bg = pill_bg if total_cnt > 0 else _PILL_BG
        c_fg = txt_col if total_cnt > 0 else _MUTED
        d.rounded_rectangle([cx1 - 24 - cw, top_y0 + 17, cx1 - 24, top_y0 + 44], radius=10, fill=c_bg)
        tw_c = d.textlength(c_txt, font=f_cnt)
        d.text((cx1 - 24 - cw + (cw - tw_c) / 2, top_y0 + 22), c_txt, font=f_cnt, fill=c_fg)
        d.line([(cx0 + 24, top_y0 + 56), (cx1 - 24, top_y0 + 56)], fill=(28, 39, 64, 255), width=2)

        if not items:
            msg = "Нет активных пробоев"
            mw = d.textlength(msg, font=f_empty)
            d.text((cx0 + (col_w - mw) / 2, (top_y0 + 56 + top_y1) / 2 - 10), msg, font=f_empty, fill=_MUTED)
            continue

        for i, it in enumerate(items):
            ry = top_y0 + 62 + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(cx0 + 24, ry), (cx1 - 24, ry)], fill=(28, 39, 64, 255), width=1)
            d.text((cx0 + 24, ry_mid - 20), _clamp_text(d, str(it.ticker), f_tkr, 140.0), font=f_tkr, fill=_INK)
            meta = f"{_fmt_p(float(it.last_price))} · {lvl_tag} {_fmt_p(float(it.level_price))}"
            d.text((cx0 + 24, ry_mid + 4), _clamp_text(d, meta, f_meta, 245.0), font=f_meta, fill=_SUBTLE)

            tx0, tx1 = cx0 + 268, cx0 + 378
            d.rounded_rectangle([tx0, ry_mid - 6, tx1, ry_mid + 6], radius=6, fill=(28, 39, 64, 255))
            diff_v = float(it.diff_pct)
            if abs(diff_v) >= 0.005:
                fw = max(6, int((abs(diff_v) / max_diff) * (tx1 - tx0)))
                d.rounded_rectangle([tx0, ry_mid - 6, tx0 + fw, ry_mid + 6], radius=6, fill=bar_col)
                v_col = txt_col
            else:
                v_col = _MUTED

            v_txt = _fmt_pct_2(diff_v)
            vw = d.textlength(v_txt, font=f_val)
            d.text((cx1 - 24 - vw, ry_mid - 10), v_txt, font=f_val, fill=v_col)

    # Bottom full-width near-levels card
    _draw_shadow_card(img, (40, near_y0, 1040, near_y1), radius=24)
    d = ImageDraw.Draw(img)
    d.text((64, near_y0 + 18), "Вплотную к уровню (< 0.4%)", font=f_sec, fill=_INK)
    n_badge = f"{total_near}"
    nw = max(32, int(d.textlength(n_badge, font=f_cnt)) + 20)
    n_bg = (56, 42, 18, 255) if total_near > 0 else _PILL_BG
    n_fg = (252, 211, 77, 255) if total_near > 0 else _MUTED
    d.rounded_rectangle([1016 - nw, near_y0 + 17, 1016, near_y0 + 44], radius=10, fill=n_bg)
    tnw = d.textlength(n_badge, font=f_cnt)
    d.text((1016 - nw + (nw - tnw) / 2, near_y0 + 22), n_badge, font=f_cnt, fill=n_fg)

    if not near:
        msg = "Нет инструментов вплотную к PDH / PDL"
        mw = d.textlength(msg, font=f_empty)
        d.text(((1080 - mw) / 2, near_y0 + 82), msg, font=f_empty, fill=_MUTED)
    else:
        chip_gap = 13
        chip_w = 180  # 5*180 + 4*13 = 952 -> exact flush 64..1016
        chip_y0, chip_y1 = near_y0 + 58, near_y1 - 20
        for i, it in enumerate(near):
            px = 64 + i * (chip_w + chip_gap)
            is_pdh = str(it.level_name).upper() == "PDH"
            bg_c = (22, 33, 56, 255)
            border_c = (38, 52, 76, 255)
            lvl_bg = (14, 52, 46, 255) if is_pdh else (64, 22, 36, 255)
            lvl_fg = (*_GREEN_DARK, 255) if is_pdh else (*_RED_DARK, 255)
            d.rounded_rectangle([px, chip_y0, px + chip_w, chip_y1], radius=14, fill=bg_c, outline=border_c, width=1)
            d.text((px + 14, chip_y0 + 12), _clamp_text(d, str(it.ticker), f_chip_tkr, chip_w - 78), font=f_chip_tkr, fill=_INK)
            lbl_s = str(it.level_name).upper()
            lbw = int(d.textlength(lbl_s, font=f_chip_b)) + 14
            d.rounded_rectangle([px + chip_w - 12 - lbw, chip_y0 + 12, px + chip_w - 12, chip_y0 + 32], radius=7, fill=lvl_bg)
            d.text((px + chip_w - 12 - lbw + 7, chip_y0 + 15), lbl_s, font=f_chip_b, fill=lvl_fg)
            near_v = float(it.diff_pct)
            near_fg = _MUTED if abs(near_v) < 0.005 else (252, 211, 77, 255)
            d.text((px + 14, chip_y0 + 40), _fmt_pct_2(near_v), font=f_chip_v, fill=near_fg)

    return _to_png_bytes(img)


def render_top_tickers_png(
    rows: list | tuple,
    *,
    days: int = 14,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech leaderboard PNG for /toptickers."""
    from PIL import Image, ImageDraw

    ordered = sorted(
        rows or (),
        key=lambda r: (float(r.win_rate_pct), float(r.avg_return_pct), int(r.count)),
        reverse=True,
    )
    items = ordered[:8]
    row_h = 60
    cx0, cy0, cx1 = 40, 130, 1040
    cy1 = max(310, cy0 + 44 + max(1, len(items)) * row_h + 24)
    ky0 = cy1 + 22
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_rank = _load_font(14, bold=True)
    f_lbl = _load_font(18, bold=True)
    f_cnt = _load_font(13)
    f_pct = _load_font(17, bold=True)
    f_avg = _load_font(16, bold=True)
    f_empty = _load_font(20)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or f"{days} дн."
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, "Лучшие тикеры по сигналам", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(draw, f"Период: {days} дн. · Инструментов с ≥3 сигналами: {len(ordered)}", f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    if not items:
        msg = "Недостаточно оценённых сигналов за выбранный период"
        mw = draw.textlength(msg, font=f_empty)
        draw.text(((cx0 + cx1 - mw) / 2, (cy0 + cy1) / 2 - 12), msg, font=f_empty, fill=_MUTED)
    else:
        track_x0, track_x1 = 360, 748
        track_w = track_x1 - track_x0
        x_50 = (track_x0 + track_x1) // 2
        bar_h = 20

        # Pass 1: dividers, rank badges, labels, light tracks
        medal_styles = (
            ("#1", (66, 48, 20, 255), (252, 211, 77, 255)),
            ("#2", (38, 52, 76, 255), (203, 213, 225, 255)),
            ("#3", (72, 42, 20, 255), (154, 52, 18, 255)),
        )
        for i, row in enumerate(items):
            ry_top = cy0 + 44 + i * row_h
            ry_mid = ry_top + row_h // 2
            if i > 0:
                draw.line([(cx0 + 28, ry_top), (cx1 - 28, ry_top)], fill=(28, 39, 64, 255), width=1)
            if i < 3:
                r_txt, r_bg, r_fg = medal_styles[i]
                draw.rounded_rectangle([cx0 + 28, ry_mid - 14, cx0 + 68, ry_mid + 14], radius=9, fill=r_bg)
                rw = draw.textlength(r_txt, font=f_rank)
                draw.text((cx0 + 28 + (40 - rw) / 2, ry_mid - 9), r_txt, font=f_rank, fill=r_fg)
            else:
                r_txt = f"{i + 1}."
                rw = draw.textlength(r_txt, font=f_rank)
                draw.text((cx0 + 48 - rw / 2, ry_mid - 9), r_txt, font=f_rank, fill=_SUBTLE)

            draw.text((cx0 + 82, ry_mid - 20), _clamp_text(draw, str(row.ticker), f_lbl, 220.0), font=f_lbl, fill=_INK)
            sub_txt = f"n={int(row.count)} · лучший {_fmt_pct_2(float(row.best_return_pct))}"
            draw.text((cx0 + 82, ry_mid + 4), _clamp_text(draw, sub_txt, f_cnt, 230.0), font=f_cnt, fill=_SUBTLE)
            draw.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x1, ry_mid + bar_h // 2], radius=8, fill=(28, 39, 64, 255))

        # Dashed 50% vertical line behind solid bars
        for dy in range(cy0 + 32, cy1 - 20, 14):
            draw.line([(x_50, dy), (x_50, min(dy + 7, cy1 - 20))], fill=(148, 163, 184, 185), width=2)
        lw50 = draw.textlength("50%", font=f_cnt)
        draw.text((x_50 - lw50 / 2, cy0 + 11), "50%", font=f_cnt, fill=_SUBTLE)

        # Pass 2: solid fill bars, win%, avg return
        for i, row in enumerate(items):
            ry_mid = cy0 + 44 + i * row_h + row_h // 2
            win = max(0.0, min(100.0, float(row.win_rate_pct)))
            if win >= 50.0:
                col, tcol = (52, 211, 153, 255), (*_GREEN_DARK, 255)
            elif win >= 35.0:
                col, tcol = (251, 191, 36, 255), (252, 211, 77, 255)
            else:
                col, tcol = (244, 63, 94, 255), (*_RED_DARK, 255)
            fw = max(8, int((win / 100.0) * track_w)) if win > 0 else 0
            if fw > 0:
                draw.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x0 + fw, ry_mid + bar_h // 2], radius=8, fill=col)

            w_txt = f"{win:.0f}%"
            draw.text((772, ry_mid - 10), w_txt, font=f_pct, fill=tcol)

            avg_v = float(row.avg_return_pct)
            a_txt = f"ср. {_fmt_pct_2(avg_v)}"
            a_col = _sign_fg(avg_v)
            aw = draw.textlength(a_txt, font=f_avg)
            draw.text((cx1 - 28 - aw, ry_mid - 10), a_txt, font=f_avg, fill=a_col)

    gap = 18
    kw = (w - 80 - gap) // 2
    if ordered:
        top = ordered[0]
        best_avg = max(ordered, key=lambda r: float(r.avg_return_pct))
        kpis = (
            (
                "Лидер по точности",
                f"{top.ticker} · {float(top.win_rate_pct):.0f}%",
                f"n={int(top.count)} · ср. {_fmt_pct_2(float(top.avg_return_pct))} · макс. {_fmt_pct_2(float(top.best_return_pct))}",
                (*_GREEN_DARK, 255) if float(top.win_rate_pct) >= 50.0 else _INK,
            ),
            (
                "Лучший средний доход",
                _fmt_pct_2(float(best_avg.avg_return_pct)),
                f"{best_avg.ticker} · в плюс {float(best_avg.win_rate_pct):.0f}% (n={int(best_avg.count)})",
                _sign_fg(float(best_avg.avg_return_pct)),
            ),
        )
    else:
        kpis = (
            ("Лидер по точности", "—", "Нужно от 3 сигналов на тикер", _MUTED),
            ("Лучший средний доход", "—", "Попробуйте окно 30 дн.", _MUTED),
        )

    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_futures_expiration_png(
    items: list | tuple,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech monthly + quarterly expiration calendar PNG for /exp."""
    from PIL import Image, ImageDraw

    rows = list(items or ())[:6]
    row_h = 84
    cx0, cy0, cx1 = 40, 130, 1040
    cy1 = max(320, cy0 + 28 + max(1, len(rows)) * row_h + 24)
    ky0 = cy1 + 22
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(18)
    f_code = _load_font(20, bold=True)
    f_lbl = _load_font(20, bold=True)
    f_date = _load_font(16)
    f_ex = _load_font(14)
    f_days = _load_font(19, bold=True)
    f_badge = _load_font(11, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(25, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or "MOEX FORTS"
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, "Экспирация фьючерсов FORTS", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            "Ближайшие серии MOEX · месячные (BR/BM, NG) и квартальные (H/M/U/Z)",
            f_sub,
            w - 80,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    max_days = max([90, *(int(it.days_left) for it in rows)]) if rows else 90
    track_x0, track_x1 = 540, 825
    track_w = track_x1 - track_x0

    if rows:
        for i, it in enumerate(rows):
            ry_top = cy0 + 28 + i * row_h
            ry_mid = ry_top + row_h // 2
            if i > 0:
                draw.line([(cx0 + 28, ry_top), (cx1 - 28, ry_top)], fill=(28, 39, 64, 255), width=1)

            is_roll = bool(it.is_rollover_window)
            is_first = (i == 0)
            if is_roll:
                c_bg, c_fg, bar_c = (56, 42, 18, 255), (252, 211, 77, 255), (251, 191, 36, 255)
            elif is_first:
                c_bg, c_fg, bar_c = (18, 42, 68, 255), (56, 189, 248, 255), (56, 189, 248, 255)
            else:
                c_bg, c_fg, bar_c = _PILL_BG, (203, 213, 225, 255), (148, 163, 184, 255)

            badge_code = str(it.quarter_code)
            draw.rounded_rectangle([cx0 + 28, ry_mid - 22, cx0 + 104, ry_mid + 22], radius=14, fill=c_bg)
            cw = draw.textlength(badge_code, font=f_code)
            draw.text((cx0 + 28 + (76 - cw) / 2, ry_mid - 12), badge_code, font=f_code, fill=c_fg)

            m_title = f"{it.month_name_ru} {it.expiration_date.year}"
            draw.text((cx0 + 120, ry_mid - 23), m_title, font=f_lbl, fill=_INK)
            mtw = draw.textlength(m_title, font=f_lbl)
            d_str = it.expiration_date.strftime("%d.%m.%Y")
            draw.text((cx0 + 120 + mtw + 12, ry_mid - 19), d_str, font=f_date, fill=_MUTED)

            ex_str = " · ".join(str(x) for x in (it.examples or ()))
            draw.text((cx0 + 120, ry_mid + 7), _clamp_text(draw, ex_str, f_ex, 390.0), font=f_ex, fill=_SUBTLE)

            # Countdown progress bar (longer = further out)
            draw.rounded_rectangle([track_x0, ry_mid - 9, track_x1, ry_mid + 9], radius=7, fill=(28, 39, 64, 255))
            d_left = max(0, int(it.days_left))
            fw = max(12, int((d_left / max_days) * track_w)) if d_left > 0 else 12
            draw.rounded_rectangle([track_x0, ry_mid - 9, track_x0 + fw, ry_mid + 9], radius=7, fill=bar_c)

            cnt_txt = "Сегодня!" if d_left <= 0 else f"{d_left} {_ru_plural(d_left, 'день', 'дня', 'дней')}"
            tw = draw.textlength(cnt_txt, font=f_days)
            if is_roll:
                draw.text((cx1 - 28 - tw, ry_mid - 22), cnt_txt, font=f_days, fill=(252, 211, 77, 255))
                r_lbl = "ПЕРЕКЛАДКА"
                rw = int(draw.textlength(r_lbl, font=f_badge)) + 16
                draw.rounded_rectangle([cx1 - 28 - rw, ry_mid + 4, cx1 - 28, ry_mid + 24], radius=7, fill=(56, 42, 18, 255))
                draw.text((cx1 - 28 - rw + 8, ry_mid + 8), r_lbl, font=f_badge, fill=(252, 211, 77, 255))
            else:
                draw.text((cx1 - 28 - tw, ry_mid - 11), cnt_txt, font=f_days, fill=(56, 189, 248, 255) if is_first else _INK)
    else:
        empty_msg = "Календарь экспирации обновляется"
        ew = draw.textlength(empty_msg, font=f_sub)
        draw.text(((cx0 + cx1 - ew) / 2, (cy0 + cy1) / 2 - 12), empty_msg, font=f_sub, fill=_MUTED)

    gap = 18
    kw = (w - 80 - gap) // 2
    if rows:
        first = rows[0]
        f_date_s = first.expiration_date.strftime("%d.%m.%Y")
        l_val = f"{first.quarter_code} · {f_date_s}"
        l_sub = (
            "Идёт окно перекладки (≤7 дн.)"
            if first.is_rollover_window
            else f"Осталось {int(first.days_left)} {_ru_plural(int(first.days_left), 'день', 'дня', 'дней')}"
        )
        l_col = (252, 211, 77, 255) if first.is_rollover_window else (56, 189, 248, 255)
    else:
        l_val, l_sub, l_col = "—", "Нет данных", _MUTED

    kpis = (
        ("Ближайшая экспирация", l_val, l_sub, l_col),
        ("Сырьевые контракты", "BR · BM · NG ежемесячно", "BR/BM начало мес. · NG конец мес. · См. /curve", _INK),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 47, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _split_session_status_card(val_txt: str) -> tuple[str, str]:
    clean = (val_txt or "").strip()
    if "(" in clean and clean.endswith(")"):
        main_part, note_part = clean.split("(", 1)
        return main_part.strip(), note_part[:-1].strip()
    for prefix in ("Закрыта до ", "Открыта до "):
        if clean.startswith(prefix):
            head, rest = clean.split(" ", 1)
            return head.strip(), rest.strip()
    return clean, ""


def render_moex_session_png(
    clock: object,
    *,
    current_minute_msk: int | None = None,
) -> bytes:
    """Render clean light fintech 1080x680 24h MOEX/FORTS trading timeline PNG (/session)."""
    from PIL import Image, ImageDraw

    w, h = 1080, 680
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(19)
    f_sec = _load_font(20, bold=True)
    f_tick = _load_font(14)
    f_leg = _load_font(14)
    f_card_lbl = _load_font(16)
    f_card_val = _load_font(20, bold=True)
    f_next_lbl = _load_font(16)
    f_next_val = _load_font(23, bold=True)
    f_tip = _load_font(15)
    f_cd_lbl = _load_font(14)

    is_holiday = bool(getattr(clock, "is_holiday", False))
    is_weekend = bool(getattr(clock, "is_weekend", False))
    cur_min = max(0, min(1440, int(current_minute_msk))) if current_minute_msk is not None else 720

    if is_holiday:
        badge_txt = "ПРАЗДНИК"
        b_bg = (76, 24, 42, 255)
        b_fg = (251, 113, 133, 255)
    elif is_weekend:
        badge_txt = "ВЫХОДНОЙ"
        b_bg = (66, 48, 20, 255)
        b_fg = (252, 211, 77, 255)
    else:
        badge_txt = "БУДНИЙ ДЕНЬ"
        b_bg = (16, 62, 54, 255)
        b_fg = (*_GREEN_DARK, 255)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=b_bg)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=b_fg)
    draw.text(
        (40, 32),
        _clamp_text(draw, "Расписание MOEX / FORTS", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(draw, str(getattr(clock, "now_msk_str", "")), f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    # Top card: 24h visual timeline
    _draw_shadow_card(img, (40, 130, 1040, 316), radius=26)
    draw = ImageDraw.Draw(img)
    hh, mm = divmod(cur_min, 60)
    draw.text((76, 154), "Таймлайн торгов (МСК)", font=f_sec, fill=_INK)
    pin_txt = f"Сейчас · {hh:02d}:{mm:02d}"
    ptw = draw.textlength(pin_txt, font=f_pill)
    draw.rounded_rectangle([1004 - int(ptw) - 24, 152, 1004, 182], radius=11, fill=(18, 42, 68, 255))
    draw.text((1004 - int(ptw) - 12, 158), pin_txt, font=f_pill, fill=(56, 189, 248, 255))

    bx0, bx1 = 76, 1004
    by0, by1 = 202, 238
    bw = bx1 - bx0
    draw.rounded_rectangle([bx0, by0, bx1, by1], radius=12, fill=(28, 39, 64, 255))

    def _mx(m: int) -> int:
        return bx0 + int((m / 1440.0) * bw)

    if is_holiday:
        segments = []
        ticks = ((0, "00:00"), (360, "06:00"), (720, "12:00"), (1080, "18:00"), (1440, "24:00"))
        legend = (
            ((28, 39, 64, 255), "Биржа закрыта — официальный праздник"),
        )
    elif is_weekend:
        segments = [(590, 1140, (245, 158, 11, 255))]
        ticks = ((0, "00:00"), (590, "09:50"), (870, "14:30"), (1140, "19:00"), (1440, "24:00"))
        legend = (
            ((28, 39, 64, 255), "Закрыто"),
            ((245, 158, 11, 255), "Выходная TQBR (±3%, тонкий стакан)"),
        )
    else:
        segments = [
            (410, 600, (96, 165, 250, 255)),    # 06:50-10:00 morning
            (600, 840, (16, 185, 129, 255)),    # 10:00-14:00 main 1
            (840, 848, (245, 158, 11, 255)),    # day clearing (min visible width)
            (848, 1120, (16, 185, 129, 255)),   # 14:05-18:40 main 2
            (1120, 1145, (245, 158, 11, 255)),  # close auction + evening clearing
            (1145, 1430, (99, 102, 241, 255)),  # 19:05-23:50 evening
        ]
        ticks = ((0, "00:00"), (410, "06:50"), (600, "10:00"), (840, "14:00"), (1120, "18:40"), (1430, "23:50"))
        legend = (
            ((96, 165, 250, 255), "Утренняя"),
            ((16, 185, 129, 255), "Основная"),
            ((245, 158, 11, 255), "Клиринг / Аукцион"),
            ((99, 102, 241, 255), "Вечерняя"),
        )

    for m0, m1, col in segments:
        sx0, sx1 = _mx(m0), max(_mx(m0) + 4, _mx(m1))
        draw.rounded_rectangle([sx0, by0, sx1, by1], radius=6, fill=col)

    # Ticks cleanly aligned below bar
    for idx, (tm, tlbl) in enumerate(ticks):
        tx = _mx(tm)
        draw.line([(tx, by1 + 2), (tx, by1 + 8)], fill=(148, 163, 184, 220), width=1)
        tlw = draw.textlength(tlbl, font=f_tick)
        if idx == 0:
            lx = tx
        elif idx == len(ticks) - 1:
            lx = tx - tlw
        else:
            lx = tx - tlw / 2
        draw.text((lx, by1 + 11), tlbl, font=f_tick, fill=_SUBTLE)

    # Live current-time vertical pin
    x_now = _mx(cur_min)
    draw.line([(x_now, by0 - 10), (x_now, by1 + 6)], fill=(56, 189, 248, 255), width=4)
    draw.ellipse([x_now - 8, by0 - 16, x_now + 8, by0], fill=(56, 189, 248, 255), outline=(255, 255, 255, 255), width=2)

    # Legend dots
    lx_cur = 76
    for col, ltxt in legend:
        draw.ellipse([lx_cur, 282, lx_cur + 12, 294], fill=col)
        draw.text((lx_cur + 18, 279), ltxt, font=f_leg, fill=_MUTED)
        lx_cur += int(draw.textlength(ltxt, font=f_leg)) + 44

    # Middle row: 2 status cards (TQBR / FORTS)
    mid_y0, mid_y1 = 338, 472
    gap = 18
    kw = (w - 80 - gap) // 2
    tqbr_s = str(getattr(clock, "tqbr_status", ""))
    forts_s = str(getattr(clock, "forts_status", ""))
    for i, (label, val_txt) in enumerate((("Акции (TQBR)", tqbr_s), ("Фьючерсы (FORTS)", forts_s))):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, mid_y0, kx + kw, mid_y1), radius=24)
        d = ImageDraw.Draw(img)
        is_closed = "Закрыт" in val_txt or "Ночной" in val_txt or "пауза" in val_txt
        is_thin = "Выходная" in val_txt or "Вечерняя" in val_txt
        if is_closed:
            st_lbl, st_bg, st_fg = "ЗАКРЫТА", _PILL_BG, (148, 163, 184, 255)
        elif is_thin:
            st_lbl, st_bg, st_fg = "ТОНКИЙ СТАКАН", (56, 42, 18, 255), (252, 211, 77, 255)
        else:
            st_lbl, st_bg, st_fg = "ОТКРЫТА", (14, 52, 46, 255), (*_GREEN_DARK, 255)
        d.text((kx + 28, mid_y0 + 24), label, font=f_card_lbl, fill=_MUTED)
        sw = int(d.textlength(st_lbl, font=f_pill)) + 22
        d.rounded_rectangle([kx + kw - 24 - sw, mid_y0 + 20, kx + kw - 24, mid_y0 + 48], radius=10, fill=st_bg)
        d.text((kx + kw - 24 - sw + 11, mid_y0 + 25), st_lbl, font=f_pill, fill=st_fg)
        main_part, note_part = _split_session_status_card(val_txt)
        if note_part:
            d.text((kx + 28, mid_y0 + 64), _clamp_text(d, main_part, f_card_val, kw - 56), font=f_card_val, fill=_INK)
            d.text((kx + 28, mid_y0 + 96), _clamp_text(d, note_part, f_tip, kw - 56), font=f_tip, fill=_SUBTLE)
        else:
            d.text((kx + 28, mid_y0 + 70), _clamp_text(d, main_part, f_card_val, kw - 56), font=f_card_val, fill=_INK)

    # Bottom full-width next event + countdown box
    _draw_shadow_card(img, (40, 494, 1040, 648), radius=26)
    d = ImageDraw.Draw(img)
    d.text((68, 520), "Ближайшее событие", font=f_next_lbl, fill=_MUTED)
    d.text((68, 548), _clamp_text(d, str(getattr(clock, "next_event_title", "")), f_next_val, 690.0), font=f_next_val, fill=_INK)
    d.text((68, 594), _clamp_text(d, str(getattr(clock, "liquidity_tip", "")), f_tip, 700.0), font=f_tip, fill=_SUBTLE)

    cd_x0, cd_y0, cd_x1, cd_y1 = 804, 522, 1012, 620
    cd_val = str(getattr(clock, "countdown_str", "") or "").strip() or "—"
    if cd_val == "—":
        cd_bg, cd_lfg, cd_vfg = _PILL_BG, _MUTED, _MUTED
    else:
        cd_bg, cd_lfg, cd_vfg = (18, 42, 68, 255), (59, 130, 246, 255), (56, 189, 248, 255)
    d.rounded_rectangle([cd_x0, cd_y0, cd_x1, cd_y1], radius=18, fill=cd_bg)
    cd_lbl = "До события"
    clw = d.textlength(cd_lbl, font=f_cd_lbl)
    d.text((cd_x0 + (cd_x1 - cd_x0 - clw) / 2, cd_y0 + 16), cd_lbl, font=f_cd_lbl, fill=cd_lfg)
    f_cd_fit = _fit_font(d, cd_val, (cd_x1 - cd_x0) - 24, bold=True, start_size=32, min_size=18)
    cd_txt = _clamp_text(d, cd_val, f_cd_fit, (cd_x1 - cd_x0) - 24)
    cvw = d.textlength(cd_txt, font=f_cd_fit)
    y_off = max(0, (32 - getattr(f_cd_fit, "size", 32)) // 2)
    d.text((cd_x0 + (cd_x1 - cd_x0 - cvw) / 2, cd_y0 + 42 + y_off), cd_txt, font=f_cd_fit, fill=cd_vfg)

    return _to_png_bytes(img)


def render_signal_stats_png(
    rows: list | tuple,
    *,
    days: int = 7,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech delivered-signal performance PNG for /stats."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru

    items = list(rows or ())[:8]
    total_n = sum(int(r.count) for r in rows or ())
    total_pos = sum(int(r.positive_count) for r in rows or ())
    overall_wr = (total_pos / total_n) * 100.0 if total_n > 0 else 0.0
    cum_pct = sum(float(r.avg_return_pct) * int(r.count) for r in rows or ())

    row_h = 68
    cx0, cy0, cx1 = 40, 130, 1040
    strip_h = 74
    cy1 = max(340, cy0 + strip_h + 18 + max(1, len(items)) * row_h + 24)
    ky0 = cy1 + 22
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_sum_lbl = _load_font(14)
    f_sum_val = _load_font(22, bold=True)
    f_lbl = _load_font(18, bold=True)
    f_cnt = _load_font(13)
    f_pct = _load_font(17, bold=True)
    f_avg = _load_font(16, bold=True)
    f_empty = _load_font(20)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(25, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or f"{days} дн."
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, "Статистика сигналов канала", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(draw, f"Доставленные в Telegram · Окно {days} дн. · Оценено: {total_n}", f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    # Top inline summary strip inside card
    if total_n == 0:
        sum_metrics = (
            ("Оценено сигналов", "0", _MUTED),
            ("В плюс", "—", _MUTED),
            ("Сумма доходности", "—", _MUTED),
        )
    else:
        sum_metrics = (
            ("Оценено сигналов", str(total_n), _INK),
            ("В плюс", f"{overall_wr:.0f}% ({total_pos}/{total_n})", (*_GREEN_DARK, 255) if overall_wr >= 50.0 else _INK),
            ("Сумма доходности", _fmt_pct_2(cum_pct), _sign_fg(cum_pct)),
        )
    sw_col = (cx1 - cx0 - 56) // 3
    for idx, (ml, mv, mc) in enumerate(sum_metrics):
        mx = cx0 + 28 + idx * sw_col
        draw.text((mx, cy0 + 18), ml, font=f_sum_lbl, fill=_SUBTLE)
        draw.text((mx, cy0 + 38), mv, font=f_sum_val, fill=mc)
        if idx > 0:
            draw.line([(mx - 18, cy0 + 20), (mx - 18, cy0 + 66)], fill=(38, 52, 76, 255), width=1)
    div_y = cy0 + strip_h + 6
    draw.line([(cx0 + 28, div_y), (cx1 - 28, div_y)], fill=(38, 52, 76, 255), width=2)

    if not items:
        msg = "Оценённых доставленных сигналов за период пока нет"
        mw = draw.textlength(msg, font=f_empty)
        draw.text(((cx0 + cx1 - mw) / 2, (div_y + cy1) / 2 - 12), msg, font=f_empty, fill=_MUTED)
    else:
        track_x0, track_x1 = 468, 756
        track_w = track_x1 - track_x0
        x_50 = (track_x0 + track_x1) // 2
        bar_h = 22
        body_y0 = div_y + 22

        # Dashed 50% vertical line behind solid bars
        for dy in range(body_y0 - 4, cy1 - 18, 14):
            draw.line([(x_50, dy), (x_50, min(dy + 7, cy1 - 18))], fill=(148, 163, 184, 180), width=2)
        lw50 = draw.textlength("50%", font=f_cnt)
        draw.text((x_50 - lw50 / 2, div_y + 4), "50%", font=f_cnt, fill=_SUBTLE)

        for i, row in enumerate(items):
            ry_top = body_y0 + i * row_h
            ry_mid = ry_top + row_h // 2
            if i > 0:
                draw.line([(cx0 + 28, ry_top), (cx1 - 28, ry_top)], fill=(28, 39, 64, 255), width=1)

            lbl_ru = signal_type_label_ru(str(row.signal_type))
            draw.text((cx0 + 28, ry_mid - 21), _clamp_text(draw, lbl_ru, f_lbl, 386.0), font=f_lbl, fill=_INK)
            sub_txt = (
                f"n={int(row.count)} · в плюс {int(row.positive_count)}/{int(row.count)} · "
                f"лучший: {row.best_ticker} {_fmt_pct_2(float(row.best_return_pct))}"
            )
            draw.text((cx0 + 28, ry_mid + 5), _clamp_text(draw, sub_txt, f_cnt, 386.0), font=f_cnt, fill=_SUBTLE)

            draw.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x1, ry_mid + bar_h // 2], radius=8, fill=(28, 39, 64, 255))
            win = max(0.0, min(100.0, float(row.win_rate_pct)))
            if win >= 50.0:
                col, tcol = (52, 211, 153, 255), (*_GREEN_DARK, 255)
            elif win >= 35.0:
                col, tcol = (251, 191, 36, 255), (252, 211, 77, 255)
            else:
                col, tcol = (244, 63, 94, 255), (*_RED_DARK, 255)
            fw = max(8, int((win / 100.0) * track_w)) if win > 0 else 0
            if fw > 0:
                draw.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x0 + fw, ry_mid + bar_h // 2], radius=8, fill=col)

            draw.text((776, ry_mid - 10), f"{win:.0f}%", font=f_pct, fill=tcol)
            avg_v = float(row.avg_return_pct)
            a_txt = f"ср. {_fmt_pct_2(avg_v)}"
            a_col = _sign_fg(avg_v)
            aw = draw.textlength(a_txt, font=f_avg)
            draw.text((cx1 - 28 - aw, ry_mid - 10), a_txt, font=f_avg, fill=a_col)

    gap = 18
    kw = (w - 80 - gap) // 2
    if rows:
        top = max(rows, key=lambda r: float(r.avg_return_pct) * int(r.count))
        top_total = float(top.avg_return_pct) * int(top.count)
        best_tr = max(rows, key=lambda r: float(r.best_return_pct))
        kpis = (
            (
                "Лучший тип сигнала",
                _fmt_pct_2(top_total),
                f"{signal_type_label_ru(str(top.signal_type))} · в плюс {float(top.win_rate_pct):.0f}% (n={int(top.count)})",
                _sign_fg(top_total),
            ),
            (
                "Топ-сделка периода",
                f"{best_tr.best_ticker} · {_fmt_pct_2(float(best_tr.best_return_pct))}",
                f"{signal_type_label_ru(str(best_tr.signal_type))}",
                _sign_fg(float(best_tr.best_return_pct)),
            ),
        )
    else:
        kpis = (
            ("Лучший тип сигнала", "—", "Попробуйте окно 30 дн.", _MUTED),
            ("Топ-сделка периода", "—", "Нет оценённых доставок", _MUTED),
        )

    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 47, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_cbr_benchmark_png(
    res: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech CBR key-rate & LQDT/TMON benchmark PNG (/cbr)."""
    from PIL import Image, ImageDraw

    bars: list[tuple[str, str, float, tuple[int, int, int, int]]] = [
        ("Ключевая ставка ЦБ РФ", "Официальный ориентир рынка РФ", float(res.key_rate_pct), (56, 189, 248, 255)),
        ("LQDT / TMON (до НДФЛ)", "Фонд денежного рынка", float(res.mmf_gross_pct), (14, 165, 233, 255)),
        ("LQDT / TMON (после 13%)", f"{float(res.mmf_net_monthly_pct):.2f}% в месяц чистыми", float(res.mmf_net_annual_pct), (52, 211, 153, 255)),
        ("Порог акций (+5% премия)", f"{float(res.equity_hurdle_monthly_pct):.2f}% в месяц", float(res.equity_hurdle_annual_pct), (251, 191, 36, 255)),
    ]
    target_net = getattr(res, "target_net_pct", None)
    target_gross = getattr(res, "target_yield_pct", None)
    alpha = getattr(res, "alpha_vs_mmf_pct", None)
    if target_net is not None and target_gross is not None and alpha is not None:
        a_v_bar = float(alpha)
        if abs(a_v_bar) < 0.005:
            a_col = _MUTED
        elif a_v_bar > 0:
            a_col = (52, 211, 153, 255)
        else:
            a_col = (244, 63, 94, 255)
        bars.append((
            "Ваша идея (после 13%)",
            f"До НДФЛ {float(target_gross):.2f}% · Альфа {_fmt_pp_2(a_v_bar)}",
            float(target_net),
            a_col,
        ))

    row_h = 68
    cx0, cy0, cx1 = 40, 130, 1040
    cy1 = cy0 + 28 + len(bars) * row_h + 24
    ky0 = cy1 + 22
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_sub = _load_font(19)
    f_lbl = _load_font(18, bold=True)
    f_note = _load_font(13)
    f_val = _load_font(19, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or f"КС {float(res.key_rate_pct):.1f}%"
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 44), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, "Ориентир КС ЦБ РФ и LQDT", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            f"Ключевая ставка {float(res.key_rate_pct):.2f}% · Сравнение доходности кэша и порога акций",
            f_sub,
            w - 80,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (cx0, cy0, cx1, cy1), radius=26)
    draw = ImageDraw.Draw(img)

    max_v = max([25.0, *(abs(v) * 1.12 for _, _, v, _ in bars)])
    track_x0, track_x1 = 420, 850
    track_w = track_x1 - track_x0
    bar_h = 24

    for i, (lbl, note, val, col) in enumerate(bars):
        ry_top = cy0 + 28 + i * row_h
        ry_mid = ry_top + row_h // 2
        if i > 0:
            draw.line([(cx0 + 28, ry_top), (cx1 - 28, ry_top)], fill=(28, 39, 64, 255), width=1)
        draw.text((cx0 + 30, ry_mid - 21), _clamp_text(draw, lbl, f_lbl, 340.0), font=f_lbl, fill=_INK)
        draw.text((cx0 + 30, ry_mid + 5), _clamp_text(draw, note, f_note, 340.0), font=f_note, fill=_SUBTLE)

        draw.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x1, ry_mid + bar_h // 2], radius=8, fill=(28, 39, 64, 255))
        fw = max(10, int((max(0.0, val) / max_v) * track_w)) if val > 0 else 0
        if fw > 0:
            draw.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x0 + fw, ry_mid + bar_h // 2], radius=8, fill=col)

        v_txt = f"{val:.2f}%"
        vw = draw.textlength(v_txt, font=f_val)
        draw.text((cx1 - 28 - vw, ry_mid - 11), v_txt, font=f_val, fill=col)

    gap = 18
    kw = (w - 80 - gap) // 2
    monthly_s = f"~{float(res.monthly_rub_per_1m):,.0f} ₽/мес.".replace(",", " ")
    daily_s = f"~{float(res.daily_rub_per_1m):,.0f} ₽/день после НДФЛ 13%".replace(",", " ")
    if alpha is not None:
        a_v = float(alpha)
        if a_v >= 0.005:
            a_sub, a_fg = "Идея обгоняет безрисковый кэш", (*_GREEN_DARK, 255)
        elif a_v <= -0.005:
            a_sub, a_fg = "Уступает фонду ликвидности", (*_RED_DARK, 255)
        else:
            a_sub, a_fg = "Вровень с фондом ликвидности", _MUTED
        right_kpi = (
            "Альфа идеи к LQDT",
            _fmt_pp_2(a_v),
            a_sub,
            a_fg,
        )
    else:
        right_kpi = (
            "Порог входа в акции",
            f"{float(res.equity_hurdle_annual_pct):.2f}% / год",
            f"~{float(res.equity_hurdle_monthly_pct):.2f}%/мес. · /cbr {float(res.key_rate_pct):g} 24 для сравнения",
            (252, 211, 77, 255),
        )

    lqdt_col = (*_GREEN_DARK, 255) if float(res.monthly_rub_per_1m) > 0 else _MUTED
    kpis = (("На 1 000 000 ₽ в LQDT", monthly_s, daily_s, lqdt_col), right_kpi)
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _pivot_zone_pill_style(
    last_p: float,
    *,
    s1: float,
    pivot: float,
    r1: float,
    dist_p: float,
) -> tuple[tuple[int, int, int, int], tuple[int, int, int, int]]:
    """Harmonize /pivot top zone badge colors with the S2-R2 strip bands."""
    if abs(dist_p) < 0.005:
        return _PILL_BG, (203, 213, 225, 255)
    if last_p >= r1:
        return (64, 22, 36, 255), (*_RED_DARK, 255)
    if last_p >= pivot:
        return (56, 42, 18, 255), (252, 211, 77, 255)
    if last_p >= s1:
        return (14, 52, 46, 255), (*_GREEN_DARK, 255)
    return (14, 50, 52, 255), (45, 212, 191, 255)


def render_pivot_levels_png(
    res: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech Pivot Points ladder & position-in-channel PNG (/pivot)."""
    from PIL import Image, ImageDraw

    def _fmt_p(val: float) -> str:
        if abs(val) >= 10:
            return f"{val:,.2f}".replace(",", " ")
        trimmed = f"{val:.4f}".rstrip("0").rstrip(".")
        return trimmed if "." in trimmed else f"{val:.2f}"

    ticker = str(res.ticker)
    last_p = float(res.last_price)
    pdh, pdl, pclose = float(res.pdh), float(res.pdl), float(res.prev_close)
    pivot, r1, r2, s1, s2 = float(res.pivot), float(res.r1), float(res.r2), float(res.s1), float(res.s2)
    zone_ru = str(res.zone_label_ru)
    dist_p = float(res.dist_to_pivot_pct)

    w, h = 1080, 794
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(19)
    f_sec = _load_font(20, bold=True)
    f_tick = _load_font(13, bold=True)
    f_code = _load_font(15, bold=True)
    f_lbl = _load_font(18, bold=True)
    f_px = _load_font(19, bold=True)
    f_pct = _load_font(18, bold=True)
    f_axis = _load_font(12)
    f_kpi_lbl = _load_font(18)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or "MOEX"
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, f"Уровни Пивот · {ticker}", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            f"Текущая цена: {_fmt_p(last_p)} · База: PDH {_fmt_p(pdh)} / PDL {_fmt_p(pdl)}",
            f_sub,
            w - 80,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    # Top card: visual S2 — R2 horizontal zone strip
    _draw_shadow_card(img, (40, 130, 1040, 266), radius=24)
    d = ImageDraw.Draw(img)
    sec_title = "Положение цены в канале S2 — R2"
    d.text((76, 152), sec_title, font=f_sec, fill=_INK)
    max_zone_w = max(120.0, 1004 - 76 - d.textlength(sec_title, font=f_sec) - 36)
    zone_short = _clamp_text(d, zone_ru.split("(", maxsplit=1)[0].strip(), f_pill, max_zone_w)
    z_bg, z_col = _pivot_zone_pill_style(last_p, s1=s1, pivot=pivot, r1=r1, dist_p=dist_p)
    zw = int(d.textlength(zone_short, font=f_pill)) + 22
    d.rounded_rectangle([1004 - zw, 148, 1004, 178], radius=10, fill=z_bg)
    d.text((1004 - zw + 11, 153), zone_short, font=f_pill, fill=z_col)

    bx0, bx1, by0, by1 = 76, 1004, 200, 224
    lo = min(s2, last_p)
    hi = max(r2, last_p)
    span = max(1e-6, hi - lo)

    def _px_x(val: float) -> int:
        return bx0 + int(((val - lo) / span) * (bx1 - bx0))

    # Colored zone bands matching the 5 ladder rows below (S2 teal -> S1 green -> R1 amber -> R2 red)
    band_stops = [
        (s2, s1, (14, 54, 56, 255)),
        (s1, pivot, (16, 62, 54, 255)),
        (pivot, r1, (66, 48, 20, 255)),
        (r1, r2, (76, 24, 42, 255)),
    ]
    d.rounded_rectangle([bx0, by0, bx1, by1], radius=10, fill=(28, 39, 64, 255))
    for v0, v1, col in band_stops:
        sx0, sx1 = _px_x(v0), _px_x(v1)
        if sx1 > sx0:
            d.rounded_rectangle([sx0, by0, sx1, by1], radius=6, fill=col)

    for tag, lv, tc in (
        ("S2", s2, (45, 212, 191, 255)),
        ("S1", s1, (*_GREEN_DARK, 255)),
        ("P", pivot, (56, 189, 248, 255)),
        ("R1", r1, (252, 211, 77, 255)),
        ("R2", r2, (*_RED_DARK, 255)),
    ):
        tx = _px_x(lv)
        d.line([(tx, by0 - 2), (tx, by1 + 6)], fill=(148, 163, 184, 220), width=2)
        tlw = d.textlength(tag, font=f_tick)
        lx = max(bx0, min(bx1 - tlw, tx - tlw / 2))
        d.text((lx, by1 + 10), tag, font=f_tick, fill=tc)

    # Current price pin
    x_now = _px_x(last_p)
    d.line([(x_now, by0 - 8), (x_now, by1 + 4)], fill=(56, 189, 248, 255), width=4)
    d.ellipse([x_now - 8, by0 - 15, x_now + 8, by0 + 1], fill=(56, 189, 248, 255), outline=(255, 255, 255, 255), width=2)

    # Main 5-row price ladder card
    cy0, cy1 = 288, 628
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    ladder = [
        ("R2", "Сопротивление 2", r2, (64, 22, 36, 255), (*_RED_DARK, 255), (244, 63, 94, 255)),
        ("R1", "Сопротивление 1", r1, (56, 42, 18, 255), (252, 211, 77, 255), (251, 191, 36, 255)),
        ("P", "Точка баланса (Pivot)", pivot, (18, 42, 68, 255), (56, 189, 248, 255), (56, 189, 248, 255)),
        ("S1", "Поддержка 1", s1, (14, 52, 46, 255), (*_GREEN_DARK, 255), (52, 211, 153, 255)),
        ("S2", "Поддержка 2", s2, (14, 50, 52, 255), (45, 212, 191, 255), (13, 148, 136, 255)),
    ]
    dists = [((lv - last_p) / last_p) * 100.0 if last_p > 0 else 0.0 for _, _, lv, *_ in ladder]
    max_abs = max([0.5, *(abs(dv) for dv in dists)])
    track_x0, track_x1 = 608, 868
    zero_x = (track_x0 + track_x1) // 2
    half_w = (track_x1 - track_x0) // 2 - 6
    row_h = 62

    # Dashed 0% guide behind bars
    for dy in range(cy0 + 26, cy1 - 14, 14):
        d.line([(zero_x, dy), (zero_x, min(dy + 7, cy1 - 14))], fill=(148, 163, 184, 180), width=2)
    z_w = d.textlength("0%", font=f_axis)
    d.text((zero_x - z_w / 2, cy0 + 8), "0%", font=f_axis, fill=_SUBTLE)

    for i, ((code, lbl, lv, bg_c, fg_c, bar_c), dv) in enumerate(zip(ladder, dists, strict=True)):
        ry_top = cy0 + 22 + i * row_h
        ry_mid = ry_top + row_h // 2
        if i > 0:
            d.line([(68, ry_top), (1012, ry_top)], fill=(28, 39, 64, 255), width=1)
        d.rounded_rectangle([68, ry_mid - 16, 120, ry_mid + 16], radius=10, fill=bg_c)
        cw = d.textlength(code, font=f_code)
        d.text((68 + (52 - cw) / 2, ry_mid - 9), code, font=f_code, fill=fg_c)

        d.text((138, ry_mid - 10), lbl, font=f_lbl, fill=_INK)
        px_s = _fmt_p(lv)
        pw_s = d.textlength(px_s, font=f_px)
        d.text((582 - pw_s, ry_mid - 11), px_s, font=f_px, fill=_INK)

        d.rounded_rectangle([track_x0, ry_mid - 9, track_x1, ry_mid + 9], radius=6, fill=(28, 39, 64, 255))
        if abs(dv) >= 0.005:
            bar_len = max(6, int((abs(dv) / max_abs) * half_w))
            if dv > 0:
                d.rounded_rectangle([zero_x, ry_mid - 9, zero_x + bar_len, ry_mid + 9], radius=5, fill=bar_c)
            else:
                d.rounded_rectangle([zero_x - bar_len, ry_mid - 9, zero_x, ry_mid + 9], radius=5, fill=bar_c)
        d.line([(zero_x, ry_mid - 12), (zero_x, ry_mid + 12)], fill=(100, 116, 139, 220), width=2)

        v_txt = _fmt_pct_2(dv)
        vw = d.textlength(v_txt, font=f_pct)
        v_col = _sign_fg(dv)
        d.text((1012 - vw, ry_mid - 10), v_txt, font=f_pct, fill=v_col)

    # Bottom 2 KPI cards
    ky0, ky1 = 650, 764
    gap = 18
    kw = (w - 80 - gap) // 2
    if "(" in zone_ru and zone_ru.endswith(")"):
        z_main, z_note = zone_ru.split("(", 1)
        z_main, z_note = z_main.strip(), z_note[:-1].strip().capitalize()
    else:
        z_main, z_note = zone_ru, f"Цена {_fmt_p(last_p)}"

    kpis = (
        ("Текущая зона", z_main, z_note, _INK),
        (
            "Отклонение от Pivot",
            _fmt_pct_2(dist_p),
            f"Pivot: {_fmt_p(pivot)} · Закрытие пред. сессии: {_fmt_p(pclose)}",
            _sign_fg(dist_p),
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        f_kv = _fit_font(d, kval, kw - 48, bold=True, start_size=22, min_size=16)
        y_off = max(0, (22 - getattr(f_kv, "size", 22)) // 2)
        d.text((kx + 24, ky0 + 48 + y_off), _clamp_text(d, kval, f_kv, kw - 48), font=f_kv, fill=vcol)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_atr_plan_png(
    plan: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech dual-column ATR stop & 2R/3R target planner PNG (/atr)."""
    from PIL import Image, ImageDraw

    def _fmt_p(val: float) -> str:
        if abs(val) >= 100:
            return f"{val:,.2f}".replace(",", " ")
        if abs(val) >= 1.0:
            return f"{val:.2f}"
        return f"{val:.4f}".rstrip("0").rstrip(".")

    ticker = str(plan.ticker)
    last_p = float(plan.last_price)
    atr_abs = float(plan.atr_abs)
    atr_pct = float(plan.atr_pct)
    mult = float(plan.multiplier)
    stop_abs = float(plan.stop_distance_abs)
    stop_pct = float(plan.stop_distance_pct)
    vol_ru = str(plan.volatility_bucket_ru)
    src_note = str(plan.source_note)

    w, h = 1080, 710
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(15, bold=True)
    f_sub = _load_font(19)
    f_sec = _load_font(20, bold=True)
    f_rul = _load_font(12, bold=True)
    f_lbl = _load_font(17)
    f_px = _load_font(20, bold=True)
    f_pct = _load_font(15, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or f"ATR {atr_pct:.2f}%"
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 47), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, f"ATR-план стопа · {ticker}", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(draw, f"Цена: {_fmt_p(last_p)} · Множитель {mult:g}× ATR · {src_note}", f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    col_w, gap = 490, 20
    top_y0, top_y1 = 130, 542
    has_stop = stop_pct >= 0.005
    stop_red = (*_RED_DARK, 255) if has_stop else _MUTED
    t1_grn = (*_GREEN_DARK, 255) if has_stop else _MUTED
    t2_grn = (4, 120, 87, 255) if has_stop else _MUTED
    plans = [
        (
            40,
            "ПЛАН ДЛЯ ЛОНГА",
            "ЛОНГ",
            (14, 52, 46, 255),
            (*_GREEN_DARK, 255),
            [
                ("Вход (текущая)", last_p, "0.00%", _MUTED),
                ("Стоп-лосс (-1R)", float(plan.long_stop), _fmt_pct_2(-stop_pct), stop_red),
                ("Цель 1 (+2R)", float(plan.long_t1_2r), _fmt_pct_2(2.0 * stop_pct), t1_grn),
                ("Цель 2 (+3R)", float(plan.long_t2_3r), _fmt_pct_2(3.0 * stop_pct), t2_grn),
            ],
        ),
        (
            40 + col_w + gap,
            "ПЛАН ДЛЯ ШОРТА",
            "ШОРТ",
            (64, 22, 36, 255),
            (*_RED_DARK, 255),
            [
                ("Вход (текущая)", last_p, "0.00%", _MUTED),
                ("Стоп-лосс (-1R)", float(plan.short_stop), _fmt_pct_2(stop_pct), stop_red),
                ("Цель 1 (+2R)", float(plan.short_t1_2r), _fmt_pct_2(-2.0 * stop_pct), t1_grn),
                ("Цель 2 (+3R)", float(plan.short_t2_3r), _fmt_pct_2(-3.0 * stop_pct), t2_grn),
            ],
        ),
    ]

    for cx0, c_title, pill_txt, pill_bg, pill_fg, rows in plans:
        cx1 = cx0 + col_w
        _draw_shadow_card(img, (cx0, top_y0, cx1, top_y1), radius=24)
        d = ImageDraw.Draw(img)
        d.text((cx0 + 24, top_y0 + 20), c_title, font=f_sec, fill=_INK)
        sw = int(d.textlength(pill_txt, font=f_pill)) + 22
        d.rounded_rectangle([cx1 - 24 - sw, top_y0 + 18, cx1 - 24, top_y0 + 46], radius=10, fill=pill_bg)
        d.text((cx1 - 24 - sw + 11, top_y0 + 23), pill_txt, font=f_pill, fill=pill_fg)

        # Visual proportional R-multiple ruler (1R : 2R : 1R -> total 4R across 442px)
        rx0, rx1, ry0, ry1 = cx0 + 24, cx1 - 24, top_y0 + 72, top_y0 + 102
        rw = rx1 - rx0
        seg1 = rx0 + rw // 4          # -1R -> Entry
        seg2 = seg1 + (rw * 2) // 4   # Entry -> +2R
        d.rounded_rectangle([rx0, ry0, seg1 - 2, ry1], radius=7, fill=(92, 28, 48, 255))
        d.rounded_rectangle([seg1 + 2, ry0, seg2 - 2, ry1], radius=7, fill=(20, 83, 68, 255))
        d.rounded_rectangle([seg2 + 2, ry0, rx1, ry1], radius=7, fill=(52, 211, 153, 255))
        d.line([(seg1, ry0 - 5), (seg1, ry1 + 5)], fill=(56, 189, 248, 255), width=3)
        for lbl_r, x_c, col_r in (
            ("-1R Стоп", (rx0 + seg1) / 2, (*_RED_DARK, 255)),
            ("+2R Цель 1", (seg1 + seg2) / 2, (*_GREEN_DARK, 255)),
            ("+3R", (seg2 + rx1) / 2, (52, 211, 153, 255)),
        ):
            tw_r = d.textlength(lbl_r, font=f_rul)
            d.text((x_c - tw_r / 2, ry0 + 8), lbl_r, font=f_rul, fill=col_r)

        d.line([(cx0 + 24, top_y0 + 124), (cx1 - 24, top_y0 + 124)], fill=(38, 52, 76, 255), width=2)

        row_h = 68
        for i, (r_lbl, r_px, r_pct, r_col) in enumerate(rows):
            ry = top_y0 + 132 + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(cx0 + 24, ry), (cx1 - 24, ry)], fill=(28, 39, 64, 255), width=1)
            d.ellipse([cx0 + 24, ry_mid - 5, cx0 + 34, ry_mid + 5], fill=r_col)
            d.text((cx0 + 46, ry_mid - 10), r_lbl, font=f_lbl, fill=_MUTED)

            px_s = _fmt_p(r_px)
            pw_s = d.textlength(px_s, font=f_px)
            d.text((cx1 - 24 - pw_s, ry_mid - 19), px_s, font=f_px, fill=_INK)
            pcw = d.textlength(r_pct, font=f_pct)
            d.text((cx1 - 24 - pcw, ry_mid + 6), r_pct, font=f_pct, fill=r_col)

    ky0, ky1 = 564, 678
    kw = (w - 80 - gap) // 2
    kpis = (
        ("ATR и волатильность", f"{_fmt_p(atr_abs)} ({atr_pct:.2f}%)", vol_ru, _INK if atr_abs > 0 else _MUTED),
        (
            f"Дистанция стопа ({mult:g}×)",
            f"{_fmt_p(stop_abs)} ({stop_pct:.2f}%)",
            "Соотношение риск / прибыль: 1:2 и 1:3",
            (56, 189, 248, 255) if stop_abs > 0 else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        f_kv = _fit_font(d, kval, kw - 48, bold=True, start_size=25, min_size=16)
        y_off = max(0, (25 - getattr(f_kv, "size", 25)) // 2)
        d.text((kx + 24, ky0 + 47 + y_off), _clamp_text(d, kval, f_kv, kw - 48), font=f_kv, fill=vcol)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _side_header_pill(
    *,
    is_long: bool,
) -> tuple[tuple[int, int, int, int], tuple[int, int, int, int]]:
    """Return high-contrast -100 header pill (bg, fg) for LONG/SHORT badges on #F2F5F9 canvas."""
    if is_long:
        return (16, 62, 54, 255), (*_GREEN_DARK, 255)
    return (76, 24, 42, 255), (*_RED_DARK, 255)


def render_rr_card_png(
    res: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech Risk:Reward & EV ladder PNG card (/rr)."""
    from PIL import Image, ImageDraw

    def _fmt_p(val: float) -> str:
        if abs(val) >= 10:
            return f"{val:,.2f}".replace(",", " ")
        trimmed = f"{val:.4f}".rstrip("0").rstrip(".")
        return trimmed if "." in trimmed else f"{val:.2f}"

    label = str(getattr(res, "label", "") or "")
    direction = str(getattr(res, "direction", "long") or "long")
    is_long = (direction == "long")
    entry = float(res.entry)
    stop = float(res.stop)
    target = float(res.target)
    risk_abs = float(res.risk_abs)
    reward_abs = float(res.reward_abs)
    risk_pct = float(res.risk_pct)
    reward_pct = float(res.reward_pct)
    rr_ratio = float(res.rr_ratio)
    be_wr = float(res.breakeven_win_rate_pct)
    ev40, ev50, ev60 = float(res.ev_at_40_r), float(res.ev_at_50_r), float(res.ev_at_60_r)
    quality = str(res.quality_label)

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(20, bold=True)
    f_sec_sub = _load_font(14)
    f_bar = _load_font(14, bold=True)
    f_tick = _load_font(14)
    f_lbl = _load_font(18, bold=True)
    f_val = _load_font(19, bold=True)
    f_axis = _load_font(12)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(27, bold=True)
    f_kpi_sub = _load_font(15)

    title_txt = f"Риск / Прибыль · {label}" if label else "Расчёт Риск / Прибыль (R:R)"
    badge_txt = "ЛОНГ" if is_long else "ШОРТ"
    b_bg, b_fg = _side_header_pill(is_long=is_long)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=b_bg)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=b_fg)
    draw.text(
        (40, 32),
        _clamp_text(draw, title_txt, f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    stop_delta_s = _fmt_pct_2(-risk_pct if is_long else risk_pct)
    tgt_delta_s = _fmt_pct_2(reward_pct if is_long else -reward_pct)
    sub_txt = (
        f"Вход {_fmt_p(entry)} · Стоп {_fmt_p(stop)} ({stop_delta_s}) · "
        f"Цель {_fmt_p(target)} ({tgt_delta_s})"
    )
    draw.text(
        (40, 86),
        _clamp_text(draw, _with_updated_label(sub_txt, updated_label), f_sub, w - 80),
        font=f_sub,
        fill=_MUTED,
    )

    # Top card: proportional Risk vs Reward bar
    _draw_shadow_card(img, (40, 130, 1040, 276), radius=24)
    d = ImageDraw.Draw(img)
    sec_title = "Пропорция сделки"
    d.text((76, 152), sec_title, font=f_sec, fill=_INK)
    max_q_w = max(120.0, 1004 - 76 - d.textlength(sec_title, font=f_sec) - 36)
    q_short = _clamp_text(d, quality.split("(", maxsplit=1)[0].strip(), f_pill, max_q_w)
    q_col = (*_GREEN_DARK, 255) if rr_ratio >= 2.0 else ((56, 189, 248, 255) if rr_ratio >= 1.5 else (*_RED_DARK, 255))
    q_bg = (14, 52, 46, 255) if rr_ratio >= 2.0 else ((18, 42, 68, 255) if rr_ratio >= 1.5 else (64, 22, 36, 255))
    qw = int(d.textlength(q_short, font=f_pill)) + 22
    d.rounded_rectangle([1004 - qw, 148, 1004, 178], radius=10, fill=q_bg)
    d.text((1004 - qw + 11, 153), q_short, font=f_pill, fill=q_col)

    bx0, bx1, by0, by1 = 76, 1004, 196, 232
    total_w = bx1 - bx0
    risk_frac = max(0.18, min(0.72, 1.0 / (1.0 + rr_ratio)))
    x_entry = bx0 + int(total_w * risk_frac)

    d.rounded_rectangle([bx0, by0, x_entry - 3, by1], radius=9, fill=(92, 28, 48, 255))
    d.rounded_rectangle([x_entry + 3, by0, bx1, by1], radius=9, fill=(20, 83, 68, 255))
    d.line([(x_entry, by0 - 6), (x_entry, by1 + 6)], fill=(56, 189, 248, 255), width=4)

    r_lbl = f"-1R Риск ({_fmt_pct_2(-risk_pct)})"
    rw_l = d.textlength(r_lbl, font=f_bar)
    if rw_l < (x_entry - bx0 - 12):
        d.text(((bx0 + x_entry - rw_l) / 2, by0 + 10), r_lbl, font=f_bar, fill=(*_RED_DARK, 255))
    else:
        r_short = "-1R"
        rws = d.textlength(r_short, font=f_bar)
        d.text(((bx0 + x_entry - rws) / 2, by0 + 10), r_short, font=f_bar, fill=(*_RED_DARK, 255))

    p_lbl = f"+{rr_ratio:.2f}R Цель ({_fmt_pct_2(reward_pct)})"
    pw_l = d.textlength(p_lbl, font=f_bar)
    if pw_l < (bx1 - x_entry - 12):
        d.text(((x_entry + bx1 - pw_l) / 2, by0 + 10), p_lbl, font=f_bar, fill=(52, 211, 153, 255))
    else:
        p_short = f"+{rr_ratio:.2f}R"
        pws = d.textlength(p_short, font=f_bar)
        d.text(((x_entry + bx1 - pws) / 2, by0 + 10), p_short, font=f_bar, fill=(52, 211, 153, 255))

    stop_tick = f"Стоп {_fmt_p(stop)}"
    ent_tick = f"Вход {_fmt_p(entry)}"
    tgt_tick = f"Цель {_fmt_p(target)}"
    d.text((bx0, by1 + 12), stop_tick, font=f_tick, fill=(*_RED_DARK, 255))
    etw = d.textlength(ent_tick, font=f_tick)
    d.text((max(bx0 + 150, min(bx1 - 150 - etw, x_entry - etw / 2)), by1 + 12), ent_tick, font=f_tick, fill=(56, 189, 248, 255))
    ttw = d.textlength(tgt_tick, font=f_tick)
    d.text((bx1 - ttw, by1 + 12), tgt_tick, font=f_tick, fill=(*_GREEN_DARK, 255))

    # Middle card: Expected Value (EV) diverging bars
    cy0, cy1 = 298, 594
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)
    d.text((76, cy0 + 22), "Матожидание на сделку (в R) при разном винрейте", font=f_sec, fill=_INK)
    d.text((76, cy0 + 50), "Положительное EV > 0R даёт системное преимущество на дистанции", font=f_sec_sub, fill=_SUBTLE)
    d.line([(76, cy0 + 80), (1004, cy0 + 80)], fill=(38, 52, 76, 255), width=2)

    ev_rows = [("40% побед", ev40), ("50% побед", ev50), ("60% побед", ev60)]
    max_ev = max([1.0, *(abs(v) for _, v in ev_rows)])
    track_x0, track_x1 = 330, 860
    zero_x = (track_x0 + track_x1) // 2
    half_w = (track_x1 - track_x0) // 2 - 8
    row_h = 66

    # Dashed 0R axis behind bars
    for dy in range(cy0 + 104, cy1 - 18, 14):
        d.line([(zero_x, dy), (zero_x, min(dy + 7, cy1 - 18))], fill=(148, 163, 184, 185), width=2)
    zlw = d.textlength("0R", font=f_axis)
    d.text((zero_x - zlw / 2, cy0 + 86), "0R", font=f_axis, fill=_SUBTLE)

    for i, (r_name, ev_v) in enumerate(ev_rows):
        ry_top = cy0 + 100 + i * row_h
        ry_mid = ry_top + row_h // 2
        if i > 0:
            d.line([(76, ry_top), (1004, ry_top)], fill=(28, 39, 64, 255), width=1)
        d.text((76, ry_mid - 11), r_name, font=f_lbl, fill=_INK)
        d.rounded_rectangle([track_x0, ry_mid - 11, track_x1, ry_mid + 11], radius=7, fill=(28, 39, 64, 255))
        if abs(ev_v) < 0.005:
            v_col = _MUTED
        elif ev_v > 0:
            bar_len = max(6, int((abs(ev_v) / max_ev) * half_w))
            d.rounded_rectangle([zero_x, ry_mid - 11, zero_x + bar_len, ry_mid + 11], radius=6, fill=(52, 211, 153, 255))
            v_col = (*_GREEN_DARK, 255)
        else:
            bar_len = max(6, int((abs(ev_v) / max_ev) * half_w))
            d.rounded_rectangle([zero_x - bar_len, ry_mid - 11, zero_x, ry_mid + 11], radius=6, fill=(244, 63, 94, 255))
            v_col = (*_RED_DARK, 255)
        d.line([(zero_x, ry_mid - 14), (zero_x, ry_mid + 14)], fill=(100, 116, 139, 220), width=2)
        vt = _fmt_r_2(ev_v)
        vw = d.textlength(vt, font=f_val)
        d.text((1004 - vw, ry_mid - 11), vt, font=f_val, fill=v_col)

    ky0, ky1 = 616, 730
    gap = 18
    kw = (w - 80 - gap) // 2
    def _fmt_pts(val: float) -> str:
        if entry >= 10:
            return f"{val:.2f}"
        if entry >= 1:
            return f"{val:.3f}"
        return f"{val:.4f}"

    kpis = (
        ("Соотношение R:R", f"1 : {rr_ratio:.2f}", quality, q_col),
        (
            "Безубыточный винрейт",
            f"{be_wr:.1f}%",
            f"Риск {_fmt_pts(risk_abs)} ({risk_pct:.2f}%) · Потенциал {_fmt_pts(reward_abs)} ({reward_pct:.2f}%)",
            (56, 189, 248, 255),
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _is_custom_lqdt_benchmark(bench_pct: float, default_bench_pct: float) -> bool:
    """Return True only when an explicit LQDT benchmark differs from the default CBR level."""
    return abs(bench_pct - default_bench_pct) >= 0.005


def _lqdt_benchmark_note(*, is_custom: bool, key_rate_pct: float, variant: str = "bond") -> str:
    """Return truthful subtitle for the LQDT reference row."""
    if is_custom:
        return "Пользовательский ориентир LQDT"
    if variant == "div":
        return f"Фонд денежного рынка при КС ЦБ {key_rate_pct:g}%"
    return f"Фонд ликвидности при КС ЦБ {key_rate_pct:g}%"


def _format_bond_subtitle(res: object) -> str:
    """Format clean Russian /bond header subtitle with trimmed coupon and pluralized years."""
    clean_s = f"{float(res.clean_price_rub):,.0f}".replace(",", " ")
    coup_v = float(res.annual_coupon_rub)
    if abs(coup_v - round(coup_v)) < 1e-6:
        coup_s = f"{round(coup_v):,}".replace(",", " ")
    else:
        coup_s = f"{coup_v:,.2f}".replace(",", " ").rstrip("0").rstrip(".")
    yrs_v = float(res.years_to_maturity)
    if abs(yrs_v - round(yrs_v)) < 1e-6:
        yrs_i = round(yrs_v)
        yrs_s = f"{yrs_i} {_ru_plural(yrs_i, 'год', 'года', 'лет')}"
    else:
        yrs_s = f"{yrs_v:g} г."
    return (
        f"Цена {float(res.price_pct):.2f}% ({clean_s} ₽) · Купон {coup_s} ₽ "
        f"({int(res.coupons_per_year)}×/год) · Срок {yrs_s}"
    )


def render_bond_yield_png(
    res: object,
    *,
    lqdt_net_benchmark_pct: float | None = None,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech OFZ/bond YTM vs LQDT comparison PNG (/bond)."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.cbr_benchmark import (
        DEFAULT_CBR_KEY_RATE_PCT,
        compute_cbr_benchmark,
    )

    default_bench = compute_cbr_benchmark().mmf_net_annual_pct
    bench = (
        float(lqdt_net_benchmark_pct)
        if lqdt_net_benchmark_pct is not None
        else default_bench
    )

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(19, bold=True)
    f_lbl = _load_font(18, bold=True)
    f_note = _load_font(13)
    f_val = _load_font(19, bold=True)
    f_cf_lbl = _load_font(14)
    f_cf_val = _load_font(22, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(27, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or "MOEX ОФЗ"
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, "Доходность облигации / ОФЗ", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    sub_txt = _format_bond_subtitle(res)
    draw.text((40, 86), _clamp_text(draw, sub_txt, f_sub, 1000.0), font=f_sub, fill=_MUTED)

    ytm_g = float(res.ytm_gross_pct)
    ytm_n = float(res.ytm_net_pct)
    cur_y = float(res.current_yield_pct)
    alpha = ytm_n - bench

    # Top card: yield comparison bars
    cy0, cy1 = 130, 444
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    net_col = (*_RED_DARK, 255) if ytm_n <= -0.005 else ((52, 211, 153, 255) if ytm_n >= bench else (251, 191, 36, 255))
    rows = [
        ("Эффективная YTM (до НДФЛ)", "С учётом реинвестирования купонов", ytm_g, (56, 189, 248, 255)),
        ("Чистая YTM (после 13%)", f"К ориентиру LQDT: {_fmt_pp_2(alpha)}", ytm_n, net_col),
        ("Текущая купонная доходность", "Годовой купон / чистая цена", cur_y, (14, 165, 233, 255)),
        ("Ориентир LQDT (после 13%)", _lqdt_benchmark_note(is_custom=_is_custom_lqdt_benchmark(bench, default_bench), key_rate_pct=DEFAULT_CBR_KEY_RATE_PCT, variant="bond"), bench, (148, 163, 184, 255)),
    ]
    max_v = max([20.0, *(max(0.0, v) * 1.15 for _, _, v, _ in rows)])
    track_x0, track_x1 = 440, 860
    track_w = track_x1 - track_x0
    row_h = 66
    bar_h = 22

    for i, (lbl, note, val, col) in enumerate(rows):
        ry_top = cy0 + 24 + i * row_h
        ry_mid = ry_top + row_h // 2
        if i > 0:
            d.line([(68, ry_top), (1012, ry_top)], fill=(28, 39, 64, 255), width=1)
        d.text((70, ry_mid - 20), _clamp_text(d, lbl, f_lbl, 352.0), font=f_lbl, fill=_INK)
        d.text((70, ry_mid + 5), _clamp_text(d, note, f_note, 352.0), font=f_note, fill=_SUBTLE)

        d.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x1, ry_mid + bar_h // 2], radius=8, fill=(28, 39, 64, 255))
        if val > 0:
            fw = max(10, int((val / max_v) * track_w))
            d.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x0 + fw, ry_mid + bar_h // 2], radius=8, fill=col)

        vt = "0.00%" if abs(val) < 0.005 else f"{val:.2f}%"
        v_col = (*_RED_DARK, 255) if val <= -0.005 else (_MUTED if abs(val) < 0.005 else col)
        vw = d.textlength(vt, font=f_val)
        d.text((1012 - vw, ry_mid - 11), vt, font=f_val, fill=v_col)

    # Middle card: cash-flow breakdown on 1 bond (1 000 RUB)
    my0, my1 = 466, 594
    _draw_shadow_card(img, (40, my0, 1040, my1), radius=24)
    d = ImageDraw.Draw(img)
    face_s = f"{float(getattr(res, 'face_value_rub', 1000.0)):,.0f}".replace(",", " ")
    d.text((70, my0 + 18), f"Денежный итог на 1 бумагу (номинал {face_s} ₽)", font=f_sec, fill=_INK)
    net_rub = float(res.total_net_profit_rub)
    np_txt = _fmt_rub_s0(net_rub)
    np_bg, np_fg = _sign_pill(net_rub, eps=0.5)
    npw = int(d.textlength(np_txt, font=f_pill)) + 22
    d.rounded_rectangle([1012 - npw, my0 + 15, 1012, my0 + 43], radius=10, fill=np_bg)
    d.text((1012 - npw + 11, my0 + 20), np_txt, font=f_pill, fill=np_fg)

    d.line([(70, my0 + 54), (1012, my0 + 54)], fill=(38, 52, 76, 255), width=1)
    cap_g = float(res.capital_gain_rub)
    coup_rub = float(res.total_coupons_rub)
    coup_txt = "0.00 ₽" if abs(coup_rub) < 0.005 else f"{coup_rub:,.2f} ₽".replace(",", " ")
    cap_col = _MUTED if abs(cap_g) < 0.5 else ((56, 189, 248, 255) if cap_g > 0 else (*_RED_DARK, 255))
    cf_cols = (
        ("Все купоны (до НДФЛ)", coup_txt, _INK if coup_rub > 0 else _MUTED),
        ("Дисконт / премия к номиналу", _fmt_rub_s2(cap_g), cap_col),
        ("Чистая прибыль (после 13%)", _fmt_rub_s2(net_rub), np_fg),
    )
    cw3 = (1012 - 70) // 3
    for idx, (cl, cv, cc) in enumerate(cf_cols):
        cx = 70 + idx * cw3
        if idx > 0:
            d.line([(cx - 16, my0 + 66), (cx - 16, my0 + 114)], fill=(38, 52, 76, 255), width=1)
        d.text((cx, my0 + 66), cl, font=f_cf_lbl, fill=_SUBTLE)
        d.text((cx, my0 + 88), cv, font=f_cf_val, fill=cc)

    ky0, ky1 = 616, 730
    gap = 18
    kw = (w - 80 - gap) // 2
    ytm_n_txt = "0.00%" if abs(ytm_n) < 0.005 else f"{ytm_n:.2f}%"
    ytm_g_txt = "0.00%" if abs(ytm_g) < 0.005 else f"{ytm_g:.2f}%"
    ytm_g_col = (*_RED_DARK, 255) if ytm_g <= -0.005 else (_MUTED if abs(ytm_g) < 0.005 else (56, 189, 248, 255))
    kpis = (
        ("Чистая YTM (после 13%)", ytm_n_txt, f"К ориентиру LQDT: {_fmt_pp_2(alpha)}", net_col),
        ("Доходность до налога", ytm_g_txt, "Без учёта НКД и комиссий брокера", ytm_g_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_ru_tax_png(
    res: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech Russian progressive NDFL (13% / 15%) PNG (/tax)."""
    from PIL import Image, ImageDraw

    def _fmt_r(val: float) -> str:
        return "0 ₽" if abs(val) < 0.5 else f"{val:,.0f} ₽".replace(",", " ")

    gross = float(res.gross_profit_rub)
    loss_off = float(res.loss_offset_rub)
    base = float(res.taxable_base_rub)
    t13 = float(res.tax_13_rub)
    t15 = float(res.tax_15_rub)
    total_t = float(res.total_tax_rub)
    net_p = float(res.net_profit_rub)
    eff_r = float(res.effective_rate_pct)
    saved = float(res.tax_saved_by_loss_rub)

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(20, bold=True)
    f_leg = _load_font(14)
    f_lbl = _load_font(18)
    f_val = _load_font(19, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = f"Эфф. {eff_r:.2f}%"
    if gross <= 0:
        b_bg, b_fg = _PILL_BG, _MUTED
    elif t15 > 0:
        b_bg, b_fg = (66, 48, 20, 255), (252, 211, 77, 255)
    else:
        b_bg, b_fg = (16, 62, 54, 255), (*_GREEN_DARK, 255)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=b_bg)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=b_fg)
    draw.text(
        (40, 32),
        _clamp_text(draw, "Расчёт НДФЛ инвестора РФ", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            _with_updated_label(
                f"Прибыль {_fmt_r(gross)} · Прогрессивная шкала 13% / 15% (порог 2,4 млн ₽)",
                updated_label,
            ),
            f_sub,
            w - 80,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    # Top card: stacked proportional profit distribution bar
    _draw_shadow_card(img, (40, 130, 1040, 274), radius=24)
    d = ImageDraw.Draw(img)
    d.text((76, 152), "Структура годовой прибыли", font=f_sec, fill=_INK)
    if saved >= 0.5:
        rp_txt, rp_bg, rp_fg = f"Экономия {_fmt_r(saved)}", (14, 52, 46, 255), (*_GREEN_DARK, 255)
    else:
        rp_txt, rp_bg, rp_fg = f"База {_fmt_r(base)}", _PILL_BG, (203, 213, 225, 255)
    rpw = int(d.textlength(rp_txt, font=f_pill)) + 22
    d.rounded_rectangle([1004 - rpw, 148, 1004, 178], radius=10, fill=rp_bg)
    d.text((1004 - rpw + 11, 153), rp_txt, font=f_pill, fill=rp_fg)

    bx0, bx1, by0, by1 = 76, 1004, 196, 232
    tw = bx1 - bx0
    d.rounded_rectangle([bx0, by0, bx1, by1], radius=10, fill=(28, 39, 64, 255))
    denom = max(1.0, gross)
    segs = [
        ("Чистая прибыль", max(0.0, net_p), (16, 185, 129, 255)),
        ("НДФЛ 13%", max(0.0, t13), (245, 158, 11, 255)),
    ]
    if t15 > 0:
        segs.append(("НДФЛ 15%", t15, (239, 68, 68, 255)))
    pos_segs = [(amt, col) for _, amt, col in segs if amt > 0]
    cur_x = bx0
    for idx, (amt, col) in enumerate(pos_segs):
        seg_w = int((amt / denom) * tw)
        end_x = bx1 if idx == len(pos_segs) - 1 else min(bx1, cur_x + max(6, seg_w))
        if end_x > cur_x:
            d.rounded_rectangle([cur_x, by0, end_x, by1], radius=6, fill=col)
            cur_x = end_x + 2

    lx = bx0
    for lbl_s, amt, col in segs:
        pct_s = (amt / denom) * 100.0 if gross > 0 else 0.0
        txt_s = f"{lbl_s} ({pct_s:.1f}%)"
        d.ellipse([lx, 246, lx + 11, 257], fill=col)
        d.text((lx + 17, 242), txt_s, font=f_leg, fill=_MUTED)
        lx += int(d.textlength(txt_s, font=f_leg)) + 44

    # Middle breakdown table card
    cy0, cy1 = 296, 594
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)
    rows: list[tuple[str, str, tuple[int, int, int, int]]] = [
        ("Прибыль до налога", _fmt_r(gross), _INK),
    ]
    if loss_off > 0:
        rows.append(("Сальдируемый убыток", f"-{_fmt_r(loss_off)}", (*_GREEN_DARK, 255)))
    rows.extend([
        ("Налоговая база", _fmt_r(base), _INK),
        ("Ставка 13% (до 2 400 000 ₽)", _fmt_r(t13), (252, 211, 77, 255) if t13 > 0 else _MUTED),
        ("Ставка 15% (свыше 2 400 000 ₽)", _fmt_r(t15), (*_RED_DARK, 255) if t15 > 0 else _MUTED),
    ])
    row_h = (cy1 - cy0 - 36) // len(rows)
    for i, (r_lbl, r_val, r_col) in enumerate(rows):
        ry = cy0 + 18 + i * row_h
        ry_mid = ry + row_h // 2
        if i > 0:
            d.line([(76, ry), (1004, ry)], fill=(28, 39, 64, 255), width=1)
        d.text((76, ry_mid - 10), r_lbl, font=f_lbl, fill=_MUTED)
        vw = d.textlength(r_val, font=f_val)
        d.text((1004 - vw, ry_mid - 11), r_val, font=f_val, fill=r_col)

    ky0, ky1 = 616, 730
    gap = 18
    kw = (w - 80 - gap) // 2
    l_sub = (
        f"Эфф. ставка {eff_r:.2f}% · экономия {_fmt_r(saved)}"
        if saved > 0
        else f"Эффективная ставка: {eff_r:.2f}%"
    )
    if t15 > 0:
        tax_kpi_col = (*_RED_DARK, 255)
    elif total_t > 0:
        tax_kpi_col = (252, 211, 77, 255)
    elif saved > 0:
        tax_kpi_col = (*_GREEN_DARK, 255)
    else:
        tax_kpi_col = _MUTED
    net_kpi_col = (*_GREEN_DARK, 255) if net_p > 0 else _MUTED
    kpis = (
        ("Итого НДФЛ к уплате", _fmt_r(total_t), l_sub, tax_kpi_col),
        ("Чистая прибыль на руки", _fmt_r(net_p), "ЛДВ от 3 лет: вычет до 3 млн ₽/год по акциям РФ", net_kpi_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _fmt_rub_compact_ru(val: float) -> str:
    """Format a ruble amount compactly in Russian without English k/M/B suffixes."""
    abs_val = abs(val)
    if abs_val >= 1_000_000_000_000:
        return f"{val / 1_000_000_000_000:.1f}".removesuffix(".0") + " трлн"
    if abs_val >= 1_000_000_000:
        return f"{val / 1_000_000_000:.1f}".removesuffix(".0") + " млрд"
    if abs_val >= 1_000_000:
        return f"{val / 1_000_000:.1f}".removesuffix(".0") + " млн"
    if abs_val >= 1_000:
        return f"{val / 1_000:.0f} тыс."
    return f"{val:.0f} ₽"


def _compound_nice_ticks(
    y_min: float,
    y_max: float,
    *,
    target_steps: int = 4,
) -> tuple[float, float, tuple[float, ...]]:
    """Compute human-round axis bounds and 2..6 evenly spaced grid ticks."""
    lo_raw = float(y_min)
    hi_raw = float(y_max)
    if hi_raw <= lo_raw:
        pad = max(abs(lo_raw) * 0.1, 1.0)
        lo_raw = max(0.0, lo_raw - pad) if lo_raw >= 0.0 else lo_raw - pad
        hi_raw = hi_raw + pad

    mults = (1.0, 1.5, 2.0, 2.5, 5.0, 10.0)
    raw_step = (hi_raw - lo_raw) / max(1, target_steps - 1)
    if not math.isfinite(raw_step) or raw_step <= 0:
        return [0.0, 1.0]
    exp = math.floor(math.log10(raw_step))
    base = 10.0**exp
    idx = 0
    for i, m in enumerate(mults):
        if m * base >= raw_step:
            idx = i
            break
    else:
        idx = len(mults) - 1

    while True:
        step = mults[idx] * base
        lo = math.floor(lo_raw / step) * step
        if y_min >= 0.0 and lo < 0.0:
            lo = 0.0
        hi = math.ceil(hi_raw / step) * step
        count = max(1, round((hi - lo) / step))
        if count + 1 <= 6:
            break
        if idx + 1 < len(mults):
            idx += 1
        else:
            exp += 1
            base = 10.0**exp
            idx = 0

    ticks = tuple(lo + i * step for i in range(count + 1))
    return lo, hi, ticks


def render_compound_growth_png(
    res: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech compound equity curve & milestones PNG (/compound)."""
    from PIL import Image, ImageDraw

    def _fmt_r(val: float) -> str:
        return "0 ₽" if abs(val) < 0.5 else f"{val:,.0f} ₽".replace(",", " ")

    start_rub = float(res.start_rub)
    m_pct = float(res.monthly_pct)
    months = max(1, int(res.months))
    final_rub = float(res.final_rub)
    total_profit = float(res.total_profit_rub)
    total_ret = float(res.total_return_pct)
    net_rub = float(res.net_after_ndfl_rub)
    milestones = tuple(getattr(res, "milestones", ()) or ())

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_axis = _load_font(13)
    f_ms_m = _load_font(14)
    f_ms_v = _load_font(18, bold=True)
    f_ms_p = _load_font(13, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = _fmt_pct_1(total_ret)
    b_bg, b_fg = _canvas_sign_pill(total_ret, eps=0.05)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=b_bg)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=b_fg)
    draw.text(
        (40, 32),
        _clamp_text(draw, "Сложный процент капитала", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_axis)
        draw.text((px1 - uw, 82), updated_label, font=f_axis, fill=_SUBTLE)

    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            f"Старт {_fmt_r(start_rub)} · {m_pct:g}% в месяц · Горизонт {months} мес.",
            f_sub,
            sub_max_w,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    # Main curve card
    cy0, cy1 = 130, 480
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)

    px0, py0, px1, py1 = 144, 174, 990, 424
    rate = m_pct / 100.0
    caps = [start_rub * ((1.0 + rate) ** m) for m in range(months + 1)]
    if min(caps) >= start_rub and max(caps) > start_rub:
        y_min_raw = start_rub
    elif max(caps) <= start_rub:
        y_min_raw = start_rub * 0.95
    else:
        y_min_raw = min(caps) * 0.96
    y_max_raw = max(caps[-1] * 1.08, start_rub * 1.10)
    y_min, y_max, y_ticks = _compound_nice_ticks(y_min_raw, y_max_raw)
    y_span = max(1.0, y_max - y_min)

    def _cx(m: float) -> float:
        return px0 + (m / months) * (px1 - px0)

    def _cy(v: float) -> float:
        return py1 - ((v - y_min) / y_span) * (py1 - py0)

    d = ImageDraw.Draw(img)
    for gv in y_ticks:
        gy = _cy(gv)
        d.line([(px0, gy), (px1, gy)], fill=(28, 39, 64, 255), width=1)
        gl = _fmt_rub_compact_ru(gv)
        glw = d.textlength(gl, font=f_axis)
        d.text((px0 - 14 - glw, gy - 8), gl, font=f_axis, fill=_SUBTLE)

    # Dashed baseline at start_rub
    y_start = _cy(start_rub)
    for dx in range(int(px0), int(px1), 16):
        d.line([(dx, y_start), (min(dx + 8, px1), y_start)], fill=(148, 163, 184, 190), width=2)
    slw = d.textlength("Старт", font=f_axis)
    d.text((px1 - slw - 6, y_start - 20), "Старт", font=f_axis, fill=_SUBTLE)

    # Translucent emerald fill under curve using proper alpha_composite
    pts = [(_cx(m), _cy(v)) for m, v in enumerate(caps)]
    overlay = Image.new("RGBA", img.size, (0, 0, 0, 0))
    od = ImageDraw.Draw(overlay)
    poly = [(px0, y_start), *pts, (px1, y_start)]
    od.polygon(poly, fill=(16, 185, 129, 44))
    img.alpha_composite(overlay)

    d = ImageDraw.Draw(img)
    d.line(pts, fill=(52, 211, 153, 255), width=5)

    # Checkpoint dots, value callouts & x-axis labels
    d.text((px0 - 6, py1 + 12), "0м", font=f_axis, fill=_SUBTLE)
    last_lx = px0 + 20
    last_val_x = -1e9
    for ms in milestones:
        mm = int(ms.month)
        mx = _cx(mm)
        val_rub = float(ms.capital_rub)
        my = _cy(val_rub)
        d.ellipse([mx - 7, my - 7, mx + 7, my + 7], fill=(52, 211, 153, 255), outline=(255, 255, 255, 255), width=2)
        v_lbl = _fmt_rub_compact_ru(val_rub)
        v_lw = d.textlength(v_lbl, font=f_ms_p)
        vx0 = max(float(px0), min(float(px1) - v_lw, mx - v_lw / 2))
        if vx0 >= last_val_x + 10:
            vy0 = max(float(py0) + 2, my - 26)
            d.text((vx0, vy0), v_lbl, font=f_ms_p, fill=(*_GREEN_DARK, 255))
            last_val_x = vx0 + v_lw
        mlbl = f"{mm}м"
        mlw = d.textlength(mlbl, font=f_axis)
        if mx - mlw / 2 > last_lx:
            d.text((min(px1 - mlw, mx - mlw / 2), py1 + 12), mlbl, font=f_axis, fill=_SUBTLE)
            last_lx = mx + mlw / 2 + 12

    # Middle milestones strip card
    my0, my1 = 500, 596
    _draw_shadow_card(img, (40, my0, 1040, my1), radius=22)
    d = ImageDraw.Draw(img)
    ms_show = milestones[:5]
    if ms_show:
        col_w = (1040 - 40 - 48) // len(ms_show)
        for i, ms in enumerate(ms_show):
            cx = 64 + i * col_w
            if i > 0:
                d.line([(cx - 12, my0 + 18), (cx - 12, my1 - 18)], fill=(38, 52, 76, 255), width=1)
            d.text((cx, my0 + 15), f"{int(ms.month)} мес.", font=f_ms_m, fill=_SUBTLE)
            d.text((cx, my0 + 36), _clamp_text(d, _fmt_r(float(ms.capital_rub)), f_ms_v, col_w - 20), font=f_ms_v, fill=_INK)
            d.text((cx, my0 + 62), _clamp_text(d, f"+{_fmt_r(float(ms.profit_rub))}", f_ms_p, col_w - 20), font=f_ms_p, fill=(*_GREEN_DARK, 255))

    ky0, ky1 = 616, 730
    gap = 18
    kw = (w - 80 - gap) // 2
    kpis = (
        ("Итоговый капитал", _fmt_r(final_rub), f"Прибыль до налога: +{_fmt_r(total_profit)} (+{total_ret:.1f}%)", (*_GREEN_DARK, 255)),
        ("После НДФЛ 13%", _fmt_r(net_rub), f"Чистый прирост: +{_fmt_r(net_rub - start_rub)}", (56, 189, 248, 255)),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _fmt_price_delta(val: float, *, ref_price: float) -> str:
    """Format a price delta (e.g. ATR stop) at the reference price's decimal scale."""
    if abs(ref_price) >= 10:
        return f"{val:,.2f}".replace(",", " ")
    trimmed = f"{val:.4f}".rstrip("0").rstrip(".")
    return trimmed if "." in trimmed else f"{val:.2f}"


def render_ticker_snapshot_png(
    data: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech 1-screen executive ticker dossier PNG (/snap)."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.pivot_levels import compute_pivot_levels
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru

    def _fmt_p(val: float) -> str:
        if abs(val) >= 10:
            return f"{val:,.2f}".replace(",", " ")
        trimmed = f"{val:.4f}".rstrip("0").rstrip(".")
        return trimmed if "." in trimmed else f"{val:.2f}"

    ticker = str(data.ticker)
    disp = str(getattr(data, "display_name", "") or "")
    sector = str(getattr(data, "sector", "") or "MOEX")
    session_lbl = format_session_phase_ru(str(getattr(data, "session_label", "") or "MOEX"))
    last_px = float(data.last_price)
    chg = float(data.change_pct)
    chg_5m = float(getattr(data, "change_5m_pct", 0.0) or 0.0)
    chg_5m = 0.0 if abs(chg_5m) < 0.005 else chg_5m
    pdh = getattr(data, "pdh", None)
    pdl = getattr(data, "pdl", None)
    pclose = getattr(data, "prev_close", None)
    in_wl = bool(getattr(data, "in_watchlist", False))

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(34, bold=True)
    f_pill = _load_font(15, bold=True)
    f_sub = _load_font(18)
    f_price = _load_font(44, bold=True)
    f_chg = _load_font(20, bold=True)
    f_chg_sm = _load_font(16, bold=True)
    f_sec = _load_font(19, bold=True)
    f_tick = _load_font(13, bold=True)
    f_m_lbl = _load_font(15)
    f_m_val = _load_font(24, bold=True)
    f_m_sub = _load_font(14)
    f_body = _load_font(16)
    f_empty = _load_font(15)

    px_r = w - 40
    if updated_label:
        pw = int(draw.textlength(updated_label, font=f_pill)) + 24
        draw.rounded_rectangle([px_r - pw, 38, px_r, 72], radius=12, fill=_PILL_BG)
        draw.text((px_r - pw + 12, 46), updated_label, font=f_pill, fill=(203, 213, 225, 255))
        px_r -= pw + 10
    if in_wl:
        wl_t = "★ ИЗБРАННОЕ"
        wlw = int(draw.textlength(wl_t, font=f_pill)) + 22
        draw.rounded_rectangle([px_r - wlw, 38, px_r, 72], radius=12, fill=(66, 48, 20, 255))
        draw.text((px_r - wlw + 11, 46), wl_t, font=f_pill, fill=(252, 211, 77, 255))
        px_r -= wlw + 10

    title_str = f"{ticker} · {disp}" if disp else ticker
    draw.text((40, 32), _clamp_text(draw, title_str, f_title, max(200.0, px_r - 40 - 18)), font=f_title, fill=_INK)

    draw.text((40, 84), _clamp_text(draw, f"{sector} · {session_lbl}", f_sub, w - 80), font=f_sub, fill=_MUTED)

    # Top hero price & PDL-PDH range card
    _draw_shadow_card(img, (40, 128, 1040, 354), radius=26)
    d = ImageDraw.Draw(img)
    px_txt = _fmt_p(last_px)
    d.text((76, 158), px_txt, font=f_price, fill=_INK)
    p_w = d.textlength(px_txt, font=f_price)

    c_bg, c_col = _sign_pill(chg)
    c_txt = _fmt_pct_2(chg)
    cw = int(d.textlength(c_txt, font=f_chg)) + 28
    cx_p = int(76 + p_w + 22)
    d.rounded_rectangle([cx_p, 166, cx_p + cw, 208], radius=13, fill=c_bg)
    d.text((cx_p + 14, 175), c_txt, font=f_chg, fill=c_col)

    c5_bg, c5_col = _sign_pill(chg_5m)
    c5_txt = f"5м {_fmt_pct_2(chg_5m)}"
    c5w = int(d.textlength(c5_txt, font=f_chg_sm)) + 22
    d.rounded_rectangle([cx_p + cw + 12, 170, cx_p + cw + 12 + c5w, 204], radius=11, fill=c5_bg)
    d.text((cx_p + cw + 23, 178), c5_txt, font=f_chg_sm, fill=c5_col)

    has_levels = (pdh is not None and pdl is not None and float(pdh) > float(pdl) > 0)
    pv = None
    rng_pct = 0.0
    atr_stop = 0.0
    atr_pct = 0.0
    if has_levels:
        pdh_f, pdl_f = float(pdh), float(pdl)
        base_px = float(pclose) if (pclose and float(pclose) > 0) else (pdh_f + pdl_f) / 2.0
        rng_pct = ((pdh_f - pdl_f) / base_px) * 100.0
        atr_stop = (pdh_f - pdl_f) * 1.5
        atr_pct = (atr_stop / last_px) * 100.0 if last_px > 0 else 0.0
        try:
            pv = compute_pivot_levels(ticker, pdh=pdh_f, pdl=pdl_f, prev_close=base_px, last_price=last_px)
        except ValueError:
            pv = None

        bx0, bx1, by0, by1 = 76, 1004, 266, 294
        if last_px > pdh_f:
            status_tag, st_bg, st_fg = f"Пробой PDH ({_fmt_pct_2(((last_px - pdh_f) / pdh_f) * 100.0)})", (14, 52, 46, 255), (*_GREEN_DARK, 255)
        elif last_px < pdl_f:
            status_tag, st_bg, st_fg = f"Пробой PDL ({_fmt_pct_2(((last_px - pdl_f) / pdl_f) * 100.0)})", (64, 22, 36, 255), (*_RED_DARK, 255)
        else:
            pos_pct = ((last_px - pdl_f) / (pdh_f - pdl_f)) * 100.0
            status_tag, st_bg, st_fg = f"В диапазоне ({pos_pct:.0f}% от PDL)", (18, 42, 68, 255), (56, 189, 248, 255)
        max_st_w = max(120.0, 1004 - (cx_p + cw + 12 + c5w) - 36)
        status_tag = _clamp_text(d, status_tag, f_pill, max_st_w)
        stw = int(d.textlength(status_tag, font=f_pill)) + 24
        d.rounded_rectangle([1004 - stw, 168, 1004, 200], radius=11, fill=st_bg)
        d.text((1004 - stw + 12, 175), status_tag, font=f_pill, fill=st_fg)

        lo, hi = min(pdl_f, last_px), max(pdh_f, last_px)
        span = max(1e-6, hi - lo)

        def _rx(v: float) -> int:
            return bx0 + int(((v - lo) / span) * (bx1 - bx0))

        d.rounded_rectangle([bx0, by0, bx1, by1], radius=11, fill=(28, 39, 64, 255))
        sx0, sx1 = _rx(pdl_f), _rx(pdh_f)
        d.rounded_rectangle([sx0, by0, max(sx0 + 12, sx1), by1], radius=10, fill=(20, 48, 78, 255))

        d.text((sx0, by1 + 12), f"PDL {_fmt_p(pdl_f)}", font=f_tick, fill=(*_GREEN_DARK, 255))
        pdh_lbl = f"PDH {_fmt_p(pdh_f)}"
        plw = d.textlength(pdh_lbl, font=f_tick)
        d.text((max(sx0 + 140, min(bx1 - plw, sx1 - plw)), by1 + 12), pdh_lbl, font=f_tick, fill=(*_RED_DARK, 255))
        if pv is not None:
            px_p = _rx(pv.pivot)
            d.line([(px_p, by0), (px_p, by1)], fill=(100, 116, 139, 200), width=2)
            p_lbl = f"P {_fmt_p(pv.pivot)}"
            plw2 = d.textlength(p_lbl, font=f_tick)
            d.text((max(bx0 + 130, min(bx1 - 130 - plw2, px_p - plw2 / 2)), by1 + 12), p_lbl, font=f_tick, fill=_MUTED)

        x_now = _rx(last_px)
        d.line([(x_now, by0 - 8), (x_now, by1)], fill=(56, 189, 248, 255), width=4)
        d.ellipse([x_now - 8, by0 - 15, x_now + 8, by0 + 1], fill=(56, 189, 248, 255), outline=(255, 255, 255, 255), width=2)
    else:
        empty_lvl = "Уровни PDH / PDL пред. сессии для инструмента не найдены"
        elw = d.textlength(empty_lvl, font=f_empty)
        d.text(((76 + 1004 - elw) / 2, (240 + 336) / 2 - 8), empty_lvl, font=f_empty, fill=_MUTED)

    # Middle 3-column tactical metrics row
    my0, my1 = 376, 506
    gap = 18
    kw3 = (w - 80 - 2 * gap) // 3
    cards3 = (
        ("Размах PDH–PDL", f"{rng_pct:.2f}%" if has_levels else "—", f"{_fmt_p(float(pdl))} — {_fmt_p(float(pdh))}" if has_levels else "Нет данных", _INK if has_levels else _MUTED),
        ("Пивот (P / S1 / R1)", _fmt_p(pv.pivot) if pv is not None else "—", f"S1 {_fmt_p(pv.s1)} · R1 {_fmt_p(pv.r1)}" if pv is not None else "Нет данных", (56, 189, 248, 255) if pv is not None else _MUTED),
        ("ATR-стоп (1.5×)", f"±{_fmt_price_delta(atr_stop, ref_price=last_px)}" if has_levels else "—", f"{atr_pct:.2f}% от цены" if has_levels else "Нет данных", (252, 211, 77, 255) if has_levels else _MUTED),
    )
    for i, (cl, cv, cs, vc) in enumerate(cards3):
        kx = 40 + i * (kw3 + gap)
        _draw_shadow_card(img, (kx, my0, kx + kw3, my1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, my0 + 20), cl, font=f_m_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, my0 + 48, cv, kw3 - 48, vc, base_font=f_m_val)
        d.text((kx + 24, my0 + 88), _clamp_text(d, cs, f_m_sub, kw3 - 48), font=f_m_sub, fill=_SUBTLE)

    # Bottom contour & live context card
    by_c0, by_c1 = 528, 728
    _draw_shadow_card(img, (40, by_c0, 1040, by_c1), radius=24)
    d = ImageDraw.Draw(img)
    d.line([(530, by_c0 + 24), (530, by_c1 - 24)], fill=(38, 52, 76, 255), width=2)

    d.text((68, by_c0 + 20), "Ваш контур", font=f_sec, fill=_INK)
    p_lines: list[tuple[tuple[int, int, int, int], str]] = []
    if in_wl:
        p_lines.append(((251, 191, 36, 255), "В списке избранного (/watch)"))
    pos_side = getattr(data, "position_side", None)
    pos_entry = getattr(data, "position_entry", None)
    pos_pnl = getattr(data, "position_pnl_pct", None)
    if pos_side and pos_entry is not None:
        s_ru = "ЛОНГ" if pos_side == "long" else "ШОРТ"
        p_str = f" ({_fmt_pct_2(pos_pnl)})" if pos_pnl is not None else ""
        if pos_pnl is None or abs(pos_pnl) < 0.005:
            p_col = _MUTED
        elif pos_pnl > 0:
            p_col = (*_GREEN_DARK, 255)
        else:
            p_col = (*_RED_DARK, 255)
        p_lines.append((p_col, f"Позиция: {s_ru} от {_fmt_p(float(pos_entry))}{p_str}"))
    alerts = tuple(getattr(data, "alert_summaries", ()) or ())
    if alerts:
        p_lines.append(((56, 189, 248, 255), "Алерты: " + ", ".join(str(a) for a in alerts[:3])))
    if not p_lines:
        d.text((68, by_c0 + 68), "Нет открытых позиций и алертов", font=f_empty, fill=_MUTED)
        d.text((68, by_c0 + 98), "Кнопки ниже: график, пивот, ATR, paper", font=f_empty, fill=_SUBTLE)
    else:
        for idx, (dc, txt) in enumerate(p_lines[:3]):
            yy = by_c0 + 62 + idx * 40
            d.ellipse([68, yy + 5, 78, yy + 15], fill=dc)
            d.text((90, yy), _clamp_text(d, txt, f_body, 412.0), font=f_body, fill=_INK)

    d.text((558, by_c0 + 20), "Свежий контекст", font=f_sec, fill=_INK)
    ctx_lines: list[tuple[tuple[int, int, int, int], str]] = []
    for sent, headline in (getattr(data, "recent_news", ()) or ())[:2]:
        su = str(sent or "").upper()
        dc = (52, 211, 153, 255) if su == "POSITIVE" else ((244, 63, 94, 255) if su == "NEGATIVE" else (148, 163, 184, 255))
        ctx_lines.append((dc, str(headline)))
    for sig in (getattr(data, "recent_signals", ()) or ())[:2]:
        lbl = signal_type_label_ru(str(sig.signal_type))
        ts = str(getattr(sig, "delivered_at_msk", "") or "").strip()
        ret = f" ({_fmt_pct_2(float(sig.best_return_pct))})" if getattr(sig, "best_return_pct", None) is not None else ""
        prefix = f"{ts} · " if ts else "Сигнал: "
        ctx_lines.append(((56, 189, 248, 255), f"{prefix}{lbl}{ret}"))
    if not ctx_lines:
        d.text((558, by_c0 + 68), "Свежих новостей и сигналов пока нет", font=f_empty, fill=_MUTED)
        d.text((558, by_c0 + 98), "Проверьте ленту: /news " + ticker, font=f_empty, fill=_SUBTLE)
    elif len(ctx_lines) <= 2:
        yy = by_c0 + 62
        for dc, txt in ctx_lines[:2]:
            wrapped = _wrap_news_title(d, txt, f_body, 432.0, max_lines=2)
            d.ellipse([558, yy + 5, 568, yy + 15], fill=dc)
            for li, wline in enumerate(wrapped):
                d.text((580, yy + li * 22), wline, font=f_body, fill=_INK)
            yy += 22 * len(wrapped) + 14
    else:
        for idx, (dc, txt) in enumerate(ctx_lines[:3]):
            yy = by_c0 + 62 + idx * 40
            d.ellipse([558, yy + 5, 568, yy + 15], fill=dc)
            d.text((580, yy), _clamp_text(d, txt, f_body, 432.0), font=f_body, fill=_INK)

    return _to_png_bytes(img)


def render_dividend_card_png(
    res: object,
    *,
    lqdt_net_benchmark_pct: float | None = None,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech dividend yield & gap visualizer PNG (/div)."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.cbr_benchmark import (
        DEFAULT_CBR_KEY_RATE_PCT,
        compute_cbr_benchmark,
    )

    default_bench = compute_cbr_benchmark().mmf_net_annual_pct
    bench = (
        float(lqdt_net_benchmark_pct)
        if lqdt_net_benchmark_pct is not None
        else default_bench
    )

    def _fmt_p(val: float) -> str:
        if abs(val) >= 1000:
            return f"{val:,.1f}".replace(",", " ")
        if abs(val) >= 1.0:
            return f"{val:.2f}"
        return f"{val:.4f}"

    def _fmt_r(val: float) -> str:
        return "0 ₽" if abs(val) < 0.5 else f"{val:,.0f} ₽".replace(",", " ")

    label = str(res.label)
    px = float(res.price)
    div_r = float(res.div_rub)
    gross_y = float(res.gross_yield_pct)
    net_y = float(res.net_yield_pct)
    net_div = float(res.net_div_rub)
    gap_px = float(res.expected_gap_price)
    rec_pct = float(res.gap_recovery_pct)
    ndfl = float(res.ndfl_pct)
    qty = getattr(res, "qty", None)
    net_payout = getattr(res, "net_payout_rub", None)
    alpha = net_y - bench

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(20, bold=True)
    f_lbl = _load_font(18, bold=True)
    f_note = _load_font(13)
    f_val = _load_font(19, bold=True)
    f_box_l = _load_font(14)
    f_box_v = _load_font(24, bold=True)
    f_arrow = _load_font(26, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = updated_label or "MOEX"
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=_PILL_BG)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=(203, 213, 225, 255))
    draw.text(
        (40, 32),
        _clamp_text(draw, f"Дивиденды · {label}", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        f"Цена {_fmt_p(px)} · Выплата {div_r:g} ₽ · НДФЛ {ndfl:.0f}%",
        font=f_sub,
        fill=_MUTED,
    )

    # Top yield vs LQDT card
    cy0, cy1 = 130, 396
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    net_col = (52, 211, 153, 255) if net_y >= bench else (251, 191, 36, 255)
    rows = [
        ("Дивдоходность (до НДФЛ)", "Выплата / текущая цена акции", gross_y, (56, 189, 248, 255)),
        ("Чистая доходность (после 13%)", f"К ориентиру LQDT: {_fmt_pp_2(alpha)}", net_y, net_col),
        ("Ориентир LQDT (после 13%)", _lqdt_benchmark_note(is_custom=_is_custom_lqdt_benchmark(bench, default_bench), key_rate_pct=DEFAULT_CBR_KEY_RATE_PCT, variant="div"), bench, (148, 163, 184, 255)),
    ]
    max_v = max([18.0, *(v * 1.18 for _, _, v, _ in rows)])
    track_x0, track_x1 = 448, 860
    track_w = track_x1 - track_x0
    row_h = 74
    bar_h = 24
    for i, (lbl, note, val, col) in enumerate(rows):
        ry_top = cy0 + 22 + i * row_h
        ry_mid = ry_top + row_h // 2
        if i > 0:
            d.line([(68, ry_top), (1012, ry_top)], fill=(28, 39, 64, 255), width=1)
        d.text((70, ry_mid - 20), _clamp_text(d, lbl, f_lbl, 360.0), font=f_lbl, fill=_INK)
        d.text((70, ry_mid + 5), _clamp_text(d, note, f_note, 360.0), font=f_note, fill=_SUBTLE)
        d.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x1, ry_mid + bar_h // 2], radius=8, fill=(28, 39, 64, 255))
        if val > 0:
            fw = max(10, int((val / max_v) * track_w))
            d.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x0 + fw, ry_mid + bar_h // 2], radius=8, fill=col)
        vt = "0.00%" if abs(val) < 0.005 else f"{val:.2f}%"
        v_col = _MUTED if abs(val) < 0.005 else col
        vw = d.textlength(vt, font=f_val)
        d.text((1012 - vw, ry_mid - 11), vt, font=f_val, fill=v_col)

    # Middle dividend gap visualizer card
    gy0, gy1 = 418, 594
    _draw_shadow_card(img, (40, gy0, 1040, gy1), radius=24)
    d = ImageDraw.Draw(img)
    d.text((70, gy0 + 20), "Ожидаемый дивидендный гэп", font=f_sec, fill=_INK)
    rec_t = f"Закрытие гэпа: +{rec_pct:.2f}%"
    rw_p = int(d.textlength(rec_t, font=f_pill)) + 24
    d.rounded_rectangle([1012 - rw_p, gy0 + 17, 1012, gy0 + 47], radius=10, fill=(18, 42, 68, 255))
    d.text((1012 - rw_p + 12, gy0 + 22), rec_t, font=f_pill, fill=(56, 189, 248, 255))

    box_w = 276
    box_gap = 57
    box_y0, box_y1 = gy0 + 68, gy1 - 24
    steps = (
        ("Цена до отсечки", f"{_fmt_p(px)} ₽", (22, 33, 56, 255), _INK),
        ("Чистый дивиденд", f"{_fmt_p(net_div)} ₽", (64, 22, 36, 255), (*_RED_DARK, 255)),
        ("Ожид. после гэпа", f"{_fmt_p(gap_px)} ₽", (14, 52, 46, 255), (*_GREEN_DARK, 255)),
    )
    for i, (bl, bv, bbg, bfg) in enumerate(steps):
        bx = 70 + i * (box_w + box_gap)
        d.rounded_rectangle([bx, box_y0, bx + box_w, box_y1], radius=14, fill=bbg, outline=(38, 52, 76, 255), width=1)
        d.text((bx + 20, box_y0 + 16), bl, font=f_box_l, fill=_MUTED)
        d.text((bx + 20, box_y0 + 42), _clamp_text(d, bv, f_box_v, box_w - 40), font=f_box_v, fill=bfg)
        if i < 2:
            ax = bx + box_w + 18
            d.text((ax, box_y0 + 26), "→" if i == 1 else "−", font=f_arrow, fill=_SUBTLE)

    ky0, ky1 = 616, 730
    gap = 18
    kw = (w - 80 - gap) // 2
    if qty is not None and net_payout is not None:
        q_s = f"{float(qty):,.2f}".replace(",", " ") if float(qty) % 1 else f"{int(qty):,}".replace(",", " ")
        right_kpi = (
            "Выплата на портфель",
            _fmt_r(float(net_payout)),
            f"Чистыми на {q_s} шт. после НДФЛ {ndfl:.0f}%",
            (*_GREEN_DARK, 255),
        )
    else:
        right_kpi = (
            "Сравнение с LQDT",
            _fmt_pp_2(alpha),
            f"Пакет: /div {label} {div_r:g} 100",
            (*_GREEN_DARK, 255) if alpha >= 0.005 else ((252, 211, 77, 255) if alpha <= -0.005 else _MUTED),
        )
    kpis = (
        ("Чистый дивиденд на акцию", f"{_fmt_p(net_div)} ₽", f"Удержано НДФЛ: {_fmt_p(div_r - net_div)} ₽ ({ndfl:.0f}%)", (*_GREEN_DARK, 255) if net_div > 0 else _MUTED),
        right_kpi,
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _margin_carry_bar_frac(val: float, max_val: float) -> float:
    """Compute perceptually readable sqrt-scaled bar fraction for 1d..365d carry horizons."""
    if val <= 0.0 or max_val <= 0.0:
        return 0.0
    return min(1.0, math.sqrt(val / max_val))


def render_margin_carry_png(
    res: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech margin-loan carry cost & margin-call PNG (/margin)."""
    from PIL import Image, ImageDraw

    def _fmt_r(val: float) -> str:
        return "0 ₽" if abs(val) < 0.5 else f"{val:,.0f} ₽".replace(",", " ")

    notional = float(res.notional_rub)
    lev = float(res.leverage)
    rate = float(res.annual_rate_pct)
    own = float(res.own_capital_rub)
    borrowed = float(res.borrowed_rub)
    daily = float(res.daily_cost_rub)
    weekly = float(res.weekly_cost_rub)
    monthly = float(res.monthly_cost_rub)
    yearly = borrowed * (rate / 100.0)
    drag = float(res.daily_drag_on_own_pct)
    mc_drop = float(res.approx_margin_call_drop_pct)
    own_pct = (own / notional) * 100.0 if notional > 0 else 0.0
    bor_pct = 100.0 - own_pct

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(20, bold=True)
    f_leg = _load_font(14)
    f_lbl = _load_font(18, bold=True)
    f_val = _load_font(19, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = f"Плечо {lev:g}×"
    if lev >= 4:
        b_bg, b_fg = (76, 24, 42, 255), (*_RED_DARK, 255)
    elif lev >= 3:
        b_bg, b_fg = (66, 48, 20, 255), (252, 211, 77, 255)
    else:
        b_bg, b_fg = (20, 48, 78, 255), (56, 189, 248, 255)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=b_bg)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=b_fg)
    draw.text(
        (40, 32),
        _clamp_text(draw, f"Стоимость плеча · {lev:g}×", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            _with_updated_label(
                f"Позиция {_fmt_r(notional)} · Ставка переноса {rate:g}% годовых",
                updated_label,
            ),
            f_sub,
            w - 80,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    # Top capital structure card
    _draw_shadow_card(img, (40, 130, 1040, 280), radius=24)
    d = ImageDraw.Draw(img)
    d.text((76, 152), "Структура позиции: свои и заёмные", font=f_sec, fill=_INK)
    zp = f"Заём {bor_pct:.0f}%"
    zpw = int(d.textlength(zp, font=f_pill)) + 22
    d.rounded_rectangle([1004 - zpw, 148, 1004, 178], radius=10, fill=(56, 42, 18, 255))
    d.text((1004 - zpw + 11, 153), zp, font=f_pill, fill=(252, 211, 77, 255))

    bx0, bx1, by0, by1 = 76, 1004, 198, 234
    tw = bx1 - bx0
    x_split = bx0 + max(18, int((own_pct / 100.0) * tw))
    d.rounded_rectangle([bx0, by0, x_split - 2, by1], radius=8, fill=(56, 189, 248, 255))
    d.rounded_rectangle([x_split + 2, by0, bx1, by1], radius=8, fill=(245, 158, 11, 255))

    d.ellipse([bx0, 249, bx0 + 11, 260], fill=(56, 189, 248, 255))
    own_s = f"Свои: {_fmt_r(own)} ({own_pct:.0f}%)"
    d.text((bx0 + 17, 245), own_s, font=f_leg, fill=_MUTED)
    bx_leg = bx0 + int(d.textlength(own_s, font=f_leg)) + 48
    d.ellipse([bx_leg, 249, bx_leg + 11, 260], fill=(245, 158, 11, 255))
    d.text((bx_leg + 17, 245), f"Заём брокера: {_fmt_r(borrowed)} ({bor_pct:.0f}%)", font=f_leg, fill=_MUTED)

    # Middle carry-cost card
    cy0, cy1 = 302, 594
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)
    d.text((76, cy0 + 20), "Плата за перенос позиции", font=f_sec, fill=_INK)
    drag_t = f"Нагрузка: {drag:.3f}%/день на свои"
    dw = d.textlength(drag_t, font=f_leg)
    d.text((1004 - dw, cy0 + 24), drag_t, font=f_leg, fill=_SUBTLE)
    d.line([(76, cy0 + 56), (1004, cy0 + 56)], fill=(38, 52, 76, 255), width=1)

    c_rows = [
        ("В день", daily, (245, 158, 11, 255)),
        ("В неделю (7 дн.)", weekly, (251, 191, 36, 255)),
        ("В месяц (30 дн.)", monthly, (234, 88, 12, 255)),
        ("В год (365 дн.)", yearly, (244, 63, 94, 255)),
    ]
    max_c = max([1.0, yearly])
    track_x0, track_x1 = 340, 810
    row_h = 56
    for i, (rl, rv, rc_col) in enumerate(c_rows):
        ry_top = cy0 + 62 + i * row_h
        ry_mid = ry_top + row_h // 2
        if i > 0:
            d.line([(76, ry_top), (1004, ry_top)], fill=(28, 39, 64, 255), width=1)
        d.text((76, ry_mid - 10), rl, font=f_lbl, fill=_INK)
        d.rounded_rectangle([track_x0, ry_mid - 10, track_x1, ry_mid + 10], radius=7, fill=(28, 39, 64, 255))
        fw = max(10, int(_margin_carry_bar_frac(rv, max_c) * (track_x1 - track_x0))) if rv > 0 else 0
        if fw > 0:
            d.rounded_rectangle([track_x0, ry_mid - 10, track_x0 + fw, ry_mid + 10], radius=7, fill=rc_col)
        vt = _fmt_r(rv)
        vw = d.textlength(vt, font=f_val)
        d.text((1004 - vw, ry_mid - 11), vt, font=f_val, fill=rc_col if rv > 0 else _MUTED)

    ky0, ky1 = 616, 730
    gap = 18
    kw = (w - 80 - gap) // 2
    mc_col = (*_RED_DARK, 255) if mc_drop < 20.0 else (252, 211, 77, 255)
    mc_sub = "Критическое плечо — маржин-колл сразу" if mc_drop < 0.05 else "Падение позиции до критической маржи"
    m_sub = "Без платы за перенос (ставка 0%)" if rate <= 0 else f"{_fmt_r(daily)}/день · {drag * 30.0:.2f}%/мес. на свои"
    m_col = (252, 211, 77, 255) if monthly > 0 else _MUTED
    kpis = (
        ("Ориентир маржин-колла (25%)", "0.0%" if mc_drop < 0.05 else f"-{mc_drop:.1f}%", mc_sub, mc_col),
        ("Плата за 30 дней", _fmt_r(monthly), m_sub, m_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_kelly_card_png(
    res: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech Kelly Criterion allocation PNG (/kelly)."""
    from PIL import Image, ImageDraw

    src = str(res.source_label)
    wr = float(res.win_rate_pct)
    aw = float(res.avg_win_pct)
    al = float(res.avg_loss_pct)
    rr = float(res.payoff_ratio)
    ev = float(res.expectancy_pct)
    full_k = float(res.full_kelly_pct)
    half_k = float(res.half_kelly_pct)
    qtr_k = float(res.quarter_kelly_pct)
    verdict = str(res.verdict_ru)

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(17, bold=True)
    f_lbl = _load_font(19, bold=True)
    f_note = _load_font(13)
    f_val = _load_font(21, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(27, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = f"EV {_fmt_pct_2(ev)}"
    b_bg, b_fg = _sign_pill(ev, eps=0.005)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=b_bg)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=b_fg)
    draw.text(
        (40, 32),
        _clamp_text(draw, f"Формула Келли · {src}", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            _with_updated_label(
                f"Винрейт {wr:.1f}% · Ср. прибыль +{aw:.2f}% / убыток -{al:.2f}% · R:R = {rr:.2f}",
                updated_label,
            ),
            f_sub,
            w - 80,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    cy0, cy1 = 130, 476
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    rows = [
        ("Полный Келли", "Теоретический максимум — высокая просадка", max(0.0, full_k), (251, 191, 36, 255) if full_k > 0 else (244, 63, 94, 255)),
        ("1/2 Келли (рекоменд.)", "Оптимальный баланс роста и риска (до 25%)", half_k, (52, 211, 153, 255)),
        ("1/4 Келли (консерв.)", "Сдержанный рабочий риск на сделку (до 15%)", qtr_k, (56, 189, 248, 255)),
    ]
    max_k = max([25.0, max(0.0, full_k) * 1.15])
    track_x0, track_x1 = 436, 860
    track_w = track_x1 - track_x0
    row_h = 98
    bar_h = 26

    # Optional dashed 25% safety cap guide behind bars
    if full_k > 25.0:
        x_cap = track_x0 + int((25.0 / max_k) * track_w)
        for dy in range(cy0 + 34, cy1 - 24, 14):
            d.line([(x_cap, dy), (x_cap, min(dy + 7, cy1 - 24))], fill=(148, 163, 184, 190), width=2)
        cw25 = d.textlength("25%", font=f_note)
        d.text((x_cap - cw25 / 2, cy0 + 12), "25%", font=f_note, fill=_SUBTLE)

    for i, (lbl, note, val, col) in enumerate(rows):
        ry_top = cy0 + 26 + i * row_h
        ry_mid = ry_top + row_h // 2
        if i > 0:
            d.line([(72, ry_top), (1008, ry_top)], fill=(28, 39, 64, 255), width=1)
        d.text((74, ry_mid - 22), lbl, font=f_lbl, fill=_INK)
        d.text((74, ry_mid + 6), _clamp_text(d, note, f_note, 344.0), font=f_note, fill=_SUBTLE)

        d.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x1, ry_mid + bar_h // 2], radius=8, fill=(28, 39, 64, 255))
        if val > 0:
            fw = max(10, int((val / max_k) * track_w))
            d.rounded_rectangle([track_x0, ry_mid - bar_h // 2, track_x0 + fw, ry_mid + bar_h // 2], radius=8, fill=col)

        disp_v = full_k if i == 0 else val
        vt = "0.0%" if abs(disp_v) < 0.05 else f"{disp_v:.1f}%"
        v_col = (*_RED_DARK, 255) if disp_v <= -0.05 else (_MUTED if abs(disp_v) < 0.05 else col)
        vw = d.textlength(vt, font=f_val)
        d.text((1006 - vw, ry_mid - 12), vt, font=f_val, fill=v_col)

    # Middle verdict banner card
    vy0, vy1 = 498, 594
    _draw_shadow_card(img, (40, vy0, 1040, vy1), radius=22)
    d = ImageDraw.Draw(img)
    v_dot = (52, 211, 153, 255) if ev >= 0.005 else ((244, 63, 94, 255) if ev <= -0.005 else _MUTED)
    d.ellipse([72, vy0 + 22, 84, vy0 + 34], fill=v_dot)
    d.text((94, vy0 + 18), "Вывод по системе", font=f_sec, fill=_MUTED)
    fv = _fit_font(d, verdict, 932.0, bold=True, start_size=18, min_size=14)
    d.text((72, vy0 + 50 + max(0, (18 - fv.size) // 2)), _clamp_text(d, verdict, fv, 932.0), font=fv, fill=_INK)

    ky0, ky1 = 616, 730
    gap = 18
    kw = (w - 80 - gap) // 2
    ev_col = (*_GREEN_DARK, 255) if ev >= 0.005 else ((*_RED_DARK, 255) if ev <= -0.005 else _MUTED)
    kpis = (
        ("Оптимальный риск (1/2 Келли)", f"{half_k:.1f}%", f"Консервативный (1/4): {qtr_k:.1f}%", (*_GREEN_DARK, 255) if half_k > 0 else _MUTED),
        ("Мат. ожидание на сделку", _fmt_pct_2(ev), f"Винрейт {wr:.1f}% · Соотношение R:R {rr:.2f}×", ev_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_position_size_png(
    plan: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech position sizer & R-multiple map PNG (/riskcalc)."""
    from PIL import Image, ImageDraw

    def _fmt_p(val: float) -> str:
        if abs(val) >= 1000:
            return f"{val:,.1f}".replace(",", " ")
        if abs(val) >= 10:
            return f"{val:.2f}"
        return f"{val:.4f}"

    def _fmt_r(val: float) -> str:
        return "0 ₽" if abs(val) < 0.5 else f"{val:,.0f} ₽".replace(",", " ")

    ticker = str(plan.ticker)
    is_long = (str(plan.side) == "long")
    entry = float(plan.entry_price)
    stop = float(plan.stop_price)
    stop_pct = float(plan.stop_distance_pct)
    risk_rub = float(plan.risk_rub)
    used_def = bool(plan.used_default_risk)
    pos_val = float(plan.position_value_rub)
    qty = float(plan.approx_qty)
    tp2 = float(plan.tp_2r)
    tp3 = float(plan.tp_3r)
    qty_s = f"{qty:,.2f}".replace(",", " ") if qty < 10 else f"{qty:,.0f}".replace(",", " ")

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(20, bold=True)
    f_rul = _load_font(13, bold=True)
    f_tick = _load_font(13)
    f_lbl = _load_font(18)
    f_val = _load_font(19, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = "ЛОНГ" if is_long else "ШОРТ"
    b_bg, b_fg = _side_header_pill(is_long=is_long)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=b_bg)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=b_fg)
    draw.text(
        (40, 32),
        _clamp_text(draw, f"Расчёт позиции · {ticker}", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    stop_sign = "-" if is_long else "+"
    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            _with_updated_label(
                f"Вход {_fmt_p(entry)} · Стоп {_fmt_p(stop)} ({stop_sign}{stop_pct:.2f}%) · Риск {_fmt_r(risk_rub)}",
                updated_label,
            ),
            f_sub,
            w - 80,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    # Top R-multiple target map card
    _draw_shadow_card(img, (40, 130, 1040, 286), radius=24)
    d = ImageDraw.Draw(img)
    d.text((76, 152), "Карта уровней сделки", font=f_sec, fill=_INK)
    qt = f"Объём ~{qty_s} шт."
    qtw = int(d.textlength(qt, font=f_pill)) + 22
    d.rounded_rectangle([1004 - qtw, 148, 1004, 178], radius=10, fill=(18, 42, 68, 255))
    d.text((1004 - qtw + 11, 153), qt, font=f_pill, fill=(56, 189, 248, 255))

    rx0, rx1, ry0, ry1 = 76, 1004, 200, 234
    rw = rx1 - rx0
    seg1 = rx0 + rw // 4          # -1R -> Entry
    seg2 = seg1 + (rw * 2) // 4   # Entry -> +2R
    d.rounded_rectangle([rx0, ry0, seg1 - 3, ry1], radius=8, fill=(92, 28, 48, 255))
    d.rounded_rectangle([seg1 + 3, ry0, seg2 - 3, ry1], radius=8, fill=(20, 83, 68, 255))
    d.rounded_rectangle([seg2 + 3, ry0, rx1, ry1], radius=8, fill=(52, 211, 153, 255))
    d.line([(seg1, ry0 - 6), (seg1, ry1 + 6)], fill=(56, 189, 248, 255), width=4)

    for lbl_r, x_c, col_r in (
        ("-1R Стоп", (rx0 + seg1) / 2, (*_RED_DARK, 255)),
        ("+2R Цель 1", (seg1 + seg2) / 2, (*_GREEN_DARK, 255)),
        ("+3R Цель 2", (seg2 + rx1) / 2, (52, 211, 153, 255)),
    ):
        tw_r = d.textlength(lbl_r, font=f_rul)
        d.text((x_c - tw_r / 2, ry0 + 10), lbl_r, font=f_rul, fill=col_r)

    d.text((rx0, ry1 + 12), f"Стоп {_fmt_p(stop)}", font=f_tick, fill=(*_RED_DARK, 255))
    ew = d.textlength(f"Вход {_fmt_p(entry)}", font=f_tick)
    d.text((seg1 - ew / 2, ry1 + 12), f"Вход {_fmt_p(entry)}", font=f_tick, fill=(56, 189, 248, 255))
    t2w = d.textlength(f"2R {_fmt_p(tp2)}", font=f_tick)
    d.text((seg2 - t2w / 2, ry1 + 12), f"2R {_fmt_p(tp2)}", font=f_tick, fill=(*_GREEN_DARK, 255))
    t3w = d.textlength(f"3R {_fmt_p(tp3)}", font=f_tick)
    d.text((rx1 - t3w, ry1 + 12), f"3R {_fmt_p(tp3)}", font=f_tick, fill=(52, 211, 153, 255))

    # Middle 4-row position breakdown card
    cy0, cy1 = 308, 594
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)
    rows = (
        ("Объём позиции (номинал)", _fmt_r(pos_val), (56, 189, 248, 255)),
        ("Количество бумаг / контрактов", f"~{qty_s} шт.", _INK),
        ("Цель 1 (+2R · прибыль +2× риск)", f"{_fmt_p(tp2)} (+{_fmt_r(risk_rub * 2.0)})", (*_GREEN_DARK, 255)),
        ("Цель 2 (+3R · прибыль +3× риск)", f"{_fmt_p(tp3)} (+{_fmt_r(risk_rub * 3.0)})", (4, 120, 87, 255)),
    )
    row_h = (cy1 - cy0 - 32) // 4
    for i, (rl, rv, rc) in enumerate(rows):
        ry = cy0 + 16 + i * row_h
        ry_mid = ry + row_h // 2
        if i > 0:
            d.line([(76, ry), (1004, ry)], fill=(28, 39, 64, 255), width=1)
        d.text((76, ry_mid - 10), rl, font=f_lbl, fill=_MUTED)
        vw = d.textlength(rv, font=f_val)
        d.text((1004 - vw, ry_mid - 11), rv, font=f_val, fill=rc)

    ky0, ky1 = 616, 730
    gap = 18
    kw = (w - 80 - gap) // 2
    r_sub = "По умолчанию · задайте свой в /risk" if used_def else f"Дистанция до стопа: {stop_pct:.2f}%"
    kpis = (
        ("Риск на сделку", _fmt_r(risk_rub), r_sub, (*_RED_DARK, 255)),
        ("Рекомендуемый объём", _fmt_r(pos_val), f"~{qty_s} шт. по цене {_fmt_p(entry)}", (56, 189, 248, 255)),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_fee_breakdown_png(
    fb: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech MOEX commission & NDFL scenario ladder PNG (/fee)."""
    from PIL import Image, ImageDraw

    def _fmt_p(val: float) -> str:
        if abs(val) >= 1000:
            return f"{val:,.1f}".replace(",", " ")
        if abs(val) >= 10:
            return f"{val:.2f}"
        return f"{val:.4f}"

    def _fmt_r(val: float) -> str:
        return "0 ₽" if abs(val) < 0.5 else f"{val:,.0f} ₽".replace(",", " ")

    label = str(fb.label)
    is_long = (str(fb.side) == "long")
    entry = float(fb.entry_price)
    qty = float(fb.qty)
    notional = float(fb.notional_rub)
    rt_fee = float(fb.roundtrip_fee_rub)
    be_px = float(fb.breakeven_price)
    comm_side = float(fb.commission_pct_per_side)
    ndfl = float(fb.ndfl_pct)
    scenarios = tuple(fb.scenarios or ())
    qty_s = f"{qty:,.2f}".replace(",", " ") if qty % 1 else f"{int(qty):,}".replace(",", " ")

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_mv = _load_font(14, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(20, bold=True)
    f_lbl = _load_font(18, bold=True)
    f_note = _load_font(13)
    f_val = _load_font(19, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = "ЛОНГ" if is_long else "ШОРТ"
    b_bg, b_fg = _side_header_pill(is_long=is_long)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=b_bg)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=b_fg)
    draw.text(
        (40, 32),
        _clamp_text(draw, f"Комиссии и НДФЛ · {label}", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            _with_updated_label(
                f"Объём {qty_s} × {_fmt_p(entry)} = {_fmt_r(notional)} · Круг {comm_side * 2:.2f}% + НДФЛ {ndfl:.0f}%",
                updated_label,
            ),
            f_sub,
            w - 80,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    cy0, cy1 = 130, 594
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)
    d.text((76, cy0 + 22), "Чистая прибыль по сценариям движения", font=f_sec, fill=_INK)
    be_t = f"Безубыток: {_fmt_p(be_px)}"
    bw_p = int(d.textlength(be_t, font=f_pill)) + 22
    d.rounded_rectangle([1004 - bw_p, cy0 + 19, 1004, cy0 + 49], radius=10, fill=(18, 42, 68, 255))
    d.text((1004 - bw_p + 11, cy0 + 24), be_t, font=f_pill, fill=(56, 189, 248, 255))
    d.line([(76, cy0 + 66), (1004, cy0 + 66)], fill=(38, 52, 76, 255), width=2)

    max_abs = max([1.0, *(abs(float(r.net_rub)) for r in scenarios)])
    track_x0, track_x1 = 480, 836
    row_h = 92
    for i, r in enumerate(scenarios[:4]):
        ry_top = cy0 + 78 + i * row_h
        ry_mid = ry_top + row_h // 2
        if i > 0:
            d.line([(76, ry_top), (1004, ry_top)], fill=(28, 39, 64, 255), width=1)
        mv_s = f"+{float(r.move_pct):.1f}%" if is_long else f"-{float(r.move_pct):.1f}%"
        mv_bg = (14, 52, 46, 255) if is_long else (64, 22, 36, 255)
        mv_fg = (*_GREEN_DARK, 255) if is_long else (*_RED_DARK, 255)
        mvw = int(d.textlength(mv_s, font=f_mv)) + 18
        d.rounded_rectangle([76, ry_mid - 26, 76 + mvw, ry_mid - 2], radius=8, fill=mv_bg)
        d.text((76 + 9, ry_mid - 22), mv_s, font=f_mv, fill=mv_fg)
        ex_x = 76 + mvw + 12
        d.text((ex_x, ry_mid - 24), _clamp_text(d, f"Выход {_fmt_p(float(r.exit_price))}", f_lbl, max(80.0, track_x0 - ex_x - 12)), font=f_lbl, fill=_INK)

        sub_s = f"Грязн. {_fmt_r(float(r.gross_rub))} · Ком. {_fmt_r(float(r.commission_rub))} · НДФЛ {_fmt_r(float(r.tax_rub))}"
        d.text((76, ry_mid + 8), _clamp_text(d, sub_s, f_note, 388.0), font=f_note, fill=_SUBTLE)

        d.rounded_rectangle([track_x0, ry_mid - 11, track_x1, ry_mid + 11], radius=8, fill=(28, 39, 64, 255))
        net_v = float(r.net_rub)
        if abs(net_v) >= 0.5:
            fw = max(10, int((abs(net_v) / max_abs) * (track_x1 - track_x0)))
            bar_col = (52, 211, 153, 255) if net_v > 0 else (239, 68, 68, 255)
            d.rounded_rectangle([track_x0, ry_mid - 11, track_x0 + fw, ry_mid + 11], radius=8, fill=bar_col)

        vt = "0 ₽" if abs(net_v) < 0.5 else (f"+{_fmt_r(net_v)}" if net_v > 0 else _fmt_r(net_v))
        vw = d.textlength(vt, font=f_val)
        d.text((1004 - vw, ry_mid - 11), vt, font=f_val, fill=_sign_fg(net_v, eps=0.5))

    ky0, ky1 = 616, 730
    gap = 18
    kw = (w - 80 - gap) // 2
    rt_delta = comm_side * 2 if is_long else -comm_side * 2
    kpis = (
        ("Комиссия за круг", _fmt_r(rt_fee), f"{comm_side:.2f}% вход + {comm_side:.2f}% выход", (252, 211, 77, 255) if rt_fee >= 0.5 else _MUTED),
        ("Точка безубытка", _fmt_p(be_px), f"От входа {_fmt_p(entry)} ({_fmt_pct_2(rt_delta)})", (56, 189, 248, 255)),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _pnl_net_return_pct(net_rub: float, notional_in: float) -> float:
    """Compute net return percentage relative to entry notional (0.0 on zero/non-finite)."""
    if not (math.isfinite(net_rub) and math.isfinite(notional_in)) or notional_in <= 0.0:
        return 0.0
    return (net_rub / notional_in) * 100.0


def _pnl_waterfall_bar_frac(amount_rub: float, max_abs_rub: float) -> float:
    """Compute sqrt-compressed waterfall bar fill fraction in [0.0, 1.0], 0.0 for sub-ruble."""
    val = abs(float(amount_rub))
    if val < 0.5 or max_abs_rub <= 0.0:
        return 0.0
    return min(1.0, math.sqrt(val / max_abs_rub))


def render_trade_pnl_png(
    res: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech net trade P&L waterfall PNG (/pnl)."""
    from PIL import Image, ImageDraw

    def _fmt_p(val: float) -> str:
        if abs(val) >= 1000:
            return f"{val:,.1f}".replace(",", " ")
        if abs(val) >= 10:
            return f"{val:.2f}"
        return f"{val:.4f}"

    def _fmt_r(val: float) -> str:
        return "0 ₽" if abs(val) < 0.5 else f"{val:,.0f} ₽".replace(",", " ")

    is_long = (str(res.side) == "long")
    e_px = float(res.entry_price)
    x_px = float(res.exit_price)
    qty = float(res.qty)
    n_in = float(res.notional_in)
    mv_pct = float(res.move_pct)
    gross = float(res.gross_rub)
    comm = float(res.commission_rub)
    tax = float(res.tax_rub)
    net = float(res.net_rub)
    qty_s = f"{qty:,.2f}".replace(",", " ") if qty % 1 else f"{int(qty):,}".replace(",", " ")

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_ts = _load_font(13)
    f_box_l = _load_font(14)
    f_box_v = _load_font(26, bold=True)
    f_arrow = _load_font(26, bold=True)
    f_lbl = _load_font(18)
    f_lbl_b = _load_font(19, bold=True)
    f_val = _load_font(20, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    badge_txt = "ЛОНГ" if is_long else "ШОРТ"
    b_bg, b_fg = _side_header_pill(is_long=is_long)
    pw = draw.textlength(badge_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 38, px1, 74], radius=14, fill=b_bg)
    draw.text((px0 + 14, 46), badge_txt, font=f_pill, fill=b_fg)
    draw.text(
        (40, 32),
        _clamp_text(draw, "Итог сделки (чистый P&L)", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )

    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_ts)
        draw.text((px1 - uw, 82), updated_label, font=f_ts, fill=_SUBTLE)

    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text(
        (40, 86),
        _clamp_text(
            draw,
            f"Маршрут {_fmt_p(e_px)} → {_fmt_p(x_px)} ({_fmt_pct_2(mv_pct)}) · {qty_s} шт.",
            f_sub,
            sub_max_w,
        ),
        font=f_sub,
        fill=_MUTED,
    )

    # Top route flow card
    _draw_shadow_card(img, (40, 130, 1040, 290), radius=24)
    d = ImageDraw.Draw(img)
    box_w, box_gap = 276, 57
    by0, by1 = 162, 258
    mv_bg, mv_fg = _sign_pill(mv_pct)
    boxes = (
        ("Цена входа", f"{_fmt_p(e_px)} ₽", (22, 33, 56, 255), _INK),
        ("Цена выхода", f"{_fmt_p(x_px)} ₽", (18, 42, 68, 255), (56, 189, 248, 255)),
        ("Движение", _fmt_pct_2(mv_pct), mv_bg, mv_fg),
    )
    for i, (bl, bv, bbg, bfg) in enumerate(boxes):
        bx = 70 + i * (box_w + box_gap)
        d.rounded_rectangle([bx, by0, bx + box_w, by1], radius=16, fill=bbg, outline=(38, 52, 76, 255), width=1)
        d.text((bx + 22, by0 + 18), bl, font=f_box_l, fill=_MUTED)
        _draw_kpi_val(d, bx + 22, by0 + 46, bv, box_w - 44, bfg, base_font=f_box_v)
        if i < 2:
            d.text((bx + box_w + 17, by0 + 30), "→" if i == 0 else "=", font=f_arrow, fill=_SUBTLE)

    # Middle waterfall breakdown card
    cy0, cy1 = 312, 594
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)
    net_col = _sign_fg(net, eps=0.5)
    g_str = "0 ₽" if abs(gross) < 0.5 else (f"+{_fmt_r(gross)}" if gross > 0 else f"-{_fmt_r(abs(gross))}")
    n_str = "0 ₽" if abs(net) < 0.5 else (f"+{_fmt_r(net)}" if net > 0 else f"-{_fmt_r(abs(net))}")
    comm_s = f"-{_fmt_r(comm)}" if comm >= 0.5 else "0 ₽"
    comm_c = (252, 211, 77, 255) if comm >= 0.5 else _MUTED
    tax_s = f"-{_fmt_r(tax)}" if tax >= 0.5 else "0 ₽"
    tax_c = (*_RED_DARK, 255) if tax >= 0.5 else _MUTED
    cost_c = (252, 211, 77, 255) if (comm + tax) >= 0.5 else _MUTED
    gross_bar_col = (16, 185, 129, 255) if gross > 0 else ((244, 63, 94, 255) if gross < 0 else (148, 163, 184, 255))
    net_bar_col = (52, 211, 153, 255) if net > 0 else ((251, 113, 133, 255) if net < 0 else (148, 163, 184, 255))
    rows = (
        ("Результат до расходов (грязными)", g_str, _sign_fg(gross, eps=0.5), False, gross, gross_bar_col),
        ("Комиссия брокера (0.08% круг)", comm_s, comm_c, False, comm, (245, 158, 11, 255)),
        ("НДФЛ 13% (с прибыли)", tax_s, tax_c, False, tax, (239, 68, 68, 255)),
        ("Чистыми на счёт (итог)", n_str, net_col, True, net, net_bar_col),
    )
    bar_x0, bar_x1 = 490, 790
    bar_w = bar_x1 - bar_x0
    max_abs = max(1.0, abs(gross), abs(net), comm, tax)
    row_h = (cy1 - cy0 - 34) // 4
    for i, (rl, rv, rc, is_bold, raw_amt, bar_col) in enumerate(rows):
        ry = cy0 + 17 + i * row_h
        ry_mid = ry + row_h // 2
        if i > 0:
            d.line([(76, ry), (1004, ry)], fill=(38, 52, 76, 255) if is_bold else (28, 39, 64, 255), width=2 if is_bold else 1)
        d.text((76, ry_mid - 11), rl, font=f_lbl_b if is_bold else f_lbl, fill=_INK if is_bold else _MUTED)
        d.rounded_rectangle([bar_x0, ry_mid - 7, bar_x1, ry_mid + 7], radius=5, fill=(28, 39, 64, 255))
        frac = _pnl_waterfall_bar_frac(raw_amt, max_abs)
        if frac > 0.0:
            fill_w = max(10, int(frac * bar_w))
            d.rounded_rectangle([bar_x0, ry_mid - 7, bar_x0 + fill_w, ry_mid + 7], radius=5, fill=bar_col)
        vw = d.textlength(rv, font=f_val)
        d.text((1004 - vw, ry_mid - 11), rv, font=f_val, fill=rc)

    ky0, ky1 = 616, 730
    gap = 18
    kw = (w - 80 - gap) // 2
    net_roi_pct = _pnl_net_return_pct(net, n_in)
    kpis = (
        ("Чистыми на счёт", n_str, f"Чистая: {_fmt_pct_2(net_roi_pct)} · Оборот входа {_fmt_r(n_in)}", net_col),
        ("Суммарные издержки", _fmt_r(comm + tax), f"Комиссия {_fmt_r(comm)} · НДФЛ {_fmt_r(tax)}", cost_c),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _rounded_shares_100(values: Sequence[float]) -> list[int]:
    """Hamilton largest-remainder integer percentages guaranteed to sum to 100 when total > 0."""
    clean = [max(0.0, float(v)) for v in values]
    total = sum(clean)
    if total <= 0:
        return [0 for _ in clean]
    exact = [(v / total) * 100.0 for v in clean]
    floors = [int(x) for x in exact]
    rem = 100 - sum(floors)
    order = sorted(range(len(exact)), key=lambda idx: (exact[idx] - floors[idx], exact[idx]), reverse=True)
    for idx in order[:rem]:
        floors[idx] += 1
    return floors


def _avg_entry_leg_layout(body_y0: int, body_h: int, n_rows: int) -> tuple[int, int]:
    """Return (start_y, row_h) vertically balancing 1..6 leg rows inside the card."""
    safe_rows = max(1, int(n_rows))
    row_h = min(76, max(38, int(body_h) // safe_rows))
    total_h = safe_rows * row_h
    start_y = int(body_y0) + max(0, (int(body_h) - total_h) // 2)
    return start_y, row_h


def render_avg_entry_png(
    res: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech position averaging PNG (/avg)."""
    from PIL import Image, ImageDraw

    def _fmt_p(val: float) -> str:
        if abs(val) >= 1000:
            return f"{val:,.1f}".replace(",", " ")
        if abs(val) >= 10:
            return f"{val:.2f}"
        return f"{val:.4f}"

    def _fmt_r(val: float) -> str:
        return "0 ₽" if abs(val) < 0.5 else f"{val:,.0f} ₽".replace(",", " ")

    def _fmt_q(val: float) -> str:
        return f"{val:,.2f}".replace(",", " ") if val % 1 else f"{int(val):,}".replace(",", " ")

    legs_count = int(getattr(res, "legs_count", 0))
    total_qty = float(getattr(res, "total_qty", 0.0))
    total_cost = float(getattr(res, "total_cost_rub", 0.0))
    avg_px = float(getattr(res, "avg_price", 0.0))
    breakeven = float(getattr(res, "breakeven_long", 0.0))
    delta_pct = float(getattr(res, "delta_vs_first_pct", 0.0))
    legs = tuple(getattr(res, "legs", ()) or ())[:6]
    first_px = float(legs[0][0]) if legs else (avg_px / (1.0 + delta_pct / 100.0) if (1.0 + delta_pct / 100.0) != 0 else avg_px)

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(18, bold=True)
    f_box_l = _load_font(14)
    f_box_v = _load_font(26, bold=True)
    f_box_s = _load_font(13)
    f_arrow = _load_font(24, bold=True)
    f_lbl = _load_font(17, bold=True)
    f_meta = _load_font(15)
    f_val = _load_font(17, bold=True)
    f_kpi_lbl = _load_font(18)
    f_kpi_val = _load_font(26, bold=True)
    f_kpi_sub = _load_font(15)

    pill_txt = f"{legs_count} {_ru_plural(legs_count, 'набор', 'набора', 'наборов')}"
    if delta_pct <= -0.005:
        p_bg, p_fg = (16, 62, 54, 255), (*_GREEN_DARK, 255)
    elif delta_pct >= 0.005:
        p_bg, p_fg = (66, 48, 20, 255), (252, 211, 77, 255)
    else:
        p_bg, p_fg = _PILL_BG, _MUTED
    pw = draw.textlength(pill_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=p_bg)
    draw.text((px0 + 14, 39), pill_txt, font=f_pill, fill=p_fg)
    draw.text(
        (40, 28),
        _clamp_text(draw, "Калькулятор усреднения", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )
    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_box_s)
        draw.text((px1 - uw, 74), updated_label, font=f_box_s, fill=_SUBTLE)

    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text(
        (40, 76),
        _clamp_text(draw, "Средняя цена позиции и безубыток MOEX (+0.08% круг)", f_sub, sub_max_w),
        font=f_sub,
        fill=_MUTED,
    )

    # Top Price Flow Card (y=114..268)
    _draw_shadow_card(img, (40, 114, 1040, 268), radius=24)
    d = ImageDraw.Draw(img)
    box_w, box_gap = 286, 41
    by0, by1 = 140, 242
    if delta_pct <= -0.005:
        avg_bg, avg_fg = (14, 52, 46, 255), (*_GREEN_DARK, 255)
    elif delta_pct >= 0.005:
        avg_bg, avg_fg = (56, 42, 18, 255), (252, 211, 77, 255)
    else:
        avg_bg, avg_fg = (22, 33, 56, 255), _MUTED
    be_bg, be_fg = ((18, 42, 68, 255), (56, 189, 248, 255)) if breakeven > 0 else (_PILL_BG, _MUTED)
    boxes = (
        ("Первая покупка", f"{_fmt_p(first_px)} ₽", "Стартовая цена входа", (22, 33, 56, 255), _INK),
        ("Средняя входа", f"{_fmt_p(avg_px)} ₽", f"{_fmt_pct_2(delta_pct)} к 1-й покупке", avg_bg, avg_fg),
        ("Безубыток (лонг)", f"{_fmt_p(breakeven)} ₽", "+0.08% комиссия кругом", be_bg, be_fg),
    )
    for i, (bl, bv, bs, bbg, bfg) in enumerate(boxes):
        bx = 70 + i * (box_w + box_gap)
        d.rounded_rectangle([bx, by0, bx + box_w, by1], radius=16, fill=bbg, outline=(38, 52, 76, 255), width=1)
        d.text((bx + 20, by0 + 14), bl, font=f_box_l, fill=_MUTED)
        _draw_kpi_val(d, bx + 20, by0 + 38, bv, box_w - 40, bfg, base_font=f_box_v)
        d.text((bx + 20, by0 + 73), _clamp_text(d, bs, f_box_s, box_w - 40), font=f_box_s, fill=_SUBTLE)
        if i < 2:
            d.text((bx + box_w + 11, by0 + 36), "→", font=f_arrow, fill=_SUBTLE)

    # Middle Leg Breakdown Card (y=286..598)
    cy0, cy1 = 286, 598
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)
    d.text((72, cy0 + 22), "Структура докупок по объёму", font=f_sec, fill=_INK)
    right_hdr = "Доля и сумма"
    rhw = d.textlength(right_hdr, font=f_box_s)
    d.text((1004 - rhw, cy0 + 26), right_hdr, font=f_box_s, fill=_SUBTLE)

    if not legs:
        msg = f"Итого наборов: {legs_count} · Общая сумма: {_fmt_r(total_cost)}"
        mw = d.textlength(msg, font=f_sub)
        d.text(((w - mw) / 2, (cy0 + cy1) / 2), msg, font=f_sub, fill=_MUTED)
    else:
        body_y0 = cy0 + 58
        body_h = cy1 - body_y0 - 20
        n_rows = len(legs)
        start_y, row_h = _avg_entry_leg_layout(body_y0, body_h, n_rows)
        bar_x0, bar_x1 = 440, 780
        bar_w = bar_x1 - bar_x0
        leg_costs = [float(p) * float(q) for p, q in legs]
        leg_shares = _rounded_shares_100(leg_costs)
        max_leg_cost = max([1.0, *leg_costs])
        for i, (lp, lq) in enumerate(legs):
            lp_f, lq_f = float(lp), float(lq)
            l_cost = leg_costs[i]
            ry = start_y + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(72, ry), (1004, ry)], fill=(28, 39, 64, 255), width=1)
            d.text((72, ry_mid - 10), f"Набор #{i + 1}", font=f_lbl, fill=_INK)
            pq_txt = f"{_fmt_p(lp_f)} × {_fmt_q(lq_f)} шт."
            d.text((196, ry_mid - 9), _clamp_text(d, pq_txt, f_meta, 228), font=f_meta, fill=_MUTED)

            d.rounded_rectangle([bar_x0, ry_mid - 9, bar_x1, ry_mid + 9], radius=6, fill=(38, 52, 76, 255))
            fill_w = max(10, int((l_cost / max_leg_cost) * bar_w))
            bar_col = (
                (56, 189, 248, 255)
                if i == 0
                else (
                    (148, 163, 184, 255)
                    if abs(lp_f - avg_px) < 1e-6
                    else ((16, 185, 129, 255) if lp_f < avg_px else (245, 158, 11, 255))
                )
            )
            d.rounded_rectangle([bar_x0, ry_mid - 9, bar_x0 + fill_w, ry_mid + 9], radius=6, fill=bar_col)

            val_txt = _clamp_text(d, f"{leg_shares[i]}% · {_fmt_r(l_cost)}", f_val, max(120.0, 1004 - bar_x1 - 16))
            vw = d.textlength(val_txt, font=f_val)
            d.text((1004 - vw, ry_mid - 10), val_txt, font=f_val, fill=_INK)

    # Bottom 2 KPI Cards (y=616..730)
    ky0, ky1 = 616, 730
    gap = 18
    kw = (w - 80 - gap) // 2
    kpis = (
        (
            "Средняя цена / Безубыток",
            f"{_fmt_p(avg_px)} ₽",
            f"Безубыток лонг: {_fmt_p(breakeven)} ₽ ({_fmt_pct_2(delta_pct)})",
            avg_fg,
        ),
        (
            "Общий объём позиции",
            _fmt_r(total_cost),
            f"{_fmt_q(total_qty)} шт. · {legs_count} {_ru_plural(legs_count, 'набор', 'набора', 'наборов')}",
            (56, 189, 248, 255) if total_cost > 0 else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _format_checklist_verdict_counts(n_pass: int, n_warn: int, n_fail: int) -> str:
    """Format localized Russian summary counts for the /check verdict badge."""
    warn_lbl = _ru_plural(n_warn, "риск", "риска", "рисков")
    fail_lbl = _ru_plural(n_fail, "стоп", "стопа", "стопов")
    return f"{n_pass} ОК · {n_warn} {warn_lbl} · {n_fail} {fail_lbl}"


def render_pretrade_checklist_png(
    res: object,
    *,
    last_price: float = 0.0,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech 6-gate pre-trade discipline checklist PNG (/check)."""
    from PIL import Image, ImageDraw

    ticker = str(getattr(res, "ticker", "")).upper()
    side_ru = "ЛОНГ" if str(getattr(res, "side", "long")) == "long" else "ШОРТ"
    score = int(getattr(res, "score", 0))
    max_score = max(1, int(getattr(res, "max_score", 6)))
    gates = tuple(getattr(res, "gates", ()) or ())
    verdict_raw = str(getattr(res, "verdict", "") or "").lstrip("✅⚠️⛔ \t").strip()

    n_pass = sum(1 for g in gates if str(getattr(g, "status", "")) == "pass")
    n_warn = sum(1 for g in gates if str(getattr(g, "status", "")) == "warn")
    n_fail = sum(1 for g in gates if str(getattr(g, "status", "")) == "fail")
    has_fail = n_fail > 0

    if not gates:
        ov_bg, ov_fg, ov_accent = _PILL_BG, _MUTED, (148, 163, 184, 255)
    elif not has_fail and score >= 5:
        ov_bg, ov_fg, ov_accent = (14, 52, 46, 255), (*_GREEN_DARK, 255), (16, 185, 129, 255)
    elif not has_fail and score >= 3:
        ov_bg, ov_fg, ov_accent = (56, 42, 18, 255), (252, 211, 77, 255), (245, 158, 11, 255)
    else:
        ov_bg, ov_fg, ov_accent = (64, 22, 36, 255), (*_RED_DARK, 255), (239, 68, 68, 255)

    w, h = 1080, 800
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(18, bold=True)
    f_status = _load_font(14, bold=True)
    f_sub = _load_font(18)
    f_lbl_b = _load_font(19, bold=True)
    f_kpi_lbl = _load_font(17, bold=True)
    f_verdict = _load_font(21, bold=True)
    f_time = _load_font(13)

    score_txt = f"{score} / {max_score}"
    pw = draw.textlength(score_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 32
    draw.rounded_rectangle([px0, 30, px1, 68], radius=14, fill=ov_bg)
    draw.text((px0 + 16, 38), score_txt, font=f_pill, fill=ov_fg)
    draw.text(
        (40, 28),
        _clamp_text(draw, f"Чек-лист · {ticker} ({side_ru})", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )
    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_time)
        draw.text((px1 - uw, 76), updated_label, font=f_time, fill=_SUBTLE)

    sub_parts = []
    if last_price > 0:
        px_s = f"{last_price:,.2f}".replace(",", " ") if last_price >= 10 else f"{last_price:.4f}"
        sub_parts.append(f"Цена {px_s}")
    sub_parts.append("6 фильтров дисциплины перед входом")
    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else 980.0)
    draw.text((40, 78), _clamp_text(draw, " · ".join(sub_parts), f_sub, sub_max_w), font=f_sub, fill=_MUTED)

    # Main 6-gate scorecard card (y=116..618)
    cy0, cy1 = 116, 618
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    row_h = (cy1 - cy0 - 28) // max(1, len(gates))
    status_styles = {
        "pass": ("OK", (14, 52, 46, 255), (*_GREEN_DARK, 255)),
        "warn": ("РИСК", (56, 42, 18, 255), (252, 211, 77, 255)),
        "fail": ("СТОП", (64, 22, 36, 255), (*_RED_DARK, 255)),
    }
    if gates:
        for i, g in enumerate(gates):
            ry = cy0 + 14 + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(68, ry), (1012, ry)], fill=(28, 39, 64, 255), width=1)
            st_lbl, st_bg, st_fg = status_styles.get(str(getattr(g, "status", "warn")), ("РИСК", (56, 42, 18, 255), (252, 211, 77, 255)))
            d.rounded_rectangle([68, ry_mid - 17, 164, ry_mid + 17], radius=10, fill=st_bg)
            sw = d.textlength(st_lbl, font=f_status)
            d.text((68 + (96 - sw) / 2, ry_mid - 9), st_lbl, font=f_status, fill=st_fg)

            g_title = str(getattr(g, "title", ""))
            g_detail = str(getattr(g, "detail", ""))
            det_col: tuple[int, int, int, int] = (176, 190, 210, 255)
            if g_detail.startswith("Поддержка фона:"):
                det_col = (*_GREEN_DARK, 255)
            elif g_detail.startswith("Конфликтная новость:"):
                det_col = (252, 211, 77, 255)
            d.text((184, ry_mid - 23), _clamp_text(d, g_title, f_lbl_b, 824), font=f_lbl_b, fill=_INK)
            f_d = _fit_font(d, g_detail, 824, bold=False, start_size=16, min_size=13)
            y_off = max(0, (16 - getattr(f_d, "size", 16)) // 2)
            d.text((184, ry_mid + 5 + y_off), _clamp_text(d, g_detail, f_d, 824), font=f_d, fill=det_col)
    else:
        empty_gates = "Фильтры чек-листа не заданы"
        egw = d.textlength(empty_gates, font=f_sub)
        d.text(((40 + 1040 - egw) / 2, (cy0 + cy1) / 2 - 10), empty_gates, font=f_sub, fill=_MUTED)

    # Bottom Verdict Card (y=636..766) with tinted alpha_composite fill + left accent bar
    vy0, vy1 = 636, 766
    _draw_shadow_card(img, (40, vy0, 1040, vy1), radius=24)
    overlay = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    od = ImageDraw.Draw(overlay)
    od.rounded_rectangle([40, vy0, 1040, vy1], radius=24, fill=(ov_bg[0], ov_bg[1], ov_bg[2], 215))
    od.rounded_rectangle([40, vy0, 50, vy1], radius=6, fill=ov_accent)
    img.alpha_composite(overlay)
    d = ImageDraw.Draw(img)

    d.text((76, vy0 + 22), "Вердикт", font=f_kpi_lbl, fill=ov_fg)
    cnt_txt = _format_checklist_verdict_counts(n_pass, n_warn, n_fail)
    cw = d.textlength(cnt_txt, font=f_status)
    d.rounded_rectangle([1010 - int(cw) - 24, vy0 + 18, 1010, vy0 + 48], radius=10, fill=(255, 255, 255, 220))
    d.text((1010 - int(cw) - 12, vy0 + 25), cnt_txt, font=f_status, fill=_INK)

    verdict_txt = verdict_raw or "Ожидание данных чек-листа"
    verdict_fg = _INK if verdict_raw else _MUTED
    max_vw = 930
    if d.textlength(verdict_txt, font=f_verdict) <= max_vw:
        d.text((76, vy0 + 70), verdict_txt, font=f_verdict, fill=verdict_fg)
    else:
        words = verdict_txt.split()
        line1, line2 = "", ""
        for wd in words:
            cand = f"{line1} {wd}".strip()
            if d.textlength(cand, font=f_verdict) <= max_vw and not line2:
                line1 = cand
            else:
                line2 = f"{line2} {wd}".strip()
        d.text((76, vy0 + 54), line1, font=f_verdict, fill=verdict_fg)
        d.text((76, vy0 + 84), _clamp_text(d, line2, f_verdict, max_vw), font=f_verdict, fill=verdict_fg)

    return _to_png_bytes(img)


def render_portfolio_stress_png(
    report: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech MOEX portfolio shock stress-test PNG (/stress)."""
    from PIL import Image, ImageDraw

    def _fmt_r(val: float) -> str:
        return "0 ₽" if abs(val) < 0.5 else f"{val:,.0f} ₽".replace(",", " ")

    def _fmt_rs(val: float) -> str:
        if abs(val) < 0.5:
            return "0 ₽"
        sign = "+" if val > 0 else "-"
        return f"{sign}{abs(val):,.0f} ₽".replace(",", " ")

    source_lbl = str(getattr(report, "source_label", "Портфель"))
    total_exp = float(getattr(report, "total_exposure_rub", 0.0))
    long_exp = float(getattr(report, "long_exposure_rub", 0.0))
    short_exp = float(getattr(report, "short_exposure_rub", 0.0))
    top_ticker = str(getattr(report, "top_risk_ticker", "—"))
    top_share = float(getattr(report, "top_risk_share_pct", 0.0))
    scenarios = sorted(
        getattr(report, "scenarios", ()) or (),
        key=lambda s: float(getattr(s, "shock_pct", 0.0)),
    )

    w, h = 1080, 760
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(15, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(18, bold=True)
    f_kpi_lbl = _load_font(15)
    f_kpi_val = _load_font(23, bold=True)
    f_kpi_sub = _load_font(14)
    f_shock = _load_font(17, bold=True)
    f_val = _load_font(19, bold=True)
    f_pct = _load_font(14)
    f_time = _load_font(13)

    pw = draw.textlength(source_lbl, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=(20, 48, 78, 255))
    draw.text((px0 + 14, 40), source_lbl, font=f_pill, fill=(56, 189, 248, 255))
    draw.text(
        (40, 28),
        _clamp_text(draw, "Стресс-тест портфеля MOEX", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )
    if updated_label:
        uw = draw.textlength(updated_label, font=f_time)
        draw.text((px1 - uw, 74), updated_label, font=f_time, fill=_SUBTLE)

    draw.text(
        (40, 76),
        "Шок-сценарии индекса IMOEX с учётом беты секторов",
        font=f_sub,
        fill=_MUTED,
    )

    # Top 3 KPI mini-cards (y=114..228)
    ky0, ky1 = 114, 228
    gap = 18
    kw = (w - 80 - gap * 2) // 3
    kpis = (
        ("Общая экспозиция", _fmt_r(total_exp), "Суммарный объём позиций", _INK if total_exp > 0 else _MUTED),
        ("Баланс Лонг / Шорт", f"{_fmt_r(long_exp)[:-2]} / {_fmt_r(short_exp)[:-2]}", "Экспозиция в ₽", (56, 189, 248, 255) if total_exp > 0 else _MUTED),
        ("Главный риск", top_ticker, f"{top_share:.0f}% объёма портфеля", (252, 211, 77, 255) if top_share > 0 else _MUTED),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 22, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 44), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 22, ky0 + 46, kval, kw - 44, vcol, base_font=f_kpi_val)
        d.text((kx + 22, ky0 + 84), _clamp_text(d, ksub, f_kpi_sub, kw - 44), font=f_kpi_sub, fill=_SUBTLE)

    # Middle Diverging Shock Chart Card (y=248..598)
    cy0, cy1 = 248, 598
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)
    d.text((72, cy0 + 22), "Влияние шока индекса MOEX на капитал", font=f_sec, fill=_INK)
    beta_note = "Секторная бета 0.95×–1.30×"
    bnw = d.textlength(beta_note, font=f_kpi_sub)
    d.text((1008 - bnw, cy0 + 26), beta_note, font=f_kpi_sub, fill=_SUBTLE)

    x_zero = 520
    neg_max_w = 276  # 240..516
    pos_max_w = 224  # 524..748
    bar_top = cy0 + 74
    bar_bot = cy1 - 24
    max_abs = max([1.0, *(abs(float(getattr(s, "pnl_rub", 0.0))) for s in scenarios)])

    d.line([(x_zero, bar_top - 10), (x_zero, bar_bot)], fill=(51, 65, 85, 255), width=2)
    z_lbl = "0 ₽"
    zw = d.textlength(z_lbl, font=f_time)
    d.text((x_zero - zw / 2, bar_top - 28), z_lbl, font=f_time, fill=_SUBTLE)

    n_sc = max(1, len(scenarios))
    row_h = (bar_bot - bar_top) // n_sc
    for i, s in enumerate(scenarios):
        sh_pct = float(getattr(s, "shock_pct", 0.0))
        pnl_r = float(getattr(s, "pnl_rub", 0.0))
        pnl_p = float(getattr(s, "pnl_pct", 0.0))
        ry = bar_top + i * row_h
        ry_mid = ry + row_h // 2
        if i > 0:
            d.line([(72, ry), (1008, ry)], fill=(28, 39, 64, 255), width=1)

        sh_bg, sh_fg = _sign_pill(sh_pct, eps=0.5)
        sh_txt = f"MOEX {_fmt_pct_0(sh_pct)}"
        d.rounded_rectangle([72, ry_mid - 19, 216, ry_mid + 19], radius=12, fill=sh_bg)
        sw = d.textlength(sh_txt, font=f_shock)
        d.text((72 + (144 - sw) / 2, ry_mid - 10), sh_txt, font=f_shock, fill=sh_fg)

        if abs(pnl_r) < 0.5:
            v_col = _MUTED
        elif pnl_r > 0:
            bw = max(8, int((abs(pnl_r) / max_abs) * pos_max_w))
            d.rounded_rectangle([x_zero + 4, ry_mid - 14, x_zero + 4 + bw, ry_mid + 14], radius=7, fill=(16, 185, 129, 255))
            v_col = (*_GREEN_DARK, 255)
        else:
            bw = max(8, int((abs(pnl_r) / max_abs) * neg_max_w))
            d.rounded_rectangle([x_zero - 4 - bw, ry_mid - 14, x_zero - 4, ry_mid + 14], radius=7, fill=(239, 68, 68, 255))
            v_col = (*_RED_DARK, 255)

        r_txt = _fmt_rs(pnl_r)
        p_txt = f"({_fmt_pct_2(pnl_p)})"
        rw = d.textlength(r_txt, font=f_val)
        pw_r = d.textlength(p_txt, font=f_pct)
        d.text((1008 - rw, ry_mid - 19), r_txt, font=f_val, fill=v_col)
        d.text((1008 - pw_r, ry_mid + 5), p_txt, font=f_pct, fill=_SUBTLE)

    # Bottom Risk Takeaway Card (y=616..728)
    ty0, ty1 = 616, 728
    _draw_shadow_card(img, (40, ty0, 1040, ty1), radius=24)
    d = ImageDraw.Draw(img)
    if scenarios:
        worst = min(scenarios, key=lambda s: float(getattr(s, "pnl_rub", 0.0)))
        best = max(scenarios, key=lambda s: float(getattr(s, "pnl_rub", 0.0)))
        w_rub = float(worst.pnl_rub)
        b_rub = float(best.pnl_rub)
        if abs(w_rub) < 0.5 and abs(b_rub) < 0.5:
            neutral_msg = "Рыночно-нейтральный портфель — расчётное влияние шоков ≈ 0 ₽"
            nmw = d.textlength(neutral_msg, font=f_sub)
            d.text(((w - nmw) / 2, ty0 + 46), neutral_msg, font=f_sub, fill=_MUTED)
        else:
            d.line([(540, ty0 + 22), (540, ty1 - 22)], fill=(38, 52, 76, 255), width=1)
            d.text((74, ty0 + 20), f"Худший сценарий (MOEX {_fmt_pct_0(float(worst.shock_pct))})", font=f_kpi_lbl, fill=_MUTED)
            _draw_kpi_val(d, 74, ty0 + 50, f"{_fmt_rs(w_rub)}  ({_fmt_pct_2(float(worst.pnl_pct))})", 446, _sign_fg(w_rub, eps=0.5), base_font=f_kpi_val)
            d.text((574, ty0 + 20), f"Лучший сценарий (MOEX {_fmt_pct_0(float(best.shock_pct))})", font=f_kpi_lbl, fill=_MUTED)
            _draw_kpi_val(d, 574, ty0 + 50, f"{_fmt_rs(b_rub)}  ({_fmt_pct_2(float(best.pnl_pct))})", 446, _sign_fg(b_rub, eps=0.5), base_font=f_kpi_val)
    else:
        empty_msg = "Нет сценариев шока для расчёта"
        emw = d.textlength(empty_msg, font=f_sub)
        d.text(((w - emw) / 2, ty0 + 46), empty_msg, font=f_sub, fill=_MUTED)

    return _to_png_bytes(img)


def render_recent_signals_png(
    items: Sequence[object],
    *,
    ticker_filter: str = "",
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech live delivered signal tape PNG (/signals)."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru

    rows = tuple(items)[:8]
    n_rows = len(rows)
    row_h = 74
    cy0 = 116
    cy1 = max(270, cy0 + 28 + max(1, n_rows) * row_h)
    ky0 = cy1 + 18
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_dir = _load_font(13, bold=True)
    f_tkr = _load_font(20, bold=True)
    f_ts = _load_font(14)
    f_type = _load_font(15)
    f_out = _load_font(16, bold=True)
    f_kpi_lbl = _load_font(16)
    f_kpi_val = _load_font(25, bold=True)
    f_kpi_sub = _load_font(14)
    f_time = _load_font(13)

    t_flt = (ticker_filter or "").upper().strip()
    title_txt = f"Лента сигналов · {t_flt}" if t_flt else "Лента живых сигналов"
    cnt_txt = f"{n_rows} {_ru_plural(n_rows, 'сигнал', 'сигнала', 'сигналов')}"
    pw = draw.textlength(cnt_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    s_pbg = (20, 48, 78, 255) if n_rows > 0 else _PILL_BG
    s_pfg = (56, 189, 248, 255) if n_rows > 0 else _MUTED
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=s_pbg)
    draw.text((px0 + 14, 39), cnt_txt, font=f_pill, fill=s_pfg)
    draw.text(
        (40, 28),
        _clamp_text(draw, title_txt, f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )
    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_time)
        draw.text((px1 - uw, 74), updated_label, font=f_time, fill=_SUBTLE)

    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text(
        (40, 76),
        _clamp_text(draw, "Последние доставленные сигналы MOEX и FORTS", f_sub, sub_max_w),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    if not rows:
        msg = "Сигналов по фильтру пока нет"
        mw = d.textlength(msg, font=f_sub)
        d.text(((w - mw) / 2, (cy0 + cy1) / 2 - 10), msg, font=f_sub, fill=_MUTED)
    else:
        for i, it in enumerate(rows):
            ry = cy0 + 14 + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(68, ry), (1012, ry)], fill=(28, 39, 64, 255), width=1)

            direction = str(getattr(it, "direction", "") or "").lower().strip()
            if direction == "long":
                d_lbl, d_bg, d_fg = "ЛОНГ", (14, 52, 46, 255), (*_GREEN_DARK, 255)
            elif direction == "short":
                d_lbl, d_bg, d_fg = "ШОРТ", (64, 22, 36, 255), (*_RED_DARK, 255)
            else:
                d_lbl, d_bg, d_fg = "ИНФО", (18, 42, 68, 255), (56, 189, 248, 255)
            d.rounded_rectangle([68, ry_mid - 16, 156, ry_mid + 16], radius=10, fill=d_bg)
            dw = d.textlength(d_lbl, font=f_dir)
            d.text((68 + (88 - dw) / 2, ry_mid - 8), d_lbl, font=f_dir, fill=d_fg)

            tkr = _clamp_text(d, str(getattr(it, "ticker", "")).upper(), f_tkr, 240.0)
            ts_str = _clamp_text(d, str(getattr(it, "delivered_at_msk", "") or ""), f_ts, 340.0)
            sig_lbl = signal_type_label_ru(str(getattr(it, "signal_type", "") or ""))
            d.text((174, ry_mid - 23), tkr, font=f_tkr, fill=_INK)
            tw = d.textlength(tkr, font=f_tkr)
            if ts_str:
                d.text((174 + tw + 12, ry_mid - 19), ts_str, font=f_ts, fill=_SUBTLE)
            d.text((174, ry_mid + 5), _clamp_text(d, sig_lbl, f_type, 620), font=f_type, fill=(176, 190, 210, 255))

            ret = getattr(it, "best_return_pct", None)
            if ret is not None:
                ret_f = float(ret)
                r_txt = _fmt_pct_2(ret_f)
                r_bg, r_fg = _sign_pill(ret_f)
            else:
                r_txt, r_bg, r_fg = "в работе", _PILL_BG, _MUTED
            rw = d.textlength(r_txt, font=f_out)
            rx1 = 1012
            rx0 = rx1 - max(108, int(rw) + 28)
            d.rounded_rectangle([rx0, ry_mid - 18, rx1, ry_mid + 18], radius=11, fill=r_bg)
            d.text((rx0 + (rx1 - rx0 - rw) / 2, ry_mid - 9), r_txt, font=f_out, fill=r_fg)

    n_long = sum(1 for it in rows if str(getattr(it, "direction", "")).lower() == "long")
    n_short = sum(1 for it in rows if str(getattr(it, "direction", "")).lower() == "short")
    n_info = max(0, n_rows - n_long - n_short)
    scored = [it for it in rows if getattr(it, "best_return_pct", None) is not None]
    if scored:
        top = max(scored, key=lambda x: float(x.best_return_pct))
        top_r = float(top.best_return_pct)
        top_val = f"{str(getattr(top, 'ticker', '')).upper()} {_fmt_pct_2(top_r)}"
        top_sub = signal_type_label_ru(str(getattr(top, "signal_type", "") or ""))
        top_col = _sign_fg(top_r)
    elif n_rows > 0:
        top_val = "В расчёте"
        top_sub = "Оценка горизонта в реальном времени"
        top_col = _MUTED
    else:
        top_val = "—"
        top_sub = "Ожидание доставленных сигналов"
        top_col = _MUTED

    gap = 18
    kw = (w - 80 - gap) // 2
    bal_sub = f"Всего в ленте: {n_rows} · инфо: {n_info}" if n_info > 0 else f"Всего в ленте: {n_rows}"
    kpis = (
        ("Баланс направлений", f"{n_long} лонг / {n_short} шорт", bal_sub, (56, 189, 248, 255) if n_rows > 0 else _MUTED),
        ("Лучший исход в ленте", top_val, top_sub, top_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_trade_journal_png(
    trades: Sequence[object],
    *,
    days: int = 30,
    anti_tilt_warning: str | None = None,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech personal trade journal equity & stats PNG (/journal)."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.trade_journal import compute_journal_stats

    stats = compute_journal_stats(trades, days=days)
    filtered = list(stats.get("trades") or [])
    cnt = int(stats.get("count") or 0)
    win_rate = float(stats.get("win_rate") or 0.0)
    total_pct = float(stats.get("total_pct") or 0.0)
    pf = float(stats.get("profit_factor") or 0.0)
    avg_win = float(stats.get("avg_win") or 0.0)
    avg_loss = float(stats.get("avg_loss") or 0.0)
    n_wins = sum(1 for t in filtered if float(getattr(t, "pnl_pct", 0.0)) > 0)
    n_losses = sum(1 for t in filtered if float(getattr(t, "pnl_pct", 0.0)) < 0)
    best = stats.get("best")
    worst = stats.get("worst")
    warn_clean = (anti_tilt_warning or "").lstrip("🧘 \t").strip()

    w = 1080
    h = 804 if warn_clean else 706
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(17, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(18, bold=True)
    f_kpi_lbl = _load_font(15)
    f_kpi_val = _load_font(25, bold=True)
    f_kpi_sub = _load_font(13)
    f_axis = _load_font(13)

    t_txt = _fmt_pct_2(total_pct)
    t_bg, t_fg = _sign_pill(total_pct)
    pw = draw.textlength(t_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 30
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=t_bg)
    draw.text((px0 + 15, 39), t_txt, font=f_pill, fill=t_fg)
    draw.text(
        (40, 28),
        _clamp_text(draw, f"Дневник сделок ({days} дн.)", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )
    if updated_label:
        uw = draw.textlength(updated_label, font=f_axis)
        draw.text((px1 - uw, 74), updated_label, font=f_axis, fill=_SUBTLE)

    draw.text((40, 76), "Личная статистика закрытых сделок и кривая доходности", font=f_sub, fill=_MUTED)

    # Top 4 KPI Mini-Cards (y=114..224)
    ky0, ky1 = 114, 224
    gap = 16
    kw = (w - 80 - gap * 3) // 4
    pf_str = ">99" if pf >= 99 else f"{pf:.2f}"
    pf_col = (*_GREEN_DARK, 255) if pf >= 1.5 else ((56, 189, 248, 255) if pf >= 1.0 else (*_RED_DARK, 255))
    kpis = (
        ("Сделок", f"{cnt}", "Закрытых сделок нет" if cnt == 0 else f"Плюс {n_wins} / Минус {n_losses}", _MUTED if cnt == 0 else _INK),
        ("Точность", "—" if cnt == 0 else f"{win_rate:.0f}%", "Доля прибыльных", _MUTED if cnt == 0 else ((*_GREEN_DARK, 255) if win_rate >= 50 else (252, 211, 77, 255))),
        ("Профит-фактор", "—" if cnt == 0 else pf_str, "Отношение плюс/минус", _MUTED if cnt == 0 else pf_col),
        ("Средний плюс", "—" if cnt == 0 else _fmt_pct_2(avg_win), "Ожидание сделок" if cnt == 0 else f"Минус: {_fmt_pct_2(avg_loss)}", _MUTED if cnt == 0 else _sign_fg(avg_win)),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=20)
        d = ImageDraw.Draw(img)
        d.text((kx + 20, ky0 + 16), _clamp_text(d, klbl, f_kpi_lbl, kw - 40), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 20, ky0 + 43, kval, kw - 40, vcol, base_font=f_kpi_val)
        d.text((kx + 20, ky0 + 82), _clamp_text(d, ksub, f_kpi_sub, kw - 40), font=f_kpi_sub, fill=_SUBTLE)

    # Middle Cumulative Equity Curve Card (y=242..546)
    cy0, cy1 = 242, 546
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)
    d.text((72, cy0 + 22), "Накопленный результат по сделкам (%)", font=f_sec, fill=_INK)
    cnt_note = f"{len(filtered)} {_ru_plural(len(filtered), 'закрытие', 'закрытия', 'закрытий')}"
    cnw = d.textlength(cnt_note, font=f_kpi_sub)
    d.text((1008 - cnw, cy0 + 26), cnt_note, font=f_kpi_sub, fill=_SUBTLE)

    px0_p, px1_p, py0_p, py1_p = 96, 1004, 306, 506
    cum = [0.0]
    acc = 0.0
    for tr in filtered:
        acc += float(getattr(tr, "pnl_pct", 0.0))
        cum.append(acc)
    v_min = min(cum)
    v_max = max(cum)
    span = max(0.5, v_max - v_min)
    pad = span * 0.14
    lo, hi = v_min - pad, v_max + pad

    def _to_y(val: float) -> float:
        return py1_p - ((val - lo) / (hi - lo)) * (py1_p - py0_p)

    # Horizontal gridlines + Y labels
    for frac in (0.0, 0.5, 1.0):
        gv = lo + (hi - lo) * frac
        gy = _to_y(gv)
        d.line([(px0_p, gy), (px1_p, gy)], fill=(28, 39, 64, 255), width=1)
        glbl = _fmt_pct_1(gv)
        glw = d.textlength(glbl, font=f_axis)
        d.text((px0_p - glw - 10, gy - 7), glbl, font=f_axis, fill=_SUBTLE)

    # Dashed 0% baseline
    y_zero = _to_y(0.0)
    if py0_p <= y_zero <= py1_p:
        for dx in range(px0_p, px1_p, 14):
            d.line([(dx, y_zero), (min(dx + 8, px1_p), y_zero)], fill=(148, 163, 184, 190), width=2)

    n_pts = len(cum)
    pts = [
        (px0_p + (idx / max(1, n_pts - 1)) * (px1_p - px0_p), _to_y(val))
        for idx, val in enumerate(cum)
    ]
    line_col = _MUTED if abs(acc) < 0.005 else ((16, 185, 129, 255) if acc > 0 else (239, 68, 68, 255))
    fill_col = (148, 163, 184, 34) if abs(acc) < 0.005 else ((16, 185, 129, 44) if acc > 0 else (239, 68, 68, 44))
    base_y = max(py0_p, min(py1_p, y_zero))
    if len(pts) >= 2:
        overlay = Image.new("RGBA", (w, h), (0, 0, 0, 0))
        od = ImageDraw.Draw(overlay)
        poly = [(pts[0][0], base_y), *pts, (pts[-1][0], base_y)]
        od.polygon(poly, fill=fill_col)
        img.alpha_composite(overlay)
        d = ImageDraw.Draw(img)
        d.line(pts, fill=line_col, width=4, joint="curve")
    for idx_pt in (0, len(pts) - 1):
        cx_pt, cy_pt = pts[idx_pt]
        d.ellipse([cx_pt - 6, cy_pt - 6, cx_pt + 6, cy_pt + 6], fill=line_col, outline=(255, 255, 255, 255), width=2)
    d.text((px0_p, py1_p + 10), "Старт (0%)", font=f_axis, fill=_SUBTLE)
    end_lbl = f"Итог: {_fmt_pct_2(acc)}"
    elw = d.textlength(end_lbl, font=f_axis)
    d.text((px1_p - elw, py1_p + 10), end_lbl, font=f_axis, fill=_sign_fg(acc))

    # Bottom Best / Worst Highlight Card (y=564..676)
    by0, by1 = 564, 676
    _draw_shadow_card(img, (40, by0, 1040, by1), radius=24)
    d = ImageDraw.Draw(img)
    if best is None and worst is None:
        empty_msg = _clamp_text(d, f"Закрытых сделок за {days} дн. пока нет — закрывайте позиции через /pos close", f_sub, 940.0)
        emw = d.textlength(empty_msg, font=f_sub)
        d.text(((w - emw) / 2, by0 + 46), empty_msg, font=f_sub, fill=_MUTED)
    else:
        d.line([(540, by0 + 20), (540, by1 - 20)], fill=(38, 52, 76, 255), width=1)
        if best is not None:
            b_side = "ЛОНГ" if str(getattr(best, "side", "long")) == "long" else "ШОРТ"
            b_pnl = float(getattr(best, "pnl_pct", 0.0))
            d.text((74, by0 + 18), "Лучшая сделка", font=f_kpi_lbl, fill=_MUTED)
            _draw_kpi_val(d, 74, by0 + 44, f"{str(getattr(best, 'ticker', '')).upper()}  {_fmt_pct_2(b_pnl)}", 446, _sign_fg(b_pnl), base_font=f_kpi_val)
            d.text((74, by0 + 82), b_side, font=f_kpi_sub, fill=_SUBTLE)
        if worst is not None:
            w_side = "ЛОНГ" if str(getattr(worst, "side", "long")) == "long" else "ШОРТ"
            w_pnl = float(getattr(worst, "pnl_pct", 0.0))
            d.text((574, by0 + 18), "Худшая сделка", font=f_kpi_lbl, fill=_MUTED)
            _draw_kpi_val(d, 574, by0 + 44, f"{str(getattr(worst, 'ticker', '')).upper()}  {_fmt_pct_2(w_pnl)}", 446, _sign_fg(w_pnl), base_font=f_kpi_val)
            d.text((574, by0 + 82), w_side, font=f_kpi_sub, fill=_SUBTLE)

    # Optional Anti-Tilt Banner (y=694..774)
    if warn_clean:
        wy0, wy1 = 694, 774
        _draw_shadow_card(img, (40, wy0, 1040, wy1), radius=20)
        ov = Image.new("RGBA", (w, h), (0, 0, 0, 0))
        od = ImageDraw.Draw(ov)
        od.rounded_rectangle([40, wy0, 1040, wy1], radius=20, fill=(64, 22, 36, 220))
        od.rounded_rectangle([40, wy0, 50, wy1], radius=6, fill=(239, 68, 68, 255))
        img.alpha_composite(ov)
        d = ImageDraw.Draw(img)
        fw_t = _fit_font(d, warn_clean, 940.0, bold=True, start_size=17, min_size=13)
        d.text((74, wy0 + 29 + max(0, (17 - fw_t.size) // 2)), _clamp_text(d, warn_clean, fw_t, 940.0), font=fw_t, fill=(*_RED_DARK, 255))

    return _to_png_bytes(img)


def _watchlist_kpi_cards(
    live: Sequence[tuple[str, float | None, float, float, str]],
    n_up: int,
    n_down: int,
    n_brk: int,
) -> tuple[
    tuple[str, str, str, tuple[int, int, int, int]],
    tuple[str, str, str, tuple[int, int, int, int]],
]:
    """Build balanced KPI cards for /watch without calling a sole positive ticker an outsider."""
    if not live:
        return (
            ("Лидер роста", "—", "В плюсе: 0 · В минусе: 0", _MUTED),
            ("Уровни PDH / PDL", f"Пробоев: {n_brk}", "Добавьте тикеры через /watch", _MUTED),
        )
    best = max(live, key=lambda r: r[2])
    worst = min(live, key=lambda r: r[2])
    b_val, b_col = f"{best[0]} {_fmt_pct_2(best[2])}", _sign_fg(best[2])
    if len(live) == 1:
        return (
            ("Динамика дня", b_val, f"В плюсе: {n_up} · В минусе: {n_down}", b_col),
            (
                "Уровни PDH / PDL",
                f"Пробоев: {n_brk}",
                "Добавьте тикеры через /watch",
                (56, 189, 248, 255) if n_brk > 0 else _MUTED,
            ),
        )
    left_lbl = "Лидер роста" if best[2] >= 0.005 else "Лучшая бумага"
    right_lbl = "Аутсайдер дня" if worst[2] <= -0.005 else "Слабее списка"
    w_val, w_col = f"{worst[0]} {_fmt_pct_2(worst[2])}", _sign_fg(worst[2])
    return (
        (left_lbl, b_val, f"В плюсе: {n_up} · В минусе: {n_down}", b_col),
        (right_lbl, w_val, f"Пробоев PDH/PDL: {n_brk}", w_col),
    )


def render_watchlist_board_png(
    tickers: Sequence[str],
    *,
    moex_prices: Mapping[str, Mapping[str, float]],
    moex_levels: Mapping[str, Mapping[str, float]],
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech live watchlist board PNG (/watch)."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record

    def _fmt_p(val: float) -> str:
        if abs(val) >= 1000:
            return f"{val:,.1f}".replace(",", " ")
        if abs(val) >= 10:
            return f"{val:.2f}"
        return f"{val:.4f}"

    rows: list[tuple[str, float | None, float, float, str]] = []
    for raw_t in tuple(tickers)[:10]:
        tu = str(raw_t).upper().strip()
        if not tu:
            continue
        hit = lookup_moex_record(tu, moex_prices)
        matched_key, p_rec = hit if hit is not None else ("", None)
        if not p_rec or float(p_rec.get("last") or 0.0) <= 0:
            rows.append((tu, None, 0.0, 0.0, ""))
            continue
        last = float(p_rec["last"])
        chg = float(p_rec.get("change_pct") or 0.0)
        chg5 = float(p_rec.get("change_5m_pct") or 0.0)
        lvl = moex_levels.get(matched_key)
        if not lvl:
            lvl_hit = lookup_moex_record(tu, moex_levels)
            lvl = lvl_hit[1] if lvl_hit is not None else {}
        pdh = float(lvl.get("pdh") or 0.0)
        pdl = float(lvl.get("pdl") or 0.0)
        tag = "Выше PDH" if (pdh > 0 and last > pdh) else ("Ниже PDL" if (pdl > 0 and last < pdl) else "")
        rows.append((tu, last, chg, chg5, tag))

    n_rows = len(rows)
    row_h = 64
    cy0 = 116
    cy1 = max(260, cy0 + 28 + max(1, n_rows) * row_h)
    ky0 = cy1 + 18
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_tkr = _load_font(20, bold=True)
    f_px = _load_font(19, bold=True)
    f_meta = _load_font(15)
    f_chip = _load_font(13, bold=True)
    f_chg = _load_font(17, bold=True)
    f_kpi_lbl = _load_font(16)
    f_kpi_val = _load_font(25, bold=True)
    f_kpi_sub = _load_font(14)
    f_time = _load_font(13)

    cnt_txt = f"{n_rows} {_ru_plural(n_rows, 'бумага', 'бумаги', 'бумаг')}"
    pw = draw.textlength(cnt_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    w_pbg = (20, 48, 78, 255) if n_rows > 0 else _PILL_BG
    w_pfg = (56, 189, 248, 255) if n_rows > 0 else _MUTED
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=w_pbg)
    draw.text((px0 + 14, 39), cnt_txt, font=f_pill, fill=w_pfg)
    draw.text(
        (40, 28),
        _clamp_text(draw, "Избранное MOEX", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )
    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_time)
        draw.text((px1 - uw, 74), updated_label, font=f_time, fill=_SUBTLE)

    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text(
        (40, 76),
        _clamp_text(draw, "Живые котировки, 5-мин импульс и уровни PDH / PDL", f_sub, sub_max_w),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    if not rows:
        msg = "Список избранного пуст — добавьте /watch SBER GD NG"
        mw = d.textlength(msg, font=f_sub)
        d.text(((w - mw) / 2, (cy0 + cy1) / 2 - 10), msg, font=f_sub, fill=_MUTED)
    else:
        for i, (tu, last, chg, chg5, tag) in enumerate(rows):
            ry = cy0 + 14 + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(68, ry), (1012, ry)], fill=(28, 39, 64, 255), width=1)
            d.text((72, ry_mid - 11), _clamp_text(d, tu, f_tkr, 138.0), font=f_tkr, fill=_INK)
            if last is None:
                d.text((220, ry_mid - 9), "ожидание котировки", font=f_meta, fill=_SUBTLE)
                continue
            d.text((220, ry_mid - 11), _fmt_p(last), font=f_px, fill=(203, 213, 225, 255))
            if abs(chg5) >= 0.05:
                m5_col = (*_GREEN_DARK, 255) if chg5 > 0 else (*_RED_DARK, 255)
                d.text((390, ry_mid - 8), f"5м {_fmt_pct_2(chg5)}", font=f_meta, fill=m5_col)
            if tag:
                is_hi = tag == "Выше PDH"
                t_bg = (14, 52, 46, 255) if is_hi else (64, 22, 36, 255)
                t_fg = (*_GREEN_DARK, 255) if is_hi else (*_RED_DARK, 255)
                cw = d.textlength(tag, font=f_chip)
                d.rounded_rectangle([570, ry_mid - 14, 570 + int(cw) + 22, ry_mid + 14], radius=9, fill=t_bg)
                d.text((581, ry_mid - 8), tag, font=f_chip, fill=t_fg)
            c_txt = _fmt_pct_2(chg)
            c_bg, c_fg = _sign_pill(chg)
            cw_r = d.textlength(c_txt, font=f_chg)
            rx1 = 1012
            rx0 = rx1 - max(108, int(cw_r) + 28)
            d.rounded_rectangle([rx0, ry_mid - 18, rx1, ry_mid + 18], radius=11, fill=c_bg)
            d.text((rx0 + (rx1 - rx0 - cw_r) / 2, ry_mid - 9), c_txt, font=f_chg, fill=c_fg)

    live = [r for r in rows if r[1] is not None]
    n_up = sum(1 for r in live if r[2] >= 0.005)
    n_down = sum(1 for r in live if r[2] <= -0.005)
    n_brk = sum(1 for r in live if r[4])
    gap = 18
    kw = (w - 80 - gap) // 2
    kpis = _watchlist_kpi_cards(live, n_up, n_down, n_brk)
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _select_key_level_keys(
    levels_map: Mapping[str, Mapping[str, float]],
    priority_tickers: Sequence[str] = (),
    *,
    today: date | None = None,
) -> list[str]:
    """Select active front-month FORTS & equity keys chronologically with BR -> BM fallback."""
    from datetime import datetime, timedelta

    from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record

    ref_day = today or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    defaults = ("MX", "Si", "CR", "GD", "SV", "BR", "NG", "SBER")
    ordered_keys: list[str] = []
    for t in tuple(priority_tickers) + defaults:
        tu = str(t).upper().strip()
        if not tu:
            continue
        hit = lookup_moex_record(tu, levels_map, today=ref_day)
        matched = hit[0] if hit is not None else None
        if matched and matched not in ordered_keys:
            ordered_keys.append(matched)
    return ordered_keys


def render_key_levels_png(
    levels_map: Mapping[str, Mapping[str, float]],
    *,
    priority_tickers: Sequence[str] = (),
    prices_map: Mapping[str, Mapping[str, float]] | None = None,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech PDH/PDL range-strip gauge PNG (/levels)."""
    from PIL import Image, ImageDraw

    def _fmt_p(val: float) -> str:
        if abs(val) >= 1000:
            return f"{val:,.1f}".replace(",", " ")
        if abs(val) >= 10:
            return f"{val:.2f}"
        return f"{val:.4f}"

    ordered_keys = _select_key_level_keys(levels_map, priority_tickers)

    rows: list[tuple[str, float, float, float]] = []
    for inst in ordered_keys[:8]:
        rec = levels_map[inst]
        pdh = float(rec.get("pdh") or 0.0)
        pdl = float(rec.get("pdl") or 0.0)
        live_last = 0.0
        if prices_map and isinstance(prices_map.get(inst), Mapping):
            live_last = float(prices_map[inst].get("last") or 0.0)
        last = live_last if live_last > 0 else float(rec.get("last") or 0.0)
        if pdh >= pdl > 0 and last > 0:
            rows.append((inst.split("_")[0], last, pdl, pdh))

    n_rows = len(rows)
    row_h = 68
    cy0 = 116
    cy1 = max(270, cy0 + 28 + max(1, n_rows) * row_h)
    ky0 = cy1 + 18
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_tkr = _load_font(19, bold=True)
    f_px = _load_font(15)
    f_lbl = _load_font(12)
    f_stat = _load_font(14, bold=True)
    f_kpi_lbl = _load_font(16)
    f_kpi_val = _load_font(25, bold=True)
    f_kpi_sub = _load_font(14)
    f_time = _load_font(13)

    cnt_txt = f"{n_rows} инстр."
    pw = draw.textlength(cnt_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    l_pbg = (18, 42, 68, 255) if n_rows > 0 else _PILL_BG
    l_pfg = (56, 189, 248, 255) if n_rows > 0 else _MUTED
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=l_pbg)
    draw.text((px0 + 14, 39), cnt_txt, font=f_pill, fill=l_pfg)
    draw.text(
        (40, 28),
        _clamp_text(draw, "Ключевые уровни · PDH / PDL", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )
    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_time)
        draw.text((px1 - uw, 74), updated_label, font=f_time, fill=_SUBTLE)

    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text(
        (40, 76),
        _clamp_text(draw, "Положение цены относительно диапазона пред. сессии (PDH / PDL)", f_sub, sub_max_w),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    above_t: list[str] = []
    below_t: list[str] = []
    if not rows:
        msg = "Уровни обновляются из ClickHouse — повторите через минуту"
        mw = d.textlength(msg, font=f_sub)
        d.text(((w - mw) / 2, (cy0 + cy1) / 2 - 10), msg, font=f_sub, fill=_MUTED)
    else:
        tr_x0, tr_x1 = 320, 820
        in_x0, in_x1 = 384, 756
        for i, (tkr, last, pdl, pdh) in enumerate(rows):
            ry = cy0 + 14 + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(68, ry), (1012, ry)], fill=(28, 39, 64, 255), width=1)

            d.text((70, ry_mid - 20), _clamp_text(d, tkr, f_tkr, 234.0), font=f_tkr, fill=_INK)
            d.text((70, ry_mid + 5), _clamp_text(d, _fmt_p(last), f_px, 234.0), font=f_px, fill=(176, 190, 210, 255))

            d.rounded_rectangle([tr_x0, ry_mid + 4, tr_x1, ry_mid + 12], radius=4, fill=(38, 52, 76, 255))
            d.rounded_rectangle([in_x0, ry_mid + 2, in_x1, ry_mid + 14], radius=5, fill=(20, 48, 78, 255))
            d.line([(in_x0, ry_mid - 4), (in_x0, ry_mid + 18)], fill=(148, 163, 184, 255), width=2)
            d.line([(in_x1, ry_mid - 4), (in_x1, ry_mid + 18)], fill=(148, 163, 184, 255), width=2)

            pdl_lbl = f"PDL {_fmt_p(pdl)}"
            pdh_lbl = f"PDH {_fmt_p(pdh)}"
            d.text((tr_x0, ry_mid - 19), pdl_lbl, font=f_lbl, fill=_MUTED)
            phw = d.textlength(pdh_lbl, font=f_lbl)
            d.text((tr_x1 - phw, ry_mid - 19), pdh_lbl, font=f_lbl, fill=_MUTED)

            span = max(1e-6, pdh - pdl)
            if last > pdh:
                above_t.append(tkr)
                frac = min(1.0, (last - pdh) / (span * 0.5))
                mx = in_x1 + 10 + frac * (tr_x1 - in_x1 - 18)
                m_col = (16, 185, 129, 255)
                s_txt, s_bg, s_fg = "Выше PDH", (14, 52, 46, 255), (*_GREEN_DARK, 255)
            elif last < pdl:
                below_t.append(tkr)
                frac = min(1.0, (pdl - last) / (span * 0.5))
                mx = in_x0 - 10 - frac * (in_x0 - tr_x0 - 18)
                m_col = (239, 68, 68, 255)
                s_txt, s_bg, s_fg = "Ниже PDL", (64, 22, 36, 255), (*_RED_DARK, 255)
            elif abs(pdh - pdl) < 1e-9:
                mx = (in_x0 + in_x1) / 2
                m_col = (148, 163, 184, 255)
                s_txt, s_bg, s_fg = "На уровне", _PILL_BG, _MUTED
            else:
                pct = ((last - pdl) / span) * 100.0
                mx = in_x0 + (pct / 100.0) * (in_x1 - in_x0)
                m_col = (56, 189, 248, 255)
                s_txt, s_bg, s_fg = f"{pct:.0f}% диап.", (18, 42, 68, 255), (56, 189, 248, 255)

            d.ellipse([mx - 8, ry_mid, mx + 8, ry_mid + 16], fill=m_col, outline=(255, 255, 255, 255), width=2)

            sw = d.textlength(s_txt, font=f_stat)
            sx1 = 1012
            sx0 = sx1 - max(116, int(sw) + 26)
            d.rounded_rectangle([sx0, ry_mid - 14, sx1, ry_mid + 18], radius=10, fill=s_bg)
            d.text((sx0 + (sx1 - sx0 - sw) / 2, ry_mid - 6), s_txt, font=f_stat, fill=s_fg)

    gap = 18
    kw = (w - 80 - gap) // 2
    kpis = (
        (
            "Пробои вверх (выше PDH)",
            f"{len(above_t)} инстр.",
            ", ".join(above_t[:6]) if above_t else ("ожидание уровней" if not rows else "Нет пробоев выше PDH"),
            (*_GREEN_DARK, 255) if above_t else _MUTED,
        ),
        (
            "Пробои вниз (ниже PDL)",
            f"{len(below_t)} инстр.",
            ", ".join(below_t[:6]) if below_t else ("ожидание уровней" if not rows else "Нет пробоев ниже PDL"),
            (*_RED_DARK, 255) if below_t else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_metals_board_png(
    quotes: Sequence[object],
    *,
    brent_rub: float | None = None,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech global commodities & Au/Ag ratio PNG (/metals)."""
    from PIL import Image, ImageDraw

    metal_symbols = ("GC=F", "SI=F", "PL=F", "PA=F", "HG=F", "BZ=F", "NG=F")
    energy_syms = {"BZ=F", "NG=F"}
    by_sym = {str(getattr(q, "symbol", "")): q for q in quotes}
    rows = [by_sym[s] for s in metal_symbols if s in by_sym and float(getattr(by_sym[s], "price", 0.0) or 0.0) > 0]

    n_rows = len(rows)
    row_h = 62
    cy0 = 116
    cy1 = max(270, cy0 + 28 + max(1, n_rows) * row_h)
    ky0 = cy1 + 18
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_cat = _load_font(12, bold=True)
    f_lbl = _load_font(18, bold=True)
    f_sym = _load_font(13)
    f_px = _load_font(18, bold=True)
    f_chg = _load_font(16, bold=True)
    f_kpi_lbl = _load_font(16)
    f_kpi_val = _load_font(25, bold=True)
    f_kpi_sub = _load_font(14)
    f_time = _load_font(13)

    cnt_txt = f"{n_rows} котир."
    pw = draw.textlength(cnt_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    m_pbg = (56, 42, 18, 255) if n_rows > 0 else _PILL_BG
    m_pfg = (252, 211, 77, 255) if n_rows > 0 else _MUTED
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=m_pbg)
    draw.text((px0 + 14, 39), cnt_txt, font=f_pill, fill=m_pfg)
    draw.rounded_rectangle((24, 30, 28, 72), radius=2, fill=_DARK_CHART_CYAN)
    draw.text(
        (40, 28),
        _clamp_text(draw, "Глобальное сырьё и металлы", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )
    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_time)
        draw.text((px1 - uw, 74), updated_label, font=f_time, fill=_SUBTLE)

    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text(
        (40, 76),
        _clamp_text(draw, "Ориентиры для фьючерсов FORTS (GD, SV, PT, PD, BR, NG)", f_sub, sub_max_w),
        font=f_sub,
        fill=_MUTED,
    )

    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    if not rows:
        msg = "Глобальные котировки обновляются — повторите через минуту"
        mw = d.textlength(msg, font=f_sub)
        d.text(((w - mw) / 2, (cy0 + cy1) / 2 - 10), msg, font=f_sub, fill=_MUTED)
    else:
        max_abs = max([1.0, *(abs(float(getattr(q, "change_pct", 0.0) or 0.0)) for q in rows)])
        x_zero = 735
        half_w = 100
        for i, q in enumerate(rows):
            sym = str(getattr(q, "symbol", ""))
            lbl = str(getattr(q, "label_ru", sym))
            px = float(getattr(q, "price", 0.0))
            chg = getattr(q, "change_pct", None)
            is_closed = bool(getattr(q, "market_closed", False))
            q_src = str(getattr(q, "source", "") or "")
            chg_f = float(chg) if chg is not None else 0.0
            ry = cy0 + 14 + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(68, ry), (1012, ry)], fill=(28, 39, 64, 255), width=1)

            is_en = sym in energy_syms
            c_lbl, c_bg, c_fg = ("Энергия", (18, 42, 68, 255), (56, 189, 248, 255)) if is_en else ("Металл", (56, 42, 18, 255), (252, 211, 77, 255))
            d.rounded_rectangle([68, ry_mid - 13, 152, ry_mid + 13], radius=8, fill=c_bg)
            clw = d.textlength(c_lbl, font=f_cat)
            d.text((68 + (84 - clw) / 2, ry_mid - 7), c_lbl, font=f_cat, fill=c_fg)

            d.text((168, ry_mid - 18), _clamp_text(d, lbl, f_lbl, 290), font=f_lbl, fill=_INK)
            sym_sub = "спот · USD" if q_src == "spot" else sym
            d.text((168, ry_mid + 6), sym_sub, font=f_sym, fill=_SUBTLE)

            px_txt = f"{px:,.2f}".replace(",", " ")
            pxw = d.textlength(px_txt, font=f_px)
            d.text((600 - pxw, ry_mid - 10), px_txt, font=f_px, fill=(203, 213, 225, 255))

            d.line([(x_zero, ry_mid - 13), (x_zero, ry_mid + 13)], fill=(51, 65, 85, 255), width=1)
            if chg is not None and not is_closed and abs(chg_f) >= 0.01:
                bw = max(6, int((abs(chg_f) / max_abs) * half_w))
                if chg_f > 0:
                    d.rounded_rectangle([x_zero + 2, ry_mid - 7, x_zero + 2 + bw, ry_mid + 7], radius=4, fill=(16, 185, 129, 255))
                else:
                    d.rounded_rectangle([x_zero - 2 - bw, ry_mid - 7, x_zero - 2, ry_mid + 7], radius=4, fill=(239, 68, 68, 255))

            if chg is not None and not is_closed:
                r_txt = _fmt_pct_2(chg_f)
                r_bg, r_fg = _sign_pill(chg_f, eps=0.05)
                r_outline = None
            elif is_closed:
                r_txt, r_bg, r_fg, r_outline = "закрыт", _PILL_BG, _MUTED, (51, 65, 85, 255)
            else:
                r_txt, r_bg, r_fg, r_outline = "—", _PILL_BG, _MUTED, None
            rw = d.textlength(r_txt, font=f_chg)
            rx1 = 1012
            rx0 = rx1 - max(106, int(rw) + 26)
            d.rounded_rectangle([rx0, ry_mid - 16, rx1, ry_mid + 16], radius=10, fill=r_bg, outline=r_outline, width=1)
            d.text((rx0 + (rx1 - rx0 - rw) / 2, ry_mid - 8), r_txt, font=f_chg, fill=r_fg)

    gc_q = by_sym.get("GC=F")
    si_q = by_sym.get("SI=F")
    if gc_q is not None and si_q is not None and float(gc_q.price) > 0 and float(si_q.price) > 0:
        ratio = float(gc_q.price) / float(si_q.price)
        au_val = f"{ratio:.1f}×"
        au_sub = "серебро дёшево к золоту" if ratio >= 80.0 else ("серебро дорого к золоту" if ratio <= 65.0 else "историческая норма")
        au_col = (252, 211, 77, 255)
    else:
        au_val, au_sub, au_col = "—", "ожидание GC=F и SI=F", _MUTED

    if brent_rub is not None and brent_rub > 0:
        br_val = f"{brent_rub:,.0f} ₽".replace(",", " ")
        br_sub = "Ориентир бюджета РФ ~6 700 ₽/барр."
        br_col = (*_GREEN_DARK, 255) if brent_rub >= 6700 else (56, 189, 248, 255)
    else:
        br_val, br_sub, br_col = "—", "ожидание Si и BZ=F", _MUTED

    gap = 18
    kw = (w - 80 - gap) // 2
    kpis = (
        ("Коэффициент Au / Ag", au_val, au_sub, au_col),
        ("Бочка Brent в рублях", br_val, br_sub, br_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_portfolio_radar_png(
    *,
    profile: object,
    alerts: Sequence[object],
    journal: Sequence[object],
    moex_prices: Mapping[str, Mapping[str, float]],
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech unified /portfolio risk radar PNG."""
    from collections import Counter

    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.chart_models import resolve_ticker_industry_ru
    from tinvest_signal_engine.domain.pretrade_checklist import (
        _classify_position_sector,
    )
    from tinvest_signal_engine.domain.trade_journal import (
        compute_journal_stats,
        detect_anti_tilt_warning,
    )
    from tinvest_signal_engine.domain.trader_profile import _lookup_price

    all_pos = tuple(getattr(profile, "positions", ()) or ())
    shown_pos = all_pos[:6]
    wl = tuple(getattr(profile, "watchlist", ()) or ())
    risk_rub = getattr(profile, "risk_rub", None)

    stats = compute_journal_stats(journal, days=30)
    j_cnt = int(stats.get("count") or 0)
    j_wr = float(stats.get("win_rate") or 0.0)
    j_tot = float(stats.get("total_pct") or 0.0)

    warn_txt = ""
    warn_is_tilt = False
    tilt = detect_anti_tilt_warning(journal)
    if tilt:
        warn_txt = tilt.lstrip("🧘 \t").strip()
        warn_is_tilt = True
    elif len(all_pos) >= 2:
        sec_cnt: Counter[str] = Counter()
        for p in all_pos:
            sec_cnt[_classify_position_sector(str(p.ticker))] += 1
        top_sec, top_n = sec_cnt.most_common(1)[0]
        share = top_n / len(all_pos)
        if share > 0.5:
            warn_txt = f"Концентрация риска: {round(share * 100)}% позиций в секторе «{top_sec}» ({top_n}/{len(all_pos)}) — проверьте /stress"

    row_h = 62
    cy0 = 242
    cy1 = max(370, cy0 + 56 + max(1, len(shown_pos)) * row_h + 16)
    wy0 = cy1 + 18
    wy1 = wy0 + 76
    w = 1080
    h = (wy1 + 30) if warn_txt else (cy1 + 30)

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(15, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(18, bold=True)
    f_kpi_lbl = _load_font(15)
    f_kpi_val = _load_font(25, bold=True)
    f_kpi_sub = _load_font(13)
    f_dir = _load_font(13, bold=True)
    f_tkr = _load_font(19, bold=True)
    f_meta = _load_font(14)
    f_val = _load_font(16, bold=True)
    f_time = _load_font(13)

    r_pill = f"Риск {round(float(risk_rub)):,} ₽".replace(",", " ") if risk_rub is not None else "Риск не задан"
    rp_bg = (18, 42, 68, 255) if risk_rub is not None else _PILL_BG
    rp_fg = (56, 189, 248, 255) if risk_rub is not None else _MUTED
    pw = draw.textlength(r_pill, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=rp_bg)
    draw.text((px0 + 14, 40), r_pill, font=f_pill, fill=rp_fg)
    draw.text(
        (40, 28),
        _clamp_text(draw, "Портфель и риск-радар", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )
    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_time)
        draw.text((px1 - uw, 74), updated_label, font=f_time, fill=_SUBTLE)

    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text(
        (40, 76),
        _clamp_text(draw, "Лимит риска, открытые позиции, концентрация и дневник", f_sub, sub_max_w),
        font=f_sub,
        fill=_MUTED,
    )

    # Top 3 KPI Mini-Cards (y=114..224)
    ky0, ky1 = 114, 224
    gap = 18
    kw = (w - 80 - gap * 2) // 3
    j_val = _fmt_pct_2(j_tot) if j_cnt > 0 else "0 сделок"
    j_sub = f"{j_cnt} {_ru_plural(j_cnt, 'сделка', 'сделки', 'сделок')} · в плюс {j_wr:.0f}%" if j_cnt > 0 else "Закрывайте через /pos close"
    j_col = _sign_fg(j_tot) if j_cnt > 0 else _MUTED
    kpis = (
        ("Открытых позиций", f"{len(all_pos)}", f"Избранное: {len(wl)} {_ru_plural(len(wl), 'бумага', 'бумаги', 'бумаг')}", _INK if len(all_pos) > 0 else _MUTED),
        ("Активных алертов", f"{len(alerts)}", "Ценовые уровни /alert", (56, 189, 248, 255) if len(alerts) > 0 else _MUTED),
        ("Дневник (30 дн.)", j_val, j_sub, j_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=20)
        d = ImageDraw.Draw(img)
        d.text((kx + 22, ky0 + 16), _clamp_text(d, klbl, f_kpi_lbl, kw - 44), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 22, ky0 + 43, kval, kw - 44, vcol, base_font=f_kpi_val)
        d.text((kx + 22, ky0 + 82), _clamp_text(d, ksub, f_kpi_sub, kw - 44), font=f_kpi_sub, fill=_SUBTLE)

    # Middle Positions Card (cy0..cy1)
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)
    d.text((72, cy0 + 20), "Открытые позиции (/pos)", font=f_sec, fill=_INK)
    cnt_l = f"{len(all_pos)} {_ru_plural(len(all_pos), 'позиция', 'позиции', 'позиций')}"
    clw = d.textlength(cnt_l, font=f_kpi_sub)
    d.text((1008 - clw, cy0 + 24), cnt_l, font=f_kpi_sub, fill=_SUBTLE)

    if not shown_pos:
        empty_msg = "Открытых позиций нет — добавьте /pos long SBER 270.5"
        mw = d.textlength(empty_msg, font=f_sub)
        d.text(((w - mw) / 2, cy0 + (cy1 - cy0) // 2 + 4), empty_msg, font=f_sub, fill=_MUTED)
    else:
        for i, p in enumerate(shown_pos):
            ry = cy0 + 56 + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(68, ry), (1012, ry)], fill=(28, 39, 64, 255), width=1)
            side = str(getattr(p, "side", "long")).lower()
            is_l = side == "long"
            d_lbl = "ЛОНГ" if is_l else "ШОРТ"
            d_bg = (14, 52, 46, 255) if is_l else (64, 22, 36, 255)
            d_fg = (*_GREEN_DARK, 255) if is_l else (*_RED_DARK, 255)
            d.rounded_rectangle([68, ry_mid - 15, 152, ry_mid + 15], radius=9, fill=d_bg)
            dw = d.textlength(d_lbl, font=f_dir)
            d.text((68 + (84 - dw) / 2, ry_mid - 8), d_lbl, font=f_dir, fill=d_fg)

            tkr = _clamp_text(d, str(getattr(p, "ticker", "")).upper(), f_tkr, 180.0)
            sec_lbl = (
                "Фьючерсы"
                if _classify_position_sector(tkr) == "Фьючерсы"
                else resolve_ticker_industry_ru(tkr)
            )
            epx = float(getattr(p, "entry_price", 0.0))
            d.text((170, ry_mid - 20), tkr, font=f_tkr, fill=_INK)
            tw = d.textlength(tkr, font=f_tkr)
            max_sec_w = max(100.0, 880 - (170 + tw + 12))
            d.text((170 + tw + 12, ry_mid - 15), _clamp_text(d, sec_lbl, f_meta, max_sec_w), font=f_meta, fill=_SUBTLE)

            last = _lookup_price(tkr, moex_prices)
            route = f"Вход {epx:g} → {last:g}" if last else f"Вход {epx:g}"
            d.text((170, ry_mid + 5), _clamp_text(d, route, f_meta, 700.0), font=f_meta, fill=(176, 190, 210, 255))

            if last is not None and epx > 0:
                pnl = ((last - epx) / epx) * 100.0 * (1.0 if is_l else -1.0)
                ptxt = _fmt_pct_2(pnl)
                p_bg, p_fg = _sign_pill(pnl)
            else:
                ptxt, p_bg, p_fg = "—", _PILL_BG, _MUTED
            ptw = d.textlength(ptxt, font=f_val)
            bx1 = 1012
            bx0 = bx1 - max(106, int(ptw) + 26)
            d.rounded_rectangle([bx0, ry_mid - 16, bx1, ry_mid + 16], radius=10, fill=p_bg)
            d.text((bx0 + (bx1 - bx0 - ptw) / 2, ry_mid - 8), ptxt, font=f_val, fill=p_fg)

    if warn_txt:
        _draw_shadow_card(img, (40, wy0, 1040, wy1), radius=20)
        ov = Image.new("RGBA", (w, h), (0, 0, 0, 0))
        od = ImageDraw.Draw(ov)
        bg_c = (64, 22, 36, 220) if warn_is_tilt else (56, 42, 18, 225)
        ac_c = (239, 68, 68, 255) if warn_is_tilt else (245, 158, 11, 255)
        tx_c = (*_RED_DARK, 255) if warn_is_tilt else (252, 211, 77, 255)
        od.rounded_rectangle([40, wy0, 1040, wy1], radius=20, fill=bg_c)
        od.rounded_rectangle([40, wy0, 50, wy1], radius=6, fill=ac_c)
        img.alpha_composite(ov)
        d = ImageDraw.Draw(img)
        f_w_fit = _fit_font(d, warn_txt, 940, bold=True, start_size=16, min_size=13)
        y_off = max(0, (16 - getattr(f_w_fit, "size", 16)) // 2)
        d.text((74, wy0 + 28 + y_off), _clamp_text(d, warn_txt, f_w_fit, 940), font=f_w_fit, fill=tx_c)

    return _to_png_bytes(img)


def _compass_closed_basis_suffix_ru(day: object) -> str:
    """Return Russian closed-day basis suffix (e.g. 'итоги пятницы' / 'итоги четверга') or '' on trading days."""
    from datetime import timedelta as _td

    from tinvest_signal_engine.domain.market_regime import MOEX_HOLIDAY_DATES

    if day.weekday() < 5 and day not in MOEX_HOLIDAY_DATES:  # type: ignore[attr-defined]
        return ""
    wd_gen = ("понедельника", "вторника", "среды", "четверга", "пятницы", "субботы", "воскресенья")
    prev = day - _td(days=1)  # type: ignore[operator]
    for _ in range(14):
        if prev.weekday() < 5 and prev not in MOEX_HOLIDAY_DATES:
            break
        prev = prev - _td(days=1)
    return f"итоги {wd_gen[prev.weekday()]}"


def render_market_compass_png(
    snapshot: object,
    *,
    global_quotes: Sequence[object] = (),
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech MOEX market compass PNG (/market)."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.market_regime import (
        _EQUITY_LABELS_RU,
        _FX_LABELS_RU,
        _PHASE_LABELS_RU,
    )

    phase_ru = _PHASE_LABELS_RU.get(
        getattr(snapshot, "session_phase", None),  # type: ignore[arg-type]
        str(getattr(getattr(snapshot, "session_phase", None), "value", "MOEX")),
    )
    eq_ru = _EQUITY_LABELS_RU.get(
        getattr(snapshot, "equity_regime", None),  # type: ignore[arg-type]
        str(getattr(getattr(snapshot, "equity_regime", None), "value", "")),
    )
    fx_ru = _FX_LABELS_RU.get(
        getattr(snapshot, "fx_contour_regime", None),  # type: ignore[arg-type]
        str(getattr(getattr(snapshot, "fx_contour_regime", None), "value", "")),
    )
    imoex = getattr(snapshot, "imoex_change_pct", None)
    rub = getattr(snapshot, "rub_change_pct", None)
    breadth = getattr(snapshot, "breadth_advancing_ratio", None)
    guidance = str(getattr(snapshot, "trading_guidance_ru", "") or "").strip()
    events = tuple(getattr(snapshot, "calendar_events", ()) or ())[:3]
    quotes = tuple(global_quotes)[:8]

    w, h = 1080, 810
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(15, bold=True)
    f_sub = _load_font(18)
    f_sec = _load_font(18, bold=True)
    f_kpi_lbl = _load_font(15)
    f_kpi_val = _load_font(25, bold=True)
    f_kpi_sub = _load_font(13)
    f_qlbl = _load_font(16, bold=True)
    f_qpx = _load_font(15)
    f_qchg = _load_font(14, bold=True)
    f_body = _load_font(15)
    f_ev_t = _load_font(13, bold=True)
    f_ev_l = _load_font(13)
    f_time = _load_font(13)

    p_txt = _clamp_text(draw, phase_ru, f_pill, 340)
    pw = draw.textlength(p_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    sp_bg, sp_fg = _session_phase_pill(phase_ru)
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=sp_bg)
    draw.text((px0 + 14, 40), p_txt, font=f_pill, fill=sp_fg)
    draw.rounded_rectangle((24, 30, 28, 72), radius=2, fill=_DARK_CHART_CYAN)
    draw.text(
        (40, 28),
        _clamp_text(draw, "Компас рынка · MOEX", f_title, max(200.0, px0 - 40 - 18)),
        font=f_title,
        fill=_INK,
    )
    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_time)
        draw.text((px1 - uw, 74), updated_label, font=f_time, fill=_SUBTLE)

    from datetime import datetime as _dt
    from datetime import timedelta as _td
    from datetime import timezone as _tz

    sub_txt = f"{eq_ru} · {fx_ru}"
    captured_at = getattr(snapshot, "captured_at", None)
    if isinstance(captured_at, _dt):
        msk_dt = captured_at.astimezone(_tz(_td(hours=3)))
        closed_suffix = _compass_closed_basis_suffix_ru(msk_dt.date())
        if closed_suffix:
            sub_txt = f"{sub_txt} · {closed_suffix}"
    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text((40, 76), _clamp_text(draw, sub_txt, f_sub, sub_max_w), font=f_sub, fill=_MUTED)

    # Top 3 KPI Mini-Cards (y=114..224)
    ky0, ky1 = 114, 224
    gap = 18
    kw = (w - 80 - gap * 2) // 3
    if imoex is not None:
        im_f = float(imoex)
        im_val = _fmt_pct_2(im_f)
        im_col = _sign_fg(im_f)
    else:
        im_val, im_col = "—", _MUTED

    if rub is not None:
        rb_f = float(rub)
        rb_val = _fmt_pct_2(rb_f)
        rb_col = _sign_fg(rb_f)
    else:
        rb_val, rb_col = "—", _MUTED

    if breadth is not None:
        br_f = float(breadth)
        br_val = f"{br_f * 100:.0f}%"
        br_col = (*_GREEN_DARK, 255) if br_f >= 0.55 else ((*_RED_DARK, 255) if br_f <= 0.45 else (56, 189, 248, 255))
    else:
        br_val, br_col = "—", _MUTED

    kpis = (
        ("IMOEX", im_val, eq_ru or "Режим рынка", im_col),
        ("Валюта (Si / CR)", rb_val, fx_ru or "Валютный контур", rb_col),
        ("Ширина рынка", br_val, "Доля растущих бумаг", br_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=20)
        d = ImageDraw.Draw(img)
        d.text((kx + 22, ky0 + 16), _clamp_text(d, klbl, f_kpi_lbl, kw - 44), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 22, ky0 + 43, kval, kw - 44, vcol, base_font=f_kpi_val)
        d.text((kx + 22, ky0 + 82), _clamp_text(d, ksub, f_kpi_sub, kw - 44), font=f_kpi_sub, fill=_SUBTLE)

    # Middle Global Backdrop Card (y=242..552, 2 cols x 4 rows)
    cy0, cy1 = 242, 552
    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)
    d.text((70, cy0 + 20), "Глобальный фон", font=f_sec, fill=_INK)
    q_cnt = f"{len(quotes)} {_ru_plural(len(quotes), 'ориентир', 'ориентира', 'ориентиров')}"
    qnw = d.textlength(q_cnt, font=f_kpi_sub)
    d.text((1010 - qnw, cy0 + 24), q_cnt, font=f_kpi_sub, fill=_SUBTLE)

    if not quotes:
        msg = "Котировки обновляются..."
        mw = d.textlength(msg, font=f_sub)
        d.text(((w - mw) / 2, (cy0 + cy1) / 2 + 4), msg, font=f_sub, fill=_MUTED)
    else:
        d.line([(540, cy0 + 62), (540, cy1 - 22)], fill=(38, 52, 76, 255), width=1)
        row_h = (cy1 - cy0 - 78) // 4
        for idx, q in enumerate(quotes):
            col = idx % 2
            row = idx // 2
            x0 = 70 if col == 0 else 564
            x1 = 516 if col == 0 else 1010
            ry = cy0 + 60 + row * row_h
            ry_mid = ry + row_h // 2
            if row > 0:
                d.line([(x0, ry), (x1, ry)], fill=(28, 39, 64, 255), width=1)

            q_lbl = str(getattr(q, "label_ru", getattr(q, "symbol", "")))
            q_px = float(getattr(q, "price", 0.0))
            q_chg = getattr(q, "change_pct", None)
            q_closed = bool(getattr(q, "market_closed", False))
            d.text((x0, ry_mid - 19), _clamp_text(d, q_lbl, f_qlbl, 315), font=f_qlbl, fill=_INK)
            d.text((x0, ry_mid + 4), f"{q_px:,.2f}".replace(",", " "), font=f_qpx, fill=(176, 190, 210, 255))

            if q_chg is not None and not q_closed:
                cf = float(q_chg)
                c_txt = _fmt_pct_2(cf)
                c_bg, c_fg = _sign_pill(cf, eps=0.05)
                c_outline = None
            elif q_closed:
                c_txt, c_bg, c_fg, c_outline = "закрыт", _PILL_BG, _MUTED, (51, 65, 85, 255)
            else:
                c_txt, c_bg, c_fg, c_outline = "—", _PILL_BG, _MUTED, None
            cw = d.textlength(c_txt, font=f_qchg)
            bx0 = x1 - max(88, int(cw) + 22)
            d.rounded_rectangle([bx0, ry_mid - 14, x1, ry_mid + 14], radius=8, fill=c_bg, outline=c_outline, width=1)
            d.text((bx0 + (x1 - bx0 - cw) / 2, ry_mid - 8), c_txt, font=f_qchg, fill=c_fg)

    # Bottom Dual Strip (y=570..780)
    by0, by1 = 570, 780
    bw_tile = 491
    _draw_shadow_card(img, (40, by0, 40 + bw_tile, by1), radius=24)
    _draw_shadow_card(img, (549, by0, 549 + bw_tile, by1), radius=24)
    d = ImageDraw.Draw(img)

    # Left: trading guidance wrapped cleanly up to 5 lines
    d.text((68, by0 + 20), "Ориентир сессии", font=f_sec, fill=_INK)
    g_text = guidance or "Режим без выраженных перекосов."
    all_lines: list[str] = []
    cur = ""
    for wd in g_text.split():
        cand = f"{cur} {wd}".strip()
        if d.textlength(cand, font=f_body) <= 435:
            cur = cand
        else:
            if cur:
                all_lines.append(cur)
            cur = wd
    if cur:
        all_lines.append(cur)
    lines = all_lines[:5]
    if len(all_lines) > 5 and lines:
        lines[4] = _clamp_text(d, f"{lines[4]} …", f_body, 435)
    for li, ln in enumerate(lines):
        d.text((68, by0 + 56 + li * 26), _clamp_text(d, ln, f_body, 435), font=f_body, fill=(203, 213, 225, 255))

    # Right: upcoming events
    d.text((577, by0 + 20), "Ближайшие события", font=f_sec, fill=_INK)
    if not events:
        d.text((577, by0 + 64), "Ближайших макрособытий нет.", font=f_body, fill=_MUTED)
    else:
        for ei, ev in enumerate(events):
            ey = by0 + 58 + ei * 48
            if ei > 0:
                d.line([(577, ey - 6), (1012, ey - 6)], fill=(28, 39, 64, 255), width=1)
            raw_d = str(getattr(ev, "event_date", ""))
            d_parts = raw_d.split("-")
            d_ru = f"{d_parts[2]}.{d_parts[1]}" if len(d_parts) == 3 else raw_d
            t_msk = str(getattr(ev, "time_msk", "")).strip()
            dt_lbl = f"{d_ru} {t_msk} МСК" if t_msk else d_ru
            d.text((577, ey), _clamp_text(d, dt_lbl, f_ev_t, 442), font=f_ev_t, fill=(56, 189, 248, 255))
            d.text((577, ey + 18), _clamp_text(d, str(getattr(ev, "title_ru", "")), f_ev_l, 442), font=f_ev_l, fill=_INK)

    return _to_png_bytes(img)


_CURVE_OVERVIEW_PRIORITY: tuple[str, ...] = (
    "SI", "CR", "MX", "RI", "GD", "GL", "BM", "NG", "SR", "GZ", "SV", "EU", "PT", "PD", "NA",
)
_CURVE_OVERVIEW_RANK: dict[str, int] = {r: i for i, r in enumerate(_CURVE_OVERVIEW_PRIORITY)}


def _curve_overview_bar_frac(carry_pct: float, max_abs: float) -> float:
    """Map annualized carry to [0.0, 1.0] via log1p so extreme seasonal outliers do not crush normal curves."""
    mag = abs(float(carry_pct))
    if mag < 0.05:
        return 0.0
    scale_cap = min(max(5.0, abs(float(max_abs))), 45.0)
    k = 10.0
    return min(1.0, math.log1p(mag / k) / math.log1p(scale_cap / k))


def render_futures_curves_overview_png(
    curves: Sequence[object],
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech multi-asset FORTS curves overview PNG (/curve)."""
    from PIL import Image, ImageDraw

    all_curves = sorted(
        curves,
        key=lambda c: (
            _CURVE_OVERVIEW_RANK.get(str(getattr(c, "root", "")).upper(), 99),
            str(getattr(c, "root", "")).upper(),
        ),
    )
    total_cnt = len(all_curves)
    rows = all_curves[:8]
    n_rows = len(rows)
    row_h = 64
    cy0 = 116
    cy1 = max(270, cy0 + 28 + max(1, n_rows) * row_h)
    ky0 = cy1 + 18
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_root = _load_font(15, bold=True)
    f_name = _load_font(17, bold=True)
    f_meta = _load_font(13)
    f_st = _load_font(13, bold=True)
    f_val = _load_font(18, bold=True)
    f_kpi_lbl = _load_font(16)
    f_kpi_val = _load_font(25, bold=True)
    f_kpi_sub = _load_font(14)
    f_time = _load_font(13)

    cnt_txt = f"{total_cnt} {_ru_plural(total_cnt, 'кривая', 'кривые', 'кривых')}"
    pw = draw.textlength(cnt_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    c_pbg = (18, 42, 68, 255) if total_cnt > 0 else _PILL_BG
    c_pfg = (56, 189, 248, 255) if total_cnt > 0 else _MUTED
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=c_pbg)
    draw.text((px0 + 14, 39), cnt_txt, font=f_pill, fill=c_pfg)
    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_time)
        draw.text((px1 - uw, 74), updated_label, font=f_time, fill=_SUBTLE)

    draw.text((40, 28), _clamp_text(draw, "Кривые фьючерсов FORTS", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)
    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text((40, 76), _clamp_text(draw, "Структура сроков (контанго / бэквордация) и годовое кэри", f_sub, sub_max_w), font=f_sub, fill=_MUTED)

    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    n_cont = 0
    n_back = 0
    for c_all in all_curves:
        s_low = str(getattr(c_all, "structure_label_ru", "") or "").lower()
        if "контанго" in s_low:
            n_cont += 1
        elif "бэкворд" in s_low:
            n_back += 1
    n_flat = max(0, len(all_curves) - n_cont - n_back)
    if not rows:
        msg = "Данных по срочным кривым FORTS пока нет"
        mw = d.textlength(msg, font=f_sub)
        d.text(((w - mw) / 2, (cy0 + cy1) / 2 - 10), msg, font=f_sub, fill=_MUTED)
    else:
        max_abs = max([5.0, *(abs(float(getattr(c, "implied_annual_carry_pct", 0.0))) for c in rows)])
        x_zero = 720
        half_w = 122
        for i, c in enumerate(rows):
            ry = cy0 + 14 + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(68, ry), (1012, ry)], fill=(28, 39, 64, 255), width=1)

            root = str(getattr(c, "root", "")).upper()
            title = str(getattr(c, "title_ru", root))
            pts = tuple(getattr(c, "points", ()) or ())
            span_txt = f"{pts[0].contract} → {pts[-1].contract}" if len(pts) >= 2 else (pts[0].contract if pts else "—")
            struct_raw = str(getattr(c, "structure_label_ru", "") or "")
            struct_low = struct_raw.lower()
            carry = float(getattr(c, "implied_annual_carry_pct", 0.0))
            spread = float(getattr(c, "total_curve_pct", 0.0))

            d.rounded_rectangle([68, ry_mid - 16, 126, ry_mid + 16], radius=9, fill=(18, 42, 68, 255))
            rw_r = d.textlength(root, font=f_root)
            d.text((68 + (58 - rw_r) / 2, ry_mid - 9), root, font=f_root, fill=(56, 189, 248, 255))

            d.text((140, ry_mid - 19), _clamp_text(d, title, f_name, 266), font=f_name, fill=_INK)
            d.text((140, ry_mid + 5), _clamp_text(d, span_txt, f_meta, 266), font=f_meta, fill=_SUBTLE)

            if "контанго" in struct_low:
                s_lbl, s_bg, s_fg = "Контанго", (14, 52, 46, 255), (*_GREEN_DARK, 255)
            elif "бэкворд" in struct_low:
                s_lbl, s_bg, s_fg = "Бэквордация", (56, 42, 18, 255), (252, 211, 77, 255)
            else:
                s_lbl, s_bg, s_fg = "Флэт", _PILL_BG, _MUTED
            d.rounded_rectangle([420, ry_mid - 14, 566, ry_mid + 14], radius=9, fill=s_bg)
            sw = d.textlength(s_lbl, font=f_st)
            d.text((420 + (146 - sw) / 2, ry_mid - 8), s_lbl, font=f_st, fill=s_fg)

            d.line([(x_zero, ry_mid - 13), (x_zero, ry_mid + 13)], fill=(51, 65, 85, 255), width=1)
            if abs(carry) < 0.05:
                v_col = _MUTED
            elif carry > 0:
                bw = max(6, int(_curve_overview_bar_frac(carry, max_abs) * half_w))
                d.rounded_rectangle([x_zero + 2, ry_mid - 7, x_zero + 2 + bw, ry_mid + 7], radius=4, fill=(16, 185, 129, 255))
                v_col = (*_GREEN_DARK, 255)
            else:
                bw = max(6, int(_curve_overview_bar_frac(carry, max_abs) * half_w))
                d.rounded_rectangle([x_zero - 2 - bw, ry_mid - 7, x_zero - 2, ry_mid + 7], radius=4, fill=(245, 158, 11, 255))
                v_col = (252, 211, 77, 255)

            c_txt = f"{_fmt_pct_1(carry)}/г"
            sp_txt = f"спред {_fmt_pct_2(spread)}"
            cw_v = d.textlength(c_txt, font=f_val)
            spw = d.textlength(sp_txt, font=f_meta)
            d.text((1012 - cw_v, ry_mid - 19), c_txt, font=f_val, fill=v_col)
            d.text((1012 - spw, ry_mid + 5), sp_txt, font=f_meta, fill=_SUBTLE)

    if all_curves:
        top = max(all_curves, key=lambda c: float(getattr(c, "implied_annual_carry_pct", 0.0)))
        tc = float(getattr(top, "implied_annual_carry_pct", 0.0))
        l_val = f"{str(getattr(top, 'root', '')).upper()} {_fmt_pct_1(tc)}/г"
        l_sub = str(getattr(top, "title_ru", ""))
        l_col = _MUTED if abs(tc) < 0.05 else ((*_GREEN_DARK, 255) if tc > 0 else (252, 211, 77, 255))
    else:
        l_val, l_sub, l_col = "—", "Ожидание котировок FORTS", _MUTED

    gap = 18
    kw = (w - 80 - gap) // 2
    regime_summary = f"{n_cont} контанго / {n_back} бэкворд."
    if n_flat > 0:
        regime_summary += f" / {n_flat} флэт"
    kpis = (
        ("Макс. кэри (годовых)", l_val, l_sub, l_col),
        (
            "Режим кривых FORTS",
            regime_summary,
            "Нажмите на тикер ниже для графика кривой" if total_cnt > 0 else "Котировки FORTS обновляются автоматически",
            (56, 189, 248, 255) if total_cnt > 0 else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_personal_digest_png(
    data: object,
    *,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech personal executive briefing PNG (/digest)."""
    import re

    from PIL import Image, ImageDraw

    def _strip_html(s: str) -> str:
        return re.sub(r"<[^>]+>", "", str(s or "")).strip()

    clock_str = str(getattr(data, "clock_str", "") or updated_label)
    phase_ru = str(getattr(data, "session_phase_ru", "MOEX") or "MOEX")
    next_ev = str(getattr(data, "next_event_line", "") or "")
    pulse_score = getattr(data, "pulse_score", None)
    pulse_mood = str(getattr(data, "pulse_mood", "") or "")
    breadth_line = str(getattr(data, "breadth_line", "") or "")
    positions = tuple(getattr(data, "positions_summary", ()) or ())[:3]
    watch_movers = tuple(getattr(data, "watch_movers", ()) or ())[:3]
    alerts = tuple(getattr(data, "nearest_alerts", ()) or ())[:3]
    top_news = tuple(getattr(data, "top_news", ()) or ())[:2]
    warn_clean = str(getattr(data, "anti_tilt_warning", "") or "").lstrip("⚠️🧘 \t").strip()

    w = 1080
    h = 840 if warn_clean else 752
    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(14, bold=True)
    f_sub = _load_font(17)
    f_sec = _load_font(18, bold=True)
    f_ssec = _load_font(14, bold=True)
    f_kpi_lbl = _load_font(15)
    f_kpi_val = _load_font(24, bold=True)
    f_kpi_sub = _load_font(13)
    f_row = _load_font(16)
    f_row_b = _load_font(16, bold=True)
    f_chip = _load_font(13, bold=True)
    f_news = _load_font(15)
    f_time = _load_font(13)

    short_phase = phase_ru.split("(", 1)[0].strip() if (len(phase_ru) > 24 and "(" in phase_ru) else phase_ru
    p_txt = _clamp_text(draw, short_phase, f_pill, 320)
    pw = draw.textlength(p_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 26
    sp_bg, sp_fg = _session_phase_pill(phase_ru)
    draw.rounded_rectangle([px0, 32, px1, 64], radius=13, fill=sp_bg)
    draw.text((px0 + 13, 40), p_txt, font=f_pill, fill=sp_fg)
    draw.rounded_rectangle((24, 30, 28, 72), radius=2, fill=_DARK_CHART_CYAN)
    cw_t = 0.0
    if clock_str:
        cw_t = draw.textlength(clock_str, font=f_time)
        draw.text((px1 - cw_t, 72), clock_str, font=f_time, fill=_SUBTLE)

    draw.text((40, 28), _clamp_text(draw, "Личный брифинг MOEX", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)
    sub_max_w = max(300.0, (px1 - cw_t - 56) if clock_str else (w - 80))
    draw.text((40, 76), _clamp_text(draw, next_ev, f_sub, sub_max_w), font=f_sub, fill=_MUTED)

    # Top 3 KPI Mini-Cards (y=114..224)
    ky0, ky1 = 114, 224
    gap = 18
    kw = (w - 80 - gap * 2) // 3
    if pulse_score is not None:
        ps_i = int(pulse_score)
        p_val = f"{ps_i}/100"
        p_col = (*_GREEN_DARK, 255) if ps_i >= 60 else ((*_RED_DARK, 255) if ps_i <= 40 else (56, 189, 248, 255))
    else:
        p_val, p_col = "—", _MUTED

    if breadth_line and " · " in breadth_line:
        br_parts = breadth_line.split(" · ")
        br_main = br_parts[0]
        br_sub = br_parts[1] if len(br_parts) >= 2 else "Ширина рынка MOEX"
    else:
        br_main, br_sub = (breadth_line or "—"), "Ширина рынка MOEX"

    focus_col = (56, 189, 248, 255) if (positions or alerts) else _MUTED
    kpis = (
        ("Пульс MOEX", p_val, pulse_mood or "Оценка фона", p_col),
        ("Ширина рынка", br_main, br_sub, _INK if breadth_line else _MUTED),
        ("Личный фокус", f"{len(positions)} поз. · {len(alerts)} {_ru_plural(len(alerts), 'алерт', 'алерта', 'алертов')}", f"Избранное: {len(watch_movers)} {_ru_plural(len(watch_movers), 'бумага', 'бумаги', 'бумаг')}", focus_col),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=20)
        d = ImageDraw.Draw(img)
        d.text((kx + 22, ky0 + 16), _clamp_text(d, klbl, f_kpi_lbl, kw - 44), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 22, ky0 + 44, kval, kw - 44, vcol, base_font=f_kpi_val)
        d.text((kx + 22, ky0 + 82), _clamp_text(d, ksub, f_kpi_sub, kw - 44), font=f_kpi_sub, fill=_SUBTLE)

    # Middle Dual Briefing Cards (y=242..722)
    cy0, cy1 = 242, 722
    cw_tile = 491
    _draw_shadow_card(img, (40, cy0, 40 + cw_tile, cy1), radius=24)
    _draw_shadow_card(img, (549, cy0, 549 + cw_tile, cy1), radius=24)
    d = ImageDraw.Draw(img)

    def _draw_digest_metric_row(x_left: int, x_right: int, y: int, raw_text: str) -> None:
        clean = _strip_html(raw_text)
        m = re.match(r"^(.*?)\s*\(([+\-−]?\d+(?:\.\d+)?%)\)\s*$", clean)
        if not m:
            d.text((x_left, y + 6), _clamp_text(d, clean, f_row_b, x_right - x_left), font=f_row_b, fill=_INK)
            return
        left_part, pct_str = m.group(1).strip(), m.group(2)
        try:
            pct_val = float(pct_str.rstrip("%").replace("−", "-"))
        except ValueError:
            d.text((x_left, y + 6), _clamp_text(d, clean, f_row_b, x_right - x_left), font=f_row_b, fill=_INK)
            return
        p_bg, p_fg = _sign_pill(pct_val)
        pill_w = max(84, int(d.textlength(pct_str, font=f_chip)) + 20)
        pill_x0 = x_right - pill_w
        d.rounded_rectangle([pill_x0, y, x_right, y + 30], radius=9, fill=p_bg)
        tw_p = d.textlength(pct_str, font=f_chip)
        d.text((pill_x0 + (pill_w - tw_p) / 2, y + 7), pct_str, font=f_chip, fill=p_fg)
        d.text((x_left, y + 6), _clamp_text(d, left_part, f_row_b, max(120.0, pill_x0 - x_left - 12)), font=f_row_b, fill=_INK)

    # Left tile: Positions + Nearest Alerts
    lx = 68
    d.text((lx, cy0 + 22), "Позиции и ближайшие алерты", font=f_sec, fill=_INK)
    d.text((lx, cy0 + 58), "ОТКРЫТЫЕ ПОЗИЦИИ", font=f_ssec, fill=_SUBTLE)
    if not positions:
        d.text((lx, cy0 + 92), "Открытых позиций нет (/pos long SBER 270)", font=f_row, fill=_MUTED)
    else:
        for i, ps in enumerate(positions):
            _draw_digest_metric_row(lx, 503, cy0 + 86 + i * 40, ps)

    d.line([(lx, 462), (503, 462)], fill=(38, 52, 76, 255), width=1)
    d.text((lx, 482), "БЛИЖАЙШИЕ АЛЕРТЫ", font=f_ssec, fill=_SUBTLE)
    if not alerts:
        d.text((lx, 518), "Алертов нет (/alert SBER > 280)", font=f_row, fill=_MUTED)
    else:
        for i, al in enumerate(alerts):
            ay = 516 + i * 56
            a_lbl = f"{str(getattr(al, 'ticker', '')).upper()}  {getattr(al, 'condition_label', '')!s}"
            d.text((lx, ay + 6), _clamp_text(d, a_lbl, f_row_b, 290), font=f_row_b, fill=_INK)
            is_trig = bool(getattr(al, "triggered", False))
            dist = float(getattr(al, "distance_pct", 0.0))
            if is_trig:
                d_txt, a_bg, a_fg = "СРАБОТАЛ", (14, 52, 46, 255), (*_GREEN_DARK, 255)
            elif dist <= 1.0:
                d_txt, a_bg, a_fg = f"ост. {dist:.2f}%", (56, 42, 18, 255), (252, 211, 77, 255)
            else:
                d_txt, a_bg, a_fg = f"ост. {dist:.2f}%", (18, 42, 68, 255), (56, 189, 248, 255)
            dw = d.textlength(d_txt, font=f_chip)
            dx0 = 503 - max(96, int(dw) + 22)
            d.rounded_rectangle([dx0, ay, 503, ay + 30], radius=9, fill=a_bg)
            d.text((dx0 + (503 - dx0 - dw) / 2, ay + 7), d_txt, font=f_chip, fill=a_fg)

    # Right tile: Watchlist Movers + Top News
    rx = 577
    d.text((rx, cy0 + 22), "Избранное и главные новости", font=f_sec, fill=_INK)
    d.text((rx, cy0 + 58), "ТОП ДВИЖЕНИЯ ИЗБРАННОГО", font=f_ssec, fill=_SUBTLE)
    if not watch_movers:
        d.text((rx, cy0 + 92), "Настройте /watch SBER PLZL GD NG", font=f_row, fill=_MUTED)
    else:
        for i, wm in enumerate(watch_movers):
            _draw_digest_metric_row(rx, 1012, cy0 + 86 + i * 40, wm)

    d.line([(rx, 462), (1012, 462)], fill=(38, 52, 76, 255), width=1)
    d.text((rx, 482), "ГЛАВНЫЕ НОВОСТИ", font=f_ssec, fill=_SUBTLE)
    if not top_news:
        d.text((rx, 518), "Высокоимпактных новостей пока нет", font=f_row, fill=_MUTED)
    else:
        for i, (sent, title) in enumerate(top_news):
            ny = 516 + i * 94
            s_up = str(sent or "").upper()
            if s_up == "POSITIVE":
                s_sym, s_bg, s_fg = "+", (14, 52, 46, 255), (*_GREEN_DARK, 255)
            elif s_up == "NEGATIVE":
                s_sym, s_bg, s_fg = "−", (64, 22, 36, 255), (*_RED_DARK, 255)
            else:
                s_sym, s_bg, s_fg = "•", _PILL_BG, _MUTED
            d.rounded_rectangle([rx, ny + 2, rx + 30, ny + 32], radius=8, fill=s_bg)
            sw_s = d.textlength(s_sym, font=f_row_b)
            d.text((rx + (30 - sw_s) / 2, ny + 7), s_sym, font=f_row_b, fill=s_fg)

            # Wrap headline up to 3 lines cleanly
            w_lines: list[str] = []
            cur = ""
            for wd in str(title or "").split():
                cand = f"{cur} {wd}".strip()
                if d.textlength(cand, font=f_news) <= 390:
                    cur = cand
                else:
                    if cur:
                        w_lines.append(cur)
                    cur = wd
                    if len(w_lines) >= 3:
                        break
            if cur and len(w_lines) < 3:
                w_lines.append(cur)
            for li, ln in enumerate(w_lines):
                txt_ln = _clamp_text(d, ln, f_news, 390)
                d.text((rx + 42, ny + li * 23), txt_ln, font=f_news, fill=_INK)

    if warn_clean:
        wy0, wy1 = 740, 812
        _draw_shadow_card(img, (40, wy0, 1040, wy1), radius=20)
        ov = Image.new("RGBA", (w, h), (0, 0, 0, 0))
        od = ImageDraw.Draw(ov)
        od.rounded_rectangle([40, wy0, 1040, wy1], radius=20, fill=(64, 22, 36, 220))
        od.rounded_rectangle([40, wy0, 50, wy1], radius=6, fill=(239, 68, 68, 255))
        img.alpha_composite(ov)
        d = ImageDraw.Draw(img)
        f_w_fit = _fit_font(d, warn_clean, 940, bold=True, start_size=16, min_size=13)
        w_yoff = max(0, (16 - getattr(f_w_fit, "size", 16)) // 2)
        d.text((74, wy0 + 26 + w_yoff), _clamp_text(d, warn_clean, f_w_fit, 940), font=f_w_fit, fill=(*_RED_DARK, 255))

    return _to_png_bytes(img)


def render_alerts_board_png(
    alerts: Sequence[object],
    *,
    moex_prices: Mapping[str, Mapping[str, float]],
    moex_levels: Mapping[str, Mapping[str, float]],
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech active price alerts proximity board PNG (/alert)."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.price_alerts import (
        MAX_ALERTS,
        evaluate_alert_trigger,
    )

    eval_rows: list[tuple[float, bool, object, float | None, float | None]] = []
    for a in alerts:
        trig, cur_px, ref_lvl = evaluate_alert_trigger(
            a,  # type: ignore[arg-type]
            moex_prices=moex_prices,
            moex_levels=moex_levels,
        )
        if trig:
            sort_dist = -1.0
        elif cur_px and ref_lvl and cur_px > 0 and ref_lvl > 0:
            sort_dist = abs(ref_lvl - cur_px) / cur_px * 100.0
        else:
            sort_dist = 9999.0
        eval_rows.append((sort_dist, trig, a, cur_px, ref_lvl))

    eval_rows.sort(key=lambda x: x[0])
    shown = eval_rows[:8]
    n_rows = len(shown)
    row_h = 66
    cy0 = 116
    cy1 = max(270, cy0 + 28 + max(1, n_rows) * row_h)
    ky0 = cy1 + 18
    ky1 = ky0 + 114
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_cond = _load_font(13, bold=True)
    f_tkr = _load_font(19, bold=True)
    f_meta = _load_font(14)
    f_stat = _load_font(15, bold=True)
    f_kpi_lbl = _load_font(16)
    f_kpi_val = _load_font(24, bold=True)
    f_kpi_sub = _load_font(14)
    f_time = _load_font(13)

    cnt_txt = f"{len(alerts)} / {MAX_ALERTS}"
    pw = draw.textlength(cnt_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    a_pbg = (18, 42, 68, 255) if len(alerts) > 0 else _PILL_BG
    a_pfg = (56, 189, 248, 255) if len(alerts) > 0 else _MUTED
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=a_pbg)
    draw.text((px0 + 14, 39), cnt_txt, font=f_pill, fill=a_pfg)
    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_time)
        draw.text((px1 - uw, 74), updated_label, font=f_time, fill=_SUBTLE)

    draw.text((40, 28), _clamp_text(draw, "Активные ценовые алерты", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)
    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text((40, 76), _clamp_text(draw, "Дистанция до срабатывания по ценам MOEX и уровням PDH/PDL", f_sub, sub_max_w), font=f_sub, fill=_MUTED)

    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    n_hot = 0
    if not shown:
        msg = "Активных алертов нет — добавьте /alert SBER > 280"
        mw = d.textlength(msg, font=f_sub)
        d.text(((w - mw) / 2, (cy0 + cy1) / 2 - 10), msg, font=f_sub, fill=_MUTED)
    else:
        bar_x0, bar_x1 = 536, 840
        bar_w = bar_x1 - bar_x0
        for i, (dist_pct, trig, a, cur_px, ref_lvl) in enumerate(shown):
            ry = cy0 + 14 + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(68, ry), (1012, ry)], fill=(28, 39, 64, 255), width=1)

            cond = str(getattr(a, "condition", "")).lower()
            tp = getattr(a, "target_price", None)
            if cond == "gt" and tp is not None:
                c_txt, c_bg, c_fg = f"≥ {float(tp):g}", (14, 52, 46, 255), (*_GREEN_DARK, 255)
            elif cond == "lt" and tp is not None:
                c_txt, c_bg, c_fg = f"≤ {float(tp):g}", (64, 22, 36, 255), (*_RED_DARK, 255)
            elif cond == "pdh":
                c_txt, c_bg, c_fg = "Пробой PDH", (14, 52, 46, 255), (*_GREEN_DARK, 255)
            else:
                c_txt, c_bg, c_fg = "Пробой PDL", (64, 22, 36, 255), (*_RED_DARK, 255)
            d.rounded_rectangle([68, ry_mid - 16, 182, ry_mid + 16], radius=10, fill=c_bg)
            c_clamped = _clamp_text(d, c_txt, f_cond, 104.0)
            cw_c = d.textlength(c_clamped, font=f_cond)
            d.text((68 + (114 - cw_c) / 2, ry_mid - 8), c_clamped, font=f_cond, fill=c_fg)

            tkr = str(getattr(a, "ticker", "")).upper()
            aid = str(getattr(a, "alert_id", ""))
            tkr_c = _clamp_text(d, tkr, f_tkr, 220)
            d.text((198, ry_mid - 20), tkr_c, font=f_tkr, fill=_INK)
            tw = d.textlength(tkr_c, font=f_tkr)
            if aid:
                aid_max_w = max(40.0, 520 - (198 + tw + 10))
                d.text((198 + tw + 10, ry_mid - 16), _clamp_text(d, f"#{aid}", f_meta, aid_max_w), font=f_meta, fill=_SUBTLE)

            if cur_px is not None and ref_lvl is not None:
                route = f"Сейчас {cur_px:g} → цель {ref_lvl:g}"
            elif cur_px is not None:
                route = f"Сейчас {cur_px:g} · ожидание уровня"
            else:
                route = "Ожидание котировки"
            d.text((198, ry_mid + 5), _clamp_text(d, route, f_meta, 322), font=f_meta, fill=(176, 190, 210, 255))

            has_dist = dist_pct < 9000.0
            if trig or (has_dist and dist_pct <= 1.0):
                n_hot += 1
            d.rounded_rectangle([bar_x0, ry_mid - 8, bar_x1, ry_mid + 8], radius=6, fill=(38, 52, 76, 255))
            if trig:
                d.rounded_rectangle([bar_x0, ry_mid - 8, bar_x1, ry_mid + 8], radius=6, fill=(16, 185, 129, 255))
                s_txt, s_bg, s_fg = "СРАБОТАЛ", (14, 52, 46, 255), (*_GREEN_DARK, 255)
            elif has_dist:
                prox = max(0.06, min(1.0, 1.0 - dist_pct / 5.0))
                fill_w = max(12, int(prox * bar_w))
                b_col = (245, 158, 11, 255) if dist_pct <= 1.0 else (56, 189, 248, 255)
                d.rounded_rectangle([bar_x0, ry_mid - 8, bar_x0 + fill_w, ry_mid + 8], radius=6, fill=b_col)
                s_txt = f"ост. {dist_pct:.2f}%"
                s_bg = (56, 42, 18, 255) if dist_pct <= 1.0 else (18, 42, 68, 255)
                s_fg = (252, 211, 77, 255) if dist_pct <= 1.0 else (56, 189, 248, 255)
            else:
                s_txt, s_bg, s_fg = "—", _PILL_BG, _MUTED

            s_clamped = _clamp_text(d, s_txt, f_stat, 140)
            sw = d.textlength(s_clamped, font=f_stat)
            rx1 = 1012
            rx0 = rx1 - max(118, int(sw) + 26)
            d.rounded_rectangle([rx0, ry_mid - 16, rx1, ry_mid + 16], radius=10, fill=s_bg)
            d.text((rx0 + (rx1 - rx0 - sw) / 2, ry_mid - 9), s_clamped, font=f_stat, fill=s_fg)

    if eval_rows:
        top_dist, top_trig, top_a, top_cur, top_ref = eval_rows[0]
        top_tkr = str(getattr(top_a, "ticker", "")).upper()
        if top_trig:
            l_val, l_col = f"{top_tkr} · Сработал", (*_GREEN_DARK, 255)
        elif top_dist < 9000.0:
            l_val = f"{top_tkr} · ост. {top_dist:.2f}%"
            l_col = (252, 211, 77, 255) if top_dist <= 1.0 else (56, 189, 248, 255)
        else:
            l_val, l_col = top_tkr, _MUTED
        l_sub = (
            f"Сейчас {top_cur:g} → цель {top_ref:g}"
            if (top_cur is not None and top_ref is not None)
            else "Ожидание котировки"
        )
    else:
        l_val, l_sub, l_col = "—", "Добавьте /alert SBER > 280", _MUTED

    gap = 18
    kw = (w - 80 - gap) // 2
    kpis = (
        ("Ближайший алерт", l_val, l_sub, l_col),
        (
            "Покрытие алертов",
            f"{len(alerts)} из {MAX_ALERTS}",
            f"В пределах 1%: {n_hot} · Удалить: кнопки ниже" if len(alerts) > 0 else "Добавьте первый уровень через /alert",
            (56, 189, 248, 255) if len(alerts) > 0 else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 18), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 46, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 83), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def render_notes_board_png(
    notes: Sequence[object],
    *,
    moex_prices: Mapping[str, Mapping[str, float]] | None = None,
    updated_label: str = "",
) -> bytes:
    """Render clean light fintech personal trade ideas scratchpad PNG (/note)."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.trader_notes import MAX_NOTES, _lookup_note_quote

    rows = tuple(notes)[-8:][::-1]
    n_rows = len(rows)
    row_h = 72
    cy0 = 116
    cy1 = max(260, cy0 + 28 + max(1, n_rows) * row_h)
    ky0 = cy1 + 18
    ky1 = ky0 + 104
    w, h = 1080, ky1 + 30

    img = Image.new("RGBA", (w, h), _BG)
    draw = ImageDraw.Draw(img)

    f_title = _load_font(36, bold=True)
    f_pill = _load_font(16, bold=True)
    f_sub = _load_font(18)
    f_id = _load_font(13, bold=True)
    f_ts = _load_font(13)
    f_txt = _load_font(18, bold=True)
    f_q = _load_font(15, bold=True)
    f_kpi_lbl = _load_font(15)
    f_kpi_val = _load_font(24, bold=True)
    f_kpi_sub = _load_font(13)

    cnt_txt = f"{len(notes)} / {MAX_NOTES}"
    pw = draw.textlength(cnt_txt, font=f_pill)
    px1 = w - 40
    px0 = px1 - int(pw) - 28
    n_pbg = (18, 42, 68, 255) if len(notes) > 0 else _PILL_BG
    n_pfg = (56, 189, 248, 255) if len(notes) > 0 else _MUTED
    draw.rounded_rectangle([px0, 32, px1, 66], radius=14, fill=n_pbg)
    draw.text((px0 + 14, 39), cnt_txt, font=f_pill, fill=n_pfg)
    uw = 0.0
    if updated_label:
        uw = draw.textlength(updated_label, font=f_ts)
        draw.text((px1 - uw, 74), updated_label, font=f_ts, fill=_SUBTLE)

    draw.text((40, 28), _clamp_text(draw, "Торговые заметки", f_title, max(200.0, px0 - 40 - 18)), font=f_title, fill=_INK)
    sub_max_w = max(300.0, (px1 - uw - 56) if updated_label else (w - 80))
    draw.text((40, 76), _clamp_text(draw, "Идеи, уровни наблюдения и живые котировки MOEX", f_sub, sub_max_w), font=f_sub, fill=_MUTED)

    _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=26)
    d = ImageDraw.Draw(img)

    n_tagged = 0
    if not rows:
        msg = "Заметок пока нет — /note SBER тест уровня 275"
        mw = d.textlength(msg, font=f_sub)
        d.text(((w - mw) / 2, (cy0 + cy1) / 2 - 10), msg, font=f_sub, fill=_MUTED)
    else:
        for i, n in enumerate(rows):
            ry = cy0 + 14 + i * row_h
            ry_mid = ry + row_h // 2
            if i > 0:
                d.line([(68, ry), (1012, ry)], fill=(28, 39, 64, 255), width=1)

            nid = f"#{getattr(n, 'note_id', '')!s}"
            ts_str = str(getattr(n, "created_at_msk", "") or "")
            ntext = str(getattr(n, "text", "") or "")

            d.rounded_rectangle([68, ry_mid - 24, 146, ry_mid - 2], radius=7, fill=_PILL_BG)
            nid_c = _clamp_text(d, nid, f_id, 68)
            idw = d.textlength(nid_c, font=f_id)
            d.text((68 + (78 - idw) / 2, ry_mid - 20), nid_c, font=f_id, fill=(176, 190, 210, 255))

            q = _lookup_note_quote(ntext, moex_prices)
            if q is not None:
                n_tagged += 1
                last, chg = q
                q_txt = f"{last:g} ({_fmt_pct_2(chg)})"
                q_bg, q_fg = _sign_pill(chg, eps=0.05)
                qw = d.textlength(q_txt, font=f_q)
                qx1 = 1012
                qx0 = qx1 - max(142, int(qw) + 28)
                d.rounded_rectangle([qx0, ry_mid - 16, qx1, ry_mid + 16], radius=10, fill=q_bg)
                d.text((qx0 + (qx1 - qx0 - qw) / 2, ry_mid - 9), q_txt, font=f_q, fill=q_fg)
                ts_max_w = max(120.0, qx0 - 158 - 16)
                max_tw = max(200.0, qx0 - 68 - 16)
            else:
                ts_max_w = 1012 - 158
                max_tw = 944

            if ts_str:
                d.text((158, ry_mid - 20), _clamp_text(d, ts_str, f_ts, ts_max_w), font=f_ts, fill=_SUBTLE)
            d.text((68, ry_mid + 5), _clamp_text(d, ntext, f_txt, max_tw), font=f_txt, fill=_INK)

    gap = 18
    kw = (w - 80 - gap) // 2
    kpis = (
        (
            "Всего заметок",
            f"{len(notes)} из {MAX_NOTES}",
            "Удаление — кнопками под карточкой" if len(notes) > 0 else "Сохраняйте уровни и идеи через /note",
            _INK if len(notes) > 0 else _MUTED,
        ),
        (
            "С живой котировкой",
            f"{n_tagged} шт.",
            "Начинайте с тикера: /note SBER тест 275",
            (56, 189, 248, 255) if n_tagged > 0 else _MUTED,
        ),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 14), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 38, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 73), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


_NEWS_CAT_RU: dict[str, tuple[str, tuple[int, int, int, int], tuple[int, int, int, int]]] = {
    "CBR_RATE_FX": ("ЦБ и ставка", (18, 42, 68, 255), (56, 189, 248, 255)),
    "SANCTIONS_GEO": ("Санкции / Гео", (64, 22, 36, 255), (251, 113, 133, 255)),
    "DIVIDENDS": ("Дивиденды", (14, 52, 46, 255), (52, 211, 153, 255)),
    "EARNINGS_RSBU_IFRS": ("Отчётность", (14, 52, 46, 255), (4, 120, 87, 255)),
    "OPEC_ENERGY": ("Нефть и газ", (62, 38, 20, 255), (194, 65, 12, 255)),
    "GLOBAL_METALS": ("Металлы", (66, 48, 20, 255), (161, 98, 7, 255)),
    "TAX_REGULATION": ("Налоги / Рег.", (40, 26, 66, 255), (167, 139, 250, 255)),
    "M_AND_A_SPO": ("Сделки / SPO", (18, 42, 68, 255), (30, 64, 175, 255)),
    "ACCIDENT_OUTAGE": ("Инциденты", (64, 22, 36, 255), (251, 113, 133, 255)),
    "GENERAL_MARKET": ("Рынок", _PILL_BG, (176, 190, 210, 255)),
}


def _wrap_news_title(draw, text: str, font, max_width: float, max_lines: int = 2) -> list[str]:
    words = " ".join(str(text or "").split()).split()
    if not words:
        return [""]
    lines: list[str] = []
    cur = words[0]
    idx = 1
    while idx < len(words):
        cand = f"{cur} {words[idx]}"
        if draw.textlength(cand, font=font) <= max_width:
            cur = cand
            idx += 1
        else:
            lines.append(_clamp_text(draw, cur, font, max_width))
            if len(lines) == max_lines - 1:
                rest = " ".join(words[idx:])
                lines.append(_clamp_text(draw, rest, font, max_width))
                return lines
            cur = words[idx]
            idx += 1
    lines.append(_clamp_text(draw, cur, font, max_width))
    return lines[:max_lines]


def _clean_news_headline(title: str) -> str:
    """Clean redundant '//' second sub-headline (delegates to canonical domain helper)."""
    from tinvest_signal_engine.domain.news_intelligence import clean_news_headline

    return clean_news_headline(title)


def render_news_board_png(
    clusters: Sequence[object],
    *,
    ticker_filter: str = "",
    total_scanned: int = 0,
    pos_count: int = 0,
    neu_count: int = 0,
    neg_count: int = 0,
    sources_count: int = 9,
    updated_label: str = "",
) -> bytes:
    """Render light fintech Russian financial news radar PNG card (/news)."""
    from collections import Counter
    from datetime import timedelta, timezone

    from PIL import Image, ImageDraw

    w = 1080
    tf = (ticker_filter or "").strip().upper()
    shown = list(clusters)[:6]
    row_h = 114
    row_gap = 14
    body_y = 132
    body_h = len(shown) * row_h + (len(shown) - 1) * row_gap if shown else 156
    ky0 = body_y + body_h + 22
    ky1 = ky0 + 96
    h = ky1 + 36

    img = Image.new("RGBA", (w, h), _BG)
    d = ImageDraw.Draw(img)

    f_title = _load_font(34, bold=True)
    f_sub = _load_font(18)
    f_sent_lbl = _load_font(13, bold=True)
    f_sent_val = _load_font(17, bold=True)
    f_head = _load_font(20, bold=True)
    f_imp = _load_font(15, bold=True)
    f_chip = _load_font(14, bold=True)
    f_meta = _load_font(15)
    f_kpi_lbl = _load_font(14, bold=True)
    f_kpi_val = _load_font(24, bold=True)
    f_kpi_sub = _load_font(14)

    title = f"Новости рынка · {tf}" if tf else "Новости рынка РФ"
    src_word = _ru_plural(sources_count, "источник", "источника", "источников")
    sub_parts = []
    if tf:
        sub_parts.append(f"Фильтр {tf}")
    sub_parts.append(f"{sources_count} {src_word}")
    if updated_label:
        sub_parts.append(f"актуально на {updated_label}")
    d.text((40, 32), _clamp_text(d, title, f_title, 658), font=f_title, fill=_INK)
    d.text((40, 77), _clamp_text(d, " · ".join(sub_parts), f_sub, 658), font=f_sub, fill=_MUTED)

    # Top-right sentiment summary shadow pill
    px0, py0, px1, py1 = 716, 36, 1040, 102
    _draw_shadow_card(img, (px0, py0, px1, py1), radius=18)
    d = ImageDraw.Draw(img)
    lbl_sent = "Фон ленты"
    lw = d.textlength(lbl_sent, font=f_sent_lbl)
    d.text((px0 + (px1 - px0 - lw) / 2, py0 + 10), lbl_sent, font=f_sent_lbl, fill=_SUBTLE)
    sent_items = (
        (f"+{pos_count}", _GREEN_BG if pos_count > 0 else _PILL_BG, (*_GREEN_DARK, 255) if pos_count > 0 else _MUTED),
        (f"={neu_count}", _PILL_BG, (176, 190, 210, 255) if neu_count > 0 else _MUTED),
        (f"-{neg_count}", _RED_BG if neg_count > 0 else _PILL_BG, (*_RED_DARK, 255) if neg_count > 0 else _MUTED),
    )
    bx_start = px0 + 16
    bw = 90
    bgap = 11
    for i, (stxt, sbg, sfg) in enumerate(sent_items):
        bx0 = bx_start + i * (bw + bgap)
        d.rounded_rectangle([bx0, py0 + 30, bx0 + bw, py0 + 57], radius=9, fill=sbg)
        sw = d.textlength(stxt, font=f_sent_val)
        d.text((bx0 + (bw - sw) / 2, py0 + 33), stxt, font=f_sent_val, fill=sfg)

    if not shown:
        _draw_shadow_card(img, (40, body_y, 1040, body_y + body_h), radius=22)
        d = ImageDraw.Draw(img)
        empty_t = (
            f"По тикеру {tf} свежих финансовых новостей пока нет"
            if tf
            else "Свежих финансовых новостей в буфере пока нет"
        )
        f_empty = _load_font(22, bold=True)
        d.text((68, body_y + 46), _clamp_text(d, empty_t, f_empty, 944), font=f_empty, fill=_INK)
        d.text(
            (68, body_y + 88),
            _clamp_text(d, "Нажмите «Все новости» или введите /news для общей ленты", f_sub, 944),
            font=f_sub,
            fill=_MUTED,
        )
    else:
        msk_tz = timezone(timedelta(hours=3))
        for idx, c in enumerate(shown):
            cy0 = body_y + idx * (row_h + row_gap)
            cy1 = cy0 + row_h
            _draw_shadow_card(img, (40, cy0, 1040, cy1), radius=20)
            d = ImageDraw.Draw(img)

            sent = str(getattr(c, "sentiment", "NEUTRAL") or "NEUTRAL").upper()
            if sent == "POSITIVE":
                accent_col = (*_GREEN, 255)
            elif sent == "NEGATIVE":
                accent_col = (*_RED, 255)
            elif sent == "MIXED":
                accent_col = (*_AMBER, 255)
            else:
                accent_col = (59, 130, 246, 255)
            d.rounded_rectangle([40, cy0 + 14, 48, cy1 - 14], radius=4, fill=accent_col)

            # Right-top impact badge
            imp = int(getattr(c, "impact_score", 0) or 0)
            imp_txt = f"вес {imp}"
            if imp >= 80:
                ib, ifg = _RED_BG, (*_RED_DARK, 255)
            elif imp >= 65:
                ib, ifg = (62, 38, 20, 255), (194, 65, 12, 255)
            else:
                ib, ifg = _PILL_BG, (176, 190, 210, 255)
            iw = d.textlength(imp_txt, font=f_imp)
            ix1 = 1016
            ix0 = ix1 - max(82, int(iw) + 24)
            d.rounded_rectangle([ix0, cy0 + 16, ix1, cy0 + 44], radius=10, fill=ib)
            d.text((ix0 + (ix1 - ix0 - iw) / 2, cy0 + 21), imp_txt, font=f_imp, fill=ifg)

            # Wrapped headline (max 2 lines)
            headline = _clean_news_headline(str(getattr(c, "title", "") or ""))
            h_lines = _wrap_news_title(d, headline, f_head, max_width=max(300.0, ix0 - 68 - 18), max_lines=2)
            hy = cy0 + (22 if len(h_lines) == 1 else 15)
            for li, ln in enumerate(h_lines):
                d.text((68, hy + li * 25), ln, font=f_head, fill=_INK)

            # Bottom metadata strip
            my = cy0 + 74
            cat_obj = getattr(c, "category", "GENERAL_MARKET")
            cat_val = str(getattr(cat_obj, "value", cat_obj) or "GENERAL_MARKET")
            cat_lbl, cat_bg, cat_fg = _NEWS_CAT_RU.get(
                cat_val,
                ("Рынок", _PILL_BG, (176, 190, 210, 255)),
            )
            cw = d.textlength(cat_lbl, font=f_chip)
            cx0 = 68
            cx1 = cx0 + int(cw) + 20
            d.rounded_rectangle([cx0, my, cx1, my + 24], radius=8, fill=cat_bg)
            d.text((cx0 + 10, my + 4), cat_lbl, font=f_chip, fill=cat_fg)

            # Up to 3 ticker chips
            tx = cx1 + 8
            for tk in tuple(getattr(c, "tickers", ()) or ())[:3]:
                tk_s = str(tk).upper()
                tw = d.textlength(tk_s, font=f_chip)
                tx1 = tx + int(tw) + 18
                if tx1 > 680:
                    break
                d.rounded_rectangle([tx, my, tx1, my + 24], radius=8, fill=(18, 42, 68, 255))
                d.text((tx + 9, my + 4), tk_s, font=f_chip, fill=(56, 189, 248, 255))
                tx = tx1 + 6

            # Right-aligned source + Moscow time
            srcs = tuple(getattr(c, "sources", ()) or ())
            src_s = "/".join(str(s) for s in srcs[:2]) if srcs else "RSS"
            pub = getattr(c, "published_at", None)
            t_s = pub.astimezone(msk_tz).strftime("%H:%M МСК") if pub is not None else ""
            meta = f"{t_s} · {src_s}" if t_s else src_s
            meta_clamped = _clamp_text(d, meta, f_meta, 320)
            mw = d.textlength(meta_clamped, font=f_meta)
            d.text((1016 - mw, my + 3), meta_clamped, font=f_meta, fill=_MUTED)

    # Bottom KPI strip (impact-weighted + displayed top-6 bonus so headline drivers lead focus)
    tc: Counter[str] = Counter()
    for c in clusters:
        w_imp = max(1, int(getattr(c, "impact_score", 0) or 0))
        for tk in tuple(getattr(c, "tickers", ()) or ()):
            tc[str(tk).upper()] += w_imp
    for c in shown:
        for tk in tuple(getattr(c, "tickers", ()) or ()):
            tc[str(tk).upper()] += 40
    top_tickers = ", ".join(tk for tk, _ in tc.most_common(4)) if tc else "Широкий рынок"
    n_total = total_scanned if total_scanned > 0 else len(clusters)

    gap = 18
    kw = (w - 80 - gap) // 2
    kpis = (
        ("Кластеров в ленте", f"{n_total} шт.", "Кликабельные ссылки — в подписи ниже", _INK if n_total > 0 else _MUTED),
        ("Топ-тикеры в фокусе", top_tickers, "Нажмите тикер на кнопках ниже", (56, 189, 248, 255) if tc else _MUTED),
    )
    for i, (klbl, kval, ksub, vcol) in enumerate(kpis):
        kx = 40 + i * (kw + gap)
        _draw_shadow_card(img, (kx, ky0, kx + kw, ky1), radius=22)
        d = ImageDraw.Draw(img)
        d.text((kx + 24, ky0 + 14), _clamp_text(d, klbl, f_kpi_lbl, kw - 48), font=f_kpi_lbl, fill=_MUTED)
        _draw_kpi_val(d, kx + 24, ky0 + 38, kval, kw - 48, vcol, base_font=f_kpi_val)
        d.text((kx + 24, ky0 + 70), _clamp_text(d, ksub, f_kpi_sub, kw - 48), font=f_kpi_sub, fill=_SUBTLE)

    return _to_png_bytes(img)


def _draw_gap_pill(
    d,
    x: int,
    y: int,
    text: str,
    font,
    *,
    bg: tuple[int, int, int, int],
    fg: tuple[int, int, int, int],
    border: tuple[int, int, int, int] | None = None,
    pad_x: int = 10,
    height: int = 24,
    radius: int = 8,
    scale: int = 2,
    align_right: bool = False,
) -> int:
    tw = d.textlength(text, font=font)
    pw = int(tw + pad_x * 2 * scale)
    ph = height * scale
    x0 = x - pw if align_right else x
    y0 = y - ph // 2
    d.rounded_rectangle(
        (x0, y0, x0 + pw, y0 + ph),
        radius=radius * scale,
        fill=bg,
        outline=border,
        width=max(1, scale) if border else 0,
    )
    d.text((x0 + pw / 2, y), text, anchor="mm", font=font, fill=fg)
    return pw


def _draw_gap_triangle(
    d,
    cx: float,
    cy: float,
    size: float,
    *,
    up: bool,
    fill: tuple[int, int, int, int],
) -> None:
    if up:
        pts = [
            (cx, cy - size * 0.6),
            (cx - size * 0.72, cy + size * 0.55),
            (cx + size * 0.72, cy + size * 0.55),
        ]
    else:
        pts = [
            (cx, cy + size * 0.6),
            (cx - size * 0.72, cy - size * 0.55),
            (cx + size * 0.72, cy - size * 0.55),
        ]
    d.polygon(pts, fill=fill)


def _gap_eff_pct(f: object) -> float:
    val = getattr(f, "expected_gap_pct", None)
    return float(val) if val is not None else float(getattr(f, "global_move_pct", 0.0) or 0.0)


def _gap_fmt_signed(val: float, *, proxy: bool = False, decimals: int = 1) -> str:
    sign = "+" if val > 0 else ("-" if val < 0 else "")
    prefix = "~" if proxy else ""
    return f"{prefix}{sign}{abs(val):.{decimals}f}%"


def render_preopen_gaps_png(
    forecasts: Sequence[object],
    *,
    trading_date_str: str,
    tape: Sequence[object] = (),
    session_label: str = "07:00 МСК",
    timestamp_label: str = "",
) -> bytes:
    """Render Variant B two-wing ('ГЭП ВВЕРХ | ГЭП ВНИЗ') MOEX morning gap PNG card."""
    import math

    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.preopen_gap_predictor import (
        format_gap_price,
        format_trading_date_ru,
        select_preopen_card_rows,
    )

    up_rows, dn_rows = select_preopen_card_rows(forecasts, max_per_wing=9)  # type: ignore[arg-type]
    all_shown = (*up_rows, *dn_rows)
    max_abs = max((abs(_gap_eff_pct(r)) for r in all_shown), default=10.0)
    scale_max = max(10.0, max_abs)

    s = 2
    w_log = 1200
    pad_log = 34
    card_h_log = 68
    card_gap_log = 8
    max_rows = max(len(up_rows), len(dn_rows), 4)
    has_tape = bool(tape)
    wy0_log = 148 if has_tape else 104
    wing_header_log = 62
    wing_pad_bot_log = 16
    h_log = wy0_log + wing_header_log + max_rows * (card_h_log + card_gap_log) + wing_pad_bot_log + 52
    h_log = max(h_log, 680 if has_tape else 640)

    w = w_log * s
    h = h_log * s
    pad = pad_log * s

    pane_alt = (19, 29, 53, 255)
    pane_sub = (23, 34, 58, 255)
    border_soft = (38, 52, 76, 255)
    up_bg = (16, 185, 129, 36)
    up_brd = (16, 185, 129, 95)
    dn_bg = (244, 63, 94, 36)
    dn_brd = (244, 63, 94, 95)
    amber_text = (252, 211, 77, 255)
    amber_bg = (245, 158, 11, 34)
    amber_brd = (245, 158, 11, 90)
    cyan_text = (125, 211, 252, 255)
    cyan_bg = (56, 189, 248, 30)
    cyan_brd = (56, 189, 248, 85)
    slate_bg = (51, 65, 85, 95)
    slate_brd = (71, 85, 105, 110)
    ink_soft = (226, 232, 240, 255)

    img = Image.new("RGB", (w, h), _DARK_CHART_BG[:3])
    d = ImageDraw.Draw(img, "RGBA")

    f_title = _load_chart_font(25 * s, bold=True)
    f_sub = _load_chart_font(12 * s)
    f_pill = _load_chart_font(12 * s, bold=True)
    f_tape_hdr = _load_chart_font(10 * s, bold=True)
    f_tape_lbl = _load_chart_font(11 * s)
    f_tape_val = _load_chart_font(11 * s, bold=True, mono=True)
    f_wh = _load_chart_font(14 * s, bold=True)
    f_tkr = _load_chart_font(14 * s, bold=True)
    f_drv = _load_chart_font(11 * s)
    f_pct = _load_chart_font(13 * s, bold=True, mono=True)
    f_prev = _load_chart_font(11 * s, mono=True)
    f_open = _load_chart_font(13 * s, bold=True, mono=True)
    f_chip = _load_chart_font(10 * s, bold=True)
    f_note = _load_chart_font(10 * s)
    f_focus_h = _load_chart_font(11 * s, bold=True)
    f_focus_m = _load_chart_font(11 * s, bold=True, mono=True)
    f_foot = _load_chart_font(10 * s)
    f_foot_b = _load_chart_font(10 * s, bold=True)

    # 1. Header
    y_top = 34 * s
    date_ru = format_trading_date_ru(trading_date_str)
    d.rounded_rectangle((pad, 24 * s, pad + 4 * s, 68 * s), radius=2 * s, fill=_DARK_CHART_CYAN)
    d.text((pad + 16 * s, y_top), f"Утренние гэпы MOEX · {date_ru}", anchor="lm", font=f_title, fill=_DARK_CHART_INK)
    d.text(
        (pad + 16 * s, y_top + 25 * s),
        "Два крыла: сила сдвига и расчётная цена открытия относительно закрытия MOEX",
        anchor="lm",
        font=f_sub,
        fill=_DARK_CHART_MUTED,
    )

    rx = w - pad
    right_tag = timestamp_label.strip() or "/gaps"
    pw_r = _draw_gap_pill(d, rx, y_top + 4 * s, right_tag, f_pill, bg=slate_bg, fg=_DARK_CHART_MUTED, border=slate_brd, pad_x=11, height=28, radius=9, scale=s, align_right=True)
    rx -= pw_r + 8 * s
    _draw_gap_pill(d, rx, y_top + 4 * s, session_label, f_pill, bg=cyan_bg, fg=cyan_text, border=cyan_brd, pad_x=11, height=28, radius=9, scale=s, align_right=True)
    d.line(((pad, 84 * s), (w - pad, 84 * s)), fill=_DARK_CHART_BORDER, width=2)

    # 2. Overnight global tape strip
    if has_tape:
        tape_y = 114 * s
        d.text((pad, tape_y), "НОЧНОЙ ФОН:", anchor="lm", font=f_tape_hdr, fill=_DARK_CHART_SUBTLE)
        tx = pad + int(d.textlength("НОЧНОЙ ФОН:", font=f_tape_hdr)) + 14 * s
        max_tx = w - pad
        for item in tape:
            i_lbl = str(getattr(item, "label", "") or "")
            i_chg = float(getattr(item, "change_pct", 0.0) or 0.0)
            i_val = _gap_fmt_signed(i_chg, decimals=1)
            ntw = d.textlength(i_lbl, font=f_tape_lbl)
            vtw = d.textlength(i_val, font=f_tape_val)
            pill_w = int(ntw + vtw + 26 * s)
            if tx + pill_w > max_tx:
                break
            is_up = i_chg >= 0
            bg = up_bg if is_up else dn_bg
            brd = up_brd if is_up else dn_brd
            vcol = _DARK_CHART_UP_TEXT if is_up else _DARK_CHART_DN_TEXT
            ph = 30 * s
            d.rounded_rectangle((tx, tape_y - ph // 2, tx + pill_w, tape_y + ph // 2), radius=9 * s, fill=bg, outline=brd, width=1)
            d.text((tx + 10 * s, tape_y), i_lbl, anchor="lm", font=f_tape_lbl, fill=ink_soft)
            d.text((tx + pill_w - 10 * s, tape_y), i_val, anchor="rm", font=f_tape_val, fill=vcol)
            tx += pill_w + 10 * s

    # 3. Two side-by-side wings
    wing_gap = 20 * s
    wing_w = (w - pad * 2 - wing_gap) // 2
    wy0 = wy0_log * s
    wy1 = h - 46 * s

    def _draw_wing(wx0: int, title: str, rows: Sequence[object], *, is_up_wing: bool) -> None:
        wx1 = wx0 + wing_w
        acc = _DARK_CHART_UP if is_up_wing else _DARK_CHART_DN
        acc_text = _DARK_CHART_UP_TEXT if is_up_wing else _DARK_CHART_DN_TEXT
        acc_bg = up_bg if is_up_wing else dn_bg
        acc_brd = up_brd if is_up_wing else dn_brd

        d.rounded_rectangle((wx0, wy0, wx1, wy1), radius=16 * s, fill=_DARK_CHART_PANE, outline=_DARK_CHART_BORDER, width=2)
        d.rounded_rectangle((wx0 + 2, wy0 + 2, wx1 - 2, wy0 + 8 * s), radius=4 * s, fill=acc)

        hy = wy0 + 30 * s
        _draw_gap_triangle(d, wx0 + 26 * s, hy, 7 * s, up=is_up_wing, fill=acc_text)
        d.text((wx0 + 40 * s, hy), title, anchor="lm", font=f_wh, fill=acc_text)
        _draw_gap_pill(
            d, wx1 - 18 * s, hy,
            f"{len(rows)} инстр.",
            f_chip, bg=acc_bg, fg=acc_text, border=acc_brd, pad_x=9, height=22, radius=7, scale=s, align_right=True,
        )
        d.line(((wx0 + 14 * s, wy0 + 50 * s), (wx1 - 14 * s, wy0 + 50 * s)), fill=_DARK_CHART_BORDER, width=1)

        cx0 = wx0 + 14 * s
        cx1 = wx1 - 14 * s
        card_h = card_h_log * s
        card_gap = card_gap_log * s
        cy_start = wy0 + wing_header_log * s

        if not rows:
            empty_msg = "Сильных гэпов вверх не ожидается" if is_up_wing else "Сильных гэпов вниз не ожидается"
            d.text(((cx0 + cx1) / 2, (cy_start + wy1) / 2 - 20 * s), empty_msg, anchor="mm", font=f_sub, fill=_DARK_CHART_SUBTLE)
        else:
            for idx, row in enumerate(rows):
                ry0 = cy_start + idx * (card_h + card_gap)
                ry1 = ry0 + card_h
                d.rounded_rectangle((cx0, ry0, cx1, ry1), radius=11 * s, fill=pane_alt, outline=_DARK_CHART_GRID, width=1)

                r_tkr = str(getattr(row, "display_ticker", "") or getattr(row, "ticker", ""))
                r_drv = str(getattr(row, "driver_label", "") or "")
                r_mode = str(getattr(row, "pricing_mode", "driver") or "driver")
                is_proxy = r_mode == "equity_proxy"
                r_gap = _gap_eff_pct(row)
                r_prev = getattr(row, "prev_close", None)
                r_open = getattr(row, "est_open", None)
                r_unit = str(getattr(row, "price_unit", "") or "")
                r_n = int(getattr(row, "hist_samples", 0) or 0)
                r_fill = float(getattr(row, "hist_fill_rate_pct", 0.0) or 0.0)
                r_trend = float(getattr(row, "hist_trend_rate_pct", 0.0) or 0.0)

                r1_y = ry0 + 20 * s
                pct_txt = _gap_fmt_signed(r_gap, proxy=is_proxy, decimals=1)
                pw_pct = _draw_gap_pill(
                    d, cx1 - 12 * s, r1_y, pct_txt, f_pct,
                    bg=acc_bg, fg=acc_text, border=acc_brd, pad_x=9, height=24, radius=7, scale=s, align_right=True,
                )

                d.text((cx0 + 14 * s, r1_y), r_tkr, anchor="lm", font=f_tkr, fill=_DARK_CHART_INK)
                tw = d.textlength(r_tkr, font=f_tkr)
                drv_x = cx0 + 20 * s + tw
                max_drv_w = (cx1 - 12 * s - pw_pct - 10 * s) - drv_x
                if max_drv_w > 30 * s and r_drv:
                    drv_clamped = _clamp_text(d, f"· {r_drv}", f_drv, max_drv_w)
                    d.text((drv_x, r1_y), drv_clamped, anchor="lm", font=f_drv, fill=_DARK_CHART_MUTED)

                # Nonlinear sqrt strength bar
                by = ry0 + 36 * s
                bx0 = cx0 + 14 * s
                bx1 = cx1 - 14 * s
                d.rounded_rectangle((bx0, by, bx1, by + 4 * s), radius=2 * s, fill=_DARK_CHART_GRID)
                frac = math.sqrt(min(abs(r_gap), scale_max) / scale_max)
                fw = max(10 * s, int((bx1 - bx0) * frac))
                d.rounded_rectangle((bx0, by, min(bx1, bx0 + fw), by + 4 * s), radius=2 * s, fill=acc)

                # Bottom line: Price target + 1h stat chip
                r2_y = ry0 + 53 * s
                if r_n >= 5:
                    if r_fill >= 58.0:
                        st_txt, st_fg, st_bg, st_brd = f"Закр. {r_fill:.0f}% · n={r_n}", amber_text, amber_bg, amber_brd
                    elif r_trend >= 58.0:
                        st_txt, st_fg, st_bg, st_brd = f"Тренд {r_trend:.0f}% · n={r_n}", cyan_text, cyan_bg, cyan_brd
                    else:
                        st_txt, st_fg, st_bg, st_brd = f"50/50 · n={r_n}", ink_soft, slate_bg, slate_brd
                    st_w = _draw_gap_pill(d, cx1 - 12 * s, r2_y, st_txt, f_chip, bg=st_bg, fg=st_fg, border=st_brd, pad_x=8, height=20, radius=6, scale=s, align_right=True)
                else:
                    st_txt = f"мало истории (n={r_n})" if r_n >= 1 else "нет истории"
                    d.text((cx1 - 12 * s, r2_y), st_txt, anchor="rm", font=f_note, fill=_DARK_CHART_SUBTLE)
                    st_w = int(d.textlength(st_txt, font=f_note))

                px_max_w = (cx1 - 12 * s - st_w - 12 * s) - (cx0 + 14 * s)
                if r_prev is not None and r_open is not None and float(r_prev) > 0 and float(r_open) > 0:
                    prev_lbl = f"{format_gap_price(float(r_prev))} → "
                    open_prefix = "~" if is_proxy else ""
                    open_lbl = f"{open_prefix}{format_gap_price(float(r_open), r_unit)}"
                    if d.textlength(prev_lbl + open_lbl, font=f_open) <= px_max_w + 18 * s:
                        d.text((cx0 + 14 * s, r2_y), prev_lbl, anchor="lm", font=f_prev, fill=_DARK_CHART_SUBTLE)
                        pw_prev = d.textlength(prev_lbl, font=f_prev)
                        d.text((cx0 + 14 * s + pw_prev, r2_y), open_lbl, anchor="lm", font=f_open, fill=amber_text if is_proxy else _DARK_CHART_INK)
                    else:
                        d.text((cx0 + 14 * s, r2_y), _clamp_text(d, open_lbl, f_open, px_max_w), anchor="lm", font=f_open, fill=amber_text if is_proxy else _DARK_CHART_INK)
                else:
                    fallback_lbl = f"фон {_gap_fmt_signed(float(getattr(row, 'global_move_pct', 0.0) or 0.0), decimals=1)}"
                    d.text((cx0 + 14 * s, r2_y), _clamp_text(d, fallback_lbl, f_note, px_max_w), anchor="lm", font=f_note, fill=_DARK_CHART_MUTED)

        # Callout box inside the shorter wing when spare room allows
        shorter_side = (is_up_wing and len(up_rows) < len(dn_rows)) or (not is_up_wing and len(dn_rows) < len(up_rows))
        if shorter_side:
            used_bottom = cy_start + len(rows) * (card_h + card_gap) + 6 * s
            box_y1 = wy1 - 16 * s
            spare = box_y1 - used_bottom
            if spare >= 150 * s:
                max_bullets = 3 if spare >= 200 * s else 2
                d.rounded_rectangle((cx0, used_bottom, cx1, box_y1), radius=12 * s, fill=pane_sub, outline=border_soft, width=1)
                d.rounded_rectangle((cx0 + 12 * s, used_bottom + 14 * s, cx0 + 16 * s, used_bottom + 34 * s), radius=2 * s, fill=_DARK_CHART_AMBER)
                d.text((cx0 + 26 * s, used_bottom + 24 * s), "ГЛАВНЫЙ ФОКУС НА ОТКРЫТИИ", anchor="lm", font=f_focus_h, fill=amber_text)
                focus_pool = sorted(
                    all_shown,
                    key=lambda r: (1 if int(getattr(r, "hist_samples", 0) or 0) >= 5 else 0, abs(_gap_eff_pct(r))),
                    reverse=True,
                )[:max_bullets]
                by = used_bottom + 58 * s
                for fr in focus_pool:
                    ftkr = str(getattr(fr, "display_ticker", "") or getattr(fr, "ticker", ""))
                    f_proxy = str(getattr(fr, "pricing_mode", "") or "") == "equity_proxy"
                    fgap = _gap_eff_pct(fr)
                    f_col = amber_text if f_proxy else (_DARK_CHART_UP_TEXT if fgap >= 0 else _DARK_CHART_DN_TEXT)
                    foc_prev = getattr(fr, "prev_close", None)
                    foc_open = getattr(fr, "est_open", None)
                    f_unit = str(getattr(fr, "price_unit", "") or "")
                    f_n = int(getattr(fr, "hist_samples", 0) or 0)
                    f_fill = float(getattr(fr, "hist_fill_rate_pct", 0.0) or 0.0)
                    f_trend = float(getattr(fr, "hist_trend_rate_pct", 0.0) or 0.0)
                    d.text((cx0 + 18 * s, by), f"{ftkr:<10} {_gap_fmt_signed(fgap, proxy=f_proxy, decimals=1):>6}", anchor="lm", font=f_focus_m, fill=f_col)
                    if foc_prev is not None and foc_open is not None and float(foc_prev) > 0:
                        px_s = f"{format_gap_price(float(foc_prev))} → {'~' if f_proxy else ''}{format_gap_price(float(foc_open), f_unit)}"
                        d.text((cx1 - 16 * s, by), px_s, anchor="rm", font=f_focus_m, fill=_DARK_CHART_INK)
                    if f_n >= 5:
                        if f_fill >= 58.0:
                            desc = f"в {f_fill:.0f}% случаев возврат за 1 ч (n={f_n})"
                        elif f_trend >= 58.0:
                            desc = f"в {f_trend:.0f}% случаев продолжение тренда (n={f_n})"
                        else:
                            desc = f"смешанная отработка 1-го часа (n={f_n})"
                    else:
                        desc = f"ориентир по фону · мало истории (n={f_n})" if f_n >= 1 else "ориентир по фону · нет истории"
                    d.text((cx0 + 18 * s, by + 19 * s), _clamp_text(d, desc, f_note, (cx1 - cx0) - 34 * s), anchor="lm", font=f_note, fill=_DARK_CHART_MUTED)
                    by += 44 * s

    _draw_wing(pad, "ОЖИДАЕТСЯ ГЭП ВВЕРХ", up_rows, is_up_wing=True)
    _draw_wing(pad + wing_w + wing_gap, "ОЖИДАЕТСЯ ГЭП ВНИЗ", dn_rows, is_up_wing=False)

    # 4. Footer legend
    fy = h - 22 * s
    d.text(
        (pad, fy),
        "Белая цена — от посл. тика MOEX  ·  Янтарная (~) — прокси для акций РФ  ·  Ночной сдвиг спота",
        anchor="lm",
        font=f_foot,
        fill=_DARK_CHART_SUBTLE,
    )
    d.text((w - pad, fy), "Предиктор утренних гэпов", anchor="rm", font=f_foot_b, fill=cyan_text)

    out = img.resize((w_log, h_log), Image.Resampling.LANCZOS)
    return _to_png_bytes(out)


def render_forts_positioning_png(
    snapshot: Any,
    *,
    updated_label: str = "",
) -> bytes:
    """Render Dark Pro Cockpit PNG dashboard for MOEX FORTS positioning (/oi)."""
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.domain.moex_forts_positioning import (
        format_compact_contracts,
    )

    items = [i for i in getattr(snapshot, "items", ()) if int(getattr(i, "total_oi", 0) or 0) >= 5_000]
    by_long = sorted(items, key=lambda x: x.retail_long_pct, reverse=True)[:7]
    by_short = sorted(items, key=lambda x: x.retail_long_pct)[:7]
    n_rows = max(len(by_long), len(by_short), 1)

    s = 2
    w_log = 1280
    pad_l = 32
    head_h = 98
    panel_head_h = 52
    row_h = 62
    foot_h = 46
    h_log = head_h + panel_head_h + n_rows * row_h + 26 + foot_h
    w, h = w_log * s, h_log * s
    pad = pad_l * s

    bg = _DARK_CHART_BG
    card = _DARK_CHART_PANE
    border = _DARK_CHART_BORDER
    ink = _DARK_CHART_INK
    muted = _DARK_CHART_MUTED
    subtle = _DARK_CHART_SUBTLE
    green = _DARK_CHART_UP_TEXT
    red = _DARK_CHART_DN_TEXT
    cyan = _DARK_CHART_CYAN

    img = Image.new("RGBA", (w, h), bg)
    d = ImageDraw.Draw(img)

    f_title = _load_chart_font(28 * s, bold=True)
    f_sub = _load_chart_font(14 * s)
    f_badge = _load_chart_font(13 * s, bold=True, mono=True)
    f_phead = _load_chart_font(14 * s, bold=True)
    f_tkr = _load_chart_font(15 * s, bold=True, mono=True)
    f_name = _load_chart_font(12 * s)
    f_val = _load_chart_font(13 * s, bold=True, mono=True)
    f_meta = _load_chart_font(11 * s, mono=True)
    f_foot = _load_chart_font(12 * s)

    # Top accent bar
    d.rectangle((pad, 24 * s, pad + 5 * s, 72 * s), fill=cyan)
    trade_date = str(getattr(snapshot, "trade_date", "") or "")
    d.text((pad + 16 * s, 38 * s), "Позиции MOEX · Физлица vs Юрлица", anchor="lm", font=f_title, fill=ink)
    d.text(
        (pad + 16 * s, 66 * s),
        f"FORTS: акции РФ (+ вечные), индексы, сырьё и валюта · {len(getattr(snapshot, 'items', ()))} активов",
        anchor="lm",
        font=f_sub,
        fill=muted,
    )
    if trade_date:
        bw = 118 * s
        d.rounded_rectangle((w - pad - bw, 28 * s, w - pad, 62 * s), radius=8 * s, fill=(14, 165, 233, 35), outline=(56, 189, 248, 95), width=2)
        d.text((w - pad - bw / 2, 45 * s), trade_date, anchor="mm", font=f_badge, fill=cyan)
    if updated_label:
        d.text((w - pad, 76 * s), updated_label, anchor="rm", font=f_meta, fill=subtle)

    gap = 20 * s
    panel_w = (w - 2 * pad - gap) // 2
    py0 = head_h * s
    py1 = h - foot_h * s

    def _draw_panel(x0: int, title: str, rows: list[Any], *, accent: tuple[int, int, int, int], long_side: bool) -> None:
        x1 = x0 + panel_w
        d.rounded_rectangle((x0, py0, x1, py1), radius=14 * s, fill=card, outline=border, width=2)
        d.text((x0 + 20 * s, py0 + 28 * s), title, anchor="lm", font=f_phead, fill=accent)
        d.line((x0 + 16 * s, py0 + panel_head_h * s, x1 - 16 * s, py0 + panel_head_h * s), fill=border, width=1)
        if not rows:
            d.text(((x0 + x1) // 2, (py0 + py1) // 2), "Недостаточно данных", anchor="mm", font=f_sub, fill=muted)
            return
        bar_w = panel_w - 40 * s
        ry = py0 + (panel_head_h + 10) * s
        for it in rows:
            rl = float(it.retail_long_pct)
            rs = max(0.0, 100.0 - rl)
            d.text((x0 + 20 * s, ry + 13 * s), str(it.canonical_key), anchor="lm", font=f_tkr, fill=ink)
            d.text((x0 + 108 * s, ry + 13 * s), _clamp_text(d, f"{it.display_name_ru} ({it.source_label})", f_name, 220 * s), anchor="lm", font=f_name, fill=muted)

            pct_txt = f"физ {rl:.0f}% Л" if long_side else f"физ {rs:.0f}% Ш"
            d.text((x1 - 20 * s, ry + 13 * s), pct_txt, anchor="rm", font=f_val, fill=accent)

            # Split horizontal bar (retail long vs short)
            bx0 = x0 + 20 * s
            by0 = ry + 28 * s
            bh = 10 * s
            split_x = bx0 + int(bar_w * max(0.0, min(1.0, rl / 100.0)))
            d.rounded_rectangle((bx0, by0, bx0 + bar_w, by0 + bh), radius=5 * s, fill=(251, 113, 133, 165))
            if split_x > bx0 + 4 * s:
                d.rounded_rectangle((bx0, by0, min(bx0 + bar_w, split_x), by0 + bh), radius=5 * s, fill=(52, 211, 153, 215))

            j_dir = "Л" if it.juridical_net > 0 else ("Ш" if it.juridical_net < 0 else "0")
            meta_l = f"юр нетто {j_dir} {format_compact_contracts(it.juridical_net)}  ·  Δюр {format_compact_contracts(it.delta_jur_net)}"
            meta_r = f"ОИ {format_compact_contracts(it.total_oi, signed=False)}"
            d.text((bx0, ry + 48 * s), meta_l, anchor="lm", font=f_meta, fill=subtle)
            d.text((x1 - 20 * s, ry + 48 * s), meta_r, anchor="rm", font=f_meta, fill=subtle)
            ry += row_h * s

    _draw_panel(pad, "▲ ПЕРЕКОС ФИЗИКОВ В ЛОНГ (ЮР. В ШОРТЕ)", by_long, accent=green, long_side=True)
    _draw_panel(pad + panel_w + gap, "▼ ПЕРЕКОС ФИЗИКОВ В ШОРТ (ЮР. В ЛОНГЕ)", by_short, accent=red, long_side=False)

    fy = h - 22 * s
    d.text(
        (pad, fy),
        "Данные: MOEX OpenOptionService (EOD) · прокси для акций РФ через фьючерсы · /oi <ТИКЕР>",
        anchor="lm",
        font=f_foot,
        fill=subtle,
    )
    d.text((w - pad, fy), "Позиции FORTS", anchor="rm", font=f_foot, fill=cyan)

    out = img.resize((w_log, h_log), Image.Resampling.LANCZOS)
    return _to_png_bytes(out)
