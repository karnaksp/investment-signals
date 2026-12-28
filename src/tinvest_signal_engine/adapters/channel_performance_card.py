"""Mobile-friendly PNG card renderer and Telegram publisher for channel performance."""

from __future__ import annotations

import html
import logging
import re
from datetime import UTC
from functools import lru_cache
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
from tinvest_signal_engine.adapters.telegram_command_replies import (
    _safe_truncate_html,
)
from tinvest_signal_engine.domain.channel_performance import (
    ChannelPerformanceReport,
    display_signal_label,
)

if TYPE_CHECKING:
    from datetime import date, datetime

_MSK = ZoneInfo("Europe/Moscow")
logger = logging.getLogger(__name__)


_BG = (10, 15, 30)
_CARD = (16, 24, 43)
_BORDER = (30, 41, 59)
_INK = (248, 250, 252)
_MUTED = (148, 163, 184)
_SUBTLE = (114, 132, 158)
_GREEN = (16, 185, 129)
_GREEN_DARK = (52, 211, 153)
_GREEN_LIGHT = (52, 211, 153)
_RED = (251, 113, 133)
_RED_SOFT = (251, 113, 133)
_ACCENT = (56, 189, 248)
_PILL_BG = (30, 41, 59)
_BAR_TRACK = (25, 35, 58)

_MONTHS_RU = (
    "",
    "янв",
    "фев",
    "мар",
    "апр",
    "мая",
    "июн",
    "июл",
    "авг",
    "сен",
    "окт",
    "ноя",
    "дек",
)


def _format_date_ru(day: date) -> str:
    return f"{day.day:02d} {_MONTHS_RU[day.month]}"


def _format_period_ru(start: date, end: date) -> str:
    if start == end:
        return f"{_format_date_ru(end)} {end.year}"
    if start.year != end.year:
        return f"{_format_date_ru(start)} {start.year} – {_format_date_ru(end)} {end.year}"
    return f"{_format_date_ru(start)} – {_format_date_ru(end)} {end.year}"


def _format_signal_stamp_ru(dt: datetime, *, single_day: bool) -> str:
    if single_day:
        aware = dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
        dt_msk = aware.astimezone(_MSK)
        return f"{dt_msk:%H:%M} МСК"
    return _format_date_ru(dt.date())


def _fmt_pct(val: float, decimals: int = 2) -> str:
    """Format percentage without signed negative zero (e.g. -0.00% or -0.0%)."""
    eps = 0.5 * (10 ** -decimals)
    if abs(val) < eps:
        return f"{0.0:.{decimals}f}%"
    return f"{val:+.{decimals}f}%"


def _format_duration_ru(minutes: float) -> str:
    total_mins = max(1, round(minutes))
    if total_mins < 60:
        return f"{total_mins} мин"
    hours, mins = divmod(total_mins, 60)
    return f"{hours} ч {mins} мин" if mins else f"{hours} ч"


@lru_cache(maxsize=64)
def _font(size: int, *, bold: bool = False, mono: bool = False):
    from PIL import ImageFont

    if mono:
        filename = "DejaVuSansMono-Bold.ttf" if bold else "DejaVuSansMono.ttf"
        mac_name = "Menlo.ttc"
    else:
        filename = "DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf"
        mac_name = "Arial Bold.ttf" if bold else "Arial.ttf"
    paths = (
        Path("/usr/share/fonts/truetype/dejavu") / filename,
        Path("/System/Library/Fonts/Supplemental") / mac_name,
        Path("/System/Library/Fonts") / mac_name,
    )
    path = next((p for p in paths if p.exists()), None)
    if path is None:
        raise RuntimeError("Cyrillic card font is missing: install fonts-dejavu-core")
    return ImageFont.truetype(str(path), size)


@lru_cache(maxsize=32)
def _cached_shadow_mask(w: int, h: int, radius: int, shadow_alpha: int, pad: int = 36):
    """Build a soft Gaussian drop-shadow alpha mask at half resolution and upscale bilinearly."""
    from PIL import Image, ImageDraw, ImageFilter

    sw, sh = w + pad * 2, h + pad * 2
    hw, hh = max(1, sw // 2), max(1, sh // 2)
    mask = Image.new("L", (hw, hh), 0)
    md = ImageDraw.Draw(mask)
    md.rounded_rectangle(
        (pad // 2, (pad + 10) // 2, (w + pad) // 2, (h + pad + 10) // 2),
        radius=max(1, radius // 2),
        fill=max(0, min(255, int(shadow_alpha))),
    )
    return mask.filter(ImageFilter.GaussianBlur(7)).resize((sw, sh), Image.Resampling.BILINEAR)


def _draw_shadow_card(base, box: tuple[int, int, int, int], radius: int, fill=_CARD, outline=_BORDER, shadow_alpha: int = 24):
    """Draw a rounded card with a soft Gaussian drop shadow on RGBA canvas."""
    from PIL import ImageDraw

    x0, y0, x1, y1 = box
    pad = 36
    mask = _cached_shadow_mask(max(1, x1 - x0), max(1, y1 - y0), int(radius), int(shadow_alpha), pad)
    base.paste((2, 6, 16, 255), (x0 - pad, y0 - pad), mask)
    draw = ImageDraw.Draw(base)
    draw.rounded_rectangle(box, radius=radius, fill=fill, outline=outline, width=2)


def _draw_hero_card(base, box: tuple[int, int, int, int], radius: int):
    """Draw a dark slate gradient hero card with subtle top-right emerald glow."""
    from PIL import Image, ImageDraw, ImageFilter

    x0, y0, x1, y1 = box
    w, h = x1 - x0, y1 - y0
    _draw_shadow_card(base, box, radius=radius, fill=(15, 23, 42, 255), outline=(30, 41, 59, 255), shadow_alpha=48)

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
    gd.ellipse((int(gw * 0.45), -int(gh * 0.45), int(gw * 1.15), int(gh * 0.65)), fill=36)
    glow_mask = glow_mask.filter(ImageFilter.GaussianBlur(20)).resize((w, h), Image.Resampling.BILINEAR)
    card.paste((16, 185, 129, 255), (0, 0), glow_mask)

    mask = Image.new("L", (w, h), 0)
    md = ImageDraw.Draw(mask)
    md.rounded_rectangle((0, 0, w, h), radius=radius, fill=255)
    base.paste(card, (x0, y0), mask)

    border_draw = ImageDraw.Draw(base)
    border_draw.rounded_rectangle(box, radius=radius, outline=(51, 65, 85, 255), width=2)


def _draw_equity_sparkline(base, box: tuple[int, int, int, int], values: tuple[float, ...], *, positive: bool) -> None:
    """Render cumulative return curve inside the hero card."""
    from PIL import Image, ImageDraw

    if len(values) < 2:
        return
    x0, y0, x1, y1 = box
    w, h = x1 - x0, y1 - y0
    vmin, vmax = min(values), max(values)
    span = max(vmax - vmin, 0.05)

    pts: list[tuple[float, float]] = []
    for idx, val in enumerate(values):
        px = x0 + (idx / (len(values) - 1)) * w
        py = y1 - ((val - vmin) / span) * (h - 16) - 8
        pts.append((px, py))

    line_col = _GREEN_LIGHT if positive else _RED_SOFT
    fill_col = (16, 185, 129, 45) if positive else (239, 68, 68, 45)

    pad_o = 12
    ox0 = max(0, x0 - pad_o)
    oy0 = max(0, y0 - pad_o)
    ox1 = min(base.size[0], x1 + pad_o)
    oy1 = min(base.size[1], y1 + pad_o)
    local_pts = [(px - ox0, py - oy0) for px, py in pts]
    with Image.new("RGBA", (max(1, ox1 - ox0), max(1, oy1 - oy0)), (0, 0, 0, 0)) as overlay:
        od = ImageDraw.Draw(overlay)
        poly = [(local_pts[0][0], y1 - oy0), *local_pts, (local_pts[-1][0], y1 - oy0)]
        od.polygon(poly, fill=fill_col)

        # Zero baseline if curve crosses 0
        if vmin < 0 < vmax:
            zero_y = y1 - ((0.0 - vmin) / span) * (h - 16) - 8 - oy0
            od.line((x0 - ox0, zero_y, x1 - ox0, zero_y), fill=(148, 163, 184, 70), width=2)

        od.line(local_pts, fill=(*line_col, 255), width=6, joint="curve")
        last_x, last_y = local_pts[-1]
        od.ellipse((last_x - 10, last_y - 10, last_x + 10, last_y + 10), fill=(*line_col, 255))
        base.alpha_composite(overlay, dest=(ox0, oy0))


def _catmull_rom_spline(points: list[tuple[float, float]], steps: int = 18) -> list[tuple[float, float]]:
    """Interpolate a smooth curve passing through all control points."""
    if len(points) < 3:
        return points
    ext = [points[0], *points, points[-1]]
    smooth: list[tuple[float, float]] = []
    for i in range(1, len(ext) - 2):
        p0, p1, p2, p3 = ext[i - 1], ext[i], ext[i + 1], ext[i + 2]
        for s in range(steps):
            t = s / steps
            t2, t3 = t * t, t * t * t
            x = 0.5 * (
                (2 * p1[0])
                + (-p0[0] + p2[0]) * t
                + (2 * p0[0] - 5 * p1[0] + 4 * p2[0] - p3[0]) * t2
                + (-p0[0] + 3 * p1[0] - 3 * p2[0] + p3[0]) * t3
            )
            y = 0.5 * (
                (2 * p1[1])
                + (-p0[1] + p2[1]) * t
                + (2 * p0[1] - 5 * p1[1] + 4 * p2[1] - p3[1]) * t2
                + (-p0[1] + 3 * p1[1] - 3 * p2[1] + p3[1]) * t3
            )
            smooth.append((x, y))
    smooth.append(points[-1])
    return smooth


def _draw_horizon_distribution_card(canvas, box: tuple[int, int, int, int], buckets, *, scale: int) -> None:
    """Draw a smooth area curve of total return across realization time buckets."""
    from PIL import Image, ImageDraw

    _draw_shadow_card(canvas, box, radius=20 * scale)
    x0, y0, x1, y1 = box
    pad_x = 54 * scale
    plot_x0 = x0 + pad_x
    plot_x1 = x1 - pad_x
    plot_y0 = y0 + 52 * scale
    plot_y1 = y1 - 76 * scale
    plot_h = plot_y1 - plot_y0

    vals = [b.total_return_pct for b in buckets]
    vmin = min(0.0, *vals)
    vmax = max(vals)
    span = max(vmax - vmin, 1.0)
    zero_y = plot_y1 - ((0.0 - vmin) / span) * plot_h

    d = ImageDraw.Draw(canvas)
    # Subtle horizontal grid lines
    for frac in (0.25, 0.5, 0.75, 1.0):
        gy = plot_y1 - frac * plot_h
        d.line((plot_x0, gy, plot_x1, gy), fill=(25, 35, 58, 255), width=2)
    d.line((plot_x0, zero_y, plot_x1, zero_y), fill=(51, 65, 85, 255), width=2)

    n = len(buckets)
    pts: list[tuple[float, float]] = []
    for idx, b in enumerate(buckets):
        px = plot_x0 + (idx / max(1, n - 1)) * (plot_x1 - plot_x0)
        py = plot_y1 - ((b.total_return_pct - vmin) / span) * plot_h
        pts.append((px, py))

    smooth = _catmull_rom_spline(pts, steps=20)
    ox0 = max(0, x0)
    oy0 = max(0, y0)
    ox1 = min(canvas.size[0], x1)
    oy1 = min(canvas.size[1], y1)
    local_smooth = [(px - ox0, py - oy0) for px, py in smooth]
    local_zero_y = zero_y - oy0
    with Image.new("RGBA", (max(1, ox1 - ox0), max(1, oy1 - oy0)), (0, 0, 0, 0)) as overlay:
        od = ImageDraw.Draw(overlay)
        poly = [(local_smooth[0][0], local_zero_y), *local_smooth, (local_smooth[-1][0], local_zero_y)]
        od.polygon(poly, fill=(16, 185, 129, 36))
        od.line(local_smooth, fill=(*_GREEN, 255), width=6, joint="curve")
        canvas.alpha_composite(overlay, dest=(ox0, oy0))

    d = ImageDraw.Draw(canvas)
    f_val = _font(21 * scale, bold=True)
    f_axis = _font(22 * scale, bold=True)
    f_cnt = _font(18 * scale, bold=False)

    max_val = max(vals)
    for idx, (b, (px, py)) in enumerate(zip(buckets, pts, strict=True)):
        dot_col = _MUTED if abs(b.total_return_pct) < 0.05 else (_GREEN_DARK if b.total_return_pct > 0 else _RED)
        r = 10 * scale if b.total_return_pct == max_val else 7 * scale
        d.ellipse((px - r - 3, py - r - 3, px + r + 3, py + r + 3), fill=(255, 255, 255, 255))
        d.ellipse((px - r, py - r, px + r, py + r), fill=(*dot_col, 255))

        # Label value above point (avoid clutter: highlight non-trivial values or all spaced nicely)
        lbl_x = px if idx not in (0, n - 1) else (px + 4 * scale if idx == 0 else px + 14 * scale)
        lbl_y = max(y0 + 16 * scale, py - 24 * scale)
        val_txt = _fmt_pct(b.total_return_pct, decimals=1)
        d.text((lbl_x, lbl_y), val_txt, anchor="mb" if idx not in (0, n - 1) else ("lb" if idx == 0 else "rb"), font=f_val, fill=dot_col)

        # X-axis label + signal count underneath
        d.text((px, plot_y1 + 14 * scale), b.label, anchor="ma", font=f_axis, fill=_INK)
        d.text((px, plot_y1 + 42 * scale), f"{b.total_count} шт.", anchor="ma", font=f_cnt, fill=_MUTED)


def render_channel_performance_png(report: ChannelPerformanceReport) -> bytes:
    """Render a 2x-supersampled fintech PNG dashboard adapted for mobile screens."""
    from PIL import Image, ImageDraw

    scale = 2  # 2x supersampling for crisp anti-aliased curves, shadows, and typography
    width = 1080 * scale
    h_max = 2400 * scale
    margin = 48 * scale

    canvas = Image.new("RGBA", (width, h_max), (*_BG, 255))
    d = ImageDraw.Draw(canvas)

    f_pill = _font(24 * scale, bold=True)
    f_sec = _font(32 * scale, bold=True)
    f_row_b = _font(28 * scale, bold=True)
    f_row = _font(26 * scale, bold=False)
    f_small = _font(22 * scale, bold=False)

    # Header (clean title + period pill, no explanatory subtext)
    single_day = report.period_start == report.period_end
    header_title = "Статистика сигналов за день" if single_day else "Статистика сигналов за неделю"
    hero_label = (
        "ПОТЕНЦИАЛ ИМПУЛЬСОВ ЗА ДЕНЬ · MFE"
        if single_day
        else "ПОТЕНЦИАЛ ИМПУЛЬСОВ ЗА ПЕРИОД · MFE"
    )
    d.text((margin, 38 * scale), header_title, font=_font(48 * scale, bold=True), fill=_INK)
    period_str = _format_period_ru(report.period_start, report.period_end)
    pb = d.textbbox((0, 0), period_str, font=f_pill)
    pw = pb[2] - pb[0] + 34 * scale
    ph = pb[3] - pb[1] + 18 * scale
    px0 = margin
    py0 = 104 * scale
    d.rounded_rectangle((px0, py0, px0 + pw, py0 + ph), radius=ph // 2, fill=_PILL_BG)
    d.text((px0 + pw // 2, py0 + ph // 2 - 2 * scale), period_str, anchor="mm", font=f_pill, fill=_INK)

    # Dark Hero Card
    y = 166 * scale
    hero_h = 236 * scale
    _draw_hero_card(canvas, (margin, y, width - margin, y + hero_h), radius=24 * scale)
    d = ImageDraw.Draw(canvas)

    positive_total = report.total_return_pct >= 0
    hero_col = _SUBTLE if abs(report.total_return_pct) < 0.005 else (_GREEN_LIGHT if positive_total else _RED_SOFT)
    d.text((margin + 34 * scale, y + 28 * scale), hero_label, font=_font(20 * scale, bold=True), fill=_SUBTLE)
    d.text(
        (margin + 34 * scale, y + 62 * scale),
        _fmt_pct(report.total_return_pct, decimals=2),
        font=_font(64 * scale, bold=True),
        fill=hero_col,
    )

    # Equity curve on the right half of hero
    _draw_equity_sparkline(
        canvas,
        (width // 2 + 30 * scale, y + 40 * scale, width - margin - 34 * scale, y + 148 * scale),
        report.equity_curve,
        positive=positive_total,
    )
    d = ImageDraw.Draw(canvas)

    # Honest segmented outcome bar inside hero
    bar_x0 = margin + 34 * scale
    bar_x1 = width - margin - 34 * scale
    bar_y = y + 162 * scale
    bar_h = 14 * scale
    d.rounded_rectangle((bar_x0, bar_y, bar_x1, bar_y + bar_h), radius=bar_h // 2, fill=(51, 65, 85, 255))
    if report.total_evaluated > 0:
        pos_w = round((bar_x1 - bar_x0) * (report.positive_count / report.total_evaluated))
        if pos_w > 0:
            d.rounded_rectangle((bar_x0, bar_y, bar_x0 + pos_w, bar_y + bar_h), radius=bar_h // 2, fill=_GREEN)
        if report.negative_count > 0 and pos_w < (bar_x1 - bar_x0):
            d.rounded_rectangle(
                (bar_x0 + pos_w + 4 * scale, bar_y, bar_x1, bar_y + bar_h),
                radius=bar_h // 2,
                fill=_RED_SOFT,
            )

    d.text(
        (bar_x0, bar_y + 24 * scale),
        f"В плюсе: {report.positive_count} из {report.total_evaluated} ({round(report.win_rate_pct)}%)",
        font=_font(23 * scale, bold=True),
        fill=(248, 250, 252),
    )
    if report.negative_count > 0:
        d.text(
            (bar_x1, bar_y + 24 * scale),
            f"Не отработали: {report.negative_count}",
            anchor="ra",
            font=_font(23 * scale, bold=False),
            fill=_SUBTLE,
        )

    # Three secondary cards
    y += hero_h + 24 * scale
    gap = 18 * scale
    card_w = (width - 2 * margin - 2 * gap) // 3
    card_h = 152 * scale

    best_val = _fmt_pct(report.best_signal.best_return_pct, decimals=2) if report.best_signal else "—"
    best_sub = (
        f"{report.best_signal.ticker} · {_format_signal_stamp_ru(report.best_signal.detected_at, single_day=single_day)}"
        if report.best_signal
        else "нет данных"
    )
    avg_neg_str = (
        f"просадка {_fmt_pct(report.avg_negative_return_pct, decimals=2)}"
        if report.negative_count > 0
        else "все в плюсе"
    )
    dur_val = _format_duration_ru(report.median_realization_minutes) if report.median_realization_minutes > 0 else "—"
    best_col = (
        _MUTED
        if report.best_signal is None
        else (
            _GREEN_DARK
            if report.best_signal.best_return_pct > 0.005
            else (_RED if report.best_signal.best_return_pct < -0.005 else _MUTED)
        )
    )
    avg_pos_col = _ACCENT if report.positive_count > 0 else _MUTED
    dur_col = _INK if report.median_realization_minutes > 0 else _MUTED
    sec_cards = (
        ("Лучший сигнал", best_val, best_sub, best_col),
        ("Средний плюс", _fmt_pct(report.avg_positive_return_pct, decimals=2), avg_neg_str, avg_pos_col),
        ("Время реализации", dur_val, f"медиана · {report.total_evaluated} шт.", dur_col),
    )
    for idx, (lbl, val, sub, col) in enumerate(sec_cards):
        cx = margin + idx * (card_w + gap)
        _draw_shadow_card(canvas, (cx, y, cx + card_w, y + card_h), radius=20 * scale)
        d = ImageDraw.Draw(canvas)
        d.text((cx + 22 * scale, y + 22 * scale), lbl, font=_font(22 * scale, bold=False), fill=_MUTED)
        d.text((cx + 22 * scale, y + 58 * scale), val, font=_font(36 * scale, bold=True), fill=col)
        d.text((cx + 22 * scale, y + 112 * scale), sub, font=_font(20 * scale, bold=False), fill=_MUTED)

    bs = report.bot_scenario
    if bs is not None and bs.total_count > 0:
        y += card_h + 20 * scale
        strip_h = 92 * scale
        d.rounded_rectangle(
            (margin, y, width - margin, y + strip_h),
            radius=16 * scale,
            fill=(22, 33, 56, 255),
            outline=_BORDER,
            width=2,
        )
        bs_col = _GREEN_DARK if bs.total_net_return_pct > 0.005 else _MUTED
        d.text(
            (margin + 24 * scale, y + 16 * scale),
            "По сценарию бота (C5: отм. 5м + BE + трейл · -0.08%)",
            font=_font(20 * scale, bold=True),
            fill=_MUTED,
        )
        d.text(
            (width - margin - 24 * scale, y + 14 * scale),
            f"{_fmt_pct(bs.total_net_return_pct, decimals=2)} ({bs.total_count} шт.)",
            anchor="ra",
            font=_font(24 * scale, bold=True),
            fill=bs_col,
        )
        left_parts = [f"Профит: {bs.tp_count}"]
        if bs.be_count > 0:
            left_parts.append(f"BE: {bs.be_count}")
        if bs.early_cancel_count > 0:
            left_parts.append(f"Отм.5м: {bs.early_cancel_count}")
        left_parts.append(f"Стоп: {bs.stop_count}")
        if bs.open_count > 0:
            left_parts.append(f"В работе: {bs.open_count}")
        d.text(
            (margin + 24 * scale, y + 52 * scale),
            " · ".join(left_parts),
            font=_font(18 * scale, bold=False),
            fill=_MUTED,
        )
        non_loss = bs.win_count + bs.be_count
        non_loss_pct = round(non_loss / bs.total_count * 100.0) if bs.total_count else 0
        d.text(
            (width - margin - 24 * scale, y + 52 * scale),
            f"Без убытка: {non_loss_pct}% · ср. {_fmt_pct(bs.avg_win_pct, decimals=2)} / {_fmt_pct(bs.avg_loss_pct, decimals=2)}",
            anchor="ra",
            font=_font(18 * scale, bold=False),
            fill=_MUTED,
        )
        y += strip_h + 26 * scale
    else:
        y += card_h + 34 * scale

    # Realization time vs return curve
    if len(report.by_horizon) >= 2:
        d.text((margin, y), "Доходность по времени реализации", font=f_sec, fill=_INK)
        y += 46 * scale
        chart_h = 260 * scale
        _draw_horizon_distribution_card(canvas, (margin, y, width - margin, y + chart_h), report.by_horizon, scale=scale)
        d = ImageDraw.Draw(canvas)
        y += chart_h + 34 * scale

    # Top signals with ticker pills and proportional progress bars
    if report.top_signals:
        d.text((margin, y), "Лучшие сигналы", font=f_sec, fill=_INK)
        y += 46 * scale
        t_row_h = 84 * scale
        t_box_h = len(report.top_signals) * t_row_h + 18 * scale
        _draw_shadow_card(canvas, (margin, y, width - margin, y + t_box_h), radius=20 * scale)
        d = ImageDraw.Draw(canvas)

        max_ret = max(item.best_return_pct for item in report.top_signals) or 1.0
        for idx, item in enumerate(report.top_signals):
            ry = y + 16 * scale + idx * t_row_h
            if idx > 0:
                d.line((margin + 26 * scale, ry - 8 * scale, width - margin - 26 * scale, ry - 8 * scale), fill=(28, 39, 64), width=2)

            # Ticker pill
            t_pill_w = 132 * scale
            t_pill_h = 46 * scale
            d.rounded_rectangle(
                (margin + 26 * scale, ry + 10 * scale, margin + 26 * scale + t_pill_w, ry + 10 * scale + t_pill_h),
                radius=12 * scale,
                fill=_PILL_BG,
                outline=_BORDER,
                width=2,
            )
            d.text(
                (margin + 26 * scale + t_pill_w // 2, ry + 10 * scale + t_pill_h // 2),
                item.ticker,
                anchor="mm",
                font=_font(24 * scale, bold=True, mono=True),
                fill=_INK,
            )

            d.text((margin + 178 * scale, ry + 6 * scale), display_signal_label(item.signal_type), font=f_row, fill=_INK)
            d.text(
                (margin + 178 * scale, ry + 42 * scale),
                _format_signal_stamp_ru(item.detected_at, single_day=single_day),
                font=f_small,
                fill=_MUTED,
            )

            # Right value + mini bar
            item_col = (
                _MUTED
                if abs(item.best_return_pct) < 0.005
                else (_GREEN_DARK if item.best_return_pct > 0 else _RED)
            )
            d.text(
                (width - margin - 28 * scale, ry + 6 * scale),
                _fmt_pct(item.best_return_pct, decimals=2),
                anchor="ra",
                font=f_row_b,
                fill=item_col,
            )
            mb_w = 150 * scale
            mb_x1 = width - margin - 28 * scale
            mb_x0 = mb_x1 - mb_w
            mb_y = ry + 48 * scale
            d.rounded_rectangle((mb_x0, mb_y, mb_x1, mb_y + 8 * scale), radius=4 * scale, fill=_BAR_TRACK)
            if item.best_return_pct > 0 and max_ret > 0:
                fill_w = max(12 * scale, round(mb_w * (item.best_return_pct / max_ret)))
                d.rounded_rectangle((mb_x1 - fill_w, mb_y, mb_x1, mb_y + 8 * scale), radius=4 * scale, fill=_GREEN)
        y += t_box_h + 34 * scale

    # By type with win-rate mini bar
    if report.by_type:
        d.text((margin, y), "По типам сигналов", font=f_sec, fill=_INK)
        y += 46 * scale
        s_row_h = 88 * scale
        s_box_h = len(report.by_type) * s_row_h + 16 * scale
        _draw_shadow_card(canvas, (margin, y, width - margin, y + s_box_h), radius=20 * scale)
        d = ImageDraw.Draw(canvas)

        for idx, row in enumerate(report.by_type):
            ry = y + 16 * scale + idx * s_row_h
            if idx > 0:
                d.line((margin + 26 * scale, ry - 8 * scale, width - margin - 26 * scale, ry - 8 * scale), fill=(28, 39, 64), width=2)
            d.text((margin + 28 * scale, ry + 6 * scale), row.label, font=f_row_b, fill=_INK)
            d.text(
                (margin + 28 * scale, ry + 44 * scale),
                f"{row.positive_count} из {row.total_count} в плюсе ({round(row.positive_share_pct)}%)",
                font=f_small,
                fill=_MUTED,
            )
            row_col = _MUTED if abs(row.total_return_pct) < 0.005 else (_GREEN_DARK if row.total_return_pct > 0 else _RED)
            d.text(
                (width - margin - 28 * scale, ry + 6 * scale),
                _fmt_pct(row.total_return_pct, decimals=2),
                anchor="ra",
                font=f_row_b,
                fill=row_col,
            )
            d.text(
                (width - margin - 28 * scale, ry + 44 * scale),
                f"макс {_fmt_pct(row.best_return_pct, decimals=2)}",
                anchor="ra",
                font=f_small,
                fill=_MUTED,
            )
        y += s_box_h + 24 * scale

    final_h = min(h_max, y + 20 * scale)
    with (
        canvas.crop((0, 0, width, final_h)).convert("RGB") as cropped,
        cropped.resize((1080, max(1, final_h // scale)), Image.Resampling.LANCZOS) as downscaled,
    ):
        output = BytesIO()
        downscaled.save(output, "PNG", compress_level=3)
        result = output.getvalue()
    canvas.close()
    return result


def render_channel_performance_caption(report: ChannelPerformanceReport) -> str:
    """Build a concise Telegram photo caption within the 1024-char limit."""
    title = (
        "Статистика сигналов за день"
        if report.period_start == report.period_end
        else "Статистика сигналов за неделю"
    )
    lines = [
        f"<b>{title}</b> ({html.escape(_format_period_ru(report.period_start, report.period_end))})",
        "",
        f"Потенциал импульсов (MFE): <b>{_fmt_pct(report.total_return_pct, decimals=2)}</b>",
        f"В плюсе: <b>{report.positive_count} из {report.total_evaluated}</b> ({round(report.win_rate_pct)}%)",
    ]
    if report.best_signal is not None:
        lines.append(
            f"Лучший сигнал: <b>{html.escape(report.best_signal.ticker)}</b> "
            f"({_fmt_pct(report.best_signal.best_return_pct, decimals=2)})"
        )
    bs = report.bot_scenario
    if bs is not None and bs.total_count > 0:
        be_part = f" / в ноль {bs.be_count}" if bs.be_count > 0 else ""
        ec_part = f" / отм.5м {bs.early_cancel_count}" if bs.early_cancel_count > 0 else ""
        open_part = f" · в работе {bs.open_count}" if bs.open_count > 0 else ""
        lines.append(
            f"<i>По сценарию бота C5 ({bs.total_count} закр., чистыми): "
            f"{_fmt_pct(bs.total_net_return_pct, decimals=2)} · "
            f"профит {bs.tp_count}{be_part}{ec_part} / стоп {bs.stop_count}{open_part}</i>"
        )
    caption = "\n".join(lines)
    return _safe_truncate_html(caption, 1024)


class TelegramChannelPerformancePublisher:
    """Publish the rendered PNG dashboard to the main Telegram signals chat."""

    def __init__(
        self,
        *,
        bot_token: str,
        chat_id: str,
        message_thread_id: int | None = None,
        client=None,
    ) -> None:
        self._bot_token = bot_token
        self._chat_id = chat_id
        self._message_thread_id = message_thread_id
        self._client = client

    def publish(self, report: ChannelPerformanceReport) -> None:
        photo = render_channel_performance_png(report)
        caption = render_channel_performance_caption(report)
        data = {
            "chat_id": self._chat_id,
            "caption": caption,
            "parse_mode": "HTML",
        }
        if self._message_thread_id is not None:
            data["message_thread_id"] = str(self._message_thread_id)
        client = self._client or telegram_http_client()
        owns_client = self._client is None
        try:
            response = client.post(
                f"https://api.telegram.org/bot{self._bot_token}/sendPhoto",
                data=data,
                files={"photo": ("channel_performance.png", photo, "image/png")},
            )
            if response.status_code == 400:
                desc = ""
                try:
                    err_body = response.json()
                    if isinstance(err_body, dict):
                        desc = str(err_body.get("description") or "")[:200]
                except Exception:
                    desc = response.text[:200]
                logger.warning(
                    "Telegram sendPhoto channel performance returned HTTP 400 (%s); retrying with plain caption",
                    desc,
                )
                plain_data = {k: v for k, v in data.items() if k != "parse_mode"}
                plain_data["caption"] = html.unescape(re.sub(r"<[^>]+>", "", caption))[:1000]
                response = client.post(
                    f"https://api.telegram.org/bot{self._bot_token}/sendPhoto",
                    data=plain_data,
                    files={"photo": ("channel_performance.png", photo, "image/png")},
                )
            response.raise_for_status()
            body = response.json()
            if not body.get("ok"):
                raise RuntimeError("Telegram rejected channel performance dashboard")
        finally:
            if owns_client:
                client.close()
