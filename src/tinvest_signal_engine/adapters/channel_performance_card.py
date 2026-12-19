"""Mobile-friendly PNG card renderer and Telegram publisher for channel performance."""

from __future__ import annotations

from datetime import date
from functools import lru_cache
import html
from io import BytesIO
from pathlib import Path

from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
from tinvest_signal_engine.domain.channel_performance import (
    ChannelPerformanceReport,
    display_signal_label,
)


_BG = (242, 245, 249)
_CARD = (255, 255, 255)
_BORDER = (226, 232, 240)
_INK = (15, 23, 42)
_MUTED = (100, 116, 139)
_SUBTLE = (148, 163, 184)
_GREEN = (16, 185, 129)
_GREEN_DARK = (5, 150, 105)
_GREEN_LIGHT = (52, 211, 153)
_RED = (239, 68, 68)
_RED_SOFT = (248, 113, 113)
_ACCENT = (37, 99, 235)
_PILL_BG = (241, 245, 249)
_BAR_TRACK = (226, 232, 240)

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
    if start.year != end.year:
        return f"{_format_date_ru(start)} {start.year} – {_format_date_ru(end)} {end.year}"
    return f"{_format_date_ru(start)} – {_format_date_ru(end)} {end.year}"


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


def _font(size: int, bold: bool = False, mono: bool = False):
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
    base.paste((15, 23, 42, 255), (x0 - pad, y0 - pad), mask)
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


def _draw_equity_sparkline(base, box: tuple[int, int, int, int], values: tuple[float, ...], positive: bool) -> None:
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

    overlay = Image.new("RGBA", base.size, (0, 0, 0, 0))
    od = ImageDraw.Draw(overlay)
    poly = [(pts[0][0], y1), *pts, (pts[-1][0], y1)]
    od.polygon(poly, fill=fill_col)

    # Zero baseline if curve crosses 0
    if vmin < 0 < vmax:
        zero_y = y1 - ((0.0 - vmin) / span) * (h - 16) - 8
        od.line((x0, zero_y, x1, zero_y), fill=(148, 163, 184, 70), width=2)

    od.line(pts, fill=(*line_col, 255), width=6, joint="curve")
    last_x, last_y = pts[-1]
    od.ellipse((last_x - 10, last_y - 10, last_x + 10, last_y + 10), fill=(*line_col, 255))
    base.alpha_composite(overlay)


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
    vmin = min(0.0, min(vals))
    vmax = max(vals)
    span = max(vmax - vmin, 1.0)
    zero_y = plot_y1 - ((0.0 - vmin) / span) * plot_h

    d = ImageDraw.Draw(canvas)
    # Subtle horizontal grid lines
    for frac in (0.25, 0.5, 0.75, 1.0):
        gy = plot_y1 - frac * plot_h
        d.line((plot_x0, gy, plot_x1, gy), fill=(241, 245, 249, 255), width=2)
    d.line((plot_x0, zero_y, plot_x1, zero_y), fill=(203, 213, 225, 255), width=2)

    n = len(buckets)
    pts: list[tuple[float, float]] = []
    for idx, b in enumerate(buckets):
        px = plot_x0 + (idx / max(1, n - 1)) * (plot_x1 - plot_x0)
        py = plot_y1 - ((b.total_return_pct - vmin) / span) * plot_h
        pts.append((px, py))

    smooth = _catmull_rom_spline(pts, steps=20)
    overlay = Image.new("RGBA", canvas.size, (0, 0, 0, 0))
    od = ImageDraw.Draw(overlay)
    poly = [(smooth[0][0], zero_y), *smooth, (smooth[-1][0], zero_y)]
    od.polygon(poly, fill=(16, 185, 129, 36))
    od.line(smooth, fill=(*_GREEN, 255), width=6, joint="curve")
    canvas.alpha_composite(overlay)

    d = ImageDraw.Draw(canvas)
    f_val = _font(21 * scale, True)
    f_axis = _font(22 * scale, True)
    f_cnt = _font(18 * scale, False)

    max_val = max(vals)
    for idx, (b, (px, py)) in enumerate(zip(buckets, pts)):
        dot_col = _GREEN_DARK if b.total_return_pct >= 0 else _RED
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

    S = 2  # 2x supersampling for crisp anti-aliased curves, shadows, and typography
    W = 1080 * S
    H_MAX = 2400 * S
    M = 48 * S

    canvas = Image.new("RGBA", (W, H_MAX), (*_BG, 255))
    d = ImageDraw.Draw(canvas)

    f_pill = _font(24 * S, True)
    f_sec = _font(32 * S, True)
    f_row_b = _font(28 * S, True)
    f_row = _font(26 * S, False)
    f_small = _font(22 * S, False)

    # Header (clean title + period pill, no explanatory subtext)
    d.text((M, 38 * S), "Статистика сигналов за неделю", font=_font(48 * S, True), fill=_INK)
    period_str = _format_period_ru(report.period_start, report.period_end)
    pb = d.textbbox((0, 0), period_str, font=f_pill)
    pw = pb[2] - pb[0] + 34 * S
    ph = pb[3] - pb[1] + 18 * S
    px0 = M
    py0 = 104 * S
    d.rounded_rectangle((px0, py0, px0 + pw, py0 + ph), radius=ph // 2, fill=(226, 232, 240, 255))
    d.text((px0 + pw // 2, py0 + ph // 2 - 2 * S), period_str, anchor="mm", font=f_pill, fill=_INK)

    # Dark Hero Card
    y = 166 * S
    hero_h = 236 * S
    _draw_hero_card(canvas, (M, y, W - M, y + hero_h), radius=24 * S)
    d = ImageDraw.Draw(canvas)

    positive_total = report.total_return_pct >= 0
    d.text((M + 34 * S, y + 28 * S), "ОБЩАЯ ДОХОДНОСТЬ ЗА ПЕРИОД", font=_font(20 * S, True), fill=_SUBTLE)
    d.text(
        (M + 34 * S, y + 62 * S),
        _fmt_pct(report.total_return_pct, decimals=2),
        font=_font(64 * S, True),
        fill=_GREEN_LIGHT if positive_total else _RED_SOFT,
    )

    # Equity curve on the right half of hero
    _draw_equity_sparkline(
        canvas,
        (W // 2 + 30 * S, y + 40 * S, W - M - 34 * S, y + 148 * S),
        report.equity_curve,
        positive=positive_total,
    )
    d = ImageDraw.Draw(canvas)

    # Honest segmented outcome bar inside hero
    bar_x0 = M + 34 * S
    bar_x1 = W - M - 34 * S
    bar_y = y + 162 * S
    bar_h = 14 * S
    d.rounded_rectangle((bar_x0, bar_y, bar_x1, bar_y + bar_h), radius=bar_h // 2, fill=(51, 65, 85, 255))
    if report.total_evaluated > 0:
        pos_w = round((bar_x1 - bar_x0) * (report.positive_count / report.total_evaluated))
        if pos_w > 0:
            d.rounded_rectangle((bar_x0, bar_y, bar_x0 + pos_w, bar_y + bar_h), radius=bar_h // 2, fill=_GREEN)
        if report.negative_count > 0 and pos_w < (bar_x1 - bar_x0):
            d.rounded_rectangle(
                (bar_x0 + pos_w + 4 * S, bar_y, bar_x1, bar_y + bar_h),
                radius=bar_h // 2,
                fill=_RED_SOFT,
            )

    d.text(
        (bar_x0, bar_y + 24 * S),
        f"В плюсе: {report.positive_count} из {report.total_evaluated} ({round(report.win_rate_pct)}%)",
        font=_font(23 * S, True),
        fill=(248, 250, 252),
    )
    if report.negative_count > 0:
        d.text(
            (bar_x1, bar_y + 24 * S),
            f"Не отработали: {report.negative_count}",
            anchor="ra",
            font=_font(23 * S, False),
            fill=_SUBTLE,
        )

    # Three secondary cards
    y += hero_h + 24 * S
    gap = 18 * S
    card_w = (W - 2 * M - 2 * gap) // 3
    card_h = 152 * S

    best_val = _fmt_pct(report.best_signal.best_return_pct, decimals=2) if report.best_signal else "—"
    best_sub = (
        f"{report.best_signal.ticker} · {_format_date_ru(report.best_signal.detected_at.date())}"
        if report.best_signal
        else "нет данных"
    )
    avg_neg_str = (
        f"просадка {_fmt_pct(report.avg_negative_return_pct, decimals=2)}"
        if report.negative_count > 0
        else "все в плюсе"
    )
    dur_val = _format_duration_ru(report.median_realization_minutes) if report.median_realization_minutes > 0 else "—"
    sec_cards = (
        ("Лучший сигнал", best_val, best_sub, _GREEN_DARK),
        ("Средний плюс", _fmt_pct(report.avg_positive_return_pct, decimals=2), avg_neg_str, _ACCENT),
        ("Время реализации", dur_val, f"медиана · {report.total_evaluated} шт.", _INK),
    )
    for idx, (lbl, val, sub, col) in enumerate(sec_cards):
        cx = M + idx * (card_w + gap)
        _draw_shadow_card(canvas, (cx, y, cx + card_w, y + card_h), radius=20 * S)
        d = ImageDraw.Draw(canvas)
        d.text((cx + 22 * S, y + 22 * S), lbl, font=_font(22 * S, False), fill=_MUTED)
        d.text((cx + 22 * S, y + 58 * S), val, font=_font(36 * S, True), fill=col)
        d.text((cx + 22 * S, y + 112 * S), sub, font=_font(20 * S, False), fill=_MUTED)

    y += card_h + 34 * S

    # Realization time vs return curve
    if len(report.by_horizon) >= 2:
        d.text((M, y), "Доходность по времени реализации", font=f_sec, fill=_INK)
        y += 46 * S
        chart_h = 260 * S
        _draw_horizon_distribution_card(canvas, (M, y, W - M, y + chart_h), report.by_horizon, scale=S)
        d = ImageDraw.Draw(canvas)
        y += chart_h + 34 * S

    # Top signals with ticker pills and proportional progress bars
    if report.top_signals:
        d.text((M, y), "Лучшие сигналы", font=f_sec, fill=_INK)
        y += 46 * S
        t_row_h = 84 * S
        t_box_h = len(report.top_signals) * t_row_h + 18 * S
        _draw_shadow_card(canvas, (M, y, W - M, y + t_box_h), radius=20 * S)
        d = ImageDraw.Draw(canvas)

        max_ret = max(item.best_return_pct for item in report.top_signals) or 1.0
        for idx, item in enumerate(report.top_signals):
            ry = y + 16 * S + idx * t_row_h
            if idx > 0:
                d.line((M + 26 * S, ry - 8 * S, W - M - 26 * S, ry - 8 * S), fill=(241, 245, 249), width=2)

            # Ticker pill
            t_pill_w = 132 * S
            t_pill_h = 46 * S
            d.rounded_rectangle(
                (M + 26 * S, ry + 10 * S, M + 26 * S + t_pill_w, ry + 10 * S + t_pill_h),
                radius=12 * S,
                fill=_PILL_BG,
                outline=_BORDER,
                width=2,
            )
            d.text(
                (M + 26 * S + t_pill_w // 2, ry + 10 * S + t_pill_h // 2),
                item.ticker,
                anchor="mm",
                font=_font(24 * S, True, mono=True),
                fill=_INK,
            )

            d.text((M + 178 * S, ry + 6 * S), display_signal_label(item.signal_type), font=f_row, fill=_INK)
            d.text((M + 178 * S, ry + 42 * S), _format_date_ru(item.detected_at.date()), font=f_small, fill=_MUTED)

            # Right value + mini bar
            d.text(
                (W - M - 28 * S, ry + 6 * S),
                _fmt_pct(item.best_return_pct, decimals=2),
                anchor="ra",
                font=f_row_b,
                fill=_GREEN_DARK,
            )
            mb_w = 150 * S
            mb_x1 = W - M - 28 * S
            mb_x0 = mb_x1 - mb_w
            mb_y = ry + 48 * S
            d.rounded_rectangle((mb_x0, mb_y, mb_x1, mb_y + 8 * S), radius=4 * S, fill=_BAR_TRACK)
            fill_w = max(12 * S, round(mb_w * (item.best_return_pct / max_ret)))
            d.rounded_rectangle((mb_x1 - fill_w, mb_y, mb_x1, mb_y + 8 * S), radius=4 * S, fill=_GREEN)
        y += t_box_h + 34 * S

    # By type with win-rate mini bar
    if report.by_type:
        d.text((M, y), "По типам сигналов", font=f_sec, fill=_INK)
        y += 46 * S
        s_row_h = 88 * S
        s_box_h = len(report.by_type) * s_row_h + 16 * S
        _draw_shadow_card(canvas, (M, y, W - M, y + s_box_h), radius=20 * S)
        d = ImageDraw.Draw(canvas)

        for idx, row in enumerate(report.by_type):
            ry = y + 16 * S + idx * s_row_h
            if idx > 0:
                d.line((M + 26 * S, ry - 8 * S, W - M - 26 * S, ry - 8 * S), fill=(241, 245, 249), width=2)
            d.text((M + 28 * S, ry + 6 * S), row.label, font=f_row_b, fill=_INK)
            d.text(
                (M + 28 * S, ry + 44 * S),
                f"{row.positive_count} из {row.total_count} в плюсе ({round(row.positive_share_pct)}%)",
                font=f_small,
                fill=_MUTED,
            )
            row_col = _GREEN_DARK if row.total_return_pct >= 0 else _RED
            d.text(
                (W - M - 28 * S, ry + 6 * S),
                _fmt_pct(row.total_return_pct, decimals=2),
                anchor="ra",
                font=f_row_b,
                fill=row_col,
            )
            d.text(
                (W - M - 28 * S, ry + 44 * S),
                f"макс {_fmt_pct(row.best_return_pct, decimals=2)}",
                anchor="ra",
                font=f_small,
                fill=_MUTED,
            )
        y += s_box_h + 24 * S

    final_h = y + 20 * S
    cropped = canvas.crop((0, 0, W, final_h)).convert("RGB")
    downscaled = cropped.resize((1080, final_h // S), Image.Resampling.LANCZOS)
    output = BytesIO()
    downscaled.save(output, "PNG", compress_level=3)
    return output.getvalue()


def render_channel_performance_caption(report: ChannelPerformanceReport) -> str:
    """Build a concise Telegram photo caption within the 1024-char limit."""
    lines = [
        f"<b>Статистика сигналов за неделю</b> ({html.escape(_format_period_ru(report.period_start, report.period_end))})",
        "",
        f"Общая доходность: <b>{_fmt_pct(report.total_return_pct, decimals=2)}</b>",
        f"В плюсе: <b>{report.positive_count} из {report.total_evaluated}</b> ({round(report.win_rate_pct)}%)",
    ]
    if report.best_signal is not None:
        lines.append(
            f"Лучший сигнал: <b>{html.escape(report.best_signal.ticker)}</b> "
            f"({_fmt_pct(report.best_signal.best_return_pct, decimals=2)})"
        )
    caption = "\n".join(lines)
    return caption[:1024]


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
            response.raise_for_status()
            body = response.json()
            if not body.get("ok"):
                raise RuntimeError("Telegram rejected channel performance dashboard")
        finally:
            if owns_client:
                client.close()
