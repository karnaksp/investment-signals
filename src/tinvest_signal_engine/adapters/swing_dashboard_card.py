"""Mobile-friendly 1080px PNG dashboard renderer and SWING Telegram publisher."""

from __future__ import annotations

import html
import logging
import re
from io import BytesIO
from typing import TYPE_CHECKING

from tinvest_signal_engine.adapters.channel_performance_card import (
    _ACCENT,
    _BG,
    _BORDER,
    _GREEN,
    _GREEN_DARK,
    _GREEN_LIGHT,
    _INK,
    _MUTED,
    _PILL_BG,
    _RED,
    _RED_SOFT,
    _SUBTLE,
    _draw_equity_sparkline,
    _draw_hero_card,
    _draw_shadow_card,
    _fmt_pct,
    _font,
    _format_date_ru,
    _format_period_ru,
)
from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
from tinvest_signal_engine.adapters.telegram_command_replies import _safe_truncate_html

if TYPE_CHECKING:
    from tinvest_signal_engine.domain.swing_dashboard import (
        SwingWeeklyDashboardReport,
    )

logger = logging.getLogger(__name__)

_SWING_BADGE_BG = (49, 46, 129)
_SWING_BADGE_FG = (199, 210, 254)
_AMBER = (245, 158, 11)
_MTM_BG = (30, 58, 138)
_MTM_FG = (191, 219, 254)


def _format_holding_short_ru(hours: float) -> str:
    safe_h = max(0.0, float(hours))
    if safe_h <= 0.0:
        return "—"
    if safe_h < 1.0:
        return f"{max(1, round(safe_h * 60.0))} мин"
    if safe_h < 48.0:
        return f"{safe_h:.1f} ч"
    return f"{safe_h / 24.0:.1f} дн."


def _truncate_text(text: str, max_len: int) -> str:
    clean = " ".join(str(text or "").split())
    if len(clean) <= max_len:
        return clean
    return clean[: max(1, max_len - 1)].rstrip() + "…"


def _status_pill_colors(status: str, *, is_closed: bool) -> tuple[tuple[int, int, int], tuple[int, int, int]]:
    if not is_closed:
        return _MTM_BG, _MTM_FG
    if status in {"TP2_HIT", "TRAILING_EXIT"}:
        return (6, 78, 59), (167, 243, 208)
    if status == "BREAKEVEN_EXIT":
        return (30, 41, 59), (203, 213, 225)
    if status in {"STOPPED_OUT", "REVERSED"}:
        return (127, 29, 29), (254, 202, 202)
    return _PILL_BG, _MUTED


def render_swing_dashboard_png(report: SwingWeeklyDashboardReport) -> bytes:
    """Render a 2x-supersampled 1080px dark fintech PNG dashboard for SWING."""
    from PIL import Image, ImageDraw

    scale = 2
    width = 1080 * scale
    h_max = 2600 * scale
    margin = 48 * scale

    canvas = Image.new("RGBA", (width, h_max), (*_BG, 255))
    d = ImageDraw.Draw(canvas)

    f_title = _font(46 * scale, bold=True)
    f_pill = _font(22 * scale, bold=True)
    f_sec = _font(30 * scale, bold=True)
    f_row_b = _font(26 * scale, bold=True)
    f_small = _font(20 * scale, bold=False)
    f_tiny = _font(17 * scale, bold=True)

    # Header + right SWING badge
    d.text((margin, 38 * scale), "Итоги недели · SWING", font=f_title, fill=_INK)
    badge_txt = "SWING"
    bb = d.textbbox((0, 0), badge_txt, font=f_pill)
    bw = bb[2] - bb[0] + 34 * scale
    bh = bb[3] - bb[1] + 18 * scale
    bx1 = width - margin
    by0 = 44 * scale
    d.rounded_rectangle(
        (bx1 - bw, by0, bx1, by0 + bh),
        radius=bh // 2,
        fill=_SWING_BADGE_BG,
        outline=(99, 102, 241),
        width=2,
    )
    d.text((bx1 - bw // 2, by0 + bh // 2 - 2 * scale), badge_txt, anchor="mm", font=f_pill, fill=_SWING_BADGE_FG)

    # Period pill
    period_str = _format_period_ru(report.period_start, report.period_end)
    if report.used_fallback:
        period_str = f"{period_str} · окно {report.lookback_days} дн."
    pb = d.textbbox((0, 0), period_str, font=f_pill)
    pw = pb[2] - pb[0] + 34 * scale
    ph = pb[3] - pb[1] + 18 * scale
    px0 = margin
    py0 = 104 * scale
    d.rounded_rectangle((px0, py0, px0 + pw, py0 + ph), radius=ph // 2, fill=_PILL_BG)
    d.text((px0 + pw // 2, py0 + ph // 2 - 2 * scale), period_str, anchor="mm", font=f_pill, fill=_INK)

    # Hero card
    y = 166 * scale
    hero_h = 236 * scale
    _draw_hero_card(canvas, (margin, y, width - margin, y + hero_h), radius=24 * scale)
    d = ImageDraw.Draw(canvas)

    if report.has_realized:
        hero_label = f"РЕАЛИЗОВАННЫЙ ИТОГ · ЗАКРЫТЫЕ СДЕЛКИ: {report.closed_count}"
        hero_val = report.realized_return_pct
        bar_pos = report.positive_count
        bar_tot = report.closed_count
        bar_neg = report.negative_count
        left_bar_txt = f"В плюсе: {report.positive_count} из {report.closed_count} ({round(report.win_rate_pct)}%)"
        right_bar_txt = f"В работе: {report.open_count}"
    else:
        hero_label = (
            f"ТЕКУЩИЙ MTM · ОТКРЫТЫЕ С КОТИРОВКОЙ: {report.open_mtm_priced_count}"
            if report.open_mtm_priced_count > 0
            else "ТЕКУЩИЙ MTM · НЕТ ЗАКРЫТЫХ СДЕЛОК"
        )
        hero_val = report.open_mtm_total_pct
        bar_pos = report.open_positive_count
        bar_tot = report.open_mtm_priced_count
        bar_neg = max(0, bar_tot - bar_pos)
        left_bar_txt = (
            f"В плюсе (MTM): {bar_pos} из {bar_tot} ({round(bar_pos / bar_tot * 100)}%)"
            if bar_tot > 0
            else f"Открыто идей: {report.open_count}"
        )
        right_bar_txt = "Закрытых сделок пока нет"

    positive_total = hero_val >= 0.0
    hero_col = _SUBTLE if abs(hero_val) < 0.005 else (_GREEN_LIGHT if positive_total else _RED_SOFT)
    d.text((margin + 34 * scale, y + 28 * scale), hero_label, font=_font(19 * scale, bold=True), fill=_SUBTLE)
    d.text(
        (margin + 34 * scale, y + 62 * scale),
        _fmt_pct(hero_val, decimals=2),
        font=_font(64 * scale, bold=True),
        fill=hero_col,
    )
    _draw_equity_sparkline(
        canvas,
        (width // 2 + 30 * scale, y + 40 * scale, width - margin - 34 * scale, y + 148 * scale),
        report.equity_curve,
        positive=positive_total,
    )
    d = ImageDraw.Draw(canvas)

    # Progress bar inside hero
    bar_x0 = margin + 34 * scale
    bar_x1 = width - margin - 34 * scale
    bar_y = y + 162 * scale
    bar_h = 14 * scale
    d.rounded_rectangle((bar_x0, bar_y, bar_x1, bar_y + bar_h), radius=bar_h // 2, fill=(51, 65, 85, 255))
    if bar_tot > 0:
        pos_w = round((bar_x1 - bar_x0) * (bar_pos / bar_tot))
        if pos_w > 0:
            d.rounded_rectangle((bar_x0, bar_y, bar_x0 + pos_w, bar_y + bar_h), radius=bar_h // 2, fill=_GREEN)
        if bar_neg > 0 and pos_w < (bar_x1 - bar_x0):
            d.rounded_rectangle(
                (bar_x0 + pos_w + 4 * scale, bar_y, bar_x1, bar_y + bar_h),
                radius=bar_h // 2,
                fill=_RED_SOFT,
            )
    d.text((bar_x0, bar_y + 24 * scale), left_bar_txt, font=_font(22 * scale, bold=True), fill=_INK)
    d.text((bar_x1, bar_y + 24 * scale), right_bar_txt, anchor="ra", font=_font(22 * scale, bold=False), fill=_SUBTLE)

    # 3 KPI cards row
    y += hero_h + 24 * scale
    gap = 18 * scale
    card_w = (width - 2 * margin - 2 * gap) // 3
    card_h = 152 * scale

    if report.best_trade is not None:
        bt = report.best_trade
        best_val = _fmt_pct(bt.return_pct, decimals=2)
        best_sub = f"{bt.display_ticker} · {bt.status_label}"
        best_col = _GREEN_DARK if bt.return_pct > 0.005 else (_RED if bt.return_pct < -0.005 else _MUTED)
    else:
        best_val = "—"
        best_sub = "нет данных"
        best_col = _MUTED

    if report.has_realized:
        c2_lbl = "Ср. итог / TP1"
        c2_val = _fmt_pct(report.avg_return_pct, decimals=2)
        c2_sub = f"TP1: {round(report.tp1_rate_pct)}% · {report.closed_count} закр."
        c2_col = _GREEN_DARK if report.avg_return_pct > 0.005 else (_RED if report.avg_return_pct < -0.005 else _ACCENT)
    else:
        c2_lbl = "Средний MTM"
        c2_val = _fmt_pct(report.open_mtm_avg_pct, decimals=2) if report.open_mtm_priced_count else "—"
        c2_sub = f"оценено {report.open_mtm_priced_count} из {report.open_count}"
        c2_col = _ACCENT if report.open_mtm_priced_count else _MUTED

    hold_str = _format_holding_short_ru(report.avg_holding_hours)
    mfe_mae_sub = (
        f"MFE {_fmt_pct(report.avg_mfe_pct, 1)} / MAE {_fmt_pct(report.avg_mae_pct, 1)}"
        if report.total_count > 0
        else "нет данных"
    )
    sec_cards = (
        ("Лучшая идея", best_val, best_sub, best_col),
        (c2_lbl, c2_val, c2_sub, c2_col),
        ("Ср. удержание", hold_str, mfe_mae_sub, _INK if hold_str != "—" else _MUTED),
    )
    for idx, (lbl, val, sub, col) in enumerate(sec_cards):
        cx = margin + idx * (card_w + gap)
        _draw_shadow_card(canvas, (cx, y, cx + card_w, y + card_h), radius=20 * scale)
        d = ImageDraw.Draw(canvas)
        d.text((cx + 22 * scale, y + 22 * scale), lbl, font=_font(21 * scale, bold=False), fill=_MUTED)
        d.text((cx + 22 * scale, y + 58 * scale), val, font=_font(36 * scale, bold=True), fill=col)
        d.text((cx + 22 * scale, y + 112 * scale), _truncate_text(sub, 24), font=_font(18 * scale, bold=False), fill=_MUTED)

    # Compact outcome breakdown strip
    oc = report.outcome_counts
    pill_specs = [
        ("TP2", oc.get("TP2_HIT", 0), _GREEN_DARK),
        ("Трейл", oc.get("TRAILING_EXIT", 0), _GREEN_LIGHT),
        ("Б/У", oc.get("BREAKEVEN_EXIT", 0), _MUTED),
        ("Стоп", oc.get("STOPPED_OUT", 0), _RED_SOFT),
        ("Разв.", oc.get("REVERSED", 0), _AMBER),
        ("7 дн.", oc.get("EXPIRED", 0), _MUTED),
        ("Открыто", oc.get("OPEN", 0) + oc.get("TP1_BREAKEVEN", 0), _ACCENT),
    ]
    active_pills = [(lbl, cnt, col) for lbl, cnt, col in pill_specs if cnt > 0]
    if active_pills:
        y += card_h + 20 * scale
        strip_h = 66 * scale
        _draw_shadow_card(canvas, (margin, y, width - margin, y + strip_h), radius=16 * scale, fill=(19, 29, 50, 255))
        d = ImageDraw.Draw(canvas)
        px = margin + 20 * scale
        f_op = _font(19 * scale, bold=True)
        for lbl, cnt, col in active_pills:
            txt = f"{lbl}: {cnt}"
            tb = d.textbbox((0, 0), txt, font=f_op)
            tw = tb[2] - tb[0] + 24 * scale
            if px + tw > width - margin - 16 * scale:
                break
            d.rounded_rectangle((px, y + 14 * scale, px + tw, y + strip_h - 14 * scale), radius=12 * scale, fill=_PILL_BG)
            d.text((px + tw // 2, y + strip_h // 2 - 1 * scale), txt, anchor="mm", font=f_op, fill=col)
            px += tw + 12 * scale
        y += strip_h + 30 * scale
    else:
        y += card_h + 30 * scale

    # Empty state
    if report.total_count == 0:
        e_h = 128 * scale
        _draw_shadow_card(canvas, (margin, y, width - margin, y + e_h), radius=20 * scale)
        d = ImageDraw.Draw(canvas)
        d.text(
            (width // 2, y + e_h // 2),
            "За этот период свинг-сделок не зафиксировано",
            anchor="mm",
            font=_font(26 * scale, bold=False),
            fill=_MUTED,
        )
        y += e_h + 28 * scale

    # Top trades section
    if report.top_trades:
        d.text((margin, y), "Лучшие свинг-идеи недели", font=f_sec, fill=_INK)
        y += 46 * scale
        t_row_h = 92 * scale
        t_box_h = len(report.top_trades) * t_row_h + 16 * scale
        _draw_shadow_card(canvas, (margin, y, width - margin, y + t_box_h), radius=20 * scale)
        d = ImageDraw.Draw(canvas)

        for idx, row in enumerate(report.top_trades):
            ry = y + 16 * scale + idx * t_row_h
            if idx > 0:
                d.line(
                    (margin + 26 * scale, ry - 8 * scale, width - margin - 26 * scale, ry - 8 * scale),
                    fill=(28, 39, 64),
                    width=2,
                )
            dir_ru = "ЛОНГ" if row.direction == "long" else "ШОРТ"
            dir_col = _GREEN_DARK if row.direction == "long" else _RED_SOFT
            tx = margin + 28 * scale
            d.text((tx, ry + 6 * scale), row.display_ticker, font=f_row_b, fill=_INK)
            t_bb = d.textbbox((tx, ry + 6 * scale), row.display_ticker, font=f_row_b)
            # Direction pill
            dx0 = t_bb[2] + 12 * scale
            d_bb = d.textbbox((0, 0), dir_ru, font=f_tiny)
            dw = d_bb[2] - d_bb[0] + 16 * scale
            d.rounded_rectangle((dx0, ry + 9 * scale, dx0 + dw, ry + 35 * scale), radius=8 * scale, fill=_PILL_BG)
            d.text((dx0 + dw // 2, ry + 22 * scale), dir_ru, anchor="mm", font=f_tiny, fill=dir_col)
            # Status pill
            sx0 = dx0 + dw + 10 * scale
            st_bg, st_fg = _status_pill_colors(row.status, is_closed=row.is_closed)
            s_bb = d.textbbox((0, 0), row.status_label, font=f_tiny)
            sw = s_bb[2] - s_bb[0] + 16 * scale
            d.rounded_rectangle((sx0, ry + 9 * scale, sx0 + sw, ry + 35 * scale), radius=8 * scale, fill=st_bg)
            d.text((sx0 + sw // 2, ry + 22 * scale), row.status_label, anchor="mm", font=f_tiny, fill=st_fg)

            # Subtitle
            sub_txt = f"{_truncate_text(row.label, 38)} · {_format_date_ru(row.opened_at.date())}"
            d.text((tx, ry + 46 * scale), sub_txt, font=f_small, fill=_MUTED)

            # Right column: return + MFE/hold
            r_col = _MUTED if abs(row.return_pct) < 0.005 else (_GREEN_DARK if row.return_pct > 0 else _RED)
            d.text(
                (width - margin - 28 * scale, ry + 6 * scale),
                _fmt_pct(row.return_pct, decimals=2),
                anchor="ra",
                font=f_row_b,
                fill=r_col,
            )
            if row.is_closed or row.mfe_pct != 0.0:
                r_sub = f"MFE {_fmt_pct(row.mfe_pct, 1)} · {_format_holding_short_ru(row.holding_hours)}"
            else:
                r_sub = f"открыто {_format_holding_short_ru(row.holding_hours)}"
            d.text(
                (width - margin - 28 * scale, ry + 46 * scale),
                r_sub,
                anchor="ra",
                font=f_small,
                fill=_MUTED,
            )
        y += t_box_h + 32 * scale

    # Strategies rollup section
    if report.top_strategies:
        d.text((margin, y), "Стратегии недели", font=f_sec, fill=_INK)
        y += 46 * scale
        s_row_h = 88 * scale
        s_box_h = len(report.top_strategies) * s_row_h + 16 * scale
        _draw_shadow_card(canvas, (margin, y, width - margin, y + s_box_h), radius=20 * scale)
        d = ImageDraw.Draw(canvas)

        for idx, srow in enumerate(report.top_strategies):
            ry = y + 16 * scale + idx * s_row_h
            if idx > 0:
                d.line(
                    (margin + 26 * scale, ry - 8 * scale, width - margin - 26 * scale, ry - 8 * scale),
                    fill=(28, 39, 64),
                    width=2,
                )
            d.text((margin + 28 * scale, ry + 6 * scale), _truncate_text(srow.label, 38), font=f_row_b, fill=_INK)
            if srow.closed_count > 0:
                sub = (
                    f"{srow.closed_count} закр. · {srow.open_count} откр. · "
                    f"WR {round(srow.win_rate_pct)}% ({srow.positive_count}/{srow.closed_count})"
                )
                right_top = _fmt_pct(srow.total_return_pct, decimals=2)
                right_bot = f"ср. {_fmt_pct(srow.avg_return_pct, 2)} · лучш. {srow.best_ticker}"
            else:
                sub = f"{srow.open_count} откр. · в плюсе MTM: {srow.positive_count}"
                right_top = f"{_fmt_pct(srow.avg_return_pct, decimals=2)} MTM"
                right_bot = f"лучш. {srow.best_ticker} {_fmt_pct(srow.best_return_pct, 1)}"
            d.text((margin + 28 * scale, ry + 44 * scale), sub, font=f_small, fill=_MUTED)
            val_col = _MUTED if abs(srow.avg_return_pct) < 0.005 else (_GREEN_DARK if srow.avg_return_pct > 0 else _RED)
            d.text((width - margin - 28 * scale, ry + 6 * scale), right_top, anchor="ra", font=f_row_b, fill=val_col)
            d.text((width - margin - 28 * scale, ry + 44 * scale), right_bot, anchor="ra", font=f_small, fill=_MUTED)
        y += s_box_h + 26 * scale

    # Optional active MTM highlights when realized section is already shown
    if report.has_realized and report.active_highlights:
        shown_ids = {r.signal_id for r in report.top_trades}
        extra_open = [r for r in report.active_highlights if r.signal_id not in shown_ids][:4]
        if extra_open:
            d.text((margin, y), "В работе (текущий MTM)", font=f_sec, fill=_INK)
            y += 46 * scale
            o_row_h = 74 * scale
            o_box_h = len(extra_open) * o_row_h + 16 * scale
            _draw_shadow_card(canvas, (margin, y, width - margin, y + o_box_h), radius=20 * scale)
            d = ImageDraw.Draw(canvas)
            for idx, row in enumerate(extra_open):
                ry = y + 16 * scale + idx * o_row_h
                if idx > 0:
                    d.line(
                        (margin + 26 * scale, ry - 8 * scale, width - margin - 26 * scale, ry - 8 * scale),
                        fill=(28, 39, 64),
                        width=2,
                    )
                dir_ru = "ЛОНГ" if row.direction == "long" else "ШОРТ"
                d.text(
                    (margin + 28 * scale, ry + 14 * scale),
                    f"{row.display_ticker} · {dir_ru} · {_truncate_text(row.label, 38)}",
                    font=_font(23 * scale, bold=True),
                    fill=_INK,
                )
                r_col = _MUTED if abs(row.return_pct) < 0.005 else (_GREEN_DARK if row.return_pct > 0 else _RED)
                d.text(
                    (width - margin - 28 * scale, ry + 14 * scale),
                    f"{_fmt_pct(row.return_pct, 2)} MTM",
                    anchor="ra",
                    font=_font(23 * scale, bold=True),
                    fill=r_col,
                )
            y += o_box_h + 24 * scale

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


def render_swing_dashboard_caption(report: SwingWeeklyDashboardReport) -> str:
    """Build a concise Russian HTML Telegram caption within 1024 chars."""
    period = html.escape(_format_period_ru(report.period_start, report.period_end))
    if report.used_fallback:
        period = f"{period} · окно {report.lookback_days} дн."
    lines = [
        f"<b>Итоги недели · SWING</b> ({period})",
        "",
    ]
    if report.total_count == 0:
        lines.append("За этот период зафиксированных свинг-сделок пока нет.")
        return _safe_truncate_html("\n".join(lines), 1024)

    if report.has_realized:
        lines.append(
            f"Закрыто: <b>{report.closed_count}</b> · в работе: <b>{report.open_count}</b>"
        )
        lines.append(
            f"Реализованный итог: <b>{_fmt_pct(report.realized_return_pct, 2)}</b> "
            f"(ср. {_fmt_pct(report.avg_return_pct, 2)})"
        )
        lines.append(
            f"В плюсе: <b>{report.positive_count} из {report.closed_count}</b> "
            f"({round(report.win_rate_pct)}%) · TP1: <b>{round(report.tp1_rate_pct)}%</b>"
        )
    else:
        lines.append(f"Открыто идей: <b>{report.open_count}</b> (закрытых пока нет)")
        if report.open_mtm_priced_count > 0:
            lines.append(
                f"Текущий MTM ({report.open_mtm_priced_count} с котировкой): "
                f"<b>{_fmt_pct(report.open_mtm_total_pct, 2)}</b> "
                f"(ср. {_fmt_pct(report.open_mtm_avg_pct, 2)})"
            )

    if report.best_trade is not None:
        bt = report.best_trade
        lines.append(
            f"Лучшая идея: <b>{html.escape(bt.display_ticker)}</b> "
            f"({_fmt_pct(bt.return_pct, 2)} · {html.escape(bt.status_label)})"
        )
    if report.open_mtm_priced_count > 0 and report.has_realized:
        lines.append(
            f"<i>Открытые (MTM, {report.open_mtm_priced_count} шт.): "
            f"{_fmt_pct(report.open_mtm_total_pct, 2)} · "
            f"в плюсе {report.open_positive_count}/{report.open_mtm_priced_count}</i>"
        )
    if report.top_strategies:
        top = report.top_strategies[0]
        lines.append(
            f"<i>Топ-стратегия: {html.escape(top.label)} "
            f"({_fmt_pct(top.avg_return_pct, 2)})</i>"
        )
    return _safe_truncate_html("\n".join(lines), 1024)


class TelegramSwingDashboardPublisher:
    """Publish the weekly SWING PNG dashboard strictly to the SWING forum topic."""

    def __init__(
        self,
        *,
        bot_token: str,
        chat_id: str,
        message_thread_id: int | None,
        client=None,
    ) -> None:
        if message_thread_id is None or int(message_thread_id) <= 0:
            raise ValueError(
                "SWING_TELEGRAM_MESSAGE_THREAD_ID is required for SWING weekly dashboard"
            )
        self._bot_token = bot_token
        self._chat_id = chat_id
        self._message_thread_id = int(message_thread_id)
        self._client = client

    def publish(self, report: SwingWeeklyDashboardReport) -> int | None:
        photo = render_swing_dashboard_png(report)
        caption = render_swing_dashboard_caption(report)
        data = {
            "chat_id": self._chat_id,
            "message_thread_id": str(self._message_thread_id),
            "caption": caption,
            "parse_mode": "HTML",
        }
        client = self._client or telegram_http_client()
        owns_client = self._client is None
        try:
            response = client.post(
                f"https://api.telegram.org/bot{self._bot_token}/sendPhoto",
                data=data,
                files={"photo": ("swing_weekly_dashboard.png", photo, "image/png")},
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
                    "Telegram sendPhoto SWING dashboard returned HTTP 400 (%s); retrying plain caption",
                    desc,
                )
                plain_data = {k: v for k, v in data.items() if k != "parse_mode"}
                plain_data["caption"] = html.unescape(re.sub(r"<[^>]+>", "", caption))[:1000]
                response = client.post(
                    f"https://api.telegram.org/bot{self._bot_token}/sendPhoto",
                    data=plain_data,
                    files={"photo": ("swing_weekly_dashboard.png", photo, "image/png")},
                )
            response.raise_for_status()
            body = response.json()
            if not body.get("ok"):
                raise RuntimeError("Telegram rejected SWING weekly dashboard")
            result = body.get("result")
            if isinstance(result, dict) and result.get("message_id") is not None:
                return int(result["message_id"])
            return None
        finally:
            if owns_client:
                client.close()
