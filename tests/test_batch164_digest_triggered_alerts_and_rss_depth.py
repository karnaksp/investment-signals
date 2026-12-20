"""Batch 164 regression tests: /digest triggered/hot alert parity & 60-item general-wire RSS depth."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.news_hub import MultiSourceNewsPoller
from tinvest_signal_engine.adapters.visual_cards import render_personal_digest_png
from tinvest_signal_engine.domain.personal_digest import (
    AlertDistanceItem,
    PersonalDigestData,
    compute_nearest_alerts,
    format_personal_digest_html,
)


def test_digest_triggered_alerts_sort_first_and_render_html() -> None:
    alerts = (
        SimpleNamespace(ticker="GAZP", condition="gt", target_price=151.0),
        SimpleNamespace(ticker="SBER", condition="gt", target_price=270.0),
        SimpleNamespace(ticker="LKOH", condition="lt", target_price=7000.0),
    )
    prices = {
        "SBER_TQBR": {"last": 275.0},
        "GAZP_TQBR": {"last": 150.0},
        "LKOH_TQBR": {"last": 6900.0},
    }
    res = compute_nearest_alerts(alerts, prices, {}, limit=3)
    assert len(res) == 3
    assert [r.ticker for r in res] == ["SBER", "LKOH", "GAZP"]
    assert res[0].triggered is True
    assert res[0].distance_pct == 0.0
    assert res[1].triggered is True
    assert res[1].distance_pct == 0.0
    assert res[2].triggered is False
    assert abs(res[2].distance_pct - (1.0 / 150.0 * 100.0)) < 0.01

    html_out = format_personal_digest_html(
        PersonalDigestData(
            clock_str="03:55 МСК",
            session_phase_ru="Биржа закрыта",
            next_event_line="Открытие 09:50 МСК",
            pulse_score=55,
            pulse_mood="Нейтрально",
            nearest_alerts=res,
        )
    )
    assert "<b>СРАБОТАЛ</b>" in html_out
    assert "осталось <b>0.67%</b>" in html_out


def test_digest_png_semantic_alert_pills() -> None:
    data = PersonalDigestData(
        clock_str="03:55 МСК",
        session_phase_ru="Биржа закрыта",
        next_event_line="Открытие 09:50 МСК",
        pulse_score=55,
        pulse_mood="Нейтрально",
        nearest_alerts=(
            AlertDistanceItem("SBER", "≥ 270", 275.0, 0.0, triggered=True),
            AlertDistanceItem("GAZP", "≥ 151", 150.32, 0.45, triggered=False),
            AlertDistanceItem("LKOH", "≤ 6800", 6996.0, 2.80, triggered=False),
        ),
    )
    png = render_personal_digest_png(data, updated_label="03:55 МСК")
    assert png.startswith(b"\x89PNG")
    img = Image.open(BytesIO(png)).convert("RGB")
    box = [img.getpixel((x, y)) for x in range(350, 505) for y in range(510, 670)]
    assert (236, 253, 245) in box  # emerald СРАБОТАЛ
    assert (255, 251, 235) in box  # amber hot <=1%
    assert (239, 246, 255) in box  # blue distant >1%


def test_news_hub_tass_scans_60_items_and_skips_sports() -> None:
    from datetime import UTC, datetime, timedelta
    from email.utils import format_datetime

    fresh_pub = format_datetime(datetime.now(tz=UTC) - timedelta(hours=1))
    items_xml = [
        f"<item><title>Спорт матч #{i}</title><category>Спорт</category><description>Игра</description><pubDate>{fresh_pub}</pubDate></item>"
        for i in range(30)
    ]
    items_xml.append(
        "<item><title>Сбербанк утвердил рекордные дивиденды</title>"
        f"<category>Экономика</category><description>Акционеры одобрили выплаты SBER</description><pubDate>{fresh_pub}</pubDate></item>"
    )
    items_xml.extend(
        f"<item><title>Спорт игра #{i}</title><category>Спорт</category><pubDate>{fresh_pub}</pubDate></item>" for i in range(31, 35)
    )
    xml_bytes = (
        '<?xml version="1.0" encoding="UTF-8"?><rss><channel>'
        + "".join(items_xml)
        + "</channel></rss>"
    ).encode("utf-8")

    poller = MultiSourceNewsPoller(store=SimpleNamespace())
    clusters = poller._parse_feed("TASS", xml_bytes)
    assert len(clusters) == 1
    assert "Сбербанк" in clusters[0].title
