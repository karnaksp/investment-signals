"""Unit tests for Stage 7 evening session recap payload and Dagster registration."""

from __future__ import annotations

from tinvest_signal_engine.futures_orchestration_defs import defs
from tinvest_signal_engine.services.evening_recap_worker import (
    build_evening_recap_payload,
)


def test_build_evening_recap_payload_and_dagster_schedule() -> None:
    prices = {
        "SBER_TQBR": {"last": 302.0, "change_pct": 1.8},
        "GAZP_TQBR": {"last": 135.0, "change_pct": -1.2},
        "PLZL_TQBR": {"last": 14600.0, "change_pct": 2.9},
    }
    levels = {
        "MXH7_SPBFUT": {"pdh": 226800.0, "pdl": 222875.0},
        "SBER_TQBR": {"pdh": 304.0, "pdl": 296.0},
    }
    png, caption = build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=["Банк России сохранил ставку", "Лукойл утвердил дивиденды"],
        delivered_today=12,
        paper_leader="Alice (+2.40%)",
        date_label="19.12.2026",
    )
    assert png is not None
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    assert "Итоги выходной сессии" in caption
    assert "12" in caption
    assert "Alice (+2.40%)" in caption
    assert len(caption) <= 1024

    sched_names = {s.name for s in (defs.schedules or ())}
    assert "evening_recap" in sched_names
    assert len(sched_names) == 11


def test_stage236_evening_recap_matches_mixed_case_front_month_si() -> None:
    prices = {"SBER_TQBR": {"last": 270.0, "change_pct": 0.5}}
    levels = {
        "SiM7_SPBFUT": {"pdh": 89000.0, "pdl": 88000.0},
        "SiH7_SPBFUT": {"pdh": 85233.0, "pdl": 84381.0},
        "SBER_TQBR": {"pdh": 274.69, "pdl": 270.0},
    }
    _png, caption = build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=[],
        delivered_today=3,
        date_label="19.12.2026",
    )
    assert "SiH7 [84381.0–85233.0]" in caption
    assert "SiM7" not in caption
    assert "SBER [270.00–274.69]" in caption


def test_stage240_evening_recap_prefers_sber_over_sberp_and_skips_expired_z6() -> None:
    prices = {"SBER_TQBR": {"last": 270.0, "change_pct": 0.5}}
    levels = {
        "MXZ6_SPBFUT": {"pdh": 220000.0, "pdl": 218000.0},
        "MXH7_SPBFUT": {"pdh": 226800.0, "pdl": 222875.0},
        "SIZ6_SPBFUT": {"pdh": 81000.0, "pdl": 80000.0},
        "SiH7_SPBFUT": {"pdh": 85233.0, "pdl": 84381.0},
        "GDZ6_SPBFUT": {"pdh": 2650.0, "pdl": 2600.0},
        "GDH7_SPBFUT": {"pdh": 2710.0, "pdl": 2680.0},
        "SBERP_TQBR": {"pdh": 273.0, "pdl": 269.0},
        "SBER_TQBR": {"pdh": 274.69, "pdl": 270.0},
    }
    _png, caption = build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=[],
        delivered_today=5,
        date_label="19.12.2026",
    )
    assert "MXH7 [222875.0–226800.0]" in caption
    assert "SiH7 [84381.0–85233.0]" in caption
    assert "GDH7 [2680.0–2710.0]" in caption
    assert "SBER [270.00–274.69]" in caption
    assert "Z6" not in caption
    assert "SBERP" not in caption
