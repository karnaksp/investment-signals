"""Tests for MOEX FORTS quarterly futures expiration calendar."""

from __future__ import annotations

from datetime import date

from tinvest_signal_engine.domain.futures_expiration import (
    format_futures_expiration_html,
    is_expired_quarterly_forts_contract,
    third_thursday,
    upcoming_quarterly_expirations,
)


def test_third_thursday_known_dates() -> None:
    assert third_thursday(2026, 12) == date(2026, 12, 17)
    assert third_thursday(2027, 3) == date(2027, 3, 18)
    assert third_thursday(2027, 6) == date(2027, 6, 17)
    assert third_thursday(2027, 9) == date(2027, 9, 16)
    assert third_thursday(2027, 12) == date(2027, 12, 16)


def test_upcoming_after_dec_2026_exp() -> None:
    items = upcoming_quarterly_expirations(date(2026, 12, 19), count=4)
    assert len(items) == 4
    assert items[0].quarter_code == "H7"
    assert items[0].expiration_date == date(2027, 3, 18)
    assert "SiH7" in items[0].examples
    assert items[0].is_rollover_window is False
    assert [it.quarter_code for it in items] == ["H7", "M7", "U7", "Z7"]


def test_rollover_window_detection() -> None:
    items_near = upcoming_quarterly_expirations(date(2027, 3, 13), count=2)
    assert items_near[0].days_left == 5
    assert items_near[0].is_rollover_window is True

    items_far = upcoming_quarterly_expirations(date(2027, 2, 26), count=2)
    assert items_far[0].days_left == 20
    assert items_far[0].is_rollover_window is False


def test_expiration_html_includes_warning_in_rollover() -> None:
    out_near = format_futures_expiration_html(date(2027, 3, 15))
    assert "Экспирация фьючерсов" in out_near
    assert "окно перекладки" in out_near
    assert "SiH7" in out_near

    out_far = format_futures_expiration_html(date(2026, 12, 19))
    assert "окно перекладки" not in out_far
    assert "BR (Brent)" in out_far


def test_stage239_is_expired_quarterly_forts_contract() -> None:
    d_after = date(2026, 12, 19)
    for sym in ("MXZ6", "MXZ6_SPBFUT", "SiZ6", "SiZ6_SPBFUT", "GDZ6", "EUZ6"):
        assert is_expired_quarterly_forts_contract(sym, today=d_after) is True
    for sym in ("MXH7", "SiH7", "NGZ6", "NGZ6_SPBFUT", "W4Z6", "BMF7", "SBER", "SBERP", ""):
        assert is_expired_quarterly_forts_contract(sym, today=d_after) is False
    # Unknown 2-letter root without _SPBFUT is ignored; with _SPBFUT it is checked.
    assert is_expired_quarterly_forts_contract("XXZ6", today=d_after) is False
    assert is_expired_quarterly_forts_contract("XXZ6_SPBFUT", today=d_after) is True
    # On expiry day itself (2026-12-17), quarterly Z6 contract is still active.
    assert is_expired_quarterly_forts_contract("MXZ6", today=date(2026, 12, 17)) is False
    assert is_expired_quarterly_forts_contract("SiZ6_SPBFUT", today=date(2026, 12, 17)) is False
