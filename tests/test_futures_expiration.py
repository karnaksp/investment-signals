"""Tests for MOEX FORTS quarterly futures expiration calendar."""

from __future__ import annotations

from datetime import date

from tinvest_signal_engine.domain.futures_expiration import (
    format_futures_expiration_html,
    is_expired_quarterly_forts_contract,
    lookup_moex_record,
    resolve_front_month_instrument,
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


def test_stage267_resolve_front_month_instrument() -> None:
    d_dec = date(2026, 12, 19)
    # Without available_keys (calendar fallback)
    assert resolve_front_month_instrument("Si", today=d_dec) == "SIH7_SPBFUT"
    assert resolve_front_month_instrument("CR", today=d_dec) == "CRH7_SPBFUT"
    assert resolve_front_month_instrument("IMOEX", today=d_dec) == "MXH7_SPBFUT"
    assert resolve_front_month_instrument("MX", today=d_dec) == "MXH7_SPBFUT"
    assert resolve_front_month_instrument("BR", today=d_dec) == "BMF7_SPBFUT"
    assert resolve_front_month_instrument("BRENT", today=d_dec) == "BMF7_SPBFUT"
    assert resolve_front_month_instrument("GOLD", today=d_dec) == "GDH7_SPBFUT"
    assert resolve_front_month_instrument("YNDX", today=d_dec) == "YDEX_TQBR"
    assert resolve_front_month_instrument("SBER", today=d_dec) == "SBER_TQBR"

    # Automatic quarterly rollover after March 2027 expiry (2027-03-18)
    d_mar = date(2027, 3, 19)
    assert resolve_front_month_instrument("Si", today=d_mar) == "SIM7_SPBFUT"
    assert resolve_front_month_instrument("MX", today=d_mar) == "MXM7_SPBFUT"

    # With available_keys
    avail = (
        "NGF7_SPBFUT",
        "NGZ6_SPBFUT",
        "BMF7_SPBFUT",
        "BMG7_SPBFUT",
        "MXZ6_SPBFUT",
        "MXH7_SPBFUT",
        "GDH7_SPBFUT",
        "YDEX_TQBR",
    )
    assert resolve_front_month_instrument("NG", available_keys=avail, today=d_dec) == "NGZ6_SPBFUT"
    assert resolve_front_month_instrument("BR", available_keys=avail, today=d_dec) == "BMF7_SPBFUT"
    assert resolve_front_month_instrument("GOLD", available_keys=avail, today=d_dec) == "GDH7_SPBFUT"
    assert resolve_front_month_instrument("MX", available_keys=avail, today=d_dec) == "MXH7_SPBFUT"
    assert resolve_front_month_instrument("YNDX", available_keys=avail, today=d_dec) == "YDEX_TQBR"


def test_stage283_284_lookup_moex_record_unified_across_domains() -> None:
    from tinvest_signal_engine.domain.paper_trading import (
        PaperAccount,
        open_paper_position,
    )
    from tinvest_signal_engine.domain.price_alerts import (
        PriceAlert,
        evaluate_alert_trigger,
    )
    from tinvest_signal_engine.domain.trader_profile import (
        TraderProfile,
        format_watchlist_live_html,
    )

    d_dec = date(2026, 12, 19)
    prices = {
        "BMF7_SPBFUT": {"last": 90.52, "change_pct": 0.15, "change_5m_pct": 0.0},
        "GDH7_SPBFUT": {"last": 3747.15, "change_pct": 0.12, "change_5m_pct": 0.0},
        "NGF7_SPBFUT": {"last": 3.14, "change_pct": -0.5, "change_5m_pct": 0.0},
        "NGZ6_SPBFUT": {"last": 3.571, "change_pct": 0.3, "change_5m_pct": 0.0},
        "SIH7_SPBFUT": {"last": 85032.5, "change_pct": 0.07, "change_5m_pct": 0.0},
        "YDEX_TQBR": {"last": 3170.0, "change_pct": -0.45, "change_5m_pct": 0.0},
        "SBER_TQBR": {"last": 270.44, "change_pct": 0.15, "change_5m_pct": 0.0},
    }
    levels = {
        "BMF7_SPBFUT": {"pdh": 90.72, "pdl": 88.53, "last": 90.52},
        "GDH7_SPBFUT": {"pdh": 3775.1, "pdl": 3719.1, "last": 3747.15},
    }
    assert lookup_moex_record("BR", prices, today=d_dec)[0] == "BMF7_SPBFUT"
    assert lookup_moex_record("GOLD", prices, today=d_dec)[0] == "GDH7_SPBFUT"
    assert lookup_moex_record("NG", prices, today=d_dec)[0] == "NGZ6_SPBFUT"
    assert lookup_moex_record("SiH7_SPBFUT", prices, today=d_dec)[0] == "SIH7_SPBFUT"
    assert lookup_moex_record("YNDX", prices, today=d_dec)[0] == "YDEX_TQBR"

    # Paper trading opens BR cleanly via BMF7_SPBFUT
    acc, _msg = open_paper_position(PaperAccount("u1", "Test"), ticker="BR", side="long", moex_prices=prices)
    assert len(acc.positions) == 1
    assert acc.positions[0].entry_price == 90.52

    # Price alert evaluates BR against BMF7_SPBFUT PDH/PDL cleanly
    alert = PriceAlert("a1", "BR", "pdh", None, "1", None, "2026-12-19T00:00:00+00:00")
    fired, cur_px, ref_px = evaluate_alert_trigger(alert, moex_prices=prices, moex_levels=levels)
    assert fired is False
    assert cur_px == 90.52
    assert ref_px == 90.72

    # Watchlist board shows live prices for all 4 with zero "ожидание котировки"
    prof = TraderProfile(watchlist=("SBER", "GD", "BR", "NG"))
    wl_html = format_watchlist_live_html(prof, moex_prices=prices, moex_levels=levels)
    assert "ожидание котировки" not in wl_html
    assert "90.52" in wl_html
    assert "3747.15" in wl_html
    assert "3.571" in wl_html
