"""Batch 105 tests: profile prefix-collision fix, central send_command_reply 4096 guard & Russian /alert."""

from __future__ import annotations

import re
from types import SimpleNamespace

import pytest

from tinvest_signal_engine.adapters.telegram_command_replies import send_command_reply
from tinvest_signal_engine.domain.price_alerts import apply_alert_command
from tinvest_signal_engine.domain.trader_profile import (
    ManualPosition,
    TraderProfile,
    _match_ticker,
    match_trader_context_badge,
)

_TAG_RE = re.compile(r"<(/?)(b|strong|i|em|u|ins|s|strike|del|code|pre|a|blockquote|tg-spoiler)(?:\s[^>]*)?>", re.IGNORECASE)


def _tag_stack(text: str) -> list[str]:
    stack: list[str] = []
    for m in _TAG_RE.finditer(text):
        is_close = bool(m.group(1))
        tag = m.group(2).lower()
        if not is_close:
            stack.append(tag)
        else:
            for idx in range(len(stack) - 1, -1, -1):
                if stack[idx] == tag:
                    del stack[idx:]
                    break
    return stack


@pytest.mark.parametrize(
    ("profile_ticker", "signal_ticker"),
    [
        ("SV", "SVCB"),
        ("SI", "SIBN"),
        ("EU", "EUTR"),
        ("PL", "PLZL"),
        ("AL", "ALRS"),
        ("RN", "RNFT"),
    ],
)
def test_match_ticker_rejects_two_char_prefix_collisions(profile_ticker: str, signal_ticker: str) -> None:
    assert _match_ticker(profile_ticker, signal_ticker) is False


@pytest.mark.parametrize(
    ("profile_ticker", "signal_ticker"),
    [
        ("GD", "GDH7_SPBFUT"),
        ("Si", "SIH7_SPBFUT"),
        ("BR", "BMF7_SPBFUT"),
        ("YNDX", "YDEX_TQBR"),
    ],
)
def test_match_ticker_accepts_canonical_aliases(profile_ticker: str, signal_ticker: str) -> None:
    assert _match_ticker(profile_ticker, signal_ticker) is True


def test_match_trader_context_badge_stop_sweep_directions() -> None:
    prof_long = TraderProfile(
        positions=(ManualPosition(ticker="SBER", side="long", entry_price=298.0, opened_at="2026-12-19T10:00:00+00:00"),)
    )
    warn_long = match_trader_context_badge(prof_long, ticker="SBER_TQBR", signal_direction="sweep_high")
    assert "ПРОТИВ ПОЗИЦИИ LONG SBER" in warn_long

    prof_short = TraderProfile(
        positions=(ManualPosition(ticker="SBER", side="short", entry_price=298.0, opened_at="2026-12-19T10:00:00+00:00"),)
    )
    warn_short = match_trader_context_badge(prof_short, ticker="SBER_TQBR", signal_direction="sweep_low")
    assert "ПРОТИВ ПОЗИЦИИ SHORT SBER" in warn_short


def test_send_command_reply_truncates_without_mutating_caller_payload() -> None:
    captured: list[dict[str, object]] = []

    class _FakeClient:
        def post(self, url: str, *, json: dict[str, object]) -> SimpleNamespace:
            del url
            captured.append(json)
            return SimpleNamespace(status_code=200)

    huge_html = "<b>Заголовок</b>\n<i>" + ("текст " * 900) + "</i>"
    orig_payload = {"chat_id": "1", "text": huge_html, "parse_mode": "HTML"}
    send_command_reply(_FakeClient(), "https://example.com/sendMessage", orig_payload)  # type: ignore[arg-type]

    assert len(orig_payload["text"]) > 4096  # caller dict untouched
    sent = str(captured[0]["text"])
    assert len(sent) <= 4096
    assert sent.endswith("</i>")
    assert _tag_stack(sent) == []

    captured.clear()
    plain_payload = {"chat_id": "1", "text": "Z" * 4500}
    send_command_reply(_FakeClient(), "https://example.com/sendMessage", plain_payload)  # type: ignore[arg-type]
    assert len(str(captured[0]["text"])) == 4096
    assert len(plain_payload["text"]) == 4500


@pytest.mark.parametrize(
    ("args", "expected_ticker", "expected_cond", "expected_px"),
    [
        ("SBER выше 305", "SBER", "gt", 305.0),
        ("GDH7 ниже 3700", "GDH7", "lt", 3700.0),
        ("SBER ≥ 305", "SBER", "gt", 305.0),
        ("SBER ≤ 290", "SBER", "lt", 290.0),
        ("SBER above 305", "SBER", "gt", 305.0),
        ("SBER below 290", "SBER", "lt", 290.0),
    ],
)
def test_apply_alert_command_russian_and_unicode_comparators(
    args: str,
    expected_ticker: str,
    expected_cond: str,
    expected_px: float,
) -> None:
    alerts, msg = apply_alert_command((), args, chat_id="1")
    assert len(alerts) == 1
    assert alerts[0].ticker == expected_ticker
    assert alerts[0].condition == expected_cond
    assert alerts[0].target_price == expected_px
    assert "Алерт" in msg

    # Duplicate check matches Russian form against ASCII >
    if args == "SBER выше 305":
        base, _ = apply_alert_command((), "SBER > 305", chat_id="1")
        dup_alerts, dup_msg = apply_alert_command(base, "SBER выше 305", chat_id="1")
        assert len(dup_alerts) == 1
        assert "уже активен" in dup_msg
