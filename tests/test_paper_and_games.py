"""Unit tests for Stage 6 paper trading, prediction duels, quiz bank, and what-if simulator."""

from __future__ import annotations

from tinvest_signal_engine.domain.market_games import (
    MOEX_QUIZ_BANK,
    build_quiz_message,
    create_prediction_round,
    format_bet_round_message,
    pick_random_quiz_question,
)
from tinvest_signal_engine.domain.paper_trading import (
    STARTING_CASH_RUB,
    PaperAccount,
    apply_paper_command,
    close_paper_position,
    open_paper_position,
)
from tinvest_signal_engine.domain.whatif_simulator import (
    SignalTradeOutcome,
    simulate_whatif_equity,
)


def test_paper_trading_open_close_with_moex_fee() -> None:
    acc = PaperAccount(user_id="1", user_name="Trader")
    prices_open = {"SBER_TQBR": {"last": 300.0}}
    acc, msg = open_paper_position(acc, ticker="SBER", side="long", moex_prices=prices_open, notional_rub=100_000)
    assert "Paper LONG" in msg
    assert len(acc.positions) == 1
    assert acc.cash_rub < STARTING_CASH_RUB - 100_000  # fee deducted

    prices_close = {"SBER_TQBR": {"last": 309.0}}
    acc, c_msg = close_paper_position(acc, ticker="SBER", moex_prices=prices_close)
    assert "Закрыто" in c_msg
    assert len(acc.positions) == 0
    assert acc.realized_pnl_rub > 2900  # +3% on 100k minus 40 RUB exit fee
    assert acc.wins == 1

    reset_acc, r_msg = apply_paper_command(acc, "reset", moex_prices=prices_close)
    assert reset_acc.cash_rub == STARTING_CASH_RUB
    assert "сброшен" in r_msg


def test_quiz_bank_and_prediction_round() -> None:
    assert len(MOEX_QUIZ_BANK) == 80
    assert len({q.qid for q in MOEX_QUIZ_BANK}) == 80
    for q in MOEX_QUIZ_BANK:
        assert len(q.options) == 4
        assert 0 <= q.correct_idx <= 3
    q = pick_random_quiz_question()
    txt, kb = build_quiz_message(q)
    assert "квиз" in txt.lower()
    assert "inline_keyboard" in kb

    rd = create_prediction_round(ticker="GDH7", start_price=2780.0, chat_id="-1001", thread_id=5)
    rd.votes["u1"] = ("Alice", "up")
    b_txt, b_kb = format_bet_round_message(rd)
    assert "GDH7" in b_txt
    assert "Выше (1)" in str(b_kb)


def test_whatif_simulator_compounds_with_fees() -> None:
    outcomes = (
        SignalTradeOutcome("SBER", "price_jump", 2.0),
        SignalTradeOutcome("GAZP", "bull_trap_short", -1.0),
        SignalTradeOutcome("NGZ6", "stop_hunt", 3.5),
    )
    eq = simulate_whatif_equity(outcomes, initial_capital_rub=300_000, days=14)
    assert len(eq.values) == 4
    assert eq.values[-1] > 300_000
    assert "Лучший: NGZ6" in eq.best_line
    assert "Худший: GAZP" in eq.worst_line
