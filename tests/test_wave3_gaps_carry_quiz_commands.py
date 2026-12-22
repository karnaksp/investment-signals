"""Unit tests for Wave 3: Pre-Open Gap Predictor, Carry Anomaly Radar, Weekend Quiz, Commands & Dagster."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

from tinvest_signal_engine.domain.carry_anomaly_radar import (
    detect_carry_anomalies,
    format_carry_anomalies_html,
)
from tinvest_signal_engine.domain.market_regime import GlobalQuote
from tinvest_signal_engine.domain.preopen_gap_predictor import (
    aggregate_hist_gap_stats,
    build_preopen_gap_forecasts,
    canonical_gap_root,
    format_preopen_gaps_html,
)
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    ZERO_TOKEN_COMMANDS,
)
from tinvest_signal_engine.domain.weekend_quiz import (
    classify_quiz_outcome,
    format_quiz_question_html,
    format_quiz_reveal_html,
    score_quiz_votes,
)
from tinvest_signal_engine.services.weekend_quiz_service import (
    check_and_resolve_due_quiz_once,
    launch_weekend_quiz,
    load_quiz_leaderboard,
    record_quiz_vote,
)


class _QuizRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.zsets: dict[str, dict[str, float]] = {}

    def get(self, key: str):
        return self.kv.get(key)

    def set(self, key: str, val: str, ex: int | None = None) -> None:
        del ex
        self.kv[key] = val

    def hset(self, key: str, field: str, val: str) -> None:
        self.hashes.setdefault(key, {})[field] = val

    def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.hashes.get(key, {}))

    def zincrby(self, key: str, amount: float, member: str) -> float:
        z = self.zsets.setdefault(key, {})
        z[member] = z.get(member, 0.0) + amount
        return z[member]

    def zrevrange(self, key: str, start: int, stop: int, *, withscores: bool = False):
        items = sorted(self.zsets.get(key, {}).items(), key=lambda x: x[1], reverse=True)[start : stop + 1]
        return items if withscores else [k for k, _ in items]

    def expire(self, *_args) -> None:
        return None


def test_preopen_gap_predictor_maps_global_moves_and_history() -> None:
    now = datetime(2026, 12, 20, 6, 40, tzinfo=UTC)
    quotes = (
        GlobalQuote("GC=F", "Золото (COMEX)", 2800.0, 1.8, "USD", "yahoo", now),
        GlobalQuote("BZ=F", "Brent (ICE)", 84.0, -1.5, "USD", "yahoo", now),
        GlobalQuote("BTC-USD", "Bitcoin (USD)", 98000.0, 2.6, "USD", "yahoo", now),
    )
    hist = {
        "PLZL": {"n": 10, "fill_rate_pct": 70.0, "trend_rate_pct": 30.0},
        "LKOH": {"n": 12, "fill_rate_pct": 25.0, "trend_rate_pct": 75.0},
    }
    forecasts = build_preopen_gap_forecasts(quotes, hist_gap_stats=hist, min_move_pct=0.6)
    by_t = {f.ticker: f for f in forecasts}
    assert "PLZL" in by_t
    assert by_t["PLZL"].verdict_ru == "Чаще закрывают (fade)"
    assert "LKOH" in by_t
    assert by_t["LKOH"].verdict_ru == "Чаще уходит в тренд"
    assert "BTC" in by_t
    assert by_t["BTC"].expected_direction == "UP"
    html_out = format_preopen_gaps_html(forecasts, trading_date_str="2026-12-20")
    assert "PLZL" in html_out
    assert "BTC" in html_out
    assert "утренней сессии MOEX (07:00 МСК)" in html_out
    assert "Нет истории на MOEX (ориентир по фону)" in html_out
    assert "n=0" not in html_out


def test_preopen_gap_stats_aggregation_and_sql_hygiene(monkeypatch) -> None:
    from tinvest_signal_engine.services import phase6_audit, preopen_gap_service

    assert canonical_gap_root("BMF7") == "BR"
    assert canonical_gap_root("BRH7") == "BR"
    assert canonical_gap_root("NGZ6") == "NG"
    assert canonical_gap_root("GDH7") == "GD"
    assert canonical_gap_root("SVH7") == "SV"
    assert canonical_gap_root("CRH7") == "CR"
    assert canonical_gap_root("IBF7") == "BTC"
    assert canonical_gap_root("PLZL") == "PLZL"

    agg = aggregate_hist_gap_stats(
        {
            "BMF7": {"n": 8, "fill_rate_pct": 62.5, "trend_rate_pct": 37.5},
            "BMG7": {"n": 2, "fill_rate_pct": 100.0, "trend_rate_pct": 0.0},
            "NGZ6": {"n": 3, "fill_rate_pct": 33.3, "trend_rate_pct": 66.7},
            "PLZL": {"n": 10, "fill_rate_pct": 50.0, "trend_rate_pct": 50.0},
        }
    )
    assert agg["BR"] == {"n": 10.0, "fill_rate_pct": 70.0, "trend_rate_pct": 30.0}
    assert agg["NG"]["n"] == 3.0
    assert agg["PLZL"]["n"] == 10.0

    now = datetime(2026, 12, 22, 3, 45, tzinfo=UTC)
    quotes = (
        GlobalQuote("BZ=F", "Brent (ICE)", 90.4, -2.58, "USD", "yahoo", now),
        GlobalQuote("NG=F", "Газ Henry Hub", 3.2, 2.06, "USD", "yahoo", now),
        GlobalQuote("BTC-USD", "Bitcoin (USD)", 95000.0, -3.63, "USD", "yahoo", now),
    )
    forecasts = build_preopen_gap_forecasts(
        quotes,
        hist_gap_stats={
            "BMF7": {"n": 8, "fill_rate_pct": 62.5, "trend_rate_pct": 37.5},
            "BMG7": {"n": 2, "fill_rate_pct": 100.0, "trend_rate_pct": 0.0},
            "NGZ6": {"n": 3, "fill_rate_pct": 33.3, "trend_rate_pct": 66.7},
        },
        min_move_pct=0.6,
    )
    by_t = {f.ticker: f for f in forecasts}
    assert by_t["BR"].hist_samples == 10
    assert by_t["BR"].verdict_ru == "Чаще закрывают (fade)"
    assert by_t["NG"].hist_samples == 3
    assert by_t["NG"].verdict_ru == "Мало истории (наблюдайте первые 15 мин)"
    assert by_t["BTC"].hist_samples == 0
    assert by_t["BTC"].verdict_ru == "Нет истории на MOEX (ориентир по фону)"

    sql = preopen_gap_service._build_hist_gap_sql("signal_engine")  # noqa: SLF001
    assert "features_trade_bar_1m" in sql
    assert "toIntervalMinute(60)" in sql
    assert "FORMAT JSONEachRow" not in sql

    seen_sql: list[str] = []

    def _fake_query(q: str):
        seen_sql.append(q)
        return [
            {"tkr": "BMF7", "n": 8, "fill_rate_pct": 62.5, "trend_rate_pct": 37.5},
            {"tkr": "BR", "n": 2, "fill_rate_pct": 100.0, "trend_rate_pct": 0.0},
        ]

    monkeypatch.setattr(phase6_audit, "_clickhouse_config", lambda: ("http://ch", "signal_engine", "u", "p"))
    monkeypatch.setattr(phase6_audit, "_ch_query", _fake_query)
    loaded = preopen_gap_service._load_or_refresh_hist_gap_stats(None)  # noqa: SLF001
    assert len(seen_sql) == 1
    assert "FORMAT JSONEachRow" not in seen_sql[0]
    assert loaded["BR"] == {"n": 10.0, "fill_rate_pct": 70.0, "trend_rate_pct": 30.0}


def test_carry_anomaly_radar_detects_perp_basis_and_rich_contango() -> None:
    prices = {
        "USDRUBF_SPBFUT": {"last": 98.0},
        "SiH7_SPBFUT": {"last": 101.0},  # +3.06% vs perp
        "SiM7_SPBFUT": {"last": 109.0},  # +7.9% over ~91d => ~31.7% annualized
    }
    anomalies = detect_carry_anomalies(prices, today_msk=date(2026, 12, 20))
    kinds = {a.kind for a in anomalies}
    assert "PERP_BASIS" in kinds
    assert "CALENDAR_SPREAD" in kinds
    html_out = format_carry_anomalies_html(anomalies)
    assert "USDRUBF vs Si" in html_out
    assert "SIH7 / SIM7" in html_out


def test_weekend_quiz_vote_resolve_and_leaderboard() -> None:
    assert classify_quiz_outcome(0.8) == "long"
    assert classify_quiz_outcome(-0.9) == "short"
    assert classify_quiz_outcome(0.1) == "skip"

    rc = _QuizRedis()
    q = launch_weekend_quiz(rc, chat_id="-1001", send=False, resolve_minutes=60)
    assert q.status == "OPEN"
    assert "Угадай импульс" in format_quiz_question_html(q)
    msg = record_quiz_vote(rc, quiz_id=q.quiz_id, user_id=101, user_name="Alex", choice=q.correct_choice)
    assert "принят" in msg
    wrong = "short" if q.correct_choice != "short" else "long"
    record_quiz_vote(rc, quiz_id=q.quiz_id, user_id=202, user_name="Bob", choice=wrong)

    # Not due yet
    assert check_and_resolve_due_quiz_once(rc, telegram_token="", now=datetime.now(tz=UTC)) is False
    # Force due
    due_at = datetime.now(tz=UTC) + timedelta(minutes=65)
    assert check_and_resolve_due_quiz_once(rc, telegram_token="", now=due_at) is True
    lb = load_quiz_leaderboard(rc)
    assert lb == (("Alex", 1),)
    scored = score_quiz_votes(q, {"101": q.correct_choice, "202": wrong}, {"101": "Alex", "202": "Bob"})
    assert "Alex" in format_quiz_reveal_html(q, scored, lb)


def test_new_commands_and_dagster_schedules_registered() -> None:
    expected_cmds = {
        "/riskmap",
        "/mybrief",
        "/myjournal",
        "/crowd",
        "/anomalies",
        "/newsspeed",
        "/gaps",
        "/carry",
        "/quiz",
    }
    assert expected_cmds.issubset(ZERO_TOKEN_COMMANDS)
    menu_names = {f"/{name}" for name, _ in BOT_MENU_COMMANDS}
    assert expected_cmds.issubset(menu_names)
    assert len(BOT_MENU_COMMANDS) <= 100

    from tinvest_signal_engine import futures_orchestration_defs, orchestration_defs

    expected_jobs = {
        "personal_morning_briefing_job",
        "weekly_broker_trade_review_job",
        "preopen_gap_predictor_job",
        "weekend_impulse_quiz_job",
    }
    fut_jobs = {j.name for j in futures_orchestration_defs.defs.jobs}  # type: ignore[union-attr]
    orch_jobs = {j.name for j in orchestration_defs.defs.jobs}  # type: ignore[union-attr]
    assert expected_jobs.issubset(fut_jobs)
    assert expected_jobs.issubset(orch_jobs)
    for defs in (futures_orchestration_defs.defs, orchestration_defs.defs):
        scheds = {s.name: s for s in defs.schedules}  # type: ignore[union-attr]
        assert scheds["preopen_gap_predictor"].cron_schedule == "45 6 * * 1-5"
        assert scheds["preopen_gap_predictor"].execution_timezone == "Europe/Moscow"
