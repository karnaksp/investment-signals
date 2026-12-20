"""Batch 122 tests: 101-rule Century ruff guard across src/ & scripts/ + SIM103 boundary checks."""

from __future__ import annotations

import shutil
import subprocess
from types import SimpleNamespace

import pytest

from tinvest_signal_engine.adapters.redis_llm_budget import InMemoryLlmBudgetStore
from tinvest_signal_engine.domain.llm_budget import LlmBudgetPolicy
from tinvest_signal_engine.domain.news_intelligence import (
    are_similar_headlines,
    is_news_relevant_deterministic,
)
from tinvest_signal_engine.services.intraday_pulse_check import has_material_trigger

_RUFF_101_RULES = (
    "F401,F402,F541,F601,F602,F621,F622,F631,F632,F633,F634,F701,F702,F704,F706,F707,F811,F821,F822,F823,F841,F901,"
    "B006,B007,B009,B010,B011,B012,B013,B014,B015,B016,B017,B018,B019,B020,B021,B022,B023,B024,B025,B026,B027,B028,B029,B030,B031,B032,B033,B034,B035,"
    "E711,E712,E713,E714,E721,E722,E731,E741,E742,E743,W605,"
    "PLE,PIE,"
    "RUF010,RUF012,RUF015,RUF016,RUF019,RUF020,RUF021,"
    "C400,C401,C402,C403,C404,C405,C406,C408,C409,C413,C414,C415,C416,C417,C418,C419,"
    "SIM101,SIM103,SIM110,SIM114,SIM117,SIM118,"
    "UP015,UP018,UP024,UP028,UP031,UP032,UP034,UP039"
)


def test_ruff_101_rule_selector_count() -> None:
    rules = _RUFF_101_RULES.split(",")
    assert len(rules) == 101
    assert len(set(rules)) == 101


def test_zero_ruff_101_rule_guard_in_src() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [ruff_bin, "check", "--select", _RUFF_101_RULES, "src/tinvest_signal_engine"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff 101-rule check failed in src:\n{res.stdout}\n{res.stderr}"


def test_zero_ruff_101_rule_guard_in_scripts() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [ruff_bin, "check", "--select", _RUFF_101_RULES, "scripts"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff 101-rule check failed in scripts:\n{res.stdout}\n{res.stderr}"


def test_in_memory_llm_budget_exact_boundary() -> None:
    policy = LlmBudgetPolicy(daily_total_tokens=1000, quotas_pct={"signal_llm": 50})
    store = InMemoryLlmBudgetStore(policy=policy)
    feat_lim = policy.feature_limit("signal_llm")
    assert feat_lim == 500
    assert store.allow(feature="signal_llm", estimated_tokens=500) is True
    assert store.allow(feature="signal_llm", estimated_tokens=501) is False
    store.record_usage(feature="signal_llm", tokens_used=200)
    assert store.allow(feature="signal_llm", estimated_tokens=300) is True
    assert store.allow(feature="signal_llm", estimated_tokens=301) is False


def test_news_intelligence_sim103_refactored_functions() -> None:
    assert are_similar_headlines(
        "Сбербанк объявил рекордные дивиденды акционерам за год",
        "Сбербанк объявил рекордные дивиденды за отчетный период",
        tickers_a=("SBER",),
        tickers_b=("SBER",),
    ) is True
    assert are_similar_headlines(
        "Курс юаня вырос на торгах",
        "Цены на кофе обновили максимум в Бразилии",
        tickers_a=("CNY",),
        tickers_b=("KC",),
    ) is False
    assert isinstance(
        is_news_relevant_deterministic(
            "SBER",
            "Банк России повысил ключевую ставку до 21%",
            "Решение ЦБ РФ по денежно-кредитной политике",
        ),
        bool,
    )


def test_intraday_pulse_has_material_trigger_flags() -> None:
    base = {"imoex_change_pct": 0.2, "rub_change_pct": 0.1, "commodity_impulses": {}}
    assert has_material_trigger(SimpleNamespace(**base, calendar_flags=())) is False
    assert has_material_trigger(SimpleNamespace(**base, calendar_flags=("CBR_RATE_DAY",))) is True
    assert has_material_trigger(SimpleNamespace(**base, calendar_flags=("ROSSTAT_INFLATION_WED",))) is True
