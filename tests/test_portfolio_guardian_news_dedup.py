"""Unit tests for Portfolio Guardian digest filtering and topic/cooldown deduplication."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

from tinvest_signal_engine.domain.broker_portfolio import (
    BrokerPortfolioSnapshot,
    BrokerPosition,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    classify_news_item,
    is_digest_or_reprint,
)
from tinvest_signal_engine.domain.portfolio_guardian import (
    is_guardian_news_duplicate_or_low_value,
)
from tinvest_signal_engine.services.portfolio_guardian_worker import (
    check_portfolio_guardian_once,
)


class _FakeRedis:
    def __init__(self) -> None:
        self._data: dict[str, str | bytes] = {}

    def get(self, key: str):
        return self._data.get(key)

    def set(self, key: str, value: str, nx: bool = False, ex: int | None = None) -> bool:
        if nx and key in self._data:
            return False
        self._data[key] = value
        return True

    def incr(self, key: str) -> int:
        val = int(self._data.get(key) or 0) + 1
        self._data[key] = str(val)
        return val

    def expire(self, key: str, ttl: int) -> bool:
        return True


def _make_cluster(
    cid: str,
    title: str,
    *,
    url: str = "https://www.rbc.ru/quote/30/12/2026/item",
    sources: tuple[str, ...] = ("RBC",),
    impact: int = 73,
    tickers: tuple[str, ...] = ("SMLT",),
    published_at: datetime | None = None,
) -> NewsCluster:
    return NewsCluster(
        cluster_id=cid,
        title=title,
        summary="",
        published_at=published_at or datetime.now(tz=UTC),
        category=NewsEventCategory.M_AND_A_SPO,
        sentiment="NEGATIVE",
        impact_score=impact,
        tickers=tickers,
        sources=sources,
        url=url,
    )


def test_classify_news_item_marks_rbc_tv_roundup_as_noise() -> None:
    cl = classify_news_item(
        title="Обмен военнопленными в Гомеле. Санация «Самолета». Главное на 15:00",
        summary="Сводка новостей за час",
        source="RBC",
        url="https://www.rbc.ru/tv/30/12/2026/6b34e840b1a2c6eefa0f9e27",
    )
    assert cl.category == NewsEventCategory.NOISE
    assert cl.impact_score == 0
    assert cl.tickers == ()


def test_is_digest_or_reprint_matches_hourly_roundups_and_tv_urls() -> None:
    assert is_digest_or_reprint("Главное на 15:00", "") is True
    assert is_digest_or_reprint("Главное к 12:00", "") is True
    assert is_digest_or_reprint("Санация «Самолета»", "", url="https://www.rbc.ru/tv/30/12/2026/abc") is True
    assert is_digest_or_reprint("Собрание акционеров «Самолета» по вопросу санации признано несостоявшимся", "") is False


def test_is_guardian_news_duplicate_or_low_value() -> None:
    primary = "Собрание акционеров «Самолета» по вопросу санации признано несостоявшимся"
    nikoliers = _make_cluster(
        "c2",
        'Санация "Самолета" затронет держателей облигаций и других кредиторов - Nikoliers',
        sources=("Prime",),
    )
    opinion = _make_cluster(
        "c3",
        "МНЕНИЕ: Гендиректор РАСК ожидает сокращения объемов строительства Самолета",
        sources=("TG_NewSmartLab",),
    )
    rbc_tv = _make_cluster(
        "c4",
        "Обмен военнопленными в Гомеле. Санация «Самолета». Главное на 15:00",
        url="https://www.rbc.ru/tv/30/12/2026/6b34e840b1a2c6eefa0f9e27",
    )
    fresh_distinct = _make_cluster(
        "c5",
        "«Самолет» объявил о продаже земельного банка в Подмосковье",
    )

    assert is_guardian_news_duplicate_or_low_value(nikoliers, recent_titles=[primary]) is True
    assert is_guardian_news_duplicate_or_low_value(opinion, recent_titles=[primary]) is True
    assert is_guardian_news_duplicate_or_low_value(rbc_tv, recent_titles=[]) is True
    assert is_guardian_news_duplicate_or_low_value(fresh_distinct, recent_titles=[primary]) is False


def test_check_portfolio_guardian_once_dedupes_smlt_and_applies_cooldown() -> None:
    now = datetime(2026, 12, 30, 13, 0, tzinfo=UTC)
    rc = _FakeRedis()
    pos = BrokerPosition(
        account_id="acc1",
        account_name="Main",
        figi="BBG00F6NKQS3",
        instrument_uid="uid-smlt",
        ticker="SMLT",
        name="Самолет",
        instrument_type="share",
        side="long",
        quantity=10.0,
        average_price=1200.0,
        current_price=1100.0,
        expected_yield_rub=-1000.0,
        pnl_pct=-8.3,
        market_value_rub=11000.0,
    )
    snap = BrokerPortfolioSnapshot(
        user_id="631336613",
        accounts=(),
        positions=(pos,),
        total_value_rub=11000.0,
        cash_rub=0.0,
        expected_yield_rub=-1000.0,
        synced_at=now.isoformat(),
    )
    conn = MagicMock(chat_id=631336613)

    c_primary = _make_cluster(
        "533a2512",
        "Собрание акционеров «Самолета» по вопросу санации признано несостоявшимся",
        sources=("RBC", "TG_TInvest"),
        impact=83,
        published_at=now - timedelta(minutes=10),
    )
    c_nikoliers = _make_cluster(
        "bae7aad8",
        'Санация "Самолета" затронет держателей облигаций и других кредиторов - Nikoliers',
        sources=("Prime",),
        impact=73,
        published_at=now - timedelta(minutes=5),
    )
    c_tv = _make_cluster(
        "079c888a",
        "Обмен военнопленными в Гомеле. Санация «Самолета». Главное на 15:00",
        url="https://www.rbc.ru/tv/30/12/2026/6b34e840b1a2c6eefa0f9e27",
        sources=("RBC",),
        impact=73,
        published_at=now - timedelta(minutes=2),
    )
    c_distinct_low = _make_cluster(
        "d1",
        "«Самолет» продает земельный участок в Новой Москве",
        sources=("RBC",),
        impact=70,
        published_at=now - timedelta(minutes=1),
    )
    c_distinct_high = _make_cluster(
        "d2",
        "«Самолет» полностью погасил крупный земельный спор в суде",
        sources=("RBC",),
        impact=88,
        published_at=now,
    )

    fake_broker_store = MagicMock()
    fake_broker_store.list_connected_user_ids.return_value = ["631336613"]
    fake_broker_store.load_connection.return_value = conn
    fake_broker_store.load_snapshot.return_value = snap

    fake_news_store = MagicMock()
    fake_news_store.recent_clusters.return_value = [c_primary, c_nikoliers, c_tv]

    with (
        patch("tinvest_signal_engine.services.portfolio_guardian_worker.RedisTInvestBrokerStore", return_value=fake_broker_store),
        patch("tinvest_signal_engine.services.portfolio_guardian_worker.RedisNewsHubStore", return_value=fake_news_store),
        patch("tinvest_signal_engine.services.portfolio_guardian_worker.RedisMarketRegimeStore") as reg_cls,
        patch("tinvest_signal_engine.services.portfolio_guardian_worker._send_dm_html", return_value=True) as send_mock,
    ):
        reg_cls.return_value.load_calendar.return_value = ()
        sent = check_portfolio_guardian_once(rc, telegram_token="tok", now=now)
        assert sent == 1
        assert send_mock.call_count == 1
        assert "Собрание акционеров" in send_mock.call_args.args[2]

        # Now send distinct impact=70 (blocked by 2h cooldown) and impact=88 (allowed escalation)
        fake_news_store.recent_clusters.return_value = [c_distinct_low, c_distinct_high]
        sent2 = check_portfolio_guardian_once(rc, telegram_token="tok", now=now + timedelta(minutes=5))
        assert sent2 == 1
        assert send_mock.call_count == 2
        assert "земельный спор" in send_mock.call_args.args[2]
