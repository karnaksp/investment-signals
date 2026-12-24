"""Tests for the 40-feed NewsHub expansion, MOEX ISS JSON, T-Bank Pulse JSON, Telegram public HTML, Atom parsing, and English/Crypto classification."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import httpx

from tinvest_signal_engine.adapters.news_hub import (
    DEFAULT_NEWS_FEEDS,
    MultiSourceNewsPoller,
    NewsFeedSpec,
    RedisNewsHubStore,
)
from tinvest_signal_engine.domain.news_intelligence import (
    TIER1_NEWS_SOURCES,
    TIER2_NEWS_SOURCES,
    NewsEventCategory,
    classify_news_item,
    is_digest_or_reprint,
)


class _DummyStore(RedisNewsHubStore):
    def __init__(self) -> None:
        self.saved = []
        self.health: dict[str, str] = {}

    def upsert_cluster(self, cluster):
        self.saved.append(cluster)
        return cluster

    def save_feed_health(self, health):
        self.health = dict(health)


def test_default_news_feeds_inventory_and_tier_coverage() -> None:
    assert len(DEFAULT_NEWS_FEEDS) == 49
    names = [f.name for f in DEFAULT_NEWS_FEEDS]
    urls = [f.url for f in DEFAULT_NEWS_FEEDS]
    assert len(set(names)) == 49
    assert len(set(urls)) == 49
    allowed_kinds = {"rss", "moex_json", "tbank_pulse_json", "telegram_public"}
    for f in DEFAULT_NEWS_FEEDS:
        assert isinstance(f, NewsFeedSpec)
        assert f.url.startswith("https://")
        assert f.kind in allowed_kinds
        assert f.name.lower() in (TIER1_NEWS_SOURCES | TIER2_NEWS_SOURCES)


def test_english_commodities_metals_fed_and_crypto_classification() -> None:
    now = datetime(2026, 12, 20, 13, 0, tzinfo=UTC)

    oil = classify_news_item(
        title="Brent crude oil surges above $85 on Strait of Hormuz outage",
        source="CNBC_Energy",
        published_at=now,
    )
    assert oil.category == NewsEventCategory.OPEC_ENERGY
    assert "BR" in oil.tickers
    assert oil.sentiment == "POSITIVE"

    gas = classify_news_item(
        title="Natural gas LNG exports jump ahead of winter freeze",
        source="NaturalGasIntel",
        published_at=now,
    )
    assert gas.category == NewsEventCategory.OPEC_ENERGY
    assert "NG" in gas.tickers

    metals = classify_news_item(
        title="Gold futures and silver price drop on COMEX as dollar rallies",
        source="Investing_Comm_EN",
        published_at=now,
    )
    assert metals.category == NewsEventCategory.GLOBAL_METALS
    assert "GD" in metals.tickers
    assert "SV" in metals.tickers
    assert metals.sentiment == "NEGATIVE"

    fed = classify_news_item(
        title="Federal Reserve issues FOMC statement with 25bp rate cut",
        source="Fed",
        published_at=now,
    )
    assert fed.category == NewsEventCategory.CBR_RATE_FX

    btc = classify_news_item(
        title="Bitcoin spot ETF inflow surges while Ethereum holds steady",
        source="CoinTelegraph",
        published_at=now,
    )
    assert btc.category == NewsEventCategory.CRYPTO
    assert "BTC" in btc.tickers
    assert "ETH" in btc.tickers

    # English digest / prediction clickbait blocked
    assert is_digest_or_reprint("Here’s what happened in crypto today") is True
    assert is_digest_or_reprint("Bitcoin bold prediction for 2027") is True
    assert is_digest_or_reprint("Market Wrap: Gold ends flat") is True


def test_moex_json_atom_parsing_and_legacy_tuple_compat() -> None:
    now = datetime.now(tz=UTC)
    recent_msk = (now + timedelta(hours=3) - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    recent_utc = (now - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    recent_iso = (now - timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    recent_rfc = format_datetime(now - timedelta(minutes=20))
    store = _DummyStore()

    moex_payload = json.dumps({
        "sitenews": {
            "data": [
                [
                    107326,
                    "site",
                    "Об изменении мер по противодействию дестабилизации цен для акции SBER с торгового дня 21.12.2026",
                    recent_msk,
                    recent_utc,
                ]
            ]
        }
    }).encode("utf-8")

    atom_xml = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<feed xmlns="http://www.w3.org/2005/Atom">'
        "<entry>"
        "<title>Brent crude oil rally lifts energy futures</title>"
        '<link href="https://example.com/oil"/>'
        f"<published>{recent_iso}</published>"
        "<summary>OPEC output cut</summary>"
        "</entry>"
        "</feed>"
    ).encode()

    rss_xml = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<rss version="2.0"><channel><item>'
        "<title>Bitcoin surges on spot ETF inflow</title>"
        "<link>https://example.com/btc</link>"
        f"<pubDate>{recent_rfc}</pubDate>"
        "</item></channel></rss>"
    ).encode()

    def _handler(request: httpx.Request) -> httpx.Response:
        if "moex" in str(request.url):
            return httpx.Response(200, content=moex_payload)
        if "atom" in str(request.url):
            return httpx.Response(200, content=atom_xml)
        return httpx.Response(200, content=rss_xml)

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    poller = MultiSourceNewsPoller(
        store=store,
        feeds=(
            NewsFeedSpec("MOEX", "https://iss.moex.com/sitenews.json", kind="moex_json"),
            ("LegacyRSS", "https://example.com/rss"),
        ),
        client=client,
    )
    moex_items = poller._parse_moex_json("MOEX", moex_payload, now=now)
    assert len(moex_items) == 1
    assert moex_items[0].url == "https://www.moex.com/n107326"
    assert "SBER" in moex_items[0].tickers

    atom_items = poller._parse_feed("CNBC_Energy", atom_xml, now=now)
    assert len(atom_items) == 1
    assert atom_items[0].category == NewsEventCategory.OPEC_ENERGY
    assert atom_items[0].url == "https://example.com/oil"

    poller.poll_once()
    assert store.health == {"MOEX": "ok:1", "LegacyRSS": "ok:1"}
    assert len(store.saved) == 2


def test_tbank_pulse_json_parsing_preserves_structured_tickers() -> None:
    now = datetime.now(tz=UTC)
    ts_item = (now - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%S.079Z")
    ts_promo = (now - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    store = _DummyStore()
    payload = json.dumps({
        "payload": {
            "items": [
                {
                    "id": "abc-123-def",
                    "inserted": ts_item,
                    "serviceTags": [{"id": "news-article"}],
                    "instruments": [{"ticker": "NGZ6"}, {"ticker": "FFZ6"}, {"ticker": "RU000A107891"}],
                    "content": {
                        "type": "news",
                        "title": "Природный газ: запасы в хранилищах Европы опустились ниже 56%",
                        "announce": "Данные Gas Infrastructure Europe по рынку газа.",
                    },
                },
                {
                    "id": "promo-1",
                    "inserted": ts_promo,
                    "instruments": [{"ticker": "SBER"}],
                    "content": {
                        "type": "news",
                        "title": "Розыгрыш призов #реклама erid: 2VtzqABC",
                        "announce": "Подписывайтесь на наш канал",
                    },
                },
            ]
        }
    }).encode("utf-8")

    poller = MultiSourceNewsPoller(
        store=store,
        feeds=(
            NewsFeedSpec(
                "TBank_Pulse_News",
                "https://www.tbank.ru/api/invest-gw/social/v1/profile/test/post",
                kind="tbank_pulse_json",
            ),
        ),
        client=httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, content=payload))),
    )
    items = poller._parse_tbank_pulse_json("TBank_Pulse_News", payload, now=now)
    assert len(items) == 1
    assert items[0].url == "https://www.tbank.ru/invest/social/profile/T_News/abc-123-def/"
    assert items[0].category == NewsEventCategory.OPEC_ENERGY
    assert "NG" in items[0].tickers
    assert "NGZ6" in items[0].tickers
    assert "RU000A107891" not in items[0].tickers
    assert "tbank_pulse_news" in TIER1_NEWS_SOURCES

    poller.poll_once()
    assert store.health == {"TBank_Pulse_News": "ok:1"}


def test_telegram_public_parsing_filters_ads_and_keeps_market_flashes() -> None:
    now = datetime.now(tz=UTC)
    t1 = (now - timedelta(hours=2)).isoformat(timespec="seconds")
    t2 = (now - timedelta(minutes=90)).isoformat(timespec="seconds")
    t3 = (now - timedelta(minutes=45)).isoformat(timespec="seconds")
    t4 = (now - timedelta(minutes=15)).isoformat(timespec="seconds")
    store = _DummyStore()
    html_page = (
        '<div class="tgme_widget_message_wrap js-widget_message_wrap">'
        '  <div class="tgme_widget_message" data-post="markettwits/101">'
        '    <div class="tgme_widget_message_text js-message_text">'
        '      Лучший брокер 2026! Открывай счёт прямо сейчас. erid: 2Vtzqx999'
        '    </div>'
        f'    <time datetime="{t1}"></time>'
        '  </div>'
        '</div>'
        '<div class="tgme_widget_message_wrap js-widget_message_wrap">'
        '  <div class="tgme_widget_message" data-post="markettwits/102">'
        '    <div class="tgme_widget_message_text js-message_text">'
        '      Всем доброе утро! ☕️'
        '    </div>'
        f'    <time datetime="{t2}"></time>'
        '  </div>'
        '</div>'
        '<div class="tgme_widget_message_wrap js-widget_message_wrap">'
        '  <div class="tgme_widget_message" data-post="markettwits/103">'
        '    <div class="tgme_widget_message_text js-message_text">'
        '      ⚡️ #SBER совет директоров рекомендовал дивиденды за 2026 год<br/>'
        '      Подробности по выплате на акцию ожидаются вечером.<br/>'
        '      @markettwits'
        '    </div>'
        f'    <time datetime="{t3}"></time>'
        '  </div>'
        '</div>'
        '<div class="tgme_widget_message_wrap js-widget_message_wrap">'
        '  <div class="tgme_widget_message" data-post="markettwits/104">'
        '    <div class="tgme_widget_message_text js-message_text">'
        '      🔥 Brent crude oil jumps above $86 amid OPEC output cut headlines<br/>'
        '      Energy futures extend rally.'
        '    </div>'
        f'    <time datetime="{t4}"></time>'
        '  </div>'
        '</div>'
    ).encode()

    poller = MultiSourceNewsPoller(
        store=store,
        feeds=(
            NewsFeedSpec("TG_MarketTwits", "https://t.me/s/markettwits", use_proxy=True, kind="telegram_public"),
        ),
        client=httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, content=html_page))),
    )
    items = poller._parse_telegram_public("TG_MarketTwits", html_page, now=now)
    assert len(items) == 2
    # Newest first
    assert items[0].url == "https://t.me/markettwits/104"
    assert items[0].category == NewsEventCategory.OPEC_ENERGY
    assert "BR" in items[0].tickers
    assert items[1].url == "https://t.me/markettwits/103"
    assert items[1].category == NewsEventCategory.DIVIDENDS
    assert "SBER" in items[1].tickers
    assert "@markettwits" not in items[1].summary
    assert "tg_markettwits" in TIER2_NEWS_SOURCES
    assert "tg_cbr" in TIER1_NEWS_SOURCES

    poller.poll_once()
    assert store.health == {"TG_MarketTwits": "ok:2"}


def test_us_equities_and_precious_metals_expansion_and_ticker_mapping() -> None:
    from tinvest_signal_engine.adapters.news_article_fetcher import _ALLOWED_PROXY_DOMAINS
    from tinvest_signal_engine.domain.news_intelligence import (
        cluster_matches_ticker,
        expand_news_ticker_tags,
    )

    by_name = {f.name: f for f in DEFAULT_NEWS_FEEDS}
    expected_new = {
        "TG_Oninvest",
        "CNBC_Tech",
        "CNBC_TopNews",
        "Yahoo_US_Equities",
        "Investing_Stocks_EN",
        "Investing_Stocks_RU",
        "Yahoo_Metals",
        "GoldSeek",
        "SilverSeek",
    }
    assert expected_new <= set(by_name)
    assert by_name["TG_Oninvest"].kind == "telegram_public"
    assert by_name["TG_Oninvest"].use_proxy is True
    assert "finance.yahoo.com" in _ALLOWED_PROXY_DOMAINS
    assert "goldseek.com" in _ALLOWED_PROXY_DOMAINS
    assert "silverseek.com" in _ALLOWED_PROXY_DOMAINS

    now = datetime(2026, 12, 24, 10, 0, tzinfo=UTC)

    nvda = classify_news_item(
        title="Nvidia surges after new AI chip export deal; AMD and Intel react",
        source="Yahoo_US_Equities",
        published_at=now,
    )
    assert {"NVDA", "AMD", "INTC"} <= set(nvda.tickers)
    assert cluster_matches_ticker(nvda.tickers, "NVDAperpA")
    assert cluster_matches_ticker(nvda.tickers, "AMDperpA")
    assert cluster_matches_ticker(nvda.tickers, "INTCperpA")

    ru_us = classify_news_item(
        title="Акции Небиус (NBIS), Нетфликс и Тесла выросли на премаркете США",
        source="TG_Oninvest",
        published_at=now,
    )
    assert {"NBIS", "NFLX", "TSLA"} <= set(ru_us.tickers)
    assert cluster_matches_ticker(ru_us.tickers, "NBISperpA")
    assert cluster_matches_ticker(ru_us.tickers, "NFLXperpA")
    assert cluster_matches_ticker(ru_us.tickers, "TSLAperpA")

    # Word-boundary guard: "intelligence" must NOT tag Intel (INTC)
    no_intel = classify_news_item(
        title="Artificial intelligence regulation talks resume in Brussels",
        source="CNBC_Tech",
        published_at=now,
    )
    assert "INTC" not in no_intel.tickers

    # Precious metals: gold, silver, platinum, palladium + synonym expansion
    pm = classify_news_item(
        title="Spot gold, silver price, platinum and palladium rally on supply deficit",
        source="Yahoo_Metals",
        published_at=now,
    )
    assert pm.category == NewsEventCategory.GLOBAL_METALS
    assert {"GD", "SV", "PT", "PD"} <= set(pm.tickers)
    assert "GD" in expand_news_ticker_tags("GOLD")
    assert "SV" in expand_news_ticker_tags("SILVER")
    assert "PT" in expand_news_ticker_tags("PLATINUM")
    assert "PD" in expand_news_ticker_tags("PALLADIUM")
    assert "NVDA" in expand_news_ticker_tags("NVDAperpA")
