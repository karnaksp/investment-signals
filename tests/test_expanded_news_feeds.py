"""Tests for the 40-feed NewsHub expansion, MOEX ISS JSON, T-Bank Pulse JSON, Telegram public HTML, Atom parsing, and English/Crypto classification."""

from __future__ import annotations

import json
from datetime import UTC, datetime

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
    assert len(DEFAULT_NEWS_FEEDS) == 40
    names = [f.name for f in DEFAULT_NEWS_FEEDS]
    urls = [f.url for f in DEFAULT_NEWS_FEEDS]
    assert len(set(names)) == 40
    assert len(set(urls)) == 40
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
    now = datetime(2026, 12, 20, 13, 0, tzinfo=UTC)
    store = _DummyStore()

    moex_payload = json.dumps({
        "sitenews": {
            "data": [
                [
                    107326,
                    "site",
                    "Об изменении мер по противодействию дестабилизации цен для акции SBER с торгового дня 21.12.2026",
                    "2026-12-20 15:00:00",
                    "2026-12-20 12:00:00",
                ]
            ]
        }
    }).encode("utf-8")

    atom_xml = (
        b'<?xml version="1.0" encoding="utf-8"?>'
        b'<feed xmlns="http://www.w3.org/2005/Atom">'
        b'<entry>'
        b'<title>Brent crude oil rally lifts energy futures</title>'
        b'<link href="https://example.com/oil"/>'
        b'<published>2026-12-20T12:30:00Z</published>'
        b'<summary>OPEC output cut</summary>'
        b'</entry>'
        b'</feed>'
    )

    rss_xml = (
        b'<?xml version="1.0" encoding="utf-8"?>'
        b'<rss version="2.0"><channel><item>'
        b'<title>Bitcoin surges on spot ETF inflow</title>'
        b'<link>https://example.com/btc</link>'
        b'<pubDate>Sun, 20 Dec 2026 12:40:00 GMT</pubDate>'
        b'</item></channel></rss>'
    )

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
    now = datetime(2026, 12, 20, 13, 0, tzinfo=UTC)
    store = _DummyStore()
    payload = json.dumps({
        "payload": {
            "items": [
                {
                    "id": "abc-123-def",
                    "inserted": "2026-12-20T10:22:36.079Z",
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
                    "inserted": "2026-12-20T11:00:00Z",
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
    now = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)
    store = _DummyStore()
    html_page = (
        '<div class="tgme_widget_message_wrap js-widget_message_wrap">'
        '  <div class="tgme_widget_message" data-post="markettwits/101">'
        '    <div class="tgme_widget_message_text js-message_text">'
        '      Лучший брокер 2026! Открывай счёт прямо сейчас. erid: 2Vtzqx999'
        '    </div>'
        '    <time datetime="2026-12-20T12:00:00+00:00"></time>'
        '  </div>'
        '</div>'
        '<div class="tgme_widget_message_wrap js-widget_message_wrap">'
        '  <div class="tgme_widget_message" data-post="markettwits/102">'
        '    <div class="tgme_widget_message_text js-message_text">'
        '      Всем доброе утро! ☕️'
        '    </div>'
        '    <time datetime="2026-12-20T12:30:00+00:00"></time>'
        '  </div>'
        '</div>'
        '<div class="tgme_widget_message_wrap js-widget_message_wrap">'
        '  <div class="tgme_widget_message" data-post="markettwits/103">'
        '    <div class="tgme_widget_message_text js-message_text">'
        '      ⚡️ #SBER совет директоров рекомендовал дивиденды за 2026 год<br/>'
        '      Подробности по выплате на акцию ожидаются вечером.<br/>'
        '      @markettwits'
        '    </div>'
        '    <time datetime="2026-12-20T13:15:00+00:00"></time>'
        '  </div>'
        '</div>'
        '<div class="tgme_widget_message_wrap js-widget_message_wrap">'
        '  <div class="tgme_widget_message" data-post="markettwits/104">'
        '    <div class="tgme_widget_message_text js-message_text">'
        '      🔥 Brent crude oil jumps above $86 amid OPEC output cut headlines<br/>'
        '      Energy futures extend rally.'
        '    </div>'
        '    <time datetime="2026-12-20T13:45:00+00:00"></time>'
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
