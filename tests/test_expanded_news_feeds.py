"""Tests for the 24-feed NewsHub expansion, MOEX ISS JSON, Atom parsing, and English/Crypto classification."""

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
    assert len(DEFAULT_NEWS_FEEDS) == 24
    names = [f.name for f in DEFAULT_NEWS_FEEDS]
    urls = [f.url for f in DEFAULT_NEWS_FEEDS]
    assert len(set(names)) == 24
    assert len(set(urls)) == 24
    for f in DEFAULT_NEWS_FEEDS:
        assert isinstance(f, NewsFeedSpec)
        assert f.url.startswith("https://")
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
    assert "GD" in metals.tickers and "SV" in metals.tickers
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
    assert "BTC" in btc.tickers and "ETH" in btc.tickers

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
