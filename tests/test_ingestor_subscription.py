from types import SimpleNamespace

from tinkoff.invest import SubscriptionAction
from tinvest_signal_engine.services.ingestor import subscribe_to_stream


class _Stream:
    def __init__(self) -> None:
        self.requests = []

    def subscribe(self, request) -> None:
        self.requests.append(request)


def test_trade_subscription_requests_open_interest() -> None:
    stream = _Stream()
    instrument = SimpleNamespace(
        instrument_id="uid",
        trades=True,
        last_price=False,
        info=False,
        order_book_depth=None,
        candles=False,
        candle_interval="1m",
    )

    subscribe_to_stream(stream, [instrument])

    assert len(stream.requests) == 1
    request = stream.requests[0].subscribe_trades_request
    assert request.with_open_interest is True
    assert (
        request.subscription_action == SubscriptionAction.SUBSCRIPTION_ACTION_SUBSCRIBE
    )
    assert request.instruments[0].instrument_id == "uid"


def test_subscribe_caps_orderbook_depth_and_skips_redundant_last_price() -> None:
    class _SubList:
        def __init__(self) -> None:
            self.items = []

        def subscribe(self, items) -> None:
            self.items.extend(items)

    class _FullStream(_Stream):
        def __init__(self) -> None:
            super().__init__()
            self.last_price = _SubList()
            self.info = _SubList()
            self.order_book = _SubList()
            self.candles = _SubList()

    stream = _FullStream()
    instruments = [
        SimpleNamespace(
            instrument_id="fut-50",
            trades=True,
            last_price=True,
            info=False,
            order_book_depth=50,
            candles=False,
            candle_interval="1m",
        ),
        SimpleNamespace(
            instrument_id="eq-10",
            trades=True,
            last_price=True,
            info=False,
            order_book_depth=10,
            candles=False,
            candle_interval="1m",
        ),
        SimpleNamespace(
            instrument_id="lp-only",
            trades=False,
            last_price=True,
            info=False,
            order_book_depth=0,
            candles=False,
            candle_interval="1m",
        ),
    ]

    subscribe_to_stream(
        stream,
        instruments,
        max_orderbook_depth=10,
        skip_redundant_last_price=True,
    )

    assert [(x.instrument_id, x.depth) for x in stream.order_book.items] == [
        ("fut-50", 10),
        ("eq-10", 10),
    ]
    assert [x.instrument_id for x in stream.last_price.items] == ["lp-only"]


def test_log_subscribe_response_warnings_reports_non_success_statuses(caplog) -> None:
    from tinvest_signal_engine.adapters.tinvest_fast_stream import (
        _log_subscribe_response_warnings,
    )

    pb = SimpleNamespace(
        candles_subscriptions=(
            SimpleNamespace(instrument_id="ok-1", subscription_status=1),
            SimpleNamespace(instrument_id="bad-1", subscription_status=4),
            SimpleNamespace(instrument_id="bad-2", subscription_status=4),
        )
    )
    with caplog.at_level("WARNING"):
        _log_subscribe_response_warnings("subscribe_candles_response", pb)

    assert any(
        "rejected 2 subscription(s)" in rec.message
        and "statuses={4: 2}" in rec.message
        and "bad-1" in rec.message
        for rec in caplog.records
    )
