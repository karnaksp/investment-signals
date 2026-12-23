"""T-Invest adapter for futures discovery and order-book liquidity checks."""

from __future__ import annotations

import logging
import math
from datetime import UTC, datetime, timedelta
from typing import Any

from tinkoff.invest import CandleInterval, Client
from tinkoff.invest.constants import INVEST_GRPC_API_SANDBOX
from tinkoff.invest.exceptions import RequestError
from tinvest_signal_engine.domain.futures_universe import (
    FutureContract,
    FutureWatchSpec,
    matches_watch_spec,
)

logger = logging.getLogger(__name__)


def _aware_utc(value: datetime | None) -> datetime:
    if value is None:
        return datetime.min.replace(tzinfo=UTC)
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _base_contract(raw) -> FutureContract:
    return FutureContract(
        ticker=str(raw.ticker or "").strip(),
        class_code=str(raw.class_code or "").strip(),
        alias="",
        basic_asset=str(raw.basic_asset or "").strip(),
        name=str(raw.name or "").strip(),
        figi=str(raw.figi or "").strip(),
        uid=str(raw.uid or "").strip(),
        expiration_at=_aware_utc(raw.expiration_date),
        api_trade_available=bool(raw.api_trade_available_flag),
        buy_available=bool(raw.buy_available_flag),
        sell_available=bool(raw.sell_available_flag),
        basic_asset_size=_positive_quotation(getattr(raw, "basic_asset_size", None)),
        min_price_increment=_positive_quotation(
            getattr(raw, "min_price_increment", None)
        ),
        min_price_increment_amount=_positive_quotation(
            getattr(raw, "min_price_increment_amount", None)
        ),
        settlement_currency=str(getattr(raw, "currency", "") or "").strip().lower(),
        settlement_type=str(getattr(raw, "futures_type", "") or "").strip(),
    )


def _positive_quotation(raw) -> float:
    """Missing monetary metadata stays zero rather than assuming a multiplier."""
    if raw is None:
        return 0.0
    try:
        value = float(raw.units) + float(raw.nano) / 1_000_000_000.0
    except (AttributeError, TypeError, ValueError, OverflowError):
        return 0.0
    return value if math.isfinite(value) and value > 0.0 else 0.0


class TInvestFuturesCatalog:
    def __init__(
        self,
        token: str,
        *,
        sandbox: bool = False,
        app_name: str | None = None,
    ) -> None:
        self._token = token
        self._target = INVEST_GRPC_API_SANDBOX if sandbox else None
        self._app_name = app_name

    def list_contracts(
        self,
        specs: tuple[FutureWatchSpec, ...],
        *,
        now: datetime,
    ) -> tuple[FutureContract, ...]:
        with Client(
            self._token,
            target=self._target,
            app_name=self._app_name,
        ) as client:
            raw_futures = tuple(client.instruments.futures().instruments)
            base_by_uid = {
                contract.uid: contract
                for contract in (_base_contract(raw) for raw in raw_futures)
                if contract.uid
            }
            inspect_uids: set[str] = set()
            for spec in specs:
                cutoff = now + timedelta(days=spec.roll_before_expiry_days)
                eligible = sorted(
                    (
                        item
                        for item in base_by_uid.values()
                        if item.expiration_at > cutoff
                        and matches_watch_spec(item, spec)
                        and item.api_trade_available
                        and item.buy_available
                        and item.sell_available
                    ),
                    key=lambda item: (item.expiration_at, item.ticker),
                )
                inspect_uids.update(
                    item.uid
                    for item in eligible[
                        : max(1, spec.max_candidates, spec.chain_depth + 1)
                    ]
                )
                if spec.include_expiring_contract:
                    expiring = sorted(
                        (
                            item
                            for item in base_by_uid.values()
                            if now < item.expiration_at <= cutoff
                            and matches_watch_spec(item, spec)
                            and item.api_trade_available
                        ),
                        key=lambda item: (item.expiration_at, item.ticker),
                    )
                    if expiring:
                        inspect_uids.add(expiring[0].uid)

            result: list[FutureContract] = []
            for uid, contract in base_by_uid.items():
                bid_lots = 0
                ask_lots = 0
                if uid in inspect_uids:
                    try:
                        order_book = client.market_data.get_order_book(
                            figi=contract.figi,
                            depth=1,
                        )
                        bid_lots = sum(int(order.quantity) for order in order_book.bids)
                        ask_lots = sum(int(order.quantity) for order in order_book.asks)
                    except RequestError as exc:
                        logger.warning(
                            "Order book unavailable for %s (%s): %s",
                            contract.ticker,
                            uid,
                            exc,
                        )
                    if bid_lots == 0 and ask_lots == 0:
                        bid_lots, ask_lots = self._recent_candle_liquidity_fallback(
                            client=client,
                            contract=contract,
                            now=now,
                        )
                result.append(
                    FutureContract(
                        **{
                            **contract.__dict__,
                            "bid_lots": bid_lots,
                            "ask_lots": ask_lots,
                        }
                    )
                )
            return tuple(result)

    @staticmethod
    def _recent_candle_liquidity_fallback(
        *,
        client: Any,
        contract: FutureContract,
        now: datetime,
    ) -> tuple[int, int]:
        """Use recent completed daily candles when live order book is empty (closed session)."""
        try:
            candles = client.market_data.get_candles(
                figi=contract.figi,
                from_=now - timedelta(days=7),
                to=now,
                interval=CandleInterval.CANDLE_INTERVAL_DAY,
            ).candles
        except RequestError as exc:
            logger.debug(
                "Candle liquidity fallback unavailable for %s: %s",
                contract.ticker,
                exc,
            )
            return 0, 0
        recent_vol = max((int(getattr(c, "volume", 0) or 0) for c in candles), default=0)
        if recent_vol > 0:
            logger.info(
                "Using candle liquidity fallback for %s (max daily vol=%d)",
                contract.ticker,
                recent_vol,
            )
            return 1, 1
        return 0, 0
