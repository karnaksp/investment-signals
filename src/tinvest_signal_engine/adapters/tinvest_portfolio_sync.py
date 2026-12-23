"""T-Invest Read-Only portfolio sync engine and real-time PositionsStream manager."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.adapters.redis_trade_journal import RedisTradeJournalStore
from tinvest_signal_engine.adapters.redis_trader_profile import (
    RedisTraderProfileStore,
)
from tinvest_signal_engine.domain.broker_portfolio import (
    BrokerAccountInfo,
    BrokerPortfolioSnapshot,
    BrokerPosition,
    PortfolioPositionChange,
    broker_snapshot_to_trader_profile,
    diff_broker_portfolios,
    format_position_change_dm_html,
    validate_read_only_accounts,
)
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_chart_action_keyboard,
)
from tinvest_signal_engine.domain.trade_journal import ClosedTrade

if TYPE_CHECKING:
    import threading
    from collections.abc import Callable

    from tinvest_signal_engine.adapters.tinvest_token_vault import (
        RedisTInvestBrokerStore,
    )

logger = logging.getLogger(__name__)


def _num_to_float(value: Any) -> float:
    if value is None:
        return 0.0
    units = float(getattr(value, "units", 0) or 0)
    nano = float(getattr(value, "nano", 0) or 0)
    return units + nano / 1_000_000_000.0


def _accounts_from_sdk(raw_accounts: Any) -> tuple[BrokerAccountInfo, ...]:
    out: list[BrokerAccountInfo] = []
    for a in raw_accounts or ():
        acc_type = getattr(getattr(a, "type", None), "name", str(getattr(a, "type", "")))
        status = getattr(getattr(a, "status", None), "name", str(getattr(a, "status", "")))
        access_level = getattr(
            getattr(a, "access_level", None),
            "name",
            str(getattr(a, "access_level", "")),
        )
        out.append(
            BrokerAccountInfo(
                account_id=str(getattr(a, "id", "") or ""),
                name=str(getattr(a, "name", "") or "Брокерский счёт"),
                account_type=str(acc_type),
                status=str(status),
                access_level=str(access_level),
            )
        )
    return tuple(out)


def _resolve_instrument_meta(
    client: Any,
    store: RedisTInvestBrokerStore,
    figi: str,
    fallback_type: str,
) -> tuple[str, str, str]:
    cached = store.get_cached_instrument(figi)
    if cached and cached.get("ticker"):
        return (
            cached["ticker"].upper(),
            cached.get("name") or cached["ticker"],
            cached.get("instrument_type") or fallback_type,
        )
    ticker = figi
    name = figi
    inst_type = fallback_type or "other"
    try:
        from tinkoff.invest.schemas import InstrumentIdType

        resp = client.instruments.get_instrument_by(
            id_type=InstrumentIdType.INSTRUMENT_ID_TYPE_FIGI,
            id=figi,
        )
        inst = getattr(resp, "instrument", None)
        if inst is not None:
            ticker = str(getattr(inst, "ticker", "") or figi).upper().strip()
            name = str(getattr(inst, "name", "") or ticker).strip()
            raw_t = str(getattr(inst, "instrument_type", "") or fallback_type).lower().strip()
            if raw_t:
                inst_type = raw_t
            store.cache_instrument(
                figi,
                {"ticker": ticker, "name": name, "instrument_type": inst_type},
            )
    except Exception as exc:
        logger.debug("FIGI resolve skipped for %s: %s", figi, type(exc).__name__)
    return ticker, name, inst_type


def _send_dm_html(
    telegram_token: str,
    chat_id: str,
    text_html: str,
    *,
    ticker: str | None = None,
) -> bool:
    if not telegram_token or not chat_id:
        return False
    trust_env = os.environ.get("TELEGRAM_DIRECT_EGRESS", "false").lower() not in {
        "1",
        "true",
        "yes",
    }
    from tinvest_signal_engine.adapters.telegram_command_replies import (
        _safe_truncate_html,
    )

    payload: dict[str, Any] = {
        "chat_id": chat_id,
        "text": _safe_truncate_html(text_html, 4096),
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if ticker:
        kb = build_chart_action_keyboard(ticker)
        if kb is not None:
            payload["reply_markup"] = kb
    try:
        with httpx.Client(timeout=8.0, trust_env=trust_env) as http_client:
            resp = http_client.post(
                f"https://api.telegram.org/bot{telegram_token}/sendMessage",
                json=payload,
            )
            return resp.status_code == 200
    except Exception as exc:
        logger.debug("Failed sending T-Invest DM notification: %s", type(exc).__name__)
        return False


def _default_client_factory(token: str) -> Any:
    from tinkoff.invest import Client

    return Client(token)


def validate_and_connect_tinvest_token(
    *,
    token: str,
    user_id: int | str,
    chat_id: int | str,
    user_name: str,
    store: RedisTInvestBrokerStore,
    redis_client: Any,
    client_factory: Callable[[str], Any] | None = None,
) -> tuple[bool, str, BrokerPortfolioSnapshot | None]:
    """Validate token is strictly Read-Only, encrypt & save it, and perform initial sync."""
    clean_tok = (token or "").strip()
    if len(clean_tok) < 16 or " " in clean_tok:
        return (
            False,
            "Похоже, это не API-токен Т-Инвестиций. Скопируйте токен целиком (начинается с <code>t.</code>) "
            "и отправьте в формате <code>/connect t.ВАШ_ТОКЕН</code>.",
            None,
        )

    factory = client_factory or _default_client_factory
    try:
        with factory(clean_tok) as client:
            accounts = _accounts_from_sdk(client.users.get_accounts().accounts)
    except Exception as exc:
        logger.warning("T-Invest token validation failed (%s)", type(exc).__name__)
        return (
            False,
            "Не удалось проверить токен в Т-Инвестициях. Убедитесь, что ключ скопирован без пробелов и не отозван.",
            None,
        )

    is_ok, err_msg = validate_read_only_accounts(accounts)
    if not is_ok:
        return (False, err_msg, None)

    open_accs = tuple(
        a
        for a in accounts
        if a.status == "ACCOUNT_STATUS_OPEN"
        and a.access_level != "ACCOUNT_ACCESS_LEVEL_NO_ACCESS"
    )
    now_iso = datetime.now(tz=UTC).isoformat()
    store.save_connection(
        user_id=user_id,
        chat_id=chat_id,
        user_name=user_name,
        token=clean_tok,
        accounts=open_accs,
        connected_at=now_iso,
        status="SYNCING",
    )
    snapshot, _changes = sync_user_portfolio_once(
        user_id=user_id,
        store=store,
        redis_client=redis_client,
        stream_status="LIVE",
        notify_changes=False,
        client_factory=factory,
    )
    if snapshot is None:
        return (
            False,
            "Ключ принят как Read-Only, но первичный запрос портфеля не удался. Попробуйте /portfolio через минуту.",
            None,
        )
    return (True, "OK", snapshot)


def sync_user_portfolio_once(
    *,
    user_id: int | str,
    store: RedisTInvestBrokerStore,
    redis_client: Any,
    stream_status: str = "LIVE",
    notify_changes: bool = False,
    telegram_token: str | None = None,
    client_factory: Callable[[str], Any] | None = None,
) -> tuple[BrokerPortfolioSnapshot | None, tuple[PortfolioPositionChange, ...]]:
    """Fetch fresh accounts/positions from T-Invest, mirror to Redis, diff & notify in DM."""
    conn = store.load_connection(user_id)
    if conn is None:
        return None, ()

    factory = client_factory or _default_client_factory
    prev_snapshot = store.load_snapshot(user_id)
    now_iso = datetime.now(tz=UTC).isoformat()

    try:
        with factory(conn.token) as client:
            accounts = _accounts_from_sdk(client.users.get_accounts().accounts)
            is_ok, err_msg = validate_read_only_accounts(accounts)
            if not is_ok:
                store.update_status(user_id, status="REVOKED", last_error=err_msg)
                if notify_changes and telegram_token and conn.chat_id:
                    _send_dm_html(
                        telegram_token,
                        conn.chat_id,
                        f"<b>Т-Инвестиции · синхронизация остановлена</b>\n{err_msg}",
                    )
                return None, ()

            open_accs = tuple(
                a
                for a in accounts
                if a.status == "ACCOUNT_STATUS_OPEN"
                and a.access_level != "ACCOUNT_ACCESS_LEVEL_NO_ACCESS"
            )
            positions: list[BrokerPosition] = []
            total_value_rub = 0.0
            cash_rub = 0.0
            total_yield_rub = 0.0

            for acc in open_accs:
                pf = client.operations.get_portfolio(account_id=acc.account_id)
                total_value_rub += _num_to_float(getattr(pf, "total_amount_portfolio", None))
                cash_rub += _num_to_float(getattr(pf, "total_amount_currencies", None))
                total_yield_rub += _num_to_float(getattr(pf, "expected_yield", None))

                for raw_pos in getattr(pf, "positions", ()) or ():
                    raw_qty = _num_to_float(getattr(raw_pos, "quantity", None))
                    if abs(raw_qty) < 1e-6:
                        continue
                    inst_type = str(getattr(raw_pos, "instrument_type", "other") or "other").lower()
                    if inst_type == "currency":
                        continue
                    figi = str(getattr(raw_pos, "figi", "") or "").strip()
                    uid_str = str(getattr(raw_pos, "instrument_uid", "") or "").strip()
                    ticker, name, resolved_type = _resolve_instrument_meta(
                        client,
                        store,
                        figi,
                        inst_type,
                    )
                    side = "long" if raw_qty > 0 else "short"
                    abs_qty = abs(raw_qty)
                    avg_px = _num_to_float(getattr(raw_pos, "average_position_price", None))
                    cur_px = _num_to_float(getattr(raw_pos, "current_price", None))
                    exp_yield = _num_to_float(getattr(raw_pos, "expected_yield", None))
                    currency = str(
                        getattr(getattr(raw_pos, "current_price", None), "currency", "rub") or "rub"
                    ).lower()
                    cost_basis = avg_px * abs_qty
                    pnl_pct = 0.0
                    if cost_basis > 0:
                        raw_pct = ((cur_px - avg_px) / avg_px) * 100.0
                        pnl_pct = round(raw_pct if side == "long" else -raw_pct, 2)
                    mv = cur_px * abs_qty
                    positions.append(
                        BrokerPosition(
                            account_id=acc.account_id,
                            account_name=acc.name,
                            figi=figi,
                            instrument_uid=uid_str,
                            ticker=ticker,
                            name=name,
                            instrument_type=resolved_type,
                            side=side,
                            quantity=abs_qty,
                            average_price=avg_px,
                            current_price=cur_px,
                            expected_yield_rub=round(exp_yield, 2),
                            pnl_pct=pnl_pct,
                            market_value_rub=round(mv, 2),
                            currency=currency,
                        )
                    )
    except Exception as exc:
        err_name = type(exc).__name__
        logger.warning("T-Invest sync failed for user %s (%s)", conn.user_id, err_name)
        is_auth_err = "Unauthenticated" in err_name or "PermissionDenied" in err_name
        new_status = "REVOKED" if is_auth_err else "ERROR"
        err_ru = (
            "Токен отозван или недействителен. Подключите новый Read-Only ключ через /connect."
            if is_auth_err
            else "Временная ошибка соединения с T-Invest API."
        )
        store.update_status(user_id, status=new_status, last_error=err_ru)
        if is_auth_err and notify_changes and telegram_token and conn.chat_id:
            _send_dm_html(
                telegram_token,
                conn.chat_id,
                f"<b>Т-Инвестиции · ключ отозван</b>\n{err_ru}",
            )
        return None, ()

    snapshot = BrokerPortfolioSnapshot(
        user_id=conn.user_id,
        accounts=open_accs,
        positions=tuple(positions),
        total_value_rub=round(total_value_rub, 2),
        cash_rub=round(cash_rub, 2),
        expected_yield_rub=round(total_yield_rub, 2),
        synced_at=now_iso,
        stream_status=stream_status,
    )
    store.save_snapshot(snapshot)
    store.update_status(conn.user_id, status=stream_status, last_sync_at=now_iso, last_error="")

    # Mirror positions into TraderProfile so /stress, /check, /digest, /levels reuse live data
    with contextlib.suppress(Exception):
        prof_store = RedisTraderProfileStore(redis_client, user_id=conn.user_id)
        updated_prof = broker_snapshot_to_trader_profile(snapshot, prof_store.load())
        prof_store.save(updated_prof)

    changes = diff_broker_portfolios(prev_snapshot, snapshot)
    if changes:
        journal_store = RedisTradeJournalStore(redis_client, user_id=conn.user_id)
        for ch in changes:
            if ch.kind == "CLOSED":
                with contextlib.suppress(Exception):
                    journal_store.append(
                        ClosedTrade(
                            ticker=ch.ticker,
                            side=ch.side,
                            entry_price=(
                                ch.entry_price
                                if ch.entry_price and ch.entry_price > 0
                                else ch.price
                            ),
                            exit_price=ch.price,
                            pnl_pct=float(ch.realized_pnl_pct or 0.0),
                            opened_at=prev_snapshot.synced_at if prev_snapshot else now_iso,
                            closed_at=now_iso,
                            note="Авто-запись T-Invest PositionsStream",
                        )
                    )
            if notify_changes and telegram_token and conn.chat_id:
                _send_dm_html(
                    telegram_token,
                    conn.chat_id,
                    format_position_change_dm_html(ch),
                    ticker=ch.ticker,
                )

    return snapshot, changes


class TInvestRealtimePortfolioManager:
    """Async daemon manager maintaining per-user T-Invest PositionsStream gRPC streams."""

    def __init__(
        self,
        *,
        store: RedisTInvestBrokerStore,
        redis_client: Any,
        telegram_token: str | None = None,
        max_streams: int = 50,
        reconcile_seconds: float = 5.0,
        safety_resync_seconds: float = 300.0,
    ) -> None:
        self._store = store
        self._rc = redis_client
        self._telegram_token = telegram_token
        self._max_streams = int(max_streams)
        self._reconcile_seconds = float(reconcile_seconds)
        self._safety_resync_seconds = float(safety_resync_seconds)

    def run_forever(self, stop_event: threading.Event | None = None) -> None:
        """Blocking entry point for the dedicated background daemon thread."""
        try:
            asyncio.run(self._loop(stop_event))
        except Exception as exc:
            logger.warning("T-Invest stream manager exited (%s)", type(exc).__name__)

    async def _loop(self, stop_event: threading.Event | None) -> None:
        tasks: dict[str, asyncio.Task[None]] = {}
        logger.info("Started T-Invest real-time portfolio stream manager")
        try:
            while stop_event is None or not stop_event.is_set():
                connected = set(self._store.list_connected_user_ids()[: self._max_streams])
                # Cancel tasks for disconnected users
                for uid in list(tasks):
                    if uid not in connected or tasks[uid].done():
                        t = tasks.pop(uid)
                        if not t.done():
                            t.cancel()
                # Spawn tasks for newly connected users
                for uid in sorted(connected):
                    if uid not in tasks:
                        tasks[uid] = asyncio.create_task(self._run_user_stream(uid))
                if stop_event is None:
                    await asyncio.sleep(self._reconcile_seconds)
                else:
                    await asyncio.to_thread(
                        stop_event.wait,
                        max(0.5, float(self._reconcile_seconds)),
                    )
        finally:
            for t in tasks.values():
                t.cancel()
            if tasks:
                await asyncio.gather(*tasks.values(), return_exceptions=True)
            logger.info("Stopped T-Invest real-time portfolio stream manager")

    async def _run_user_stream(self, user_id: str) -> None:
        from tinkoff.invest import AsyncClient

        loop = asyncio.get_running_loop()
        backoff = 2.0
        while True:
            conn = self._store.load_connection(user_id)
            if conn is None or conn.status == "REVOKED":
                return
            open_ids = [
                a.account_id
                for a in conn.accounts
                if a.status == "ACCOUNT_STATUS_OPEN"
                and a.access_level != "ACCOUNT_ACCESS_LEVEL_NO_ACCESS"
            ]
            if not open_ids:
                return

            try:
                await loop.run_in_executor(
                    None,
                    lambda uid=user_id: sync_user_portfolio_once(
                        user_id=uid,
                        store=self._store,
                        redis_client=self._rc,
                        stream_status="LIVE",
                        notify_changes=True,
                        telegram_token=self._telegram_token,
                    ),
                )
                last_sync = loop.time()
                async with AsyncClient(conn.token) as client:
                    stream = client.operations_stream.positions_stream(accounts=open_ids)
                    async for resp in stream:
                        if getattr(resp, "subscriptions", None) is not None:
                            self._store.update_status(user_id, status="LIVE", last_error="")
                            backoff = 2.0
                            continue
                        if getattr(resp, "position", None) is not None:
                            await asyncio.sleep(1.5)
                            await loop.run_in_executor(
                                None,
                                lambda uid=user_id: sync_user_portfolio_once(
                                    user_id=uid,
                                    store=self._store,
                                    redis_client=self._rc,
                                    stream_status="LIVE",
                                    notify_changes=True,
                                    telegram_token=self._telegram_token,
                                ),
                            )
                            last_sync = loop.time()
                            continue
                        if (loop.time() - last_sync) >= self._safety_resync_seconds:
                            await loop.run_in_executor(
                                None,
                                lambda uid=user_id: sync_user_portfolio_once(
                                    user_id=uid,
                                    store=self._store,
                                    redis_client=self._rc,
                                    stream_status="LIVE",
                                    notify_changes=True,
                                    telegram_token=self._telegram_token,
                                ),
                            )
                            last_sync = loop.time()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                err_name = type(exc).__name__
                logger.warning("PositionsStream error for user %s (%s); retry in %.0fs", user_id, err_name, backoff)
                if "Unauthenticated" in err_name or "PermissionDenied" in err_name:
                    self._store.update_status(
                        user_id,
                        status="REVOKED",
                        last_error="Токен отозван или недействителен.",
                    )
                    return
                self._store.update_status(user_id, status="POLLING", last_error="")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 60.0)


def fetch_user_broker_fills(
    user_id: int | str,
    *,
    store: RedisTInvestBrokerStore,
    days: int = 7,
    client_factory: Callable[[str], Any] | None = None,
) -> tuple[Any, ...]:
    """Read-only fetch of executed buy/sell operations from T-Invest API (fail-open)."""
    from datetime import timedelta

    from tinvest_signal_engine.domain.broker_trade_audit import BrokerExecutedFill

    conn = store.load_connection(user_id)
    if conn is None or not conn.accounts:
        return ()
    factory = client_factory or _default_client_factory
    now_utc = datetime.now(tz=UTC)
    from_utc = now_utc - timedelta(days=max(1, min(days, 90)))
    fills: list[BrokerExecutedFill] = []
    try:
        from tinkoff.invest.schemas import OperationState, OperationType

        state_exec = OperationState.OPERATION_STATE_EXECUTED
        op_buy = OperationType.OPERATION_TYPE_BUY
        op_sell = OperationType.OPERATION_TYPE_SELL
    except Exception:
        state_exec = None
        op_buy = None
        op_sell = None

    try:
        with factory(conn.token) as client:
            for acc in conn.accounts:
                if acc.status != "ACCOUNT_STATUS_OPEN":
                    continue
                kwargs: dict[str, Any] = {
                    "account_id": acc.account_id,
                    "from_": from_utc,
                    "to": now_utc,
                }
                if state_exec is not None:
                    kwargs["state"] = state_exec
                try:
                    resp = client.operations.get_operations(**kwargs)
                    ops = getattr(resp, "operations", ()) or ()
                except Exception as exc:
                    logger.debug("get_operations failed for account %s: %s", acc.account_id[:4], type(exc).__name__)
                    continue
                for op in ops:
                    op_type = getattr(op, "operation_type", None)
                    type_name = getattr(op_type, "name", str(op_type or ""))
                    if op_type == op_buy or type_name == "OPERATION_TYPE_BUY":
                        side = "buy"
                    elif op_type == op_sell or type_name == "OPERATION_TYPE_SELL":
                        side = "sell"
                    else:
                        continue
                    qty = float(getattr(op, "quantity", 0) or 0)
                    px = _num_to_float(getattr(op, "price", None))
                    if qty <= 0 or px <= 0:
                        continue
                    figi = str(getattr(op, "figi", "") or "").strip()
                    ticker, _, _ = _resolve_instrument_meta(client, store, figi, "other") if figi else ("UNKNOWN", "", "other")
                    op_dt = getattr(op, "date", None)
                    if not isinstance(op_dt, datetime):
                        op_dt = now_utc
                    elif op_dt.tzinfo is None:
                        op_dt = op_dt.replace(tzinfo=UTC)
                    comm_val = abs(_num_to_float(getattr(op, "commission", None)))
                    fills.append(
                        BrokerExecutedFill(
                            ticker=ticker,
                            side=side,
                            quantity=qty,
                            price=px,
                            commission_rub=comm_val,
                            executed_at=op_dt,
                        )
                    )
    except Exception as exc:
        logger.debug("fetch_user_broker_fills failed for user %s: %s", user_id, type(exc).__name__)
        return ()
    return tuple(sorted(fills, key=lambda f: f.executed_at))
