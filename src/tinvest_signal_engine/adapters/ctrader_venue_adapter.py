"""cTrader Open API free demo adapter for FX/CFD Level 2 DOM orderbook depth."""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tinvest_signal_engine.domain.global_venues import (
    ExternalOrderbookSummary,
    ExternalVenueQuote,
)

logger = logging.getLogger(__name__)

DEFAULT_CTRADER_CONFIG_FILE = (
    "/var/lib/investment-signals-pro/signalctl/runtime-secrets/delivery-worker/ctrader-demo.json"
)

# canonical_key -> (broker_aliases, asset_group, label_ru, local_tickers)
CTRADER_TARGET_SYMBOLS: dict[str, tuple[tuple[str, ...], str, str, tuple[str, ...]]] = {
    "XAUUSD": (("XAUUSD", "GOLD"), "metals", "Золото L2 (cTrader Demo)", ("GD", "PLZL")),
    "XAGUSD": (("XAGUSD", "SILVER"), "metals", "Серебро L2 (cTrader Demo)", ("SV",)),
    "BRENT": (("BRENT", "UKOIL", "XBRUSD", "UKOUSD"), "energy", "Brent L2 (cTrader Demo)", ("BR", "LKOH", "ROSN")),
    "WTI": (("WTI", "USOIL", "XTIUSD", "USOUSD"), "energy", "WTI L2 (cTrader Demo)", ("BR", "CL", "LKOH", "ROSN")),
    "NATGAS": (("NATGAS", "XNGUSD", "NGAS"), "energy", "Газ L2 (cTrader Demo)", ("NG", "NVTK")),
    "DE40": (("DE40", "GER40", "DAX40", "DAX"), "index", "DAX 40 L2 (cTrader Demo)", ()),
    "JP225": (("JP225", "JPN225", "NIKKEI"), "index", "Nikkei 225 L2 (cTrader Demo)", ()),
}


@dataclass(frozen=True, slots=True)
class CTraderDemoConfig:
    client_id: str
    client_secret: str
    access_token: str
    account_id: int
    host: str = "demo.ctraderapi.com"
    port: int = 5035

    @property
    def is_valid(self) -> bool:
        return bool(self.client_id and self.client_secret and self.access_token and self.account_id > 0)


def load_ctrader_config(config_file: str | Path | None = None) -> CTraderDemoConfig | None:
    """Load cTrader Demo Open API credentials from JSON file or env vars without logging secrets."""
    cid = os.getenv("CTRADER_CLIENT_ID", "").strip()
    csec = os.getenv("CTRADER_CLIENT_SECRET", "").strip()
    tok = os.getenv("CTRADER_ACCESS_TOKEN", "").strip()
    acc_raw = os.getenv("CTRADER_ACCOUNT_ID", "").strip()
    if cid and csec and tok and acc_raw.isdigit():
        cfg = CTraderDemoConfig(
            client_id=cid,
            client_secret=csec,
            access_token=tok,
            account_id=int(acc_raw),
        )
        return cfg if cfg.is_valid else None

    target = Path(config_file or os.getenv("CTRADER_CONFIG_FILE") or DEFAULT_CTRADER_CONFIG_FILE)
    try:
        if not target.is_file():
            return None
        raw = json.loads(target.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None
        acc_val = int(raw.get("account_id") or 0)
        cfg = CTraderDemoConfig(
            client_id=str(raw.get("client_id") or "").strip(),
            client_secret=str(raw.get("client_secret") or "").strip(),
            access_token=str(raw.get("access_token") or "").strip(),
            account_id=acc_val,
            host=str(raw.get("host") or "demo.ctraderapi.com").strip(),
            port=int(raw.get("port") or 5035),
        )
        return cfg if cfg.is_valid else None
    except (OSError, TypeError, ValueError):
        return None


def _build_l2_summary(
    bids: dict[int, tuple[float, float]],
    asks: dict[int, tuple[float, float]],
    *,
    spot_bid: float | None = None,
    spot_ask: float | None = None,
) -> ExternalOrderbookSummary | None:
    sorted_bids = sorted(bids.values(), key=lambda x: x[0], reverse=True)[:20]
    sorted_asks = sorted(asks.values(), key=lambda x: x[0])[:20]
    best_bid = sorted_bids[0][0] if sorted_bids else (spot_bid or 0.0)
    best_ask = sorted_asks[0][0] if sorted_asks else (spot_ask or 0.0)
    if best_bid <= 0 or best_ask < best_bid:
        return None
    mid = (best_bid + best_ask) * 0.5
    spread_bps = ((best_ask - best_bid) / mid) * 10_000.0 if mid > 0 else 0.0
    bid_n5 = sum(p * q for p, q in sorted_bids[:5])
    ask_n5 = sum(p * q for p, q in sorted_asks[:5])
    tot5 = bid_n5 + ask_n5
    obi5 = ((bid_n5 - ask_n5) / tot5) if tot5 > 0 else 0.0
    bid_n20 = sum(p * q for p, q in sorted_bids[:20])
    ask_n20 = sum(p * q for p, q in sorted_asks[:20])
    tot20 = bid_n20 + ask_n20
    obi20 = ((bid_n20 - ask_n20) / tot20) if tot20 > 0 else 0.0
    return ExternalOrderbookSummary(
        bid_price=best_bid,
        ask_price=best_ask,
        spread_bps=round(spread_bps, 2),
        bid_notional_top5=round(bid_n5, 2),
        ask_notional_top5=round(ask_n5, 2),
        obi_top5=round(obi5, 4),
        bid_notional_top20=round(bid_n20, 2),
        ask_notional_top20=round(ask_n20, 2),
        obi_top20=round(obi20, 4),
    )


class CTraderDemoVenueAdapter:
    """Optional background adapter for cTrader Open API Demo ticks and Level 2 DOM depth."""

    def __init__(
        self,
        *,
        config: CTraderDemoConfig | None = None,
        config_file: str | Path | None = None,
    ) -> None:
        self._config = config if config is not None else load_ctrader_config(config_file)
        self._lock = threading.Lock()
        # canonical_key -> (bid, ask, updated_ts)
        self._spots: dict[str, tuple[float, float, float]] = {}
        # canonical_key -> ({quote_id: (price, volume)}, {quote_id: (price, volume)})
        self._depth: dict[str, tuple[dict[int, tuple[float, float]], dict[int, tuple[float, float]]]] = {}
        self._started = False
        self._client: Any = None

    def is_configured(self) -> bool:
        return self._config is not None and self._config.is_valid

    def record_spot(self, canonical_key: str, *, bid: float, ask: float, ts: float | None = None) -> None:
        if canonical_key not in CTRADER_TARGET_SYMBOLS or bid <= 0 or ask < bid:
            return
        now_ts = time.time() if ts is None else ts
        with self._lock:
            self._spots[canonical_key] = (bid, ask, now_ts)

    def record_depth_update(
        self,
        canonical_key: str,
        *,
        new_bids: list[tuple[int, float, float]] = (),  # type: ignore[assignment]
        new_asks: list[tuple[int, float, float]] = (),  # type: ignore[assignment]
        deleted_ids: list[int] = (),  # type: ignore[assignment]
        ts: float | None = None,
    ) -> None:
        if canonical_key not in CTRADER_TARGET_SYMBOLS:
            return
        now_ts = time.time() if ts is None else ts
        with self._lock:
            bids_map, asks_map = self._depth.setdefault(canonical_key, ({}, {}))
            for qid in deleted_ids:
                bids_map.pop(qid, None)
                asks_map.pop(qid, None)
            for qid, price, volume in new_bids:
                if price > 0 and volume >= 0:
                    bids_map[qid] = (price, volume)
            for qid, price, volume in new_asks:
                if price > 0 and volume >= 0:
                    asks_map[qid] = (price, volume)
            if bids_map and asks_map:
                best_bid = max(p for p, _ in bids_map.values())
                best_ask = min(p for p, _ in asks_map.values())
                if best_bid > 0 and best_ask >= best_bid:
                    self._spots[canonical_key] = (best_bid, best_ask, now_ts)

    def start(self) -> None:
        if not self.is_configured():
            return
        with self._lock:
            if self._started:
                return
            self._started = True
        try:
            import ctrader_open_api  # noqa: F401
        except ImportError:
            logger.debug("ctrader_open_api package not installed; cTrader feed disabled")
            return
        thread = threading.Thread(
            target=self._run_ctrader_loop,
            name="ctrader-open-api-feed",
            daemon=True,
        )
        thread.start()

    def close(self) -> None:
        client = self._client
        if client is not None:
            try:
                client.stopService()
            except Exception:
                pass

    def _run_ctrader_loop(self) -> None:
        cfg = self._config
        if cfg is None:
            return
        try:
            from ctrader_open_api import Client, Protobuf, TcpProtocol
            from ctrader_open_api.messages import OpenApiMessages_pb2 as msg_pb
            from twisted.internet import reactor

            id_to_key: dict[int, str] = {}
            client = Client(cfg.host, cfg.port, TcpProtocol)
            self._client = client

            def _on_msg(_cli: Any, message: Any) -> None:
                resp = Protobuf.extract(message)
                cls_name = type(resp).__name__
                if cls_name == "ProtoOASymbolsListRes":
                    alias_map: dict[str, str] = {}
                    for ckey, (aliases, _, _, _) in CTRADER_TARGET_SYMBOLS.items():
                        for al in aliases:
                            alias_map[al.upper()] = ckey
                    sub_ids: list[int] = []
                    for sym in getattr(resp, "symbol", ()):
                        name = str(getattr(sym, "symbolName", "")).upper().split(".", maxsplit=1)[0]
                        ckey = alias_map.get(name)
                        if ckey and ckey not in id_to_key.values():
                            sid = int(sym.symbolId)
                            id_to_key[sid] = ckey
                            sub_ids.append(sid)
                    if sub_ids:
                        s_req = msg_pb.ProtoOASubscribeSpotsReq()
                        s_req.ctidTraderAccountId = cfg.account_id
                        s_req.symbolId.extend(sub_ids)
                        client.send(s_req)
                        d_req = msg_pb.ProtoOASubscribeDepthQuotesReq()
                        d_req.ctidTraderAccountId = cfg.account_id
                        d_req.symbolId.extend(sub_ids)
                        client.send(d_req)
                elif cls_name == "ProtoOASpotEvent":
                    ckey = id_to_key.get(int(getattr(resp, "symbolId", 0)))
                    if ckey and getattr(resp, "bid", 0) and getattr(resp, "ask", 0):
                        # cTrader spot prices are scaled by 1e5
                        self.record_spot(ckey, bid=resp.bid / 100_000.0, ask=resp.ask / 100_000.0)
                elif cls_name == "ProtoOADepthEvent":
                    ckey = id_to_key.get(int(getattr(resp, "symbolId", 0)))
                    if ckey:
                        nb: list[tuple[int, float, float]] = []
                        na: list[tuple[int, float, float]] = []
                        for q in getattr(resp, "newQuotes", ()):
                            qid = int(getattr(q, "id", 0))
                            qsize = float(getattr(q, "size", 0) or 0) / 100.0
                            qbid = float(getattr(q, "bid", 0) or 0)
                            qask = float(getattr(q, "ask", 0) or 0)
                            if qbid > 0 and qsize >= 0:
                                nb.append((qid, qbid / 100_000.0, qsize))
                            elif qask > 0 and qsize >= 0:
                                na.append((qid, qask / 100_000.0, qsize))
                        self.record_depth_update(
                            ckey,
                            new_bids=nb,
                            new_asks=na,
                            deleted_ids=[int(x) for x in getattr(resp, "deletedQuotes", ())],
                        )

            def _on_connected(_cli: Any) -> None:
                app_req = msg_pb.ProtoOAApplicationAuthReq()
                app_req.clientId = cfg.client_id
                app_req.clientSecret = cfg.client_secret
                d = client.send(app_req)

                def _after_app(_res: Any) -> None:
                    acc_req = msg_pb.ProtoOAAccountAuthReq()
                    acc_req.ctidTraderAccountId = cfg.account_id
                    acc_req.accessToken = cfg.access_token
                    d2 = client.send(acc_req)

                    def _after_acc(_res2: Any) -> None:
                        lst = msg_pb.ProtoOASymbolsListReq()
                        lst.ctidTraderAccountId = cfg.account_id
                        client.send(lst)

                    d2.addCallback(_after_acc)

                d.addCallback(_after_app)

            client.setConnectedCallback(_on_connected)
            client.setMessageReceivedCallback(_on_msg)
            client.startService()
            if not reactor.running:
                reactor.run(installSignalHandlers=False)
        except Exception as exc:
            logger.debug("cTrader Open API loop exited: %s", exc)

    def fetch_quotes(self, *, now_epoch: float | None = None) -> tuple[ExternalVenueQuote, ...]:
        if not self.is_configured():
            return ()
        self.start()
        now_ts = time.time() if now_epoch is None else now_epoch
        stale_before = now_ts - 600.0
        results: list[ExternalVenueQuote] = []

        with self._lock:
            for ckey, (_aliases, asset_group, label_ru, local_tickers) in CTRADER_TARGET_SYMBOLS.items():
                spot = self._spots.get(ckey)
                if spot is None:
                    continue
                bid, ask, updated_ts = spot
                if updated_ts < stale_before or bid <= 0 or ask < bid:
                    continue
                bids_map, asks_map = self._depth.get(ckey, ({}, {}))
                ob = _build_l2_summary(bids_map, asks_map, spot_bid=bid, spot_ask=ask)
                mid = (bid + ask) * 0.5
                results.append(
                    ExternalVenueQuote(
                        venue="CTRADER",
                        symbol=ckey,
                        asset_group=asset_group,
                        local_tickers=local_tickers,
                        label_ru=label_ru,
                        price=mid,
                        orderbook=ob,
                        update_mode="live_l2",
                        captured_at=datetime.fromtimestamp(updated_ts, tz=UTC).isoformat(),
                    )
                )
        return tuple(results)
