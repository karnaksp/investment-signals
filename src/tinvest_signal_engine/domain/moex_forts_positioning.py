"""Pure domain models, resolution, and Russian HTML formatters for MOEX FORTS positioning."""

from __future__ import annotations

import html
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
    ALPHA_LAB_SHADOW_SIGNAL_TYPES,
)
from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.signal_horizon import canonical_swing_root
from tinvest_signal_engine.domain.text_utils import (
    format_display_ticker,
    format_position_bar_html,
)

# Statistically validated (2y causal SWING & Alpha Lab 30-120m walk-forward) constants.
FORTS_ZSCORE_WINDOW_DAYS = 60
FORTS_JUR_NET_ZSCORE_THRESHOLD = 1.0
FORTS_INTRADAY_OPPOSED_NOTIONAL_MULT = 1.30


@dataclass(frozen=True, slots=True)
class FortsAssetSpec:
    """Mapping between a canonical Russian market instrument and its MOEX OpenOptionService assets."""

    canonical_key: str
    display_name_ru: str
    category: str  # "equity" | "index" | "commodity" | "fx"
    moex_assets: tuple[str, ...]
    aliases: tuple[str, ...]


RU_FORTS_POSITIONING_SPECS: tuple[FortsAssetSpec, ...] = (
    # RU equities (quarterly + perpetual where available)
    FortsAssetSpec("SBER", "Сбер", "equity", ("SBRF", "SBERF"), ("SBER", "SBERP", "SR", "SB", "SBRF", "SBERF")),
    FortsAssetSpec("GAZP", "Газпром", "equity", ("GAZR", "GAZPF"), ("GAZP", "GZ", "GA", "GAZR", "GAZPF")),
    FortsAssetSpec("VTBR", "ВТБ", "equity", ("VTBR",), ("VTBR", "VB")),
    FortsAssetSpec("YDEX", "Яндекс", "equity", ("YDEX",), ("YDEX", "YN")),
    FortsAssetSpec("T", "Т-Технологии", "equity", ("T",), ("T", "TCSG", "TI")),
    FortsAssetSpec("OZON", "Ozon", "equity", ("OZON",), ("OZON", "OZ")),
    FortsAssetSpec("GMKN", "Норникель", "equity", ("GMKN",), ("GMKN", "GK")),
    FortsAssetSpec("LKOH", "Лукойл", "equity", ("LKOH",), ("LKOH", "LK")),
    FortsAssetSpec("ROSN", "Роснефть", "equity", ("ROSN",), ("ROSN", "RN")),
    FortsAssetSpec("TATN", "Татнефть", "equity", ("TATN",), ("TATN", "TATNP", "TT")),
    FortsAssetSpec("NVTK", "Новатэк", "equity", ("NOTKM", "NVTK"), ("NVTK", "NV", "NOTKM")),
    FortsAssetSpec("PLZL", "Полюс", "equity", ("PLZLM", "PLZL"), ("PLZL", "PX", "PLZLM")),
    FortsAssetSpec("CHMF", "Северсталь", "equity", ("CHMFM", "CHMF"), ("CHMF", "CK", "CHMFM")),
    FortsAssetSpec("NLMK", "НЛМК", "equity", ("NLMK",), ("NLMK", "NM")),
    FortsAssetSpec("MAGN", "ММК", "equity", ("MAGN",), ("MAGN", "MG")),
    FortsAssetSpec("MGNT", "Магнит", "equity", ("MGNT",), ("MGNT", "MN")),
    FortsAssetSpec("MOEX", "Мосбиржа", "equity", ("MOEX",), ("MOEX", "ME")),
    FortsAssetSpec("ALRS", "Алроса", "equity", ("ALRS",), ("ALRS", "AL")),
    FortsAssetSpec("MTLR", "Мечел", "equity", ("MTLR",), ("MTLR", "MTLRP", "MC")),
    FortsAssetSpec("AFLT", "Аэрофлот", "equity", ("AFLT",), ("AFLT", "AF")),
    FortsAssetSpec("AFKS", "АФК Система", "equity", ("AFKS",), ("AFKS", "AK")),
    FortsAssetSpec("PHOR", "ФосАгро", "equity", ("PHOR",), ("PHOR", "PH")),
    FortsAssetSpec("FLOT", "Совкомфлот", "equity", ("FLOT",), ("FLOT", "FL")),
    FortsAssetSpec("POSI", "Позитив", "equity", ("POSI",), ("POSI", "PS")),
    FortsAssetSpec("RTKM", "Ростелеком", "equity", ("RTKM", "RTKMP"), ("RTKM", "RTKMP", "RT", "RQ")),
    FortsAssetSpec("TRNFP", "Транснефть", "equity", ("TRNF",), ("TRNFP", "TRNF", "TN")),
    FortsAssetSpec("VKCO", "VK", "equity", ("VKCO",), ("VKCO", "VK")),
    FortsAssetSpec("X5", "X5", "equity", ("X5",), ("X5", "FIVE")),
    FortsAssetSpec("HEAD", "HeadHunter", "equity", ("HEAD",), ("HEAD", "HD")),
    # Indices
    FortsAssetSpec("MIX", "Индекс МосБиржи", "index", ("MIX", "IMOEX"), ("MIX", "MX", "IM", "IMOEX", "IMOEXF")),
    FortsAssetSpec("RTS", "Индекс РТС", "index", ("RTS",), ("RTS", "RI")),
    # Commodities
    FortsAssetSpec("GOLD", "Золото", "commodity", ("GOLD",), ("GOLD", "GD", "GL", "GLDRUB_TOM")),
    FortsAssetSpec("SILV", "Серебро", "commodity", ("SILV",), ("SILV", "SV")),
    FortsAssetSpec("PLT", "Платина", "commodity", ("PLT",), ("PLT", "PT")),
    FortsAssetSpec("PLD", "Палладий", "commodity", ("PLD",), ("PLD", "PD")),
    FortsAssetSpec("BR", "Нефть Brent", "commodity", ("BR", "BRM"), ("BR", "BM", "BRM")),
    FortsAssetSpec("NG", "Газ Henry Hub", "commodity", ("NG",), ("NG",)),
    # FX
    FortsAssetSpec("Si", "USD/RUB", "fx", ("Si", "USDRUBF"), ("SI", "USDRUBF", "USDRUBTOM")),
    FortsAssetSpec("CR", "CNY/RUB", "fx", ("CNY", "CNYRUBF"), ("CR", "CNY", "CNYRUBF", "CNYRUBTOM")),
    FortsAssetSpec("Eu", "EUR/RUB", "fx", ("Eu", "EURRUBF"), ("EU", "EURRUBF", "EURRUBTOM")),
)

_SPEC_BY_CANONICAL: dict[str, FortsAssetSpec] = {
    s.canonical_key.upper(): s for s in RU_FORTS_POSITIONING_SPECS
}
_SPEC_BY_ALIAS: dict[str, FortsAssetSpec] = {}
for _spec in RU_FORTS_POSITIONING_SPECS:
    _SPEC_BY_ALIAS[_spec.canonical_key.upper()] = _spec
    for _al in _spec.aliases:
        _SPEC_BY_ALIAS[_al.upper()] = _spec


@dataclass(frozen=True, slots=True)
class FortsAssetPosition:
    """Aggregated EOD MOEX FORTS positioning (individuals vs juridical entities)."""

    canonical_key: str
    display_name_ru: str
    category: str
    source_assets: tuple[str, ...]
    trade_date: str  # YYYY-MM-DD
    fiz_long: int
    fiz_short: int
    jur_long: int
    jur_short: int
    total_oi: int
    delta_fiz_long: int = 0
    delta_fiz_short: int = 0
    delta_jur_long: int = 0
    delta_jur_short: int = 0
    fiz_long_num: int = 0
    fiz_short_num: int = 0
    jur_long_num: int = 0
    jur_short_num: int = 0

    @property
    def retail_long_pct(self) -> float:
        denom = self.fiz_long + self.fiz_short
        return (self.fiz_long / denom * 100.0) if denom > 0 else 0.0

    @property
    def juridical_long_pct(self) -> float:
        denom = self.jur_long + self.jur_short
        return (self.jur_long / denom * 100.0) if denom > 0 else 0.0

    @property
    def juridical_net(self) -> int:
        return self.jur_long - self.jur_short

    @property
    def fiz_net(self) -> int:
        return self.fiz_long - self.fiz_short

    @property
    def delta_jur_net(self) -> int:
        return self.delta_jur_long - self.delta_jur_short

    @property
    def source_label(self) -> str:
        return "+".join(self.source_assets) if self.source_assets else self.canonical_key

    @property
    def is_notable_crowding(self) -> bool:
        if self.total_oi < 5_000:
            return False
        rl = self.retail_long_pct
        if rl >= 65.0 or rl <= 35.0:
            return True
        return abs(self.delta_jur_net) >= max(500, int(self.total_oi * 0.03))

    def to_dict(self) -> dict[str, object]:
        return {
            "canonical_key": self.canonical_key,
            "display_name_ru": self.display_name_ru,
            "category": self.category,
            "source_assets": list(self.source_assets),
            "trade_date": self.trade_date,
            "fiz_long": self.fiz_long,
            "fiz_short": self.fiz_short,
            "jur_long": self.jur_long,
            "jur_short": self.jur_short,
            "total_oi": self.total_oi,
            "delta_fiz_long": self.delta_fiz_long,
            "delta_fiz_short": self.delta_fiz_short,
            "delta_jur_long": self.delta_jur_long,
            "delta_jur_short": self.delta_jur_short,
            "fiz_long_num": self.fiz_long_num,
            "fiz_short_num": self.fiz_short_num,
            "jur_long_num": self.jur_long_num,
            "jur_short_num": self.jur_short_num,
            "retail_long_pct": round(self.retail_long_pct, 2),
            "fiz_long_pct": round(self.retail_long_pct, 2),
            "juridical_net": self.juridical_net,
            "yur_net": self.juridical_net,
            "delta_jur_net": self.delta_jur_net,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> FortsAssetPosition:
        raw_sources = data.get("source_assets") or ()
        sources = tuple(str(x).strip() for x in raw_sources if str(x).strip())  # type: ignore[union-attr]
        return cls(
            canonical_key=str(data.get("canonical_key") or ""),
            display_name_ru=str(data.get("display_name_ru") or ""),
            category=str(data.get("category") or "equity"),
            source_assets=sources,
            trade_date=str(data.get("trade_date") or ""),
            fiz_long=int(data.get("fiz_long") or 0),  # type: ignore[arg-type]
            fiz_short=int(data.get("fiz_short") or 0),  # type: ignore[arg-type]
            jur_long=int(data.get("jur_long") or 0),  # type: ignore[arg-type]
            jur_short=int(data.get("jur_short") or 0),  # type: ignore[arg-type]
            total_oi=int(data.get("total_oi") or 0),  # type: ignore[arg-type]
            delta_fiz_long=int(data.get("delta_fiz_long") or 0),  # type: ignore[arg-type]
            delta_fiz_short=int(data.get("delta_fiz_short") or 0),  # type: ignore[arg-type]
            delta_jur_long=int(data.get("delta_jur_long") or 0),  # type: ignore[arg-type]
            delta_jur_short=int(data.get("delta_jur_short") or 0),  # type: ignore[arg-type]
            fiz_long_num=int(data.get("fiz_long_num") or 0),  # type: ignore[arg-type]
            fiz_short_num=int(data.get("fiz_short_num") or 0),  # type: ignore[arg-type]
            jur_long_num=int(data.get("jur_long_num") or 0),  # type: ignore[arg-type]
            jur_short_num=int(data.get("jur_short_num") or 0),  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class FortsPositioningZScores:
    """Strictly causal rolling baseline & z-scores relative to each asset's own history."""

    canonical_key: str
    trade_date: str
    window_days: int
    n_history: int
    juridical_net_mean: float
    juridical_net_std: float
    juridical_net_zscore: float | None
    retail_long_pct_zscore: float | None = None
    delta_jur_net_zscore: float | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "canonical_key": self.canonical_key,
            "trade_date": self.trade_date,
            "window_days": self.window_days,
            "n_history": self.n_history,
            "juridical_net_mean": round(self.juridical_net_mean, 2),
            "juridical_net_std": round(self.juridical_net_std, 2),
            "juridical_net_zscore": (
                round(self.juridical_net_zscore, 4)
                if self.juridical_net_zscore is not None
                else None
            ),
            "retail_long_pct_zscore": (
                round(self.retail_long_pct_zscore, 4)
                if self.retail_long_pct_zscore is not None
                else None
            ),
            "delta_jur_net_zscore": (
                round(self.delta_jur_net_zscore, 4)
                if self.delta_jur_net_zscore is not None
                else None
            ),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> FortsPositioningZScores:
        def _opt_float(key: str) -> float | None:
            raw = data.get(key)
            if raw is None or raw == "":
                return None
            try:
                val = float(raw)  # type: ignore[arg-type]
            except (TypeError, ValueError):
                return None
            return val if math.isfinite(val) else None

        return cls(
            canonical_key=str(data.get("canonical_key") or ""),
            trade_date=str(data.get("trade_date") or ""),
            window_days=int(data.get("window_days") or FORTS_ZSCORE_WINDOW_DAYS),  # type: ignore[arg-type]
            n_history=int(data.get("n_history") or 0),  # type: ignore[arg-type]
            juridical_net_mean=float(data.get("juridical_net_mean") or 0.0),  # type: ignore[arg-type]
            juridical_net_std=float(data.get("juridical_net_std") or 0.0),  # type: ignore[arg-type]
            juridical_net_zscore=_opt_float("juridical_net_zscore"),
            retail_long_pct_zscore=_opt_float("retail_long_pct_zscore"),
            delta_jur_net_zscore=_opt_float("delta_jur_net_zscore"),
        )


def _causal_mean_std_z(prior: Sequence[float], current: float) -> tuple[float, float, float | None]:
    if not prior:
        return 0.0, 0.0, None
    mean = sum(prior) / len(prior)
    var = sum((x - mean) ** 2 for x in prior) / len(prior)
    std = math.sqrt(var)
    if std <= 1e-9:
        return mean, std, None
    return mean, std, (current - mean) / std


def compute_rolling_positioning_zscores(
    canonical_key: str,
    history: Sequence[tuple[str, int, float, int]],
    *,
    window: int = FORTS_ZSCORE_WINDOW_DAYS,
) -> FortsPositioningZScores | None:
    """Compute strictly causal rolling z-scores for the latest row using ONLY prior ``window`` sessions.

    Each element of ``history`` is ``(trade_date_iso, juridical_net, retail_long_pct, delta_jur_net)``.
    """
    if window <= 1 or len(history) < window + 1:
        return None
    ordered = sorted(history, key=lambda r: r[0])
    prior = ordered[-(window + 1) : -1]
    latest_date, latest_jn, latest_rl, latest_djn = ordered[-1]
    jn_mean, jn_std, jn_z = _causal_mean_std_z([float(r[1]) for r in prior], float(latest_jn))
    _, _, rl_z = _causal_mean_std_z([float(r[2]) for r in prior], float(latest_rl))
    _, _, djn_z = _causal_mean_std_z([float(r[3]) for r in prior], float(latest_djn))
    return FortsPositioningZScores(
        canonical_key=canonical_key,
        trade_date=latest_date,
        window_days=window,
        n_history=len(ordered),
        juridical_net_mean=jn_mean,
        juridical_net_std=jn_std,
        juridical_net_zscore=jn_z,
        retail_long_pct_zscore=rl_z,
        delta_jur_net_zscore=djn_z,
    )


def _direction_sign(direction: str) -> int:
    d_norm = str(direction or "").strip().lower()
    if d_norm in {"long", "buy", "up"}:
        return 1
    if d_norm in {"short", "sell", "down"}:
        return -1
    return 0


def evaluate_swing_positioning_adjustment(
    z_scores: FortsPositioningZScores | None,
    direction: str,
    *,
    threshold: float = FORTS_JUR_NET_ZSCORE_THRESHOLD,
) -> tuple[int, bool, str]:
    """Return ``(confluence_delta, positioning_aligned, reason_ru)`` from 60d juridical_net Z-score.

    Calibrated on 2y zero-look-ahead SWING audit (t-1 join):
    - ``Z_60 * dir >= +1.0``: ``+1`` (positioning_aligned=True)
    - ``Z_60 * dir <= -1.0``: ``-1`` (soft penalty against institutional positioning)
    """
    if z_scores is None or z_scores.juridical_net_zscore is None:
        return 0, False, ""
    sgn = _direction_sign(direction)
    if sgn == 0:
        return 0, False, ""
    z_val = z_scores.juridical_net_zscore
    aligned_z = z_val * sgn
    if aligned_z >= threshold:
        return 1, True, f"Позиция юрлиц MOEX по направлению (Z₆₀ юр. нетто {signed_float(z_val, 2)})"
    if aligned_z <= -threshold:
        return -1, False, f"Против 60д позиции юрлиц MOEX (Z₆₀ юр. нетто {signed_float(z_val, 2)})"
    return 0, False, ""


def is_positioning_dampener_eligible_signal(signal_type: str) -> bool:
    """Restrict soft 1.30x notional dampening to the 30-120m alpha-lab cohort validated in H1/H2."""
    st = (signal_type or "").strip()
    return st in ALPHA_LAB_SHADOW_SIGNAL_TYPES


def evaluate_intraday_positioning_multiplier(
    z_scores: FortsPositioningZScores | None,
    direction: str,
    *,
    signal_type: str = "",
    threshold: float = FORTS_JUR_NET_ZSCORE_THRESHOLD,
    opposed_mult: float = FORTS_INTRADAY_OPPOSED_NOTIONAL_MULT,
) -> tuple[float, str]:
    """Return ``(notional_multiplier, note_ru)`` for opposed 60d juridical positioning.

    Applies ONLY to validated alpha-lab 30-120m strategies; core 5-15m detectors stay badge-only.
    """
    if not is_positioning_dampener_eligible_signal(signal_type):
        return 1.0, ""
    if z_scores is None or z_scores.juridical_net_zscore is None:
        return 1.0, ""
    sgn = _direction_sign(direction)
    if sgn == 0:
        return 1.0, ""
    z_val = z_scores.juridical_net_zscore
    if (z_val * sgn) <= -threshold:
        return (
            opposed_mult,
            f"против 60д позиции юрлиц (Z₆₀ {signed_float(z_val, 2)})",
        )
    return 1.0, ""


@dataclass(frozen=True, slots=True)
class FortsPositioningSnapshot:
    """Full daily snapshot of MOEX FORTS positioning across RU stocks, indices, commodities & FX."""

    trade_date: str
    updated_at: datetime
    items: tuple[FortsAssetPosition, ...]
    stats_60d: tuple[FortsPositioningZScores, ...] = ()


def format_compact_contracts(value: int, *, signed: bool = True) -> str:
    """Format contract counts compactly (e.g. +129.4k, -4.2k, 850)."""
    sign = ("+" if value > 0 else ("-" if value < 0 else "")) if signed else ("-" if value < 0 else "")
    av = abs(int(value))
    if av >= 1_000_000:
        return f"{sign}{av / 1_000_000:.2f}M"
    if av >= 1_000:
        return f"{sign}{av / 1_000:.1f}k"
    return f"{sign}{av}"


def build_redis_positioning_payload(snapshot: FortsPositioningSnapshot) -> dict[str, object]:
    """Build Redis JSON dict compatible with existing swing _load_positioning_map plus full _meta."""
    meta: dict[str, object] = {
        "trade_date": snapshot.trade_date,
        "updated_at": snapshot.updated_at.astimezone(UTC).isoformat(),
        "items": [item.to_dict() for item in snapshot.items],
    }
    if snapshot.stats_60d:
        meta["stats_60d"] = {s.canonical_key.upper(): s.to_dict() for s in snapshot.stats_60d}
    payload: dict[str, object] = {"_meta": meta}
    for item in snapshot.items:
        entry = item.to_dict()
        payload[item.canonical_key.upper()] = entry
        spec = _SPEC_BY_CANONICAL.get(item.canonical_key.upper())
        if spec is not None:
            for alias in spec.aliases:
                payload[alias.upper()] = entry
        for src in item.source_assets:
            payload[src.upper()] = entry
    return payload


def parse_redis_positioning_payload(raw_dict: Mapping[str, object] | None) -> FortsPositioningSnapshot | None:
    """Parse ``forts:positioning:latest`` Redis JSON dict back into a typed snapshot."""
    if not isinstance(raw_dict, Mapping):
        return None
    meta = raw_dict.get("_meta")
    if not isinstance(meta, Mapping):
        return None
    raw_items = meta.get("items")
    if not isinstance(raw_items, list):
        return None
    items = tuple(
        FortsAssetPosition.from_dict(x)
        for x in raw_items
        if isinstance(x, Mapping) and x.get("canonical_key")
    )
    if not items:
        return None
    stats_list: list[FortsPositioningZScores] = []
    raw_stats = meta.get("stats_60d")
    if isinstance(raw_stats, Mapping):
        for val in raw_stats.values():
            if isinstance(val, Mapping) and val.get("canonical_key"):
                stats_list.append(FortsPositioningZScores.from_dict(val))
    updated_raw = str(meta.get("updated_at") or "")
    try:
        updated_dt = datetime.fromisoformat(updated_raw) if updated_raw else datetime.now(tz=UTC)
    except ValueError:
        updated_dt = datetime.now(tz=UTC)
    if updated_dt.tzinfo is None:
        updated_dt = updated_dt.replace(tzinfo=UTC)
    return FortsPositioningSnapshot(
        trade_date=str(meta.get("trade_date") or items[0].trade_date),
        updated_at=updated_dt,
        items=items,
        stats_60d=tuple(stats_list),
    )


def resolve_positioning_zscores_for_ticker(
    snapshot: FortsPositioningSnapshot | None,
    ticker: str,
) -> FortsPositioningZScores | None:
    """Resolve 60d causal positioning Z-scores for a spot equity, future, perpetual, or root."""
    if snapshot is None or not snapshot.stats_60d or not ticker:
        return None
    pos = resolve_positioning_for_ticker(snapshot, ticker)
    if pos is None:
        return None
    ck = pos.canonical_key.upper()
    for s in snapshot.stats_60d:
        if s.canonical_key.upper() == ck:
            return s
    return None


def resolve_positioning_for_ticker(
    snapshot: FortsPositioningSnapshot | None,
    ticker: str,
) -> FortsAssetPosition | None:
    """Resolve MOEX FORTS positioning for a spot equity, quarterly future, perpetual, or root."""
    if snapshot is None or not ticker:
        return None
    by_key = {item.canonical_key.upper(): item for item in snapshot.items}
    clean = str(ticker).strip().upper().split("_", maxsplit=1)[0]
    if clean in by_key:
        return by_key[clean]
    spec = _SPEC_BY_ALIAS.get(clean)
    if spec is not None and spec.canonical_key.upper() in by_key:
        return by_key[spec.canonical_key.upper()]
    root = canonical_swing_root(clean)
    if root in by_key:
        return by_key[root]
    spec_r = _SPEC_BY_ALIAS.get(root)
    if spec_r is not None and spec_r.canonical_key.upper() in by_key:
        return by_key[spec_r.canonical_key.upper()]
    return None


def _proxy_tag(pos: FortsAssetPosition, requested_ticker: str) -> str:
    clean = str(requested_ticker or "").strip().upper().split("_", maxsplit=1)[0]
    src = pos.source_label
    if clean and clean not in {a.upper() for a in pos.source_assets} and pos.category == "equity":
        return f"фьюч {src}"
    return src


def format_positioning_badge_ru(
    pos: FortsAssetPosition,
    *,
    signal_direction: str = "",
    requested_ticker: str = "",
    z_scores: FortsPositioningZScores | None = None,
) -> str:
    """Concise Russian badge attached to intraday/SWING alerts when crowding or Z₆₀ shift is notable."""
    has_z_signal = (
        z_scores is not None
        and z_scores.juridical_net_zscore is not None
        and abs(z_scores.juridical_net_zscore) >= FORTS_JUR_NET_ZSCORE_THRESHOLD
    )
    if not pos.is_notable_crowding and not has_z_signal:
        return ""
    jur_dir = "лонг" if pos.juridical_net > 0 else ("шорт" if pos.juridical_net < 0 else "нейтр.")
    jur_str = f"юр нетто {jur_dir} {format_compact_contracts(pos.juridical_net)}"
    z_part = ""
    if z_scores is not None and z_scores.juridical_net_zscore is not None:
        z_part = f", Z₆₀ {signed_float(z_scores.juridical_net_zscore, 1)}"
    delta_str = f", Δюр {format_compact_contracts(pos.delta_jur_net)}" if pos.delta_jur_net != 0 else ""
    align = ""
    sgn = _direction_sign(signal_direction)
    if z_scores is not None and z_scores.juridical_net_zscore is not None and sgn != 0:
        az = z_scores.juridical_net_zscore * sgn
        abs_matches = (pos.juridical_net * sgn) > 0
        abs_opposed = (pos.juridical_net * sgn) < 0
        if az >= FORTS_JUR_NET_ZSCORE_THRESHOLD:
            if abs_opposed:
                align = (
                    " · юрлица сокращают шорт (Z₆₀)"
                    if sgn > 0
                    else " · юрлица сокращают лонг (Z₆₀)"
                )
            else:
                align = " · по юрлицам (Z₆₀)"
        elif az <= -FORTS_JUR_NET_ZSCORE_THRESHOLD:
            if abs_matches:
                align = (
                    " · ⚠️ юрлица сокращают лонг (Z₆₀)"
                    if sgn > 0
                    else " · ⚠️ юрлица сокращают шорт (Z₆₀)"
                )
            else:
                align = " · ⚠️ против юрлиц (Z₆₀)"
    else:
        d_norm = str(signal_direction or "").strip().lower()
        if d_norm in {"long", "buy"} and pos.juridical_net > 0 and pos.retail_long_pct <= 45.0:
            align = " · по юрлицам"
        elif d_norm in {"short", "sell"} and pos.juridical_net < 0 and pos.retail_long_pct >= 55.0:
            align = " · по юрлицам"
        elif d_norm in {"long", "buy"} and pos.retail_long_pct >= 75.0:
            align = " · против перевеса толпы"
        elif d_norm in {"short", "sell"} and pos.retail_long_pct <= 25.0:
            align = " · против перевеса толпы"
    src_lbl = _proxy_tag(pos, requested_ticker)
    return (
        f"👥 MOEX ({src_lbl}): физ {pos.retail_long_pct:.0f}% лонг · "
        f"{jur_str}{z_part}{delta_str}{align}"
    )


def format_positioning_snap_line_ru(
    pos: FortsAssetPosition,
    *,
    requested_ticker: str = "",
) -> str:
    """Compact 1-line summary for /snap <TICKER> (always shown when asset has FORTS positioning)."""
    src_lbl = _proxy_tag(pos, requested_ticker)
    jur_side = "лонг" if pos.juridical_net > 0 else ("шорт" if pos.juridical_net < 0 else "нейтр.")
    delta_part = f" (Δюр {format_compact_contracts(pos.delta_jur_net)})" if pos.delta_jur_net != 0 else ""
    return (
        f"MOEX {src_lbl} ({pos.trade_date}): "
        f"физ {pos.retail_long_pct:.0f}% Л / {100.0 - pos.retail_long_pct:.0f}% Ш · "
        f"юр {jur_side} {format_compact_contracts(pos.juridical_net)}{delta_part}"
    )


def format_oi_overview_html(snapshot: FortsPositioningSnapshot) -> str:
    """Compact caption HTML summarizing top retail crowding across RU equities, indices & commodities."""
    liquid = [i for i in snapshot.items if i.total_oi >= 5_000]
    by_long = sorted(liquid, key=lambda x: x.retail_long_pct, reverse=True)
    by_short = sorted(liquid, key=lambda x: x.retail_long_pct)

    lines = [
        f"<b>📊 Позиции MOEX FORTS · {html.escape(snapshot.trade_date)}</b>",
        f"Охвачено инструментов: <code>{len(snapshot.items)}</code> (акции РФ + вечные, индексы, сырьё, валюта)",
        "",
    ]
    if by_long:
        top_l = ", ".join(f"{html.escape(x.canonical_key)} {x.retail_long_pct:.0f}%" for x in by_long[:4])
        lines.append(f"• <b>Макс. лонг физиков:</b> {top_l}")
    if by_short:
        top_s = ", ".join(f"{html.escape(x.canonical_key)} {100.0 - x.retail_long_pct:.0f}%" for x in by_short[:4])
        lines.append(f"• <b>Макс. шорт физиков:</b> {top_s}")
    lines.extend(("", "• Детали по бумаге: <code>/oi SBER</code> · <code>/oi VTBR</code> · <code>/oi MIX</code>"))
    return "\n".join(lines)


def format_oi_ticker_html(
    pos: FortsAssetPosition,
    *,
    requested_ticker: str = "",
    z_scores: FortsPositioningZScores | None = None,
) -> str:
    """Detailed Russian HTML card for /oi <TICKER>."""
    req = html.escape(format_display_ticker(requested_ticker or pos.canonical_key))
    name_esc = html.escape(pos.display_name_ru)
    src_esc = html.escape(pos.source_label)
    proxy_note = (
        f"\n<i>Для спот-акции {req} показан прокси по фьючерсам MOEX ({src_esc}).</i>"
        if pos.category == "equity"
        and requested_ticker
        and requested_ticker.strip().upper().split("_", maxsplit=1)[0] not in {a.upper() for a in pos.source_assets}
        else ""
    )
    jur_dir = "ЛОНГ" if pos.juridical_net > 0 else ("ШОРТ" if pos.juridical_net < 0 else "БАЛАНС")
    fiz_bar = format_position_bar_html(pos.fiz_long, pos.fiz_short, width=10)
    jur_bar = format_position_bar_html(pos.jur_long, pos.jur_short, width=10)
    lines = [
        f"<b>👥 Позиции MOEX · {req} ({name_esc})</b> · <code>{html.escape(pos.trade_date)}</code>"
        f"{proxy_note}",
        f"Контракты: <code>{src_esc}</code> · ОИ: <b>{format_compact_contracts(pos.total_oi, signed=False)}</b>",
        "",
        f"<b>Физлица</b>\n{fiz_bar}",
        (
            f"   Л <code>{format_compact_contracts(pos.fiz_long, signed=False)}</code> "
            f"({format_compact_contracts(pos.delta_fiz_long)}) · "
            f"Ш <code>{format_compact_contracts(pos.fiz_short, signed=False)}</code> "
            f"({format_compact_contracts(pos.delta_fiz_short)}) · "
            f"доля лонга <b>{pos.retail_long_pct:.1f}%</b>"
        ),
        f"<b>Юрлица</b>\n{jur_bar}",
        (
            f"   Л <code>{format_compact_contracts(pos.jur_long, signed=False)}</code> "
            f"({format_compact_contracts(pos.delta_jur_long)}) · "
            f"Ш <code>{format_compact_contracts(pos.jur_short, signed=False)}</code> "
            f"({format_compact_contracts(pos.delta_jur_short)}) · "
            f"нетто <b>{jur_dir} {format_compact_contracts(pos.juridical_net)}</b> "
            f"(Δ {format_compact_contracts(pos.delta_jur_net)})"
        ),
    ]
    lines.insert(lines.index(f"<b>Юрлица</b>\n{jur_bar}"), "")
    footer_lines: list[str] = []
    if pos.fiz_long_num or pos.fiz_short_num:
        footer_lines.append(
            f"• <b>Участники (физ/юр):</b> физ {pos.fiz_long_num} Л / {pos.fiz_short_num} Ш · "
            f"юр {pos.jur_long_num} Л / {pos.jur_short_num} Ш"
        )
    if z_scores is not None and z_scores.juridical_net_zscore is not None:
        footer_lines.append(
            f"• <b>Норма {z_scores.window_days}д (кэри-поправка):</b> "
            f"Z юр. нетто <b>{signed_float(z_scores.juridical_net_zscore, 2)}</b>"
            + (
                f" · Z физ. лонг {signed_float(z_scores.retail_long_pct_zscore, 2)}"
                if z_scores.retail_long_pct_zscore is not None
                else ""
            )
            + (
                f" · Z Δюр {signed_float(z_scores.delta_jur_net_zscore, 2)}"
                if z_scores.delta_jur_net_zscore is not None
                else ""
            )
        )
    if pos.retail_long_pct >= 70.0 and pos.juridical_net < 0:
        footer_lines.append("• <i>Сильный перекос толпы в лонг против шорта юрлиц.</i>")
    elif pos.retail_long_pct <= 30.0 and pos.juridical_net > 0:
        footer_lines.append("• <i>Сильный перекос толпы в шорт против лонга юрлиц.</i>")
    if footer_lines:
        lines.append("")
        lines.extend(footer_lines)
    return "\n".join(lines)


def covered_oi_tickers_hint(specs: Sequence[FortsAssetSpec] = RU_FORTS_POSITIONING_SPECS) -> str:
    return ", ".join(s.canonical_key for s in specs[:18]) + " и др."
