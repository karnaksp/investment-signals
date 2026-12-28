"""Pure domain logic for Swing Pattern Lab: shadow audit, promotion, live-drift guard, and alerts."""

from __future__ import annotations

import html
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.shadow_autonomous_lifecycle import (
    DetectorRecalibrationRecord,
    ShadowLifecycleTransition,
)
from tinvest_signal_engine.domain.signal_horizon import SWING_SIGNAL_LABELS_RU

SWING_LAB_CLASSES: tuple[str, ...] = ("TQBR", "SPBFUT", "SPBDMFUT", "TQOB", "TQCB")

# Promotion audit gates (units: % of price, net of fee 12 bps + carry 5.5 bps/day)
SWING_AUTO_PROMOTE_MIN_SAMPLES = 15
SWING_AUTO_PROMOTE_MIN_WIN_RATE_PCT = 52.0
SWING_AUTO_PROMOTE_MIN_AVG_NET_PCT = 0.25
SWING_AUTO_PROMOTE_MIN_PROFIT_FACTOR = 1.25
SWING_MAX_SINGLE_TICKER_SHARE = 0.50

# Auto-disable gates
SWING_AUTO_DISABLE_MIN_SAMPLES = 15
SWING_AUTO_DISABLE_MAX_AVG_NET_PCT = -0.25

# Real closed-outcome live-drift guard (hysteresis + recalibration grace)
SWING_LIVE_DEMOTE_MIN_CLOSED_N = 8
SWING_LIVE_DEMOTE_MAX_WIN_RATE_PCT = 40.0
SWING_LIVE_DEMOTE_MAX_AVG_NET_PCT = -0.50
SWING_RECALIBRATION_GRACE_DAYS = 7

_ACTIONABLE_TRANSITIONS = frozenset(
    {"PROMOTED_TO_LIVE", "DEMOTED_TO_SHADOW", "DISABLED_NEGATIVE"}
)


def _ensure_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def swing_lab_key(signal_type: str, class_code: str) -> str:
    """Build canonical per-class Swing Lab gate key: ``{signal_type}@{class_code}``."""
    return f"{(signal_type or '').strip()}@{(class_code or '').strip().upper()}"


def parse_swing_lab_key(key: str) -> tuple[str, str]:
    """Parse ``{signal_type}@{class_code}`` into ``(signal_type, class_code)``."""
    raw = (key or "").strip()
    if "@" not in raw:
        return raw, ""
    sig, cls = raw.rsplit("@", 1)
    return sig.strip(), cls.strip().upper()


@dataclass(frozen=True, slots=True)
class SwingShadowObservation:
    """Single historical or live-shadow swing observation (net of fee and carry)."""

    signal_type: str
    class_code: str
    ticker: str
    entry_date: str  # YYYY-MM-DD
    net_pct: float
    win: bool
    tp1_hit: bool
    source: str = "swing_baseline_backtest"


@dataclass(frozen=True, slots=True)
class SwingDetectorVerdict:
    """Aggregated audit verdict for one ``signal_type@class_code`` pair."""

    key: str
    signal_type: str
    class_code: str
    n: int
    win_rate_pct: float
    avg_net_pct: float
    profit_factor: float
    wf_h1_avg_pct: float
    wf_h2_avg_pct: float
    wf_stable: bool
    max_single_ticker_share: float
    gate_status: str  # AUTO_PROMOTED | DISABLE_NEGATIVE | SHADOW
    reason_ru: str

    def to_dict(self) -> dict[str, object]:
        return {
            "key": self.key,
            "signal_type": self.signal_type,
            "class_code": self.class_code,
            "n": self.n,
            "win_rate_pct": round(self.win_rate_pct, 2),
            "avg_net_pct": round(self.avg_net_pct, 3),
            "profit_factor": round(self.profit_factor, 2),
            "wf_h1_avg_pct": round(self.wf_h1_avg_pct, 3),
            "wf_h2_avg_pct": round(self.wf_h2_avg_pct, 3),
            "wf_stable": self.wf_stable,
            "max_single_ticker_share": round(self.max_single_ticker_share, 3),
            "gate_status": self.gate_status,
            "reason_ru": self.reason_ru,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> SwingDetectorVerdict:
        sig = str(data.get("signal_type") or "")
        cc = str(data.get("class_code") or "").upper()
        key = str(data.get("key") or swing_lab_key(sig, cc))
        if not sig or not cc:
            p_sig, p_cc = parse_swing_lab_key(key)
            sig = sig or p_sig
            cc = cc or p_cc
        return cls(
            key=key,
            signal_type=sig,
            class_code=cc,
            n=int(data.get("n") or 0),  # type: ignore[arg-type]
            win_rate_pct=float(data.get("win_rate_pct") or 0.0),  # type: ignore[arg-type]
            avg_net_pct=float(data.get("avg_net_pct") or 0.0),  # type: ignore[arg-type]
            profit_factor=float(data.get("profit_factor") or 0.0),  # type: ignore[arg-type]
            wf_h1_avg_pct=float(data.get("wf_h1_avg_pct") or 0.0),  # type: ignore[arg-type]
            wf_h2_avg_pct=float(data.get("wf_h2_avg_pct") or 0.0),  # type: ignore[arg-type]
            wf_stable=bool(data.get("wf_stable")),
            max_single_ticker_share=float(data.get("max_single_ticker_share") or 0.0),  # type: ignore[arg-type]
            gate_status=str(data.get("gate_status") or "SHADOW"),
            reason_ru=str(data.get("reason_ru") or ""),
        )


@dataclass(frozen=True, slots=True)
class SwingLivePerformance:
    """Rolling real-world closed-outcome performance of delivered SWING signals."""

    key: str
    n: int
    win_rate_pct: float
    avg_net_pct: float


@dataclass(frozen=True, slots=True)
class SwingCycleDecision:
    """Result of one autonomous Swing Lab lifecycle evaluation."""

    effective_modes: dict[str, str]
    transitions: tuple[ShadowLifecycleTransition, ...]
    manual_overrides_to_clear: tuple[str, ...]
    is_bootstrap: bool


def evaluate_swing_detector(
    key: str,
    observations: Sequence[SwingShadowObservation],
) -> SwingDetectorVerdict:
    """Evaluate chronological observations for one ``signal_type@class_code`` key."""
    signal_type, class_code = parse_swing_lab_key(key)
    deduped: dict[tuple[str, str], SwingShadowObservation] = {}
    for obs in observations:
        dk = (obs.ticker.upper(), obs.entry_date)
        prev = deduped.get(dk)
        # Prefer forward live-shadow observation over historical backtest on same ticker+date
        if prev is None or (prev.source != "swing_live_shadow" and obs.source == "swing_live_shadow"):
            deduped[dk] = obs

    ordered = sorted(deduped.values(), key=lambda o: (o.entry_date, o.ticker))
    n = len(ordered)
    if n == 0:
        return SwingDetectorVerdict(
            key=key,
            signal_type=signal_type,
            class_code=class_code,
            n=0,
            win_rate_pct=0.0,
            avg_net_pct=0.0,
            profit_factor=0.0,
            wf_h1_avg_pct=0.0,
            wf_h2_avg_pct=0.0,
            wf_stable=False,
            max_single_ticker_share=0.0,
            gate_status="SHADOW",
            reason_ru="Нет наблюдений",
        )

    nets = [float(o.net_pct) for o in ordered]
    wins = [x for x in nets if x > 0.0]
    losses = [abs(x) for x in nets if x < 0.0]
    win_rate = (len(wins) / n) * 100.0
    avg_net = sum(nets) / n
    pf = (sum(wins) / sum(losses)) if losses and sum(losses) > 0.0 else (9.99 if wins else 0.0)

    mid = n // 2
    h1 = nets[:mid]
    h2 = nets[mid:]
    wf_h1 = (sum(h1) / len(h1)) if h1 else 0.0
    wf_h2 = (sum(h2) / len(h2)) if h2 else 0.0
    wf_stable = len(h1) >= 5 and len(h2) >= 5 and wf_h1 > 0.0 and wf_h2 > 0.0

    pos_by_ticker: dict[str, float] = defaultdict(float)
    total_pos = 0.0
    for o in ordered:
        if o.net_pct > 0.0:
            pos_by_ticker[o.ticker.upper()] += float(o.net_pct)
            total_pos += float(o.net_pct)
    max_ticker_share = (max(pos_by_ticker.values()) / total_pos) if total_pos > 0.0 else 0.0

    if n >= SWING_AUTO_DISABLE_MIN_SAMPLES and avg_net <= SWING_AUTO_DISABLE_MAX_AVG_NET_PCT:
        gate = "DISABLE_NEGATIVE"
        reason = f"Отрицат. результат: n={n}, WR {win_rate:.0f}%, ср. {signed_float(avg_net, 2)}%"
    elif (
        n >= SWING_AUTO_PROMOTE_MIN_SAMPLES
        and win_rate >= SWING_AUTO_PROMOTE_MIN_WIN_RATE_PCT
        and avg_net >= SWING_AUTO_PROMOTE_MIN_AVG_NET_PCT
        and pf >= SWING_AUTO_PROMOTE_MIN_PROFIT_FACTOR
        and wf_stable
        and max_ticker_share <= SWING_MAX_SINGLE_TICKER_SHARE
    ):
        gate = "AUTO_PROMOTED"
        reason = (
            f"Прошёл аудит: n={n}, WR {win_rate:.0f}%, ср. {signed_float(avg_net, 2)}%, "
            f"PF {pf:.2f}, H1/H2 {signed_float(wf_h1, 2)}/{signed_float(wf_h2, 2)}%"
        )
    else:
        gaps: list[str] = []
        if n < SWING_AUTO_PROMOTE_MIN_SAMPLES:
            gaps.append(f"n={n}/{SWING_AUTO_PROMOTE_MIN_SAMPLES}")
        if win_rate < SWING_AUTO_PROMOTE_MIN_WIN_RATE_PCT:
            gaps.append(f"WR {win_rate:.0f}%<{SWING_AUTO_PROMOTE_MIN_WIN_RATE_PCT:.0f}%")
        if avg_net < SWING_AUTO_PROMOTE_MIN_AVG_NET_PCT:
            gaps.append(f"ср. {signed_float(avg_net, 2)}%<+{SWING_AUTO_PROMOTE_MIN_AVG_NET_PCT:.2f}%")
        if pf < SWING_AUTO_PROMOTE_MIN_PROFIT_FACTOR:
            gaps.append(f"PF {pf:.2f}<{SWING_AUTO_PROMOTE_MIN_PROFIT_FACTOR:.2f}")
        if not wf_stable:
            gaps.append(f"WF нестаб. ({signed_float(wf_h1, 2)}/{signed_float(wf_h2, 2)}%)")
        if max_ticker_share > SWING_MAX_SINGLE_TICKER_SHARE:
            gaps.append(f"концентр. тикера {max_ticker_share * 100:.0f}%")
        gate = "SHADOW"
        reason = "В наблюдении: " + ", ".join(gaps)

    return SwingDetectorVerdict(
        key=key,
        signal_type=signal_type,
        class_code=class_code,
        n=n,
        win_rate_pct=win_rate,
        avg_net_pct=avg_net,
        profit_factor=pf,
        wf_h1_avg_pct=wf_h1,
        wf_h2_avg_pct=wf_h2,
        wf_stable=wf_stable,
        max_single_ticker_share=max_ticker_share,
        gate_status=gate,
        reason_ru=reason,
    )


def build_swing_policy_state(
    verdicts: Sequence[SwingDetectorVerdict],
) -> dict[str, list[str]]:
    """Build policy bucket mapping from SwingDetectorVerdict list."""
    promoted = sorted(v.key for v in verdicts if v.gate_status == "AUTO_PROMOTED")
    disabled = sorted(v.key for v in verdicts if v.gate_status == "DISABLE_NEGATIVE")
    shadow = sorted(v.key for v in verdicts if v.gate_status == "SHADOW")
    return {
        "auto_promoted": promoted,
        "disabled": disabled,
        "shadow": shadow,
    }


def _is_in_grace(
    recal: DetectorRecalibrationRecord | None,
    now_utc: datetime,
) -> bool:
    if recal is None:
        return False
    rec_at = _ensure_utc(recal.recalibrated_at)
    return (now_utc - rec_at) < timedelta(days=SWING_RECALIBRATION_GRACE_DAYS)


def _has_live_drift(perf: SwingLivePerformance | None) -> bool:
    if perf is None or perf.n < SWING_LIVE_DEMOTE_MIN_CLOSED_N:
        return False
    return (
        perf.win_rate_pct < SWING_LIVE_DEMOTE_MAX_WIN_RATE_PCT
        or perf.avg_net_pct < SWING_LIVE_DEMOTE_MAX_AVG_NET_PCT
    )


def evaluate_autonomous_swing_cycle(
    *,
    prev_effective_modes: Mapping[str, str] | None,
    verdicts: Sequence[SwingDetectorVerdict],
    baseline_live_keys: Sequence[str] = (),
    manual_overrides: Mapping[str, str] | None = None,
    live_perf_by_key: Mapping[str, SwingLivePerformance] | None = None,
    recalibrations: Mapping[str, DetectorRecalibrationRecord] | None = None,
    now: datetime | None = None,
) -> SwingCycleDecision:
    """Evaluate autonomous Swing Lab promotion, disable, and live-drift demotion."""
    now_utc = _ensure_utc(now or datetime.now(tz=UTC))
    at_iso = now_utc.isoformat()
    prev_map = {str(k): str(v).upper() for k, v in (prev_effective_modes or {}).items()}
    is_bootstrap = len(prev_map) == 0

    baseline_set = {str(k) for k in baseline_live_keys}
    ov_map = {str(k): str(v).upper() for k, v in (manual_overrides or {}).items()}
    lp_map = live_perf_by_key or {}
    recal_map = recalibrations or {}
    verdict_by_key = {v.key: v for v in verdicts}

    effective_modes: dict[str, str] = {}
    transitions: list[ShadowLifecycleTransition] = []
    manual_overrides_to_clear: list[str] = []

    all_keys = sorted(
        set(verdict_by_key) | set(baseline_set) | set(prev_map) | set(ov_map) | set(lp_map)
    )

    for key in all_keys:
        v = verdict_by_key.get(key)
        lp = lp_map.get(key)
        recal = recal_map.get(key)
        in_grace = _is_in_grace(recal, now_utc)
        drift_breach = _has_live_drift(lp) and not in_grace

        prev_mode = prev_map.get(key, "LIVE" if key in baseline_set else "SHADOW")
        manual = ov_map.get(key)
        trigger = "swing_shadow_audit"
        reason = ""
        new_mode: str

        if is_bootstrap:
            if manual in {"LIVE", "SHADOW", "OFF"}:
                new_mode = manual
                trigger = "manual"
                reason = f"Начальный override: {manual}"
            elif key in baseline_set:
                new_mode = "LIVE"
                trigger = "swing_baseline_seed"
                reason = "Перенесено из статического allowlist SWING"
            elif v is not None and v.gate_status == "AUTO_PROMOTED":
                new_mode = "LIVE"
                reason = v.reason_ru
            elif v is not None and v.gate_status == "DISABLE_NEGATIVE":
                new_mode = "OFF"
                reason = v.reason_ru
            else:
                new_mode = "SHADOW"
                reason = v.reason_ru if v is not None else "Накопление наблюдений"
            effective_modes[key] = new_mode
            if new_mode == "LIVE" and key not in baseline_set:
                transitions.append(
                    ShadowLifecycleTransition(
                        signal_type=key,
                        previous_mode="SHADOW",
                        new_mode="LIVE",
                        action="PROMOTED_TO_LIVE",
                        trigger_source=trigger,
                        reason_ru=reason,
                        at_iso=at_iso,
                        n=v.n if v else 0,
                        win_rate_pct=v.win_rate_pct if v else 0.0,
                        net_avg_bps=(v.avg_net_pct * 100.0) if v else 0.0,
                    )
                )
            continue

        if manual in {"LIVE", "SHADOW", "OFF"}:
            if manual == "LIVE" and drift_breach and lp is not None:
                new_mode = "SHADOW"
                manual_overrides_to_clear.append(key)
                trigger = "swing_live_drift_guard"
                reason = (
                    f"Снят ручной LIVE: n={lp.n}, WR {lp.win_rate_pct:.0f}%, "
                    f"ср. {signed_float(lp.avg_net_pct, 2)}%"
                )
            else:
                new_mode = manual
                trigger = "manual"
                reason = f"Ручной override: {manual}"
        elif prev_mode == "LIVE" and drift_breach and lp is not None:
            new_mode = "SHADOW"
            trigger = "swing_live_drift_guard"
            reason = (
                f"Live-просадка: n={lp.n}, WR {lp.win_rate_pct:.0f}%, "
                f"ср. {signed_float(lp.avg_net_pct, 2)}%"
            )
        elif v is not None and v.gate_status == "AUTO_PROMOTED":
            new_mode = "LIVE"
            reason = v.reason_ru
        elif v is not None and v.gate_status == "DISABLE_NEGATIVE" and not in_grace:
            new_mode = "OFF"
            reason = v.reason_ru
        elif prev_mode == "LIVE" and key in baseline_set and (v is None or v.n < SWING_AUTO_PROMOTE_MIN_SAMPLES):
            new_mode = "LIVE"
            reason = "Baseline оставлен в LIVE (недостаточно данных для пересмотра)"
        elif prev_mode == "LIVE" and v is not None and v.gate_status == "SHADOW" and v.avg_net_pct > 0.0:
            # Hysteresis: keep LIVE while positive edge remains
            new_mode = "LIVE"
            reason = v.reason_ru
        elif prev_mode == "OFF" and in_grace:
            new_mode = "SHADOW"
            reason = "Возврат в SHADOW после перекалибровки (grace 7 дн.)"
        else:
            new_mode = "SHADOW"
            reason = v.reason_ru if v is not None else "Накопление наблюдений"

        effective_modes[key] = new_mode
        if new_mode != prev_mode:
            if new_mode == "LIVE":
                action = "PROMOTED_TO_LIVE"
            elif new_mode == "OFF":
                action = "DISABLED_NEGATIVE"
            elif prev_mode == "OFF":
                action = "REENABLED_SHADOW"
            else:
                action = "DEMOTED_TO_SHADOW"
            transitions.append(
                ShadowLifecycleTransition(
                    signal_type=key,
                    previous_mode=prev_mode,
                    new_mode=new_mode,
                    action=action,
                    trigger_source=trigger,
                    reason_ru=reason,
                    at_iso=at_iso,
                    n=(lp.n if trigger == "swing_live_drift_guard" and lp else (v.n if v else 0)),
                    win_rate_pct=(
                        lp.win_rate_pct
                        if trigger == "swing_live_drift_guard" and lp
                        else (v.win_rate_pct if v else 0.0)
                    ),
                    net_avg_bps=(
                        lp.avg_net_pct * 100.0
                        if trigger == "swing_live_drift_guard" and lp
                        else (v.avg_net_pct * 100.0 if v else 0.0)
                    ),
                )
            )

    return SwingCycleDecision(
        effective_modes=effective_modes,
        transitions=tuple(transitions),
        manual_overrides_to_clear=tuple(manual_overrides_to_clear),
        is_bootstrap=is_bootstrap,
    )


def _human_label(signal_type: str) -> str:
    return SWING_SIGNAL_LABELS_RU.get(signal_type, "")


def format_swing_rotation_alert_html(
    transitions: Sequence[ShadowLifecycleTransition],
) -> str:
    """Render concise Russian Telegram HTML alert for actionable SWING Lab rotations."""
    actionable = [t for t in transitions if t.action in _ACTIONABLE_TRANSITIONS]
    if not actionable:
        return ""
    lines = ["🧭 <b>SWING Lab: ротация сетапов</b>"]
    for t in actionable:
        sig, cc = parse_swing_lab_key(t.signal_type)
        label = _human_label(sig)
        cc_part = f" ({html.escape(cc)})" if cc else ""
        title = f"<code>{html.escape(sig)}</code>{cc_part}"
        if label:
            title = f"{title} · {html.escape(label)}"
        reason = html.escape(t.reason_ru) if t.reason_ru else ""
        if t.action == "PROMOTED_TO_LIVE":
            lines.append(f"➕ Добавлен в SWING: {title}" + (f" — {reason}" if reason else ""))
        elif t.action == "DISABLED_NEGATIVE":
            lines.append(f"⛔ Отключён (OFF): {title}" + (f" — {reason}" if reason else ""))
        else:
            lines.append(f"➖ Убран в Shadow: {title}" + (f" — {reason}" if reason else ""))
    return "\n".join(lines)


def format_swing_lab_status_html(
    effective_modes: Mapping[str, str],
    verdicts: Sequence[SwingDetectorVerdict],
    *,
    limit: int = 8,
) -> str:
    """Render short Russian HTML block summarizing Swing Lab status."""
    counts = {"LIVE": 0, "SHADOW": 0, "OFF": 0}
    for mode in effective_modes.values():
        m = str(mode).upper()
        if m in counts:
            counts[m] += 1
    lines = [
        f"🧪 <b>SWING Lab:</b> LIVE {counts['LIVE']} · SHADOW {counts['SHADOW']} · OFF {counts['OFF']}"
    ]
    top = sorted(
        (v for v in verdicts if v.n > 0),
        key=lambda v: (1 if v.gate_status == "AUTO_PROMOTED" else 0, v.avg_net_pct, v.n),
        reverse=True,
    )[: max(0, int(limit))]
    for v in top:
        mode = str(effective_modes.get(v.key, "SHADOW"))
        lines.append(
            f"• [{mode}] <code>{html.escape(v.signal_type)}</code> ({html.escape(v.class_code)}): "
            f"n={v.n}, WR {v.win_rate_pct:.0f}%, ср. {signed_float(v.avg_net_pct, 2)}%"
        )
    return "\n".join(lines)
