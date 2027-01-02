"""Pure domain autonomous Shadow Lab ↔ LIVE rotation, live-drift circuit breaker, and alerts."""

from __future__ import annotations

import html
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
from tinvest_signal_engine.domain.shadow_evaluation import (
    ShadowDetectorVerdict,
    resolve_effective_shadow_mode,
)

# Hysteresis thresholds to prevent daily flapping.
LIVE_DEMOTE_MIN_DELIVERED_N = 12
LIVE_DEMOTE_MAX_WIN_RATE_PCT = 40.0
LIVE_DEMOTE_MAX_AVG_BPS = -8.0
RECALIBRATION_GRACE_DAYS = 7

_ACTIONABLE_TRANSITIONS = frozenset(
    {"PROMOTED_TO_LIVE", "DEMOTED_TO_SHADOW", "DISABLED_NEGATIVE"}
)


def _ensure_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


@dataclass(frozen=True, slots=True)
class LiveSignalPerformance:
    """Rolling real-world performance of delivered Telegram signals for one type."""

    signal_type: str
    n: int
    win_rate_pct: float
    avg_bps: float
    since_iso: str = ""


@dataclass(frozen=True, slots=True)
class DetectorRecalibrationRecord:
    """Manual recalibration watermark resetting prior poor live outcomes."""

    signal_type: str
    recalibrated_at: datetime
    actor: str = "admin"
    note: str = ""
    target_mode: str = "SHADOW"

    def to_dict(self) -> dict[str, object]:
        return {
            "signal_type": self.signal_type,
            "recalibrated_at": _ensure_utc(self.recalibrated_at).isoformat(),
            "actor": self.actor,
            "note": self.note,
            "target_mode": self.target_mode,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> DetectorRecalibrationRecord:
        raw_ts = str(data.get("recalibrated_at") or "")
        try:
            ts = datetime.fromisoformat(raw_ts) if raw_ts else datetime.now(tz=UTC)
        except ValueError:
            ts = datetime.now(tz=UTC)
        return cls(
            signal_type=str(data.get("signal_type") or ""),
            recalibrated_at=_ensure_utc(ts),
            actor=str(data.get("actor") or "admin"),
            note=str(data.get("note") or ""),
            target_mode=str(data.get("target_mode") or "SHADOW").upper(),
        )


@dataclass(frozen=True, slots=True)
class ShadowLifecycleTransition:
    """Audit event capturing one detector mode transition."""

    signal_type: str
    previous_mode: str
    new_mode: str
    action: str  # PROMOTED_TO_LIVE | DEMOTED_TO_SHADOW | DISABLED_NEGATIVE | RECALIBRATED_RESET
    trigger_source: str  # auto_audit | live_drift_guard | manual_recalibration
    reason_ru: str
    at_iso: str
    n: int = 0
    win_rate_pct: float | None = None
    net_avg_bps: float | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "signal_type": self.signal_type,
            "previous_mode": self.previous_mode,
            "new_mode": self.new_mode,
            "action": self.action,
            "trigger_source": self.trigger_source,
            "reason_ru": self.reason_ru,
            "at_iso": self.at_iso,
            "n": self.n,
            "win_rate_pct": self.win_rate_pct,
            "net_avg_bps": self.net_avg_bps,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> ShadowLifecycleTransition:
        raw_wr = data.get("win_rate_pct")
        raw_bps = data.get("net_avg_bps")
        return cls(
            signal_type=str(data.get("signal_type") or ""),
            previous_mode=str(data.get("previous_mode") or "SHADOW"),
            new_mode=str(data.get("new_mode") or "SHADOW"),
            action=str(data.get("action") or "DEMOTED_TO_SHADOW"),
            trigger_source=str(data.get("trigger_source") or "auto_audit"),
            reason_ru=str(data.get("reason_ru") or ""),
            at_iso=str(data.get("at_iso") or ""),
            n=int(data.get("n") or 0),  # type: ignore[arg-type]
            win_rate_pct=float(raw_wr) if raw_wr is not None else None,  # type: ignore[arg-type]
            net_avg_bps=float(raw_bps) if raw_bps is not None else None,  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class AutonomousCycleDecision:
    """Result of one autonomous Shadow Lab ↔ LIVE rotation evaluation."""

    updated_policy: dict[str, object]
    effective_modes: dict[str, str]
    manual_overrides_to_clear: tuple[str, ...]
    transitions: tuple[ShadowLifecycleTransition, ...]
    is_bootstrap: bool


def evaluate_autonomous_shadow_cycle(
    *,
    prev_effective_modes: Mapping[str, str] | None,
    new_policy: Mapping[str, object],
    verdicts: Sequence[ShadowDetectorVerdict],
    manual_overrides: Mapping[str, str] | None = None,
    live_perf_by_type: Mapping[str, LiveSignalPerformance] | None = None,
    recalibrations: Mapping[str, DetectorRecalibrationRecord] | None = None,
    now: datetime | None = None,
) -> AutonomousCycleDecision:
    """Evaluate promotions, demotions, disables, and live-drift circuit breakers."""
    now_utc = _ensure_utc(now or datetime.now(tz=UTC))
    at_iso = now_utc.isoformat()
    prev_map = {str(k): str(v).upper() for k, v in (prev_effective_modes or {}).items()}
    is_bootstrap = len(prev_map) == 0

    ov_map = {str(k): str(v).upper() for k, v in (manual_overrides or {}).items()}
    lp_map = live_perf_by_type or {}
    recal_map = recalibrations or {}
    verdict_by_type = {v.signal_type: v for v in verdicts}

    auto_promoted = {str(x) for x in (new_policy.get("auto_promoted") or ())}  # type: ignore[union-attr]
    disabled = {str(x) for x in (new_policy.get("disabled") or ())}  # type: ignore[union-attr]
    shadow_set = {str(x) for x in (new_policy.get("shadow") or ())}  # type: ignore[union-attr]
    auto_demoted_from_live: set[str] = set()
    manual_overrides_to_clear: list[str] = []
    effective_modes: dict[str, str] = {}
    transitions: list[ShadowLifecycleTransition] = []

    all_types = sorted(
        set(verdict_by_type)
        | set(ov_map)
        | set(prev_map)
        | set(lp_map)
        | auto_promoted
        | disabled
        | shadow_set
    )

    for st in all_types:
        prev_mode = prev_map.get(st, "SHADOW")
        verdict = verdict_by_type.get(st)
        lp = lp_map.get(st)
        recal = recal_map.get(st)
        in_recal_grace = (
            recal is not None
            and (now_utc - _ensure_utc(recal.recalibrated_at)) < timedelta(days=RECALIBRATION_GRACE_DAYS)
        )

        # Working policy snapshot before circuit breakers
        cur_policy_dict: dict[str, object] = {
            "auto_promoted": sorted(auto_promoted),
            "disabled": sorted(disabled),
            "shadow": sorted(shadow_set),
        }
        candidate_mode = resolve_effective_shadow_mode(
            st,
            policy_state=cur_policy_dict,
            manual_overrides=ov_map,
        )

        forced_demote_reason = ""
        forced_trigger = ""
        forced_n = 0
        forced_wr: float | None = None
        forced_bps: float | None = None

        # 1. Live-drift circuit breaker (protects against collapsing live WR even for manual LIVE)
        if candidate_mode == "LIVE" and lp is not None and lp.n >= LIVE_DEMOTE_MIN_DELIVERED_N:
            if lp.win_rate_pct < LIVE_DEMOTE_MAX_WIN_RATE_PCT or lp.avg_bps < LIVE_DEMOTE_MAX_AVG_BPS:
                forced_demote_reason = (
                    f"Просадка в реальном эфире: WR {lp.win_rate_pct:.0f}%, "
                    f"net {signed_float(lp.avg_bps, 1)} б.п. (n={lp.n})"
                )
                forced_trigger = "live_drift_guard"
                forced_n = lp.n
                forced_wr = round(lp.win_rate_pct, 1)
                forced_bps = round(lp.avg_bps, 2)

        # 2. Sustained negative rolling audit on un-recalibrated manual LIVE
        if (
            not forced_demote_reason
            and ov_map.get(st) == "LIVE"
            and verdict is not None
            and verdict.gate_status == "DISABLE_NEGATIVE"
            and not in_recal_grace
        ):
            forced_demote_reason = (
                f"Устойчивый минус на скользящем аудите: {verdict.reason_ru}"
            )
            forced_trigger = "auto_audit"
            forced_n = verdict.n
            forced_wr = round(verdict.net_win_rate_pct, 1)
            forced_bps = round(verdict.net_avg_bps, 2)

        if forced_demote_reason:
            auto_promoted.discard(st)
            disabled.discard(st)
            shadow_set.add(st)
            auto_demoted_from_live.add(st)
            if ov_map.get(st) == "LIVE":
                manual_overrides_to_clear.append(st)
            final_mode = "SHADOW"
            if not is_bootstrap or prev_mode == "LIVE" or ov_map.get(st) == "LIVE":
                transitions.append(
                    ShadowLifecycleTransition(
                        signal_type=st,
                        previous_mode=candidate_mode,
                        new_mode="SHADOW",
                        action="DEMOTED_TO_SHADOW",
                        trigger_source=forced_trigger,
                        reason_ru=forced_demote_reason,
                        at_iso=at_iso,
                        n=forced_n,
                        win_rate_pct=forced_wr,
                        net_avg_bps=forced_bps,
                    )
                )
        else:
            final_mode = candidate_mode
            if not is_bootstrap and prev_mode != final_mode:
                v_n = verdict.n if verdict is not None else 0
                v_wr = round(verdict.net_win_rate_pct, 1) if verdict is not None else None
                v_bps = round(verdict.net_avg_bps, 2) if verdict is not None else None
                v_reason = (
                    verdict.reason_ru
                    if verdict is not None
                    else f"Изменение режима: {prev_mode} → {final_mode}"
                )
                if final_mode == "LIVE":
                    is_manual_promo = ov_map.get(st) == "LIVE" and (
                        verdict is None or verdict.gate_status != "AUTO_PROMOTED"
                    )
                    transitions.append(
                        ShadowLifecycleTransition(
                            signal_type=st,
                            previous_mode=prev_mode,
                            new_mode="LIVE",
                            action="PROMOTED_TO_LIVE",
                            trigger_source="manual_override" if is_manual_promo else "auto_audit",
                            reason_ru="Включён вручную" if is_manual_promo else v_reason,
                            at_iso=at_iso,
                            n=v_n,
                            win_rate_pct=v_wr,
                            net_avg_bps=v_bps,
                        )
                    )
                elif prev_mode == "LIVE" and final_mode == "SHADOW":
                    is_manual_shadow = ov_map.get(st) == "SHADOW" and (
                        verdict is None or verdict.gate_status == "AUTO_PROMOTED"
                    )
                    transitions.append(
                        ShadowLifecycleTransition(
                            signal_type=st,
                            previous_mode=prev_mode,
                            new_mode="SHADOW",
                            action="DEMOTED_TO_SHADOW",
                            trigger_source="manual_override" if is_manual_shadow else "auto_audit",
                            reason_ru="Переведён в SHADOW вручную" if is_manual_shadow else v_reason,
                            at_iso=at_iso,
                            n=v_n,
                            win_rate_pct=v_wr,
                            net_avg_bps=v_bps,
                        )
                    )
                elif final_mode == "OFF":
                    is_manual_off = ov_map.get(st) == "OFF" and (
                        verdict is None or verdict.gate_status != "DISABLE_NEGATIVE"
                    )
                    transitions.append(
                        ShadowLifecycleTransition(
                            signal_type=st,
                            previous_mode=prev_mode,
                            new_mode="OFF",
                            action="DISABLED_NEGATIVE",
                            trigger_source="manual_override" if is_manual_off else "auto_audit",
                            reason_ru="Отключён вручную" if is_manual_off else v_reason,
                            at_iso=at_iso,
                            n=v_n,
                            win_rate_pct=v_wr,
                            net_avg_bps=v_bps,
                        )
                    )
        effective_modes[st] = final_mode

    updated_policy: dict[str, object] = {
        **dict(new_policy),
        "audited_at": at_iso,
        "auto_promoted": sorted(auto_promoted),
        "disabled": sorted(disabled),
        "shadow": sorted(shadow_set),
        "auto_demoted_from_live": sorted(auto_demoted_from_live),
    }
    return AutonomousCycleDecision(
        updated_policy=updated_policy,
        effective_modes=effective_modes,
        manual_overrides_to_clear=tuple(sorted(set(manual_overrides_to_clear))),
        transitions=tuple(transitions),
        is_bootstrap=is_bootstrap,
    )


_CYRILLIC_RE = re.compile(r"[а-яёА-ЯЁ]")
_FORMULA_EXPR_RE = re.compile(r"[A-Za-z][A-Za-z0-9_−-]*\s*[≤≥<>∈=]\s*[^\s,)]+")
_DIR_SUFFIX_RE = re.compile(r"\s*\(([^)]*?(?:лонг|шорт)[^)]*?)\)\s*$", re.IGNORECASE)
_INTERNAL_TOKEN_RE = re.compile(
    r"\b(?:SDN|SUP|ALLB|NOFX4|BNS|RSJ|LPS|KER|BPQ|CUSUM|ECF|AREP\d*|prev_day|prev-CLV|prev)\b",
    re.IGNORECASE,
)


def _humanize_rotation_label_ru(raw_label: str, signal_type: str) -> str:
    """Turn technical detector labels/slugs into concise, readable Russian titles."""
    st_low = (signal_type or "").strip().lower()
    raw = (raw_label or "").strip()

    # Fallback when no Russian mapping exists (raw snake_case / ASCII slug)
    if not raw or "_" in raw or not _CYRILLIC_RE.search(raw):
        direction_ru = (
            " (лонг)" if st_low.endswith("_long") else (" (шорт)" if st_low.endswith("_short") else "")
        )
        if any(k in st_low for k in ("okx", "basis")):
            base = "OKX ↔ MOEX: базис"
        elif "gap" in st_low:
            base = "Утренний гэп"
        elif "fade" in st_low:
            base = "Откат"
        elif "trap" in st_low:
            base = "Ловушка"
        elif "catchup" in st_low or "lag" in st_low:
            base = "Догоняющее движение"
        elif "cont" in st_low or "mom" in st_low or "impulse" in st_low:
            base = "Импульс"
        else:
            base = "Стратегия Shadow Lab"
        return f"{base}{direction_ru}"

    dir_match = _DIR_SUFFIX_RE.search(raw)
    dir_suffix = f" ({dir_match.group(1).strip()})" if dir_match else ""
    body = raw[: dir_match.start()].strip() if dir_match else raw

    # Clean known quant jargon into plain Russian
    body = re.sub(r"^ML:\s*CUSUM-импульс\s*\+\s*режим/RSJ$", "Импульс по режиму рынка", body, flags=re.IGNORECASE)
    body = re.sub(r"^ML:\s*", "", body, flags=re.IGNORECASE)
    body = body.replace("CORE-25", "Акции")
    body = body.replace("GD/SV", "золото/серебро")
    body = body.replace("OKX↔MOEX", "OKX ↔ MOEX")
    body = re.sub(r"\bФейд\b", "Откат", body)
    body = re.sub(r"\bидио-ралли\b", "отрывного роста", body, flags=re.IGNORECASE)
    body = re.sub(r"×\s*BPQ[^(\n]*", "", body, flags=re.IGNORECASE)
    body = re.sub(r"×\s*LPS[^(\n]*", "", body, flags=re.IGNORECASE)
    body = _FORMULA_EXPR_RE.sub("", body)
    body = _INTERNAL_TOKEN_RE.sub("", body)
    body = re.sub(r"\bпо\s+(?=\d{1,2}:\d{2})", "", body, flags=re.IGNORECASE)
    body = re.sub(r"\b\d+\s*→\s*\d+\b", "", body)
    body = re.sub(r"\bМСК\b", "", body)
    body = re.sub(r"\bутр\.\s*широта\b", "утренняя широта", body, flags=re.IGNORECASE)
    body = re.sub(r"[×+/:·,\s]+$", "", body)
    body = re.sub(r"\s{2,}", " ", body).strip(" -·,:;")
    body = body.replace(" ,", ",").replace(" :", ":")
    if not body or not _CYRILLIC_RE.search(body):
        return _humanize_rotation_label_ru("", signal_type)
    # Capitalize first letter cleanly
    body = body[0].upper() + body[1:]
    # Avoid duplicating direction word already inside body
    if dir_suffix and dir_suffix.strip(" ()").lower() in body.lower():
        return body
    return f"{body}{dir_suffix}"


def _format_transition_meta_ru(t: ShadowLifecycleTransition) -> str:
    """Format uniform second line for a transition without raw jargon or contradictory text."""
    reason = (t.reason_ru or "").strip()
    if t.action == "PROMOTED_TO_LIVE":
        is_manual = (
            t.trigger_source == "manual_override"
            or any(
                marker in reason
                for marker in ("Включён вручную", "Накопление", "ниже порога", "Shadow-проверка")
            )
        )
        tag = "Включён вручную" if is_manual else "Авто-отбор"
    elif t.action == "DEMOTED_TO_SHADOW":
        if t.trigger_source == "manual_override" or "вручную" in reason.lower():
            tag = "Переведён в SHADOW вручную"
        elif t.trigger_source == "live_drift_guard":
            tag = "Просадка в эфире"
        else:
            tag = "Пауза по аудиту"
    elif t.action == "DISABLED_NEGATIVE":
        if t.trigger_source == "manual_override" or "вручную" in reason.lower() or "Авто-промоушен" in reason:
            tag = "Отключён вручную"
        else:
            tag = "Устойчивый минус"
    else:
        tag = reason or "Обновление"

    bits: list[str] = [html.escape(tag)]
    if t.net_avg_bps is not None:
        bits.append(f"<code>{html.escape(signed_float(t.net_avg_bps, 1))} б.п.</code>")
    if t.win_rate_pct is not None:
        bits.append(f"WR <code>{t.win_rate_pct:.0f}%</code>")
    if t.n > 0:
        bits.append(f"<code>n={t.n}</code>")

    if len(bits) == 1 and reason and reason != tag and not is_manual_reason_skip(tag, reason):
        short_reason = re.sub(r"\s+", " ", reason).strip()
        if len(short_reason) > 90:
            short_reason = short_reason[:89].rstrip() + "…"
        bits.append(html.escape(short_reason))
    return " · ".join(bits)


def is_manual_reason_skip(tag: str, reason: str) -> bool:
    if tag == "Включён вручную" and any(
        marker in reason for marker in ("Накопление", "ниже порога", "Shadow-проверка")
    ):
        return True
    return tag in {"Отключён вручную", "Переведён в SHADOW вручную"} and "Авто-промоушен" in reason


def format_shadow_rotation_alert_html(
    transitions: Sequence[ShadowLifecycleTransition],
    *,
    effective_modes: Mapping[str, str],
    audited_at_msk: str,
    label_fn: Callable[[str], str] | None = None,
) -> str:
    """Format clean, user-friendly Telegram HTML alert announcing Shadow ↔ LIVE transitions."""
    actionable = [t for t in transitions if t.action in _ACTIONABLE_TRANSITIONS]
    if not actionable:
        return ""
    lbl = label_fn or signal_type_label_ru
    promoted = [t for t in actionable if t.action == "PROMOTED_TO_LIVE"]
    demoted = [t for t in actionable if t.action == "DEMOTED_TO_SHADOW"]
    disabled = [t for t in actionable if t.action == "DISABLED_NEGATIVE"]

    lines = [f"<b>🔁 Ротация сигналов Shadow Lab · {html.escape(audited_at_msk)}</b>"]
    sections = (
        (f"🟢 <b>Добавлены в канал (LIVE)</b> ({len(promoted)})", promoted),
        (f"🟡 <b>Возвращены в Shadow</b> ({len(demoted)})", demoted),
        (f"🔴 <b>Отключены</b> ({len(disabled)})", disabled),
    )
    for title, items in sections:
        if not items:
            continue
        lines.append("")
        lines.append(title)
        for t in items[:10]:
            name = html.escape(_humanize_rotation_label_ru(lbl(t.signal_type), t.signal_type))
            meta = _format_transition_meta_ru(t)
            lines.append("")
            lines.append(f"• <b>{name}</b>\n  {meta}")
        if len(items) > 10:
            lines.append("")
            lines.append(f"<i>… и ещё {len(items) - 10}</i>")

    live_n = sum(1 for m in effective_modes.values() if m == "LIVE")
    shadow_n = sum(1 for m in effective_modes.values() if m == "SHADOW")
    off_n = sum(1 for m in effective_modes.values() if m == "OFF")
    lines.append("")
    lines.append(
        f"<i>В эфире: {live_n} · Shadow: {shadow_n} · Откл.: {off_n}\n"
        "Управление: Cockpit или /shadow</i>"
    )
    return "\n".join(lines)


def format_recent_shadow_transitions_html(
    transitions: Sequence[ShadowLifecycleTransition],
    *,
    label_fn: Callable[[str], str] | None = None,
    limit: int = 8,
) -> str:
    """Compact recent rotation history block appended to /shadow."""
    if not transitions:
        return ""
    lbl = label_fn or signal_type_label_ru
    lines = ["<b>🔁 Последние переводы (авто-цикл и калибровки)</b>"]
    icon_map = {
        "PROMOTED_TO_LIVE": "🟢",
        "DEMOTED_TO_SHADOW": "🟡",
        "DISABLED_NEGATIVE": "🔴",
        "RECALIBRATED_RESET": "♻️",
    }
    for t in list(transitions)[:limit]:
        icon = icon_map.get(t.action, "•")
        day_str = t.at_iso[:10] if len(t.at_iso) >= 10 else ""
        name = html.escape(_humanize_rotation_label_ru(lbl(t.signal_type), t.signal_type))
        meta = _format_transition_meta_ru(t)
        lines.append(
            f"{icon} <code>{html.escape(day_str)}</code> <b>{name}</b> "
            f"({html.escape(t.previous_mode)} → {html.escape(t.new_mode)})\n  {meta}"
        )
    return "\n".join(lines)
