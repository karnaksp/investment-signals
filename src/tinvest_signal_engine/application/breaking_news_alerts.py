"""High-precision Breaking News + Market Confluence alert prefilter and dedup (0 LLM tokens)."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.domain.breaking_news_llm import (
    render_breaking_news_alert_html,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    are_similar_headlines,
    headline_token_set,
    is_digest_or_reprint,
)
from tinvest_signal_engine.domain.number_format import signed_float

if TYPE_CHECKING:
    from collections.abc import Sequence

    from tinvest_signal_engine.domain.trader_profile import TraderProfile

_DIGEST_RECAP_MARKERS = (
    "итоги недели",
    "недельный обзор",
    "обзор недели",
    "обзор рынка",
    "главное за неделю",
    "главное за день",
    "дайджест",
    "прогноз на неделю",
    "что произошло за неделю",
    "итоги дня",
    "утренний обзор",
    "вечерний обзор",
    "итоги года",
    "итоги месяца",
    "итоги квартала",
    "итоги полугодия",
    "итоги января",
    "итоги февраля",
    "итоги марта",
    "итоги апреля",
    "итоги мая",
    "итоги июня",
    "итоги июля",
    "итоги августа",
    "итоги сентября",
    "итоги октября",
    "итоги ноября",
    "итоги декабря",
    "итоги 202",
    "чем запомнился",
    "чем запомнилась",
    "чем запомнились",
    "итоговом цикле",
    "цикле «12 месяцев»",
    "12 месяцев",
    "на радио рбк",
    "в программе «",
    "главные события",
    "подводим итоги",
    "подвели итоги",
    "подвел итоги",
    "ретроспектив",
    "хроника года",
    "как это было",
    "вспоминаем",
    "вспомнили",
)

_NON_BREAKING_URL_SEGMENTS = (
    "/radio/",
    "/tv/",
    "/podcast/",
    "/podcasts/",
    "/video/",
    "/longread/",
    "/trends/",
    "/life/",
    "/style/",
    "/specproject/",
    "/story/",
    "/cards/",
    "/opinions/",
    "/interview/",
    "fool.com/",
    "247wallst.com/",
)

_MONTH_HEADER_RECAP_RE = re.compile(
    r"^(?:январь|февраль|март|апрель|май|июнь|июль|август|сентябрь|октябрь|ноябрь|декабрь)\s+20\d{2}\s*:",
    re.IGNORECASE,
)

_PAST_DATE_RECAP_RE = re.compile(
    r"на\s+1\s+(января|февраля|марта|апреля|мая|июня|июля|августа|сентября|октября|ноября|декабря)\s+(20\d{2})",
    re.IGNORECASE,
)

_RU_GEN_MONTHS = {
    "января": 1, "февраля": 2, "марта": 3, "апреля": 4,
    "мая": 5, "июня": 6, "июля": 7, "августа": 8,
    "сентября": 9, "октября": 10, "ноября": 11, "декабря": 12,
}

_ROUTINE_COUPON_MARKERS = (
    "выплатил купон",
    "выплатил купоны",
    "выплате купонного дохода",
    "выплатил купонный доход",
    "исполнил обязательства по выплате купон",
    "выплатил доход по облигац",
    "погасил облигац",
    "погасил выпуск облигац",
    "перевел в нрд средства для выплаты купон",
)

_COUPON_SHOCK_OVERRIDES = (
    "дефолт",
    "техдефолт",
    "технический дефолт",
    "невыплат",
    "не исполнил",
    "задержк",
    "пропуст",
    "реструктуриз",
)

_ROUTINE_CBR_FX_MARKERS = (
    "официальный курс валют",
    "официальные курсы валют",
    "установил официальные курсы",
    "курс доллара на завтра",
    "курс валют на четверг",
    "курс валют на пятницу",
    "курс валют на вторник",
    "курс валют на среду",
    "курс валют на понедельник",
    "курс валют на выходные",
)

_SPECULATION_ONLY_MARKERS = (
    "мнение:",
    "мнение сми",
    "по мнению сми",
    "прогноз:",
    "рассматривает предложение",
    "не исключил",
    "скорее всего",
    "может вырасти",
    "может упасть",
    "по итогам 2026 г. достигнет",
    "по итогам года достигнет",
    "целевая цена",
    "should you buy",
    "answer might surprise you",
    "no-brainer buy",
    "is it a buy",
    "stocks to buy",
    "призвал обсудить",
    "оценили перспективы",
    "планируем посвятить",
)

_HARD_TRIGGER_CATEGORIES = frozenset(
    {
        NewsEventCategory.DIVIDENDS,
        NewsEventCategory.SANCTIONS_GEO,
        NewsEventCategory.CBR_RATE_FX,
        NewsEventCategory.ACCIDENT_OUTAGE,
        NewsEventCategory.M_AND_A_SPO,
        NewsEventCategory.EARNINGS_RSBU_IFRS,
        NewsEventCategory.TAX_REGULATION,
    }
)

_HARD_TRIGGER_KEYWORDS = (
    "ключевую ставку",
    "ключевой ставки",
    "дивиденд",
    "байбэк",
    "выкуп акций",
    "допэмисси",
    "делистинг",
    "санкци",
    "дефолт",
    "техдефолт",
    "авари",
    "пожар",
    "остановил",
    "приостановил",
    "слияни",
    "поглощени",
    "spo",
    "ipo",
)

_NUM_RE = re.compile(r"\d+(?:[.,]\d+)?")


_WORD_RE = re.compile(r"[a-zA-Zа-яА-ЯёЁ]{2,}")


def _is_hashtag_or_stub_headline(title: str, summary: str = "") -> bool:
    """Return True when title is just emoji/hashtags or a 1-3 word stub without substance."""
    no_tags = re.sub(r"#\S+", " ", title or "")
    words = _WORD_RE.findall(no_tags)
    if len(words) >= 4:
        return False
    # Allow short titles only if summary actually adds a real headline/sentence
    sum_no_tags = re.sub(r"#\S+", " ", summary or "")
    return len(_WORD_RE.findall(sum_no_tags)) < 8


def _is_non_breaking_media_url(cluster: NewsCluster) -> bool:
    """Return True when all URLs in the cluster belong to non-breaking radio/TV/podcast/feature sections."""
    urls = [u for _, u in (cluster.source_urls or ()) if u]
    if not urls and cluster.url:
        urls = [cluster.url]
    if not urls:
        return False
    return all(any(seg in u.lower() for seg in _NON_BREAKING_URL_SEGMENTS) for u in urls)


def _is_digest_or_recap_headline(
    title: str,
    summary: str = "",
    *,
    ref_now: datetime | None = None,
) -> bool:
    """Return True when a headline or summary looks like a periodic review, digest, or retrospective."""
    clean_title = " ".join((title or "").lower().split())
    combined = " ".join(f"{title or ''} {summary or ''}".lower().split())
    if any(marker in combined for marker in _DIGEST_RECAP_MARKERS):
        return True
    if _MONTH_HEADER_RECAP_RE.search(clean_title):
        return True
    if ref_now is not None:
        m = _PAST_DATE_RECAP_RE.search(combined)
        if m:
            mon = _RU_GEN_MONTHS.get(m.group(1).lower(), 0)
            yr = int(m.group(2))
            if mon and (ref_now.year * 12 + ref_now.month) - (yr * 12 + mon) >= 2:
                return True
    return False


def _has_hard_trigger(cluster: NewsCluster) -> bool:
    """Return True when the cluster represents a concrete high-signal market event."""
    if cluster.category in _HARD_TRIGGER_CATEGORIES:
        return True
    low = f"{cluster.title} {cluster.summary}".lower()
    return any(kw in low for kw in _HARD_TRIGGER_KEYWORDS)


def _is_routine_or_non_surprise(
    title: str,
    summary: str,
    *,
    has_hard_trigger: bool,
    moved_note: str,
    pos_hit: str | None,
) -> bool:
    """Deterministic Event x Surprise prefilter (0 LLM tokens)."""
    low = " ".join(f"{title} {summary}".lower().split())
    if any(m in low for m in _ROUTINE_COUPON_MARKERS) and not any(
        s in low for s in _COUPON_SHOCK_OVERRIDES
    ):
        return True
    if any(m in low for m in _ROUTINE_CBR_FX_MARKERS):
        return True
    if (
        not moved_note
        and not pos_hit
        and not has_hard_trigger
        and any(m in low for m in _SPECULATION_ONLY_MARKERS)
    ):
        return True
    return False


def _extract_significant_numbers(text: str) -> frozenset[str]:
    nums: set[str] = set()
    # Normalize spaced thousands like "48 000" -> "48000" while also keeping "48"
    compact = re.sub(r"(\d)\s+(?=\d{3}\b)", r"\1", text or "")
    for m in _NUM_RE.findall(compact):
        norm = m.replace(",", ".")
        if len(norm) >= 2 and norm not in {"2024", "2025", "2026", "2027"}:
            nums.add(norm)
            if norm.endswith("000") and len(norm) >= 5:
                nums.add(norm[:-3])
    return frozenset(nums)


def _normalize_dedup_text(text: str) -> str:
    # Normalize unicode punctuation (e.g. one-dot leader U+2024 in "Mt․Gox")
    return re.sub(r"[\u2024\u00b7\u2022\u2010-\u2015]+", " ", text or "")


def is_duplicate_of_recent_breaking(
    cluster: NewsCluster,
    recent_sent_signatures: Sequence[Mapping[str, Any]],
    *,
    now: datetime | None = None,
    dedup_window_minutes: int = 360,
) -> bool:
    """Cross-cluster semantic anti-duplicate guard for first-source breaking alerts (6h window)."""
    if not recent_sent_signatures:
        return False
    ref_now = (
        datetime.now(tz=UTC)
        if now is None
        else (now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC))
    )
    now_ts = ref_now.timestamp()
    cand_norm_title = _normalize_dedup_text(cluster.title)
    cand_full = _normalize_dedup_text(f"{cluster.title} {cluster.summary[:200]}")
    cand_tokens = headline_token_set(cand_full)
    cand_nums = _extract_significant_numbers(cand_full)
    cand_tickers = {t.upper() for t in cluster.tickers}
    cand_cat = str(cluster.category)

    for sig in recent_sent_signatures:
        try:
            sent_ts = float(sig.get("ts") or 0.0)
        except (TypeError, ValueError):
            sent_ts = 0.0
        if sent_ts > 0 and (now_ts - sent_ts) > dedup_window_minutes * 60:
            continue
        prev_title = _normalize_dedup_text(str(sig.get("title") or ""))
        prev_headline_ru = _normalize_dedup_text(str(sig.get("headline_ru") or ""))
        prev_summary = _normalize_dedup_text(str(sig.get("summary") or ""))
        if not prev_title and not prev_headline_ru:
            continue
        prev_tickers = tuple(str(t).upper() for t in (sig.get("tickers") or ()) if str(t).strip())
        for prev_t in (prev_title, prev_headline_ru):
            if prev_t and are_similar_headlines(
                cand_norm_title,
                prev_t,
                tickers_a=cluster.tickers,
                tickers_b=prev_tickers,
            ):
                return True

        age_ok_tight = sent_ts <= 0 or (now_ts - sent_ts) <= 240 * 60
        if not age_ok_tight:
            continue
        prev_full = f"{prev_title} {prev_headline_ru} {prev_summary}"
        prev_tokens = headline_token_set(prev_full)
        shared_tokens = cand_tokens & prev_tokens
        prev_tickers_set = set(prev_tickers)
        shared_tickers = cand_tickers & prev_tickers_set
        prev_cat = str(sig.get("category") or "")
        prev_nums = _extract_significant_numbers(prev_full)
        shared_nums = cand_nums & prev_nums

        if shared_tickers and prev_cat == cand_cat and (len(shared_tokens) >= 2 or bool(shared_nums)):
            return True
        if len(shared_tokens) >= 3 and (bool(shared_nums) or bool(shared_tickers)):
            return True
    return False


def _match_flow_anomaly(
    cluster: NewsCluster,
    flow_anomalies: Sequence[Mapping[str, Any]],
    *,
    ref_now: datetime,
) -> tuple[str, bool]:
    """Return (flow_note, is_silent_move) if a recent NewsFlowAnomaly matches cluster tickers."""
    if not flow_anomalies or not cluster.tickers:
        return "", False
    cluster_tickers = {t.upper() for t in cluster.tickers}
    for item in flow_anomalies:
        if not isinstance(item, Mapping):
            continue
        ticker = str(item.get("ticker") or "").upper()
        if not ticker or ticker not in cluster_tickers:
            continue
        raw_dt = str(item.get("detected_at") or "")
        if raw_dt:
            try:
                dt = datetime.fromisoformat(raw_dt)
                dt_utc = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
                if (ref_now - dt_utc).total_seconds() > 3600:
                    continue
            except ValueError:
                pass
        kind = str(item.get("kind") or "").upper()
        move_pct = float(item.get("move_pct") or 0.0)
        if kind == "SILENT_MOVE":
            return f"Аномальный ход {ticker} {signed_float(move_pct, 2)}%", True
        if kind == "PRICED_IN":
            return f"Рынок пока не реагирует на {ticker} (priced-in)", False
    return "", False


@dataclass(frozen=True, slots=True)
class BreakingAlertCandidate:
    cluster: NewsCluster
    reason_ru: str
    linked_move_note: str
    position_warning: str
    message_html: str
    watchlist_hit: str = ""
    flow_note: str = ""
    hard_trigger: bool = False


def passes_deterministic_fallback(cand: BreakingAlertCandidate) -> bool:
    """Conservative fallback gate if the binary LLM gatekeeper is temporarily unavailable."""
    if cand.linked_move_note:
        return True
    if cand.position_warning and cand.cluster.impact_score >= 70:
        return True
    return cand.cluster.impact_score >= 85 and cand.hard_trigger


def select_breaking_news_alerts(
    clusters: Sequence[NewsCluster],
    *,
    moex_prices: Mapping[str, Mapping[str, float]],
    trader_profile: TraderProfile,
    already_sent_ids: set[str],
    hourly_sent_count: int = 0,
    max_per_hour: int | None = None,
    now: datetime | None = None,
    max_age_minutes: int = 30,
    impulse_max_age_minutes: int = 30,
    recent_sent_signatures: Sequence[Mapping[str, Any]] = (),
    flow_anomalies: Sequence[Mapping[str, Any]] = (),
    max_candidates: int | None = None,
) -> tuple[BreakingAlertCandidate, ...]:
    """Prefilter fresh first-source news candidates (all sources allowed) for the binary LLM gate.

    Combines:
    - First-source fast delivery (no source-tier, corroboration wait, or artificial hourly cap);
    - Event x Surprise deterministic prefilter (rejects routine coupons, FX fixing, digests);
    - Market validation (MOEX 5m impulse + news-flow anomalies);
    - Portfolio & watchlist-aware score thresholds;
    - Cross-cluster anti-duplicate guard against recent sent alerts.
    """
    if max_per_hour is not None and max_per_hour > 0:
        remaining_slots: int | None = max(0, max_per_hour - hourly_sent_count)
        if remaining_slots == 0:
            return ()
    else:
        remaining_slots = None

    if max_candidates is not None:
        candidate_cap: int | None = max_candidates
    elif remaining_slots is not None:
        candidate_cap = remaining_slots
    else:
        candidate_cap = 12
    ref_now = (
        datetime.now(tz=UTC)
        if now is None
        else (now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC))
    )
    selected: list[BreakingAlertCandidate] = []
    pos_tickers = {p.ticker.upper() for p in trader_profile.positions}
    watch_tickers = {t.upper() for t in getattr(trader_profile, "watchlist", ())}

    for c in sorted(clusters, key=lambda x: x.impact_score, reverse=True):
        if candidate_cap is not None and len(selected) >= candidate_cap:
            break
        if c.cluster_id in already_sent_ids or c.category == NewsEventCategory.NOISE:
            continue
        if (
            _is_non_breaking_media_url(c)
            or _is_hashtag_or_stub_headline(c.title, c.summary)
            or _is_digest_or_recap_headline(c.title, c.summary, ref_now=ref_now)
            or is_digest_or_reprint(c.title, c.summary)
        ):
            continue

        pub_utc = (
            c.published_at.replace(tzinfo=UTC)
            if c.published_at.tzinfo is None
            else c.published_at.astimezone(UTC)
        )
        age_minutes = (ref_now - pub_utc).total_seconds() / 60.0
        if age_minutes < -15.0 or age_minutes > max_age_minutes:
            continue

        if is_duplicate_of_recent_breaking(
            c,
            recent_sent_signatures,
            now=ref_now,
        ):
            continue

        # Variant 3: Market validation (linked MOEX 5m move + news-flow anomaly)
        moved_note = ""
        if age_minutes <= impulse_max_age_minutes:
            for t in c.tickers:
                for k, rec in moex_prices.items():
                    base = k.split("_", maxsplit=1)[0]
                    if base == t or (len(t) == 2 and base.startswith(t)):
                        chg5 = float(rec.get("change_5m_pct") or 0.0)
                        if abs(chg5) >= 0.5:
                            moved_note = f"{base} {signed_float(chg5, 2)}% за 5 мин"
                            break
                if moved_note:
                    break

        flow_note, is_silent_move = _match_flow_anomaly(c, flow_anomalies, ref_now=ref_now)

        # Variant 4: Portfolio & watchlist-aware routing
        pos_hit = next((t for t in c.tickers if t.upper() in pos_tickers), None)
        watch_hit = next((t for t in c.tickers if t.upper() in watch_tickers), None) if not pos_hit else None
        pos_warning = f"⚠️ Касается открытой позиции: {pos_hit}" if pos_hit else ""

        # Variant 2: Event x Surprise deterministic prefilter
        hard_trigger = _has_hard_trigger(c)
        if _is_routine_or_non_surprise(
            c.title,
            c.summary,
            has_hard_trigger=hard_trigger,
            moved_note=moved_note,
            pos_hit=pos_hit,
        ):
            continue

        reason = ""
        if pos_hit and c.impact_score >= 55:
            reason = "Риск по открытой позиции"
        elif (moved_note or is_silent_move) and c.impact_score >= 55:
            reason = "Новость + ценовой импульс"
        elif watch_hit and c.impact_score >= 60:
            reason = f"Новость по вотчлисту ({watch_hit})"
        elif hard_trigger and c.impact_score >= 65:
            reason = "Важное рыночное событие"
        elif c.impact_score >= 70:
            reason = "Высокая важность"
        else:
            continue

        selected.append(
            BreakingAlertCandidate(
                cluster=c,
                reason_ru=reason,
                linked_move_note=moved_note,
                position_warning=pos_warning,
                watchlist_hit=watch_hit or "",
                flow_note=flow_note,
                hard_trigger=hard_trigger,
                message_html=render_breaking_news_alert_html(
                    cluster=c,
                    linked_move_note=moved_note,
                    position_warning=pos_warning,
                ),
            )
        )
    return tuple(selected)
