"""Service managing the Weekend 'Угадай импульс' Quiz lifecycle, votes & leaderboard."""

from __future__ import annotations

import json
import logging
import os
import random
import secrets
from datetime import UTC, datetime, timedelta
from typing import Any

from tinvest_signal_engine.domain.telegram_callbacks import build_quiz_vote_keyboard
from tinvest_signal_engine.domain.weekend_quiz import (
    WeekendQuizQuestion,
    classify_quiz_outcome,
    format_quiz_leaderboard_html,
    format_quiz_question_html,
    format_quiz_reveal_html,
    score_quiz_votes,
)

logger = logging.getLogger(__name__)

KEY_QUIZ_ACTIVE = "quiz:active:v1"
KEY_QUIZ_LEADERBOARD = "quiz:leaderboard:v1"
KEY_QUIZ_USER_NAMES = "quiz:leaderboard:names:v1"

_FALLBACK_CASES: tuple[tuple[str, str, float, float, str], ...] = (
    (
        "SBER",
        "Снятие стопов сверху",
        274.5,
        -0.92,
        "• Время: среда 14:15 МСК · прокол дневного максимума на 0.25%\n• Объём: <b>4.2x</b> · Дельта: <b>−14 200 лот.</b> · OBI: <b>−0.58</b>\n• Новостей в 40 лентах: 0 (чистая микроструктура)",
    ),
    (
        "LKOH",
        "Разворот от локального дна",
        6920.0,
        1.14,
        "• Время: четверг 11:40 МСК · возврат внутрь диапазона после прокола PDL\n• Объём: <b>3.6x</b> · Дельта: <b>+9 800 лот.</b> · OBI: <b>+0.62</b>\n• Внешний фон: Brent +1.2% за час",
    ),
    (
        "NVTK",
        "Боковик на тонком рынке",
        1042.0,
        0.12,
        "• Время: пятница 18:10 МСК · перед вечерним клирингом\n• Объём: <b>1.8x</b> · Дельта: <b>+450 лот.</b> · OBI: <b>+0.08</b>\n• Спред расширен до 18 б.п.",
    ),
)


def _sample_historical_quiz_case() -> tuple[str, str, float, float, str]:
    """Sample a real recent signal from ClickHouse; fall back cleanly to anonymized MOEX snapshots."""
    try:
        from tinvest_signal_engine.services.phase6_audit import (
            _ch_query,
            _clickhouse_config,
            _safe_ch_db,
        )

        _, ch_db, _, _ = _clickhouse_config()
        ch_db = _safe_ch_db(ch_db)
        sql = f"""
        SELECT
            splitByChar('_', instrument_id)[1] AS tkr,
            signal_type,
            toFloat64(entry_price) AS entry_px,
            round(toFloat64(return_30m_bps) / 100.0, 2) AS ret_30m_pct,
            toString(toDateTime(event_at + toIntervalHour(3))) AS ts_msk
        FROM {ch_db}.shadow_signal_outcomes
        WHERE event_at >= now() - INTERVAL 21 DAY
          AND entry_price > 0
          AND return_30m_bps IS NOT NULL
        ORDER BY rand()
        LIMIT 1
        FORMAT JSONEachRow
        """
        rows = _ch_query(sql)
        if rows:
            r = rows[0]
            tkr = str(r.get("tkr") or "SBER").upper()
            stype = str(r.get("signal_type") or "signal")
            epx = float(r.get("entry_px") or 0.0)
            ret = float(r.get("ret_30m_pct") or 0.0)
            ts_msk = str(r.get("ts_msk") or "")
            if epx > 0:
                prompt = (
                    f"• Время: <b>{ts_msk[:16]} МСК</b> (активная сессия MOEX)\n"
                    f"• Паттерн: <b>{stype}</b> (тикер скрыт до развязки)\n"
                    f"• Базовая цена: <i>скрыта</i> · оценить направление на горизонте +30 мин"
                )
                return (tkr, stype, epx, ret, prompt)
    except Exception as exc:
        logger.debug("Quiz ClickHouse sample skipped: %s", exc)
    return random.choice(_FALLBACK_CASES)


def _decode_str(v: Any) -> str:
    return v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else str(v)


def load_active_quiz(rc: Any) -> WeekendQuizQuestion | None:
    if rc is None:
        return None
    try:
        raw = rc.get(KEY_QUIZ_ACTIVE)
        if not raw:
            return None
        parsed = json.loads(_decode_str(raw))
        if isinstance(parsed, dict):
            return WeekendQuizQuestion.from_dict(parsed)
    except Exception as exc:
        logger.debug("Ignored recoverable error: %s", type(exc).__name__)
    return None


def load_quiz_leaderboard(rc: Any, *, limit: int = 10) -> tuple[tuple[str, int], ...]:
    if rc is None:
        return ()
    try:
        raw = rc.zrevrange(KEY_QUIZ_LEADERBOARD, 0, limit - 1, withscores=True) or []
        names = rc.hgetall(KEY_QUIZ_USER_NAMES) or {}
        name_map = {_decode_str(k): _decode_str(v) for k, v in names.items()}
        out: list[tuple[str, int]] = []
        for uid_raw, score in raw:
            uid = _decode_str(uid_raw)
            out.append((name_map.get(uid) or f"Игрок {uid[-4:]}", int(float(score))))
        return tuple(out)
    except Exception:
        return ()


def record_quiz_vote(
    rc: Any,
    *,
    quiz_id: str,
    user_id: int | str,
    user_name: str,
    choice: str,
) -> str:
    q = load_active_quiz(rc)
    if q is None or q.quiz_id != quiz_id or q.status != "OPEN":
        return "Эта викторина уже завершена!"
    ch = (choice or "").lower()
    if ch not in {"long", "short", "skip"}:
        return "Неизвестный вариант ответа."
    uid = str(user_id)
    try:
        rc.hset(f"quiz:votes:{quiz_id}", uid, ch)
        rc.expire(f"quiz:votes:{quiz_id}", 86_400)
        rc.hset(f"quiz:names:{quiz_id}", uid, (user_name or f"Игрок {uid[-4:]}")[:32])
        rc.expire(f"quiz:names:{quiz_id}", 86_400)
        rc.hset(KEY_QUIZ_USER_NAMES, uid, (user_name or f"Игрок {uid[-4:]}")[:32])
    except Exception as exc:
        logger.debug("Quiz vote write failed: %s", exc)
    lbl = {"long": "🟢 Лонг", "short": "🔴 Шорт", "skip": "⚪ Пропуск"}[ch]
    return f"Голос принят: {lbl}! Развязка скоро."


def launch_weekend_quiz(
    rc: Any,
    *,
    chat_id: str = "",
    message_thread_id: int | None = None,
    telegram_token: str | None = None,
    resolve_minutes: int = 60,
    send: bool = True,
) -> WeekendQuizQuestion:
    tkr, stype, epx, ret, prompt = _sample_historical_quiz_case()
    now_utc = datetime.now(tz=UTC)
    resolve_utc = now_utc + timedelta(minutes=resolve_minutes)
    qid = f"q{secrets.token_hex(4)}"
    q = WeekendQuizQuestion(
        quiz_id=qid,
        created_at=now_utc.isoformat(),
        resolve_at=resolve_utc.isoformat(),
        anonymized_prompt_html=prompt,
        real_ticker=tkr,
        signal_type=stype,
        entry_price=epx,
        ret_30m_pct=ret,
        correct_choice=classify_quiz_outcome(ret),
        status="OPEN",
        chat_id=chat_id,
        message_thread_id=message_thread_id,
    )
    if send and telegram_token and chat_id:
        from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client

        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "text": format_quiz_question_html(q),
            "parse_mode": "HTML",
            "reply_markup": build_quiz_vote_keyboard(qid),
            "disable_web_page_preview": True,
        }
        if message_thread_id is not None:
            payload["message_thread_id"] = message_thread_id
        client = telegram_http_client()
        try:
            resp = client.post(f"https://api.telegram.org/bot{telegram_token}/sendMessage", json=payload)
            if resp.status_code == 200:
                mid = ((resp.json().get("result") or {}).get("message_id"))
                if mid is not None:
                    q = WeekendQuizQuestion(**{**q.to_dict(), "message_id": int(mid)})  # type: ignore[arg-type]
        finally:
            client.close()
    if rc is not None:
        rc.set(KEY_QUIZ_ACTIVE, json.dumps(q.to_dict(), ensure_ascii=False), ex=86_400)
    return q


def check_and_resolve_due_quiz_once(
    rc: Any,
    *,
    telegram_token: str,
    now: datetime | None = None,
) -> bool:
    if rc is None:
        return False
    q = load_active_quiz(rc)
    if q is None or q.status != "OPEN":
        return False
    ref_now = now or datetime.now(tz=UTC)
    try:
        resolve_dt = datetime.fromisoformat(q.resolve_at)
        if resolve_dt.tzinfo is None:
            resolve_dt = resolve_dt.replace(tzinfo=UTC)
    except ValueError:
        return False
    if ref_now < resolve_dt:
        return False
    if (ref_now - resolve_dt) > timedelta(hours=24):
        expired = WeekendQuizQuestion(**{**q.to_dict(), "status": "EXPIRED"})  # type: ignore[arg-type]
        rc.set(KEY_QUIZ_ACTIVE, json.dumps(expired.to_dict(), ensure_ascii=False), ex=86_400)
        logger.info("Expired stale unresolved quiz %s (>24h past resolve_at) without sending", q.quiz_id)
        return False

    votes_raw = rc.hgetall(f"quiz:votes:{q.quiz_id}") or {}
    names_raw = rc.hgetall(f"quiz:names:{q.quiz_id}") or {}
    votes = {_decode_str(k): _decode_str(v) for k, v in votes_raw.items()}
    names = {_decode_str(k): _decode_str(v) for k, v in names_raw.items()}
    result = score_quiz_votes(q, votes, names)
    leaderboard = load_quiz_leaderboard(rc, limit=5)

    resolved = WeekendQuizQuestion(**{**q.to_dict(), "status": "RESOLVED"})  # type: ignore[arg-type]

    if telegram_token and q.chat_id:
        from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client

        payload: dict[str, Any] = {
            "chat_id": q.chat_id,
            "text": format_quiz_reveal_html(resolved, result, leaderboard),
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if q.message_thread_id is not None:
            payload["message_thread_id"] = q.message_thread_id
        if q.message_id is not None:
            payload["reply_to_message_id"] = q.message_id
        client = telegram_http_client()
        try:
            resp = client.post(f"https://api.telegram.org/bot{telegram_token}/sendMessage", json=payload)
            if resp.status_code == 400 and "reply_to_message_id" in payload:
                logger.warning(
                    "Quiz reveal sendMessage returned HTTP 400 with reply_to_message_id (%s); retrying without reply_to",
                    resp.text[:200],
                )
                payload.pop("reply_to_message_id", None)
                resp = client.post(f"https://api.telegram.org/bot{telegram_token}/sendMessage", json=payload)
            if resp.status_code == 400:
                logger.warning(
                    "Quiz reveal sendMessage returned permanent HTTP 400 (%s); marking FAILED_DELIVERY",
                    resp.text[:200],
                )
                failed = WeekendQuizQuestion(**{**q.to_dict(), "status": "FAILED_DELIVERY"})  # type: ignore[arg-type]
                rc.set(KEY_QUIZ_ACTIVE, json.dumps(failed.to_dict(), ensure_ascii=False), ex=86_400)
                return False
            if resp.status_code != 200:
                logger.warning("Quiz reveal sendMessage returned HTTP %s; will retry", resp.status_code)
                return False
        finally:
            client.close()

    for uid, uname in result["winners"]:  # type: ignore[attr-defined]
        rc.zincrby(KEY_QUIZ_LEADERBOARD, 1, uid)
        rc.hset(KEY_QUIZ_USER_NAMES, uid, uname)
    rc.set(KEY_QUIZ_ACTIVE, json.dumps(resolved.to_dict(), ensure_ascii=False), ex=86_400)
    return True


def render_quiz_status_html(rc: Any) -> tuple[str, dict[str, object] | None]:
    q = load_active_quiz(rc)
    lb = load_quiz_leaderboard(rc, limit=5)
    if q is not None and q.status == "OPEN":
        return format_quiz_question_html(q), build_quiz_vote_keyboard(q.quiz_id)
    text = (
        "<b>🎲 Викторина «Угадай импульс» (/quiz)</b>\n"
        "• Активной викторины сейчас нет — следующий раунд запускается автоматически в субботу и воскресенье в <b>12:00 МСК</b>.\n\n"
        + format_quiz_leaderboard_html(lb)
    )
    return text, None


def run_scheduled_weekend_quiz(*, send: bool = True) -> None:
    from tinvest_signal_engine.config import load_secret
    from tinvest_signal_engine.services.market_pulse import build_redis_client

    rc = build_redis_client()
    token = (os.getenv("TELEGRAM_BOT_TOKEN") or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker") or "").strip()
    chat_id = (os.getenv("TELEGRAM_CHAT_ID") or load_secret("TELEGRAM_CHAT_ID", service_name="delivery_worker") or "").strip()
    thread_raw = (os.getenv("TELEGRAM_MESSAGE_THREAD_ID") or load_secret("TELEGRAM_MESSAGE_THREAD_ID", service_name="delivery_worker") or "").strip()
    thread_id = int(thread_raw) if thread_raw else None
    launch_weekend_quiz(
        rc,
        chat_id=chat_id,
        message_thread_id=thread_id,
        telegram_token=token,
        resolve_minutes=60,
        send=send,
    )
