"""Bounded Redis store for prediction duel rounds (/bet) and quiz/duel ratings (/rating)."""

from __future__ import annotations

import json
import logging
from typing import Any

from tinvest_signal_engine.domain.market_games import PredictionRound

logger = logging.getLogger(__name__)

REDIS_BET_ROUNDS_KEY = "games:bet:rounds:v1"
REDIS_GAMES_SCORES_KEY = "games:scores:v1"


class RedisMarketGamesStore:
    def __init__(self, redis_client: Any) -> None:
        self._rc = redis_client

    def load_rounds(self) -> list[PredictionRound]:
        raw = self._rc.get(REDIS_BET_ROUNDS_KEY)
        if not raw:
            return []
        try:
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            items = json.loads(text)
            if isinstance(items, list):
                return [PredictionRound.from_dict(x) for x in items if isinstance(x, dict)]
        except Exception as exc:
            logger.debug("Failed loading prediction rounds from Redis: %s", exc)
        return []

    def save_rounds(self, rounds: list[PredictionRound]) -> None:
        bounded = rounds[-20:]
        self._rc.set(
            REDIS_BET_ROUNDS_KEY,
            json.dumps([r.to_dict() for r in bounded], ensure_ascii=False),
            ex=86_400,
        )

    def load_scores(self) -> dict[str, dict[str, Any]]:
        raw = self._rc.get(REDIS_GAMES_SCORES_KEY)
        if not raw:
            return {}
        try:
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            data = json.loads(text)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def record_score(
        self,
        *,
        user_id: str,
        user_name: str,
        kind: str,  # quiz | bet
        correct: bool,
    ) -> dict[str, Any]:
        scores = self.load_scores()
        entry = scores.get(user_id) or {
            "name": user_name,
            "quiz_ok": 0,
            "quiz_total": 0,
            "bet_ok": 0,
            "bet_total": 0,
            "streak": 0,
            "points": 0,
        }
        entry["name"] = user_name
        if kind == "quiz":
            entry["quiz_total"] = int(entry.get("quiz_total") or 0) + 1
            if correct:
                entry["quiz_ok"] = int(entry.get("quiz_ok") or 0) + 1
                entry["points"] = int(entry.get("points") or 0) + 1
        elif kind == "bet":
            entry["bet_total"] = int(entry.get("bet_total") or 0) + 1
            if correct:
                entry["bet_ok"] = int(entry.get("bet_ok") or 0) + 1
                entry["streak"] = int(entry.get("streak") or 0) + 1
                entry["points"] = int(entry.get("points") or 0) + 3
            else:
                entry["streak"] = 0
        scores[user_id] = entry
        if len(scores) > 100:
            scores = dict(list(scores.items())[-100:])
        self._rc.set(REDIS_GAMES_SCORES_KEY, json.dumps(scores, ensure_ascii=False))
        return entry
