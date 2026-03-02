import asyncio
import logging

import orjson
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError

from app.config import settings

logger = logging.getLogger(__name__)

MAX_BACKOFF_SECONDS = 30

_consumer_tasks: dict[str, asyncio.Task] = {}

# ── In-memory state (demo only) ─────────────────────────────────────

_scores: dict[str, dict[str, int]] = {}  # game_id -> {team: goals}
_player_goals: dict[str, dict[str, int]] = {}  # game_id -> {player: goals}
_alert_scores: dict[str, dict[str, int]] = {}  # alerts-private: game_id -> {team: goals}
_alert_player_goals: dict[str, dict[str, int]] = {}  # alerts-private: game_id -> {player: goals}


# ── Handlers ──────────────────────────────────────────────────────────


def _handle_scoreboard(msg):
    event = msg.value
    game_id = event.get("game_id", "unknown")
    event_type = event.get("event_type")

    if event_type == "game_start":
        _scores[game_id] = {}
        logger.info("[SCOREBOARD] Game %s started", game_id)
    elif event_type == "goal":
        team = event.get("team", "unknown")
        if game_id not in _scores:
            _scores[game_id] = {}
        _scores[game_id][team] = _scores[game_id].get(team, 0) + 1
        score_line = " - ".join(f"{t} {g}" for t, g in _scores[game_id].items())
        logger.info("[SCOREBOARD] Game %s: %s", game_id, score_line)
    elif event_type == "game_end":
        score_line = " - ".join(
            f"{t} {g}" for t, g in _scores.get(game_id, {}).items()
        )
        logger.info("[SCOREBOARD] Game %s ended. Final: %s", game_id, score_line)


def _handle_stats(msg):
    event = msg.value
    game_id = event.get("game_id", "unknown")
    event_type = event.get("event_type")
    player = event.get("player")

    if event_type == "goal" and player:
        if game_id not in _player_goals:
            _player_goals[game_id] = {}
        _player_goals[game_id][player] = _player_goals[game_id].get(player, 0) + 1
        logger.info(
            "[STATS] %s has %d goal(s) in game %s",
            player,
            _player_goals[game_id][player],
            game_id,
        )
    elif event_type == "foul" and player:
        logger.info("[STATS] Foul by %s in game %s", player, game_id)


def _handle_alerts(msg):
    event = msg.value
    game_id = event.get("game_id", "unknown")
    event_type = event.get("event_type")

    if event_type == "game_start":
        _alert_scores[game_id] = {}
        _alert_player_goals[game_id] = {}

    elif event_type == "goal":
        team = event.get("team", "unknown")
        player = event.get("player")

        if game_id not in _alert_scores:
            _alert_scores[game_id] = {}
        _alert_scores[game_id][team] = _alert_scores[game_id].get(team, 0) + 1

        if player:
            if game_id not in _alert_player_goals:
                _alert_player_goals[game_id] = {}
            _alert_player_goals[game_id][player] = _alert_player_goals[game_id].get(player, 0) + 1
            goals = _alert_player_goals[game_id][player]
            if goals >= 3:
                logger.info("[ALERT] HAT TRICK! %s has %d goals in game %s", player, goals, game_id)

        scores = _alert_scores.get(game_id, {})
        values = list(scores.values())
        if len(values) >= 2:
            diff = abs(values[0] - values[1])
            if diff >= 5:
                logger.info("[ALERT] BLOWOUT! %d-goal difference in game %s", diff, game_id)

    elif event_type == "game_end":
        score_line = " - ".join(
            f"{t} {g}" for t, g in _alert_scores.get(game_id, {}).items()
        )
        logger.info("[ALERT] Game %s has ended. Final score: %s", game_id, score_line)


CONSUMER_GROUPS = {
    "scoreboard": _handle_scoreboard,
    "stats": _handle_stats,
    "alerts": _handle_alerts,
}


# ── Core loop ─────────────────────────────────────────────────────────


async def _consume(group_id: str, handler):
    backoff = 1
    while True:
        try:
            consumer = AIOKafkaConsumer(
                settings.kafka_topic,
                bootstrap_servers=settings.kafka_bootstrap_servers,
                group_id=group_id,
                key_deserializer=lambda m: m.decode() if m else None,
                value_deserializer=lambda m: orjson.loads(m),
                auto_offset_reset="earliest",
                enable_auto_commit=False,
            )
            await consumer.start()
            logger.info(
                "Kafka consumer [%s] started on topic '%s'",
                group_id,
                settings.kafka_topic,
            )
            backoff = 1
            try:
                async for msg in consumer:
                    handler(msg)
                    await consumer.commit()
            finally:
                await consumer.stop()
        except asyncio.CancelledError:
            raise
        except KafkaError as e:
            logger.error("Consumer [%s] Kafka error: %s — retrying in %ds", group_id, e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)
        except Exception as e:
            logger.error("Consumer [%s] unexpected error: %s — retrying in %ds", group_id, e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)


# ── Lifecycle ─────────────────────────────────────────────────────────


async def start_consumers():
    for group_id, handler in CONSUMER_GROUPS.items():
        task = asyncio.create_task(_consume(group_id, handler))
        _consumer_tasks[group_id] = task


async def stop_consumers():
    for group_id, task in _consumer_tasks.items():
        task.cancel()
    for group_id, task in _consumer_tasks.items():
        try:
            await task
        except asyncio.CancelledError:
            pass
    _consumer_tasks.clear()
