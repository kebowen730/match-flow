import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from app.config import settings
from app.consumer import start_consumers, stop_consumers
from app.models import GameEvent, GameEventResponse
from app.producer import is_connected, send_event, start_producer, stop_producer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting Kafka producer and consumers...")
    await start_producer()
    await start_consumers()
    yield
    logger.info("Shutting down Kafka producer and consumers...")
    await stop_consumers()
    await stop_producer()


app = FastAPI(
    title="MatchFlow",
    description="Live sports scores streaming through Kafka in real time",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health():
    kafka_ok = is_connected()
    status = "ok" if kafka_ok else "degraded"
    code = 200 if kafka_ok else 503
    return JSONResponse(
        status_code=code,
        content={"status": status, "kafka_connected": kafka_ok},
    )


@app.post("/games/events", response_model=GameEventResponse)
async def publish_game_event(event: GameEvent):
    """Publish a game event to the Kafka topic."""
    try:
        await send_event(
            topic=settings.kafka_topic,
            key=event.game_id,
            value={
                "game_id": event.game_id,
                "event_type": event.event_type.value,
                "team": event.team,
                "player": event.player,
                "period": event.period,
                "detail": event.detail,
                "occurred_at": event.occurred_at.isoformat(),
            },
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to publish event: {e}")

    return GameEventResponse(
        status="published",
        topic=settings.kafka_topic,
        game_id=event.game_id,
        event_type=event.event_type.value,
        timestamp=event.occurred_at.isoformat(),
    )
