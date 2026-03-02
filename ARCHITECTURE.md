# Architecture: MatchFlow

This document explains how MatchFlow works — from HTTP request to Kafka processing and back.

---

## Table of Contents

1. [High-Level Overview](#high-level-overview)
2. [Infrastructure: Docker Compose](#infrastructure-docker-compose)
3. [Configuration: `app/config.py`](#configuration-appconfigpy)
4. [Data Models: `app/models.py`](#data-models-appmodelspy)
5. [The Kafka Producer: `app/producer.py`](#the-kafka-producer-appproducerpy)
6. [The Kafka Consumers: `app/consumer.py`](#the-kafka-consumers-appconsumerpy)
7. [The FastAPI Application: `app/main.py`](#the-fastapi-application-appmainpy)
8. [Request Lifecycle: End-to-End Flow](#request-lifecycle-end-to-end-flow)
9. [Key Concepts Explained](#key-concepts-explained)

---

## High-Level Overview

```
┌──────────┐       ┌──────────────┐       ┌─────────────┐
│  Client  │──────▶│   FastAPI    │──────▶│    Kafka     │
│ (curl/)  │ HTTP  │   (uvicorn)  │produce│   Broker     │
│ browser  │ POST  │              │       │              │
└──────────┘       └──────────────┘       └──────┬──────┘
                                                  │
                          consume                 │
                   ┌──────────────┐              │
                   │  Scoreboard  │◀─────────────┤
                   │  Consumer    │              │
                   └──────────────┘              │
                   ┌──────────────┐              │
                   │    Stats     │◀─────────────┤
                   │  Consumer    │              │
                   └──────────────┘              │
                   ┌──────────────┐              │
                   │   Alerts     │◀─────────────┘
                   │  Consumer    │
                   └──────────────┘
```

The application is a single Python process running concurrently:

1. **A FastAPI web server** that accepts HTTP requests and publishes game events to Kafka.
2. **Three background Kafka consumers** that each process events independently:
   - **Scoreboard** — maintains live scores per game
   - **Stats** — tracks per-player goal counts and fouls
   - **Alerts** — detects hat tricks, blowouts, and game endings

---

## Infrastructure: Docker Compose

**File:** `docker-compose.yml`

The `docker-compose.yml` runs two services that together form the Kafka infrastructure:

### Zookeeper

Apache ZooKeeper is a coordination service that Kafka depends on for broker registration, topic metadata, and leader election.

### Kafka Broker

The actual Kafka message broker. Key configuration:

- **`KAFKA_BROKER_ID: 1`** — Unique broker ID.
- **`KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181`** — ZooKeeper connection.
- **`KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092`** — Advertised to clients on the host machine.
- **`KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1`** — Required for single-broker setups.

---

## Configuration: `app/config.py`

```python
class Settings(BaseSettings):
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "game-events"

    class Config:
        env_file = ".env"
```

| Setting | Default | Purpose |
|---|---|---|
| `kafka_bootstrap_servers` | `localhost:9092` | Initial broker address for cluster discovery. |
| `kafka_topic` | `game-events` | The Kafka topic for all game events. |

---

## Data Models: `app/models.py`

### EventType

An enum of valid game event types:

- `game_start`, `game_end` — game lifecycle
- `goal`, `foul` — in-game actions
- `period_start`, `period_end` — period boundaries

### GameEvent (request body)

| Field | Type | Required | Description |
|---|---|---|---|
| `game_id` | `str` | Yes | Unique game identifier (used as Kafka key) |
| `event_type` | `EventType` | Yes | Type of event |
| `team` | `str` | No | Team name |
| `player` | `str` | No | Player name |
| `period` | `int` | No | Period/half number |
| `detail` | `str` | No | Additional context (e.g., "Yellow card") |
| `occurred_at` | `datetime` | Yes | When the event occurred |

### GameEventResponse (response body)

Returns `status`, `topic`, `game_id`, `event_type`, and `timestamp`.

---

## The Kafka Producer: `app/producer.py`

A global `AIOKafkaProducer` singleton with orjson serialization, lz4 compression, and batching (`linger_ms=10`). The `send_event()` function uses `send_and_wait()` to ensure broker acknowledgment before returning an HTTP response.

---

## The Kafka Consumers: `app/consumer.py`

Three independent consumer groups process the same `game-events` topic:

### Scoreboard (`group_id: "scoreboard"`)

Maintains an in-memory `_scores` dict mapping `game_id → {team: goals}`. On each `goal` event, increments the team's score and logs the current scoreline. Logs game start/end events.

### Stats (`group_id: "stats"`)

Tracks `_player_goals` dict mapping `game_id → {player: goals}`. Logs per-player goal counts after each goal and foul events.

### Alerts (`group_id: "alerts"`)

Detects notable situations:
- **Hat trick** — a player scores 3+ goals in a game
- **Blowout** — 5+ goal difference between teams
- **Game end** — logs final score when a game ends

### Core loop

All three consumers share the same `_consume` async loop with:
- Manual offset commits (`enable_auto_commit=False`)
- Exponential backoff retry on errors (up to 30s)
- Graceful cancellation via `asyncio.CancelledError`

---

## The FastAPI Application: `app/main.py`

### Lifespan Management

The `lifespan` context manager starts the producer and all three consumers on startup, and stops them in reverse order on shutdown.

### Endpoints

**`GET /health`** — Returns Kafka connection status (`ok` or `degraded`).

**`POST /games/events`** — Accepts a `GameEvent`, serializes it (converting `event_type` to its string value and `occurred_at` to ISO format), publishes to Kafka, and returns a `GameEventResponse`.

---

## Request Lifecycle: End-to-End Flow

```bash
curl -X POST http://localhost:8000/games/events \
  -H "Content-Type: application/json" \
  -d '{"game_id": "game-001", "event_type": "goal", "team": "Home", "player": "Messi", "period": 1, "occurred_at": "2026-02-24T15:23:00Z"}'
```

1. **uvicorn** receives the HTTP request.
2. **FastAPI** validates the JSON body against `GameEvent`.
3. The handler serializes the event and calls `send_event()` with `game_id` as the Kafka key.
4. The **producer** sends the record to the `game-events` topic and waits for broker acknowledgment.
5. The handler returns a `GameEventResponse`.
6. Meanwhile, three background consumers independently fetch the message:
   - **Scoreboard** logs: `[SCOREBOARD] Game game-001: Home 1`
   - **Stats** logs: `[STATS] Messi has 1 goal(s) in game game-001`
   - **Alerts** checks for hat tricks and blowouts (none yet)

---

## Key Concepts Explained

### Why async (aiokafka)?

`aiokafka` uses non-blocking `asyncio` sockets, so the event loop can handle HTTP requests and poll Kafka concurrently without threads.

### Topics and Partitions

The `game-events` topic auto-creates with 1 partition. All game events for the same `game_id` go to the same partition (keyed by `game_id`), guaranteeing per-game ordering.

### Consumer Groups

Each consumer group (`scoreboard`, `stats`, `alerts`) independently reads all messages from the topic. Kafka tracks each group's offset separately, so they process events at their own pace without interfering.

### Message Keys

The `game_id` is used as the Kafka message key. This ensures all events for a given game go to the same partition, maintaining chronological order within a game.
