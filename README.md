# MatchFlow

Live sports scores streaming through Kafka in real time. Game events (goals, fouls, period changes) are published to Kafka and processed by domain-specific consumers that maintain scoreboards, track player stats, and trigger alerts.

## Project Structure

```
test-app/
├── app/
│   ├── __init__.py
│   ├── config.py        # Settings via pydantic-settings
│   ├── consumer.py      # Async Kafka consumers (scoreboard, stats, alerts)
│   ├── main.py          # FastAPI app and routes
│   ├── models.py        # Pydantic domain models (GameEvent, EventType)
│   └── producer.py      # Async Kafka producer
├── docker-compose.yml   # Kafka + Zookeeper infrastructure
├── requirements.txt
└── README.md
```

## Prerequisites

- Python 3.11+
- Docker and Docker Compose

## Getting Started

### 1. Start Kafka

```bash
docker compose up -d
```

Wait for Kafka to be ready. You can verify with:

```bash
docker compose logs kafka | grep "started"
```

### 2. Create a virtual environment and install dependencies

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 3. Run the application

```bash
uvicorn app.main:app --reload
```

The API is now running at `http://localhost:8000`.

## Usage

### Health check

```bash
curl http://localhost:8000/health
```

### Publish game events

Start a game:

```bash
curl -X POST http://localhost:8000/games/events \
  -H "Content-Type: application/json" \
  -d '{
    "game_id": "game-001",
    "event_type": "game_start",
    "period": 1,
    "occurred_at": "2026-02-24T15:00:00Z"
  }'
```

Record a goal:

```bash
curl -X POST http://localhost:8000/games/events \
  -H "Content-Type: application/json" \
  -d '{
    "game_id": "game-001",
    "event_type": "goal",
    "team": "Home",
    "player": "Messi",
    "period": 1,
    "occurred_at": "2026-02-24T15:23:00Z"
  }'
```

Record a foul:

```bash
curl -X POST http://localhost:8000/games/events \
  -H "Content-Type: application/json" \
  -d '{
    "game_id": "game-001",
    "event_type": "foul",
    "team": "Away",
    "player": "Ramos",
    "period": 1,
    "detail": "Yellow card",
    "occurred_at": "2026-02-24T15:30:00Z"
  }'
```

End the game:

```bash
curl -X POST http://localhost:8000/games/events \
  -H "Content-Type: application/json" \
  -d '{
    "game_id": "game-001",
    "event_type": "game_end",
    "occurred_at": "2026-02-24T16:45:00Z"
  }'
```

Response:

```json
{
  "status": "published",
  "topic": "game-events",
  "game_id": "game-001",
  "event_type": "goal",
  "timestamp": "2026-02-24T15:23:00+00:00"
}
```

Check the uvicorn terminal output to see `[SCOREBOARD]`, `[STATS]`, and `[ALERT]` log lines from the consumers.

### API docs

FastAPI auto-generates interactive documentation:

- Swagger UI: http://localhost:8000/docs
- ReDoc: http://localhost:8000/redoc

## Configuration

Configuration is managed through environment variables (or a `.env` file):

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `game-events` | Topic to produce/consume |

## Shutting Down

```bash
# Stop the FastAPI app with Ctrl+C, then:
docker compose down
```
