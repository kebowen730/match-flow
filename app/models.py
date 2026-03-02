from datetime import datetime
from enum import Enum
from typing import Optional

from pydantic import BaseModel


class EventType(str, Enum):
    game_start = "game_start"
    game_end = "game_end"
    goal = "goal"
    foul = "foul"
    period_start = "period_start"
    period_end = "period_end"


class GameEvent(BaseModel):
    game_id: str
    event_type: EventType
    team: Optional[str] = None
    player: Optional[str] = None
    period: Optional[int] = None
    detail: Optional[str] = None
    occurred_at: datetime


class GameEventResponse(BaseModel):
    status: str
    topic: str
    game_id: str
    event_type: str
    timestamp: str
