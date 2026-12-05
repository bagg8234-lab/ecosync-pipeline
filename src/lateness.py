import os
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

EVENT_TZ = ZoneInfo(os.getenv("EVENT_TIMEZONE", "Asia/Seoul"))

LATE_THRESHOLD = timedelta(minutes=float(os.getenv("LATE_THRESHOLD_MINUTES", "60")))

def event_time_of(record: dict) -> datetime:
    """레코드의 발생 시각(시간대 포함)."""
    ts = datetime.fromisoformat(record["timestamp"])
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=EVENT_TZ)
    
    return ts

def arrival_time_from_kafka(timestamp_ms) -> datetime:
    """Kafka 레코드 타임스탬프(ms)를 도착 시각으로. 없으면 지금."""
    if timestamp_ms is None or timestamp_ms < 0:
        return datetime.now(timezone.utc)
    return datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)

def lateness(record: dict, arrived_at: datetime) -> timedelta:
    """레코드의 발생 시각과 현재 시각의 차이."""
    
    return max(arrived_at - event_time_of(record), timedelta(0))

def mark_lateness(record:dict, arrived_at: datetime, threshold: timedelta = None) -> dict:
    """레코드에 arrivead_at(한국시간, 시간대 없는 문자열)과 is_late(지연 여부) 필드를 추가."""
    threshold = LATE_THRESHOLD if threshold is None else threshold
    record["arrived_at"] = arrived_at.astimezone(EVENT_TZ).replace(tzinfo=None).isoformat()
    record["is_late"] = lateness(record, arrived_at) > threshold
    return record