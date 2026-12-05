"""
지연 판정(lateness.py) 단위 테스트
- 지연 = 도착 시각(Kafka 레코드 타임스탬프) - 발생 시각(timestamp)
- 기준(60분)을 넘으면 is_late=True
"""
from datetime import datetime, timedelta, timezone

from lateness import (
    EVENT_TZ,
    arrival_time_from_kafka,
    lateness,
    mark_lateness,
)

THRESHOLD = timedelta(minutes=60)


def _record(ts: str) -> dict:
    return {"id": "g-1", "timestamp": ts, "city": "서울", "generation_kwh": 10.0}


def _kst(*args) -> datetime:
    return datetime(*args, tzinfo=EVENT_TZ)


def test_on_time_record_is_not_late():
    record = mark_lateness(_record("2026-12-01T10:00:00"), _kst(2026, 12, 1, 10, 5), THRESHOLD)
    assert record["is_late"] is False


def test_record_arriving_after_threshold_is_late():
    record = mark_lateness(_record("2026-12-01T10:00:00"), _kst(2026, 12, 1, 11, 1), THRESHOLD)
    assert record["is_late"] is True


def test_exactly_threshold_is_not_late():
    """경계값 테스트 - 기준(60분)과 딱 같을 때"""
    record = mark_lateness(_record("2026-12-01T10:00:00"), _kst(2026, 12, 1, 11, 0), THRESHOLD)
    assert record["is_late"] is False


def test_future_event_time_is_not_late():
    """발생 시각이 도착보다 뒤(시계 오차 등)여도 지연으로 보지 않는다."""
    assert lateness(_record("2026-12-01T12:00:00"), _kst(2026, 12, 1, 10, 0)) == timedelta(0)


def test_naive_timestamp_is_read_as_kst():
    """timestamp에 시간대가 없으면 한국 시간으로 본다. UTC 01:30 = KST 10:30 → 30분 지연."""
    arrived_utc = datetime(2026, 12, 1, 1, 30, tzinfo=timezone.utc)
    assert lateness(_record("2026-12-01T10:00:00"), arrived_utc) == timedelta(minutes=30)


def test_arrived_at_is_stored_as_kst_without_timezone():
    """ utc가 한국 시간으로 변환 잘 되는지 테스트"""
    arrived_utc = datetime(2026, 12, 1, 1, 30, tzinfo=timezone.utc)
    record = mark_lateness(_record("2026-12-01T10:00:00"), arrived_utc, THRESHOLD)
    assert record["arrived_at"] == "2026-12-01T10:30:00"


def test_kafka_timestamp_ms_is_converted():
    ms = int(_kst(2026, 12, 1, 10, 0).timestamp() * 1000)
    assert arrival_time_from_kafka(ms) == _kst(2026, 12, 1, 10, 0)


def test_missing_kafka_timestamp_falls_back_to_now():
    before = datetime.now(timezone.utc)
    arrived = arrival_time_from_kafka(None)
    assert before <= arrived <= datetime.now(timezone.utc)
