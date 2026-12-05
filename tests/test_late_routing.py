"""
파이프라인 지연 라우팅 테스트
- 지연 레코드도 DB·MinIO에는 저장된다 (원본 보존, 마트 집계에 반영)
- 지연 레코드는 매칭 버퍼(target_buffer)에 들어가지 않는다
- timestamp 형식이 틀리면 data_error로 DLQ에 간다
"""
from datetime import datetime
from unittest.mock import MagicMock, patch

from lateness import EVENT_TZ

with patch("kafka.KafkaProducer", return_value=MagicMock()):
    import pipeline


def _gen(id_, ts, is_late=None):
    record = {
        "id": id_, "timestamp": ts, "city": "서울",
        "location_lat": 37.5665, "location_lon": 126.9780, "generation_kwh": 120.5,
    }
    if is_late is not None:
        record["is_late"] = is_late
    return record


@patch("pipeline.send_to_dlq")
@patch("pipeline.upload_raw_data")
@patch("pipeline.upsert_generation")
@patch("pipeline.validate_generation_stats", return_value=(True, [], None))
def test_late_record_is_saved_but_not_sent_to_matching(_ge, mock_upsert, mock_upload, mock_dlq):
    on_time = _gen("gen-on-time", "2026-12-01T10:00:00", is_late=False)
    late = _gen("gen-late", "2026-12-01T07:00:00", is_late=True)
    target_buffer = []

    pipeline.process_ge_batch([on_time, late], "generation", MagicMock(), target_buffer)

    saved_ids = [c.args[0]["id"] for c in mock_upsert.call_args_list]
    assert saved_ids == ["gen-on-time", "gen-late"]          # 둘 다 저장
    assert mock_upload.call_count == 2                        # 원본도 둘 다 보존
    assert [r["id"] for r in target_buffer] == ["gen-on-time"]  # 매칭엔 제때 온 것만
    mock_dlq.assert_not_called()                              # 지연은 오류가 아니다


@patch("pipeline.send_to_dlq")
def test_process_generation_marks_lateness_from_arrival_time(_dlq):
    buffer = []
    arrived = datetime(2026, 12, 1, 12, 30, tzinfo=EVENT_TZ)

    pipeline.process_generation(_gen("a", "2026-12-01T12:00:00"), buffer, arrived)  # 30분
    pipeline.process_generation(_gen("b", "2026-12-01T10:00:00"), buffer, arrived)  # 2시간 30분

    assert [(r["id"], r["is_late"]) for r in buffer] == [("a", False), ("b", True)]
    assert buffer[0]["arrived_at"] == "2026-12-01T12:30:00"


@patch("pipeline.send_to_dlq")
def test_invalid_timestamp_goes_to_dlq_as_data_error(mock_dlq):
    buffer = []
    pipeline.process_generation(_gen("bad", "어제 오후"), buffer, datetime.now(EVENT_TZ))

    assert buffer == []
    args, kwargs = mock_dlq.call_args
    assert kwargs["error_type"] == "data_error"
    assert "ISO 8601" in args[1]    # 오류 메시지에 timestamp는 ISO 8601 형식이어야 한다는 내용이 포함되어야 한다