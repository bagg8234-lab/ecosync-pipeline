"""
매칭 엔진 테스트
- 같은 날짜끼리만 매칭된다 (event time 기준)
- 미매칭 사유: 그 날짜 발전 데이터가 없으면 "발전 데이터 미수신", 있는데 모자라면 "공급 가용량 부족"
"""
from matching_engine import (
    REASON_NO_GENERATION,
    REASON_SHORTAGE,
    match_generation_to_demand,
)


def _gen(id_, date, kwh, city="서울"):
    return {"id": id_, "timestamp": f"{date}T12:00:00", "city": city,
            "location_lat": 37.5665, "location_lon": 126.9780, "generation_kwh": kwh}


def _dem(id_, date, kwh, city="서울"):
    return {"id": id_, "timestamp": f"{date}T12:10:00", "city": city,
            "location_lat": 37.57, "location_lon": 126.98, "demand_kwh": kwh}


def test_demand_without_generation_on_that_date_is_marked_missing():
    trades, unmatched = match_generation_to_demand(
        [_gen("g1", "2026-10-01", 500)],          # 61일 전 날짜 발전량
        [_dem("d1", "2026-12-01", 100)],          # 오늘 수요
    )
    assert trades == []
    assert [(u["demand_id"], u["reason"]) for u in unmatched] == [("d1", REASON_NO_GENERATION)]


def test_insufficient_supply_is_marked_shortage():
    trades, unmatched = match_generation_to_demand(
        [_gen("g1", "2026-12-01", 30)],
        [_dem("d1", "2026-12-01", 100)],
    )
    assert sum(t["matched_kwh"] for t in trades) == 30
    assert unmatched[0]["reason"] == REASON_SHORTAGE
    assert unmatched[0]["unmatched_kwh"] == 70


def test_trade_date_is_event_date_not_processing_date():
    trades, _ = match_generation_to_demand(
        [_gen("g1", "2026-12-01", 200)],
        [_dem("d1", "2026-12-01", 100)],
    )
    assert trades[0]["trade_date"] == "2026-12-01"
    assert trades[0]["matched_kwh"] == 100
