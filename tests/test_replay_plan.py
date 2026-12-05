"""
리플레이 Producer 발행 계획 테스트 (Kafka 없이 plan만 검증)
"""
import random
from datetime import date, datetime, timedelta

from replay_producer import build_hourly_table, plan_replay

REPLAY_DATE = date(2026, 12, 1)


def _items():
    """KPX 응답 형태: 두 날짜가 섞여 있고, tradeNo는 1~24"""
    items = []
    for ymd, base in (("20261001", 1.0), ("20261002", 2.0)):
        for region in ("서울시", "부산시", "인천시", "대구시", "대전시"):
            for trade_no in range(1, 25):
                items.append({"tradeYmd": ymd, "regionNm": region, "tradeNo": str(trade_no),
                              "amgo": str(base * trade_no)})
    items.append({"tradeYmd": "20261002", "regionNm": "제주도", "tradeNo": "12", "amgo": "999"})
    return items


def test_hourly_table_uses_latest_date_and_known_cities():
    source_date, table = build_hourly_table(_items())
    assert source_date == "20261002"
    assert len(table) == 5 * 24              # 제주도는 대상 도시가 아님
    assert table[("서울", 12)] == 24000.0        # 최근 날짜(2.0 * 12) 값
    assert table[("서울", 0)] == 48000.0         # tradeNo 24 → 0시


def test_no_late_injection_means_everything_arrives_within_ten_minutes():
    _, table = build_hourly_table(_items())
    plan = plan_replay(table, REPLAY_DATE, range(0, 24), 0.0, 5, random.Random(1))

    gen = [p for p in plan if p[1] == "generation"]
    assert len(gen) == 5 * 24
    for send_hour, _, record, arrived in gen:
        event = datetime.fromisoformat(record["timestamp"])
        assert timedelta(0) <= arrived - event <= timedelta(minutes=10)
        assert send_hour == event.hour


def test_injected_late_records_arrive_two_to_three_hours_later():
    _, table = build_hourly_table(_items())
    plan = plan_replay(table, REPLAY_DATE, range(0, 24), 1.0, 5, random.Random(1))

    for send_hour, topic, record, arrived in plan:
        if topic != "generation":
            continue
        event = datetime.fromisoformat(record["timestamp"])
        assert timedelta(hours=2) <= arrived - event < timedelta(hours=4)
        assert send_hour in (event.hour + 2, event.hour + 3)


def test_ids_include_replay_date_and_values_are_real_kpx_values():
    _, table = build_hourly_table(_items())
    plan = plan_replay(table, REPLAY_DATE, range(12, 13), 0.0, 5, random.Random(1))
    seoul = [p[2] for p in plan if p[1] == "generation" and p[2]["city"] == "서울"][0]
    assert seoul["id"] == "kpx-서울-2026-12-01-12"
    assert seoul["timestamp"] == "2026-12-01T12:00:00"
    assert seoul["generation_kwh"] == 24000.0


def test_demand_is_generated_for_each_replayed_hour_on_replay_date():
    _, table = build_hourly_table(_items())
    plan = plan_replay(table, REPLAY_DATE, range(0, 24), 0.2, 5, random.Random(1))
    demand = [p[2] for p in plan if p[1] == "demand"]
    assert len(demand) == 24 * 5
    assert {d["timestamp"][:10] for d in demand} == {"2026-12-01"}


def test_same_seed_gives_same_plan():
    _, table = build_hourly_table(_items())
    ids_a = [p[2]["id"] for p in plan_replay(table, REPLAY_DATE, range(0, 24), 0.2, 5, random.Random(7))
             if p[1] == "generation" and p[0] != int(p[2]["timestamp"][11:13])]
    ids_b = [p[2]["id"] for p in plan_replay(table, REPLAY_DATE, range(0, 24), 0.2, 5, random.Random(7))
             if p[1] == "generation" and p[0] != int(p[2]["timestamp"][11:13])]
    assert ids_a == ids_b and len(ids_a) > 0
