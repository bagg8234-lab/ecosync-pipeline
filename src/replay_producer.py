"""
리플레이 Producer — KPX 실제 발전량을 현재 날짜로 옮겨 재생

왜 필요한가:
  KPX 태양광 발전량 API는 지연되고 있으므로, 수요는 오늘 날짜라 날짜별 매칭이 0건이 되고,
  실시간 처리와 지연 대응을 검증할 수 없다.

무엇을 하나:
  1. KPX API에서 가장 최근 하루치(도시별·시간별) 발전량을 받는다. 값과 시간 패턴은 실제 그대로다.
  2. 날짜만 재생 날짜(기본: 오늘)로 바꿔, 0시부터 시간 단위로 가상 시계를 돌리며 발행한다.
     실제로 24시간을 기다리지 않도록 가상 1시간 = 실제 --step-seconds초로 압축한다.
  3. Kafka 레코드 타임스탬프 = 가상 시계의 "도착 시각". 파이프라인은 이 값으로 지연을 판정한다.
  4. 일부 발전량 레코드(--late-ratio)는 일부러 2~3시간(가상) 늦게 발행한다.
  5. 주입한 지연 레코드 id를 logs/replay_summary.json에 남긴다.

사용법 (컨테이너 안):
  python src/replay_producer.py                       # 오늘 날짜로 24시간 재생, 지연 20%
  python src/replay_producer.py --late-ratio 0.3 --step-seconds 1
  python src/replay_producer.py --save-snapshot logs/kpx_snapshot.json   # 받은 KPX 데이터 저장
  python src/replay_producer.py --snapshot logs/kpx_snapshot.json        # 저장한 데이터로 재생(API 호출 없음)

"""

import argparse
import json
import os
import random
import time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import requests

from data_generator import LOCATIONS, generate_demand_data
from generation_api import CITY_TO_REGION

KST = ZoneInfo("Asia/Seoul")
# kafka_producer.py는 import 시점에 Kafka에 연결하므로 좌표는 data_generator에서 가져온다
CITY_COORDS = {loc["city"]: {"lat": loc["lat"], "lon": loc["lon"]} for loc in LOCATIONS}
KPX_URL = "https://apis.data.go.kr/B552115/PvAmountByLocHr/getPvAmountByLocHr"
SUMMARY_PATH = os.path.join(os.path.dirname(__file__), "..", "logs", "replay_summary.json")


# ------------------------------------------------------------
# 1. KPX 하루치 발전량
# ------------------------------------------------------------

def fetch_kpx_items() -> list[dict]:
    """날짜 없이 호출 → API가 가진 최신 데이터 (실제로는 예전 데이터)."""
    params = {
        "serviceKey": os.getenv("KPX_API_KEY"),
        "pageNo": 1,
        "numOfRows": 1000,
        "dataType": "JSON",
    }
    response = requests.get(KPX_URL, params=params, timeout=10)
    response.raise_for_status()
    return response.json()["response"]["body"]["items"]["item"]


def build_hourly_table(items: list[dict]) -> tuple[str, dict]:
    """
    KPX 응답 → {(도시, 시): 발전량}.
    응답에 여러 날짜가 섞여 있으면 가장 최근 날짜만 쓴다.
    tradeNo를 시(hour)로 쓰는 것은 기존 generation_api.py와 같고, 24는 0시로 본다.
    """
    region_to_city = {region: city for city, region in CITY_TO_REGION.items()}
    source_date = max(i["tradeYmd"] for i in items if i.get("regionNm") in region_to_city)

    table = {}
    for item in items:
        city = region_to_city.get(item.get("regionNm"))
        if city is None or item.get("tradeYmd") != source_date:
            continue
        hour = int(item["tradeNo"]) % 24
        table[(city, hour)] = float(item.get("amgo") or 0) * 1000  # kW → kWh
    return source_date, table


def load_snapshot(path: str) -> list[dict]:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


# ------------------------------------------------------------
# 2. 레코드 만들기
# ------------------------------------------------------------

def generation_record(city: str, replay_date: date, hour: int, kwh: float) -> dict:
    return {
        # 날짜를 id에 넣어 다른 날 같은 시각 데이터가 서로 덮어쓰지 않게 한다
        "id": f"kpx-{city}-{replay_date.isoformat()}-{hour:02d}",
        "timestamp": datetime(replay_date.year, replay_date.month, replay_date.day, hour).isoformat(),
        "city": city,
        "location_lat": CITY_COORDS[city]["lat"],
        "location_lon": CITY_COORDS[city]["lon"],
        "generation_kwh": kwh,
    }


def to_ms(dt_naive_kst: datetime) -> int:
    return int(dt_naive_kst.replace(tzinfo=KST).timestamp() * 1000)


def plan_replay(table: dict, replay_date: date, hours: range, late_ratio: float,
                demand_per_hour: int, rng: random.Random) -> list[tuple[int, str, dict, datetime]]:
    """
    발행 계획을 만든다: (발행할 가상 시, 토픽, 레코드, 도착 시각) 목록.
    지연 레코드는 발생 시보다 2~3시간 뒤의 가상 시에 발행되도록 배치한다.
    계획을 먼저 만들어 두면 같은 seed로 같은 결과를 재현할 수 있다.
    """
    plan = []
    for hour in hours:
        event = datetime(replay_date.year, replay_date.month, replay_date.day, hour)

        for city in CITY_TO_REGION:
            if (city, hour) not in table:
                continue  # KPX 응답에 없는 시간대는 발행하지 않는다 (실제 누락 그대로)
            record = generation_record(city, replay_date, hour, table[(city, hour)])
            if rng.random() < late_ratio:
                delay_hours = rng.choice([2, 3])                                          # 몇 시간 늦출지
                send_hour = hour + delay_hours                                            # 숫자 + 숫자
                arrived = event + timedelta(hours=delay_hours, minutes=rng.randint(0, 50))  # 시각 + 간격
                plan.append((send_hour, "generation", record, arrived))
            else:
                arrived = event + timedelta(minutes=rng.randint(0, 10))                   # 시각 + 간격
                plan.append((hour, "generation", record, arrived))


        for record in generate_demand_data(demand_per_hour, at=event + timedelta(minutes=rng.randint(0, 50))):
            plan.append((hour, "demand", record, datetime.fromisoformat(record["timestamp"]) + timedelta(minutes=1)))

    return plan


# ------------------------------------------------------------
# 3. 발행
# ------------------------------------------------------------

def run(args):
    from kafka import KafkaProducer 

    if args.snapshot:
        items = load_snapshot(args.snapshot)
    else:
        items = fetch_kpx_items()
        if args.save_snapshot:
            os.makedirs(os.path.dirname(args.save_snapshot) or ".", exist_ok=True)
            with open(args.save_snapshot, "w", encoding="utf-8") as f:
                json.dump(items, f, ensure_ascii=False)

    source_date, table = build_hourly_table(items)
    replay_date = date.fromisoformat(args.date) if args.date else date.today()
    hours = range(args.start_hour, args.end_hour + 1)
    rng = random.Random(args.seed)
    plan = plan_replay(table, replay_date, hours, args.late_ratio, args.demand_per_hour, rng)

    print(f"KPX 원본 날짜 {source_date} → 재생 날짜 {replay_date}, {hours.start}~{hours.stop - 1}시")
    print(f"발행 예정: 발전량 {sum(1 for p in plan if p[1] == 'generation')}건 "
          f"(지연 주입 {sum(1 for p in plan if p[1] == 'generation' and p[0] != int(p[2]['timestamp'][11:13]))}건), "
          f"수요 {sum(1 for p in plan if p[1] == 'demand')}건")

    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    late_ids = []
    for send_hour in sorted({p[0] for p in plan}):
        batch = [p for p in plan if p[0] == send_hour]
        rng.shuffle(batch)  # 도착 순서를 섞는다
        for _, topic, record, arrived in batch:
            producer.send(topic, value=record, timestamp_ms=to_ms(arrived))
            if topic == "generation" and arrived - datetime.fromisoformat(record["timestamp"]) > timedelta(hours=1):
                late_ids.append(record["id"])
                print(f"[지연 주입] {record['id']} | 발생 {record['timestamp'][11:16]} → 도착 {arrived:%H:%M}")
        producer.flush()
        print(f"가상 {send_hour:02d}시 발행 완료 ({len(batch)}건)")
        time.sleep(args.step_seconds)

    summary = {
        "kpx_source_date": source_date,
        "replay_date": replay_date.isoformat(),
        "late_ratio": args.late_ratio,
        "seed": args.seed,
        "generation_sent": sum(1 for p in plan if p[1] == "generation"),
        "demand_sent": sum(1 for p in plan if p[1] == "demand"),
        "late_injected": len(late_ids),
        "late_injected_ids": late_ids,
    }
    os.makedirs(os.path.dirname(SUMMARY_PATH), exist_ok=True)
    with open(SUMMARY_PATH, "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    print(f"\n완료 — 지연 주입 {len(late_ids)}건, 요약: {os.path.abspath(SUMMARY_PATH)}")


def parse_args():
    parser = argparse.ArgumentParser(description="KPX 발전량 리플레이 Producer")
    parser.add_argument("--date", help="재생 날짜 YYYY-MM-DD (기본: 오늘)")
    parser.add_argument("--start-hour", type=int, default=0)
    parser.add_argument("--end-hour", type=int, default=23)
    parser.add_argument("--late-ratio", type=float, default=0.2, help="일부러 늦게 보낼 발전량 비율")
    parser.add_argument("--demand-per-hour", type=int, default=5)
    parser.add_argument("--step-seconds", type=float, default=2.0, help="가상 1시간을 실제 몇 초로")
    parser.add_argument("--seed", type=int, default=42, help="같은 seed면 같은 지연 주입 결과")
    parser.add_argument("--snapshot", help="저장해 둔 KPX 응답(JSON)으로 재생")
    parser.add_argument("--save-snapshot", help="받은 KPX 응답을 이 경로에 저장")
    return parser.parse_args()


if __name__ == "__main__":
    run(parse_args())
