"""
리플레이 → 파이프라인 → 마트 end-to-end 테스트 (실제 PostgreSQL, Kafka·MinIO는 대체)

확인하는 것:
  1. 주입한 지연 레코드 수 == 파이프라인이 지연으로 판정한 수
  2. 지연 레코드는 거래(trades)에 하나도 쓰이지 않는다
  3. 마트 late_generation_kwh 합 == 주입한 지연 레코드의 발전량 합
  4. 마트 total_generation_kwh 합 == 보낸 발전량 전체 합 (지연분도 기록에는 남는다)
"""
import os
import random
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import psycopg2
import pytest

from replay_producer import build_hourly_table, plan_replay, to_ms

DSN = os.getenv("ECOSYNC_TEST_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ECOSYNC_TEST_DSN 환경변수가 없어 건너뜀")

REPLAY_DATE = date(2026, 12, 1)


def _kpx_like_items():
    """KPX 응답 형태의 하루치 데이터: 6~18시만 발전, 정오에 최대"""
    items = []
    for region in ("서울시", "부산시", "인천시", "대구시", "대전시"):
        for trade_no in range(1, 25):
            hour = trade_no % 24
            kwh = max(0.0, 100 * (1 - abs(12 - hour) / 6)) if 6 <= hour <= 18 else 0.0
            items.append({"tradeYmd": "20261001", "regionNm": region, "tradeNo": str(trade_no), "amgo": str(kwh)})
    return items


def _messages(plan, rng):
    msgs = []
    for send_hour in sorted({p[0] for p in plan}):
        batch = [p for p in plan if p[0] == send_hour]
        rng.shuffle(batch)
        msgs += [SimpleNamespace(topic=t, value=dict(r), timestamp=to_ms(a)) for _, t, r, a in batch]
    return msgs


def test_replay_through_pipeline_into_mart():
    import create_mart_table
    import db_client
    import matching_engine
    import run_daily_mart_batch

    connect = lambda: psycopg2.connect(DSN)
    conn = connect()
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS generation, demand, trades, matching_errors, "
                    "daily_city_trading_summary CASCADE")
    conn.commit()

    _, table = build_hourly_table(_kpx_like_items())
    rng = random.Random(42)
    plan = plan_replay(table, REPLAY_DATE, range(0, 24), 0.2, 5, rng)
    injected = [p[2] for p in plan if p[1] == "generation"
                and p[3] - datetime.fromisoformat(p[2]["timestamp"]) > timedelta(hours=1)]
    assert injected, "지연 주입이 0건이면 테스트 의미가 없음"

    with patch("kafka.KafkaProducer", return_value=MagicMock()):
        import pipeline

    with patch.object(db_client, "get_connection", connect), \
         patch.object(matching_engine, "get_connection", connect), \
         patch.object(run_daily_mart_batch, "get_connection", connect), \
         patch.object(create_mart_table, "get_connection", connect), \
         patch.object(pipeline, "create_consumer", return_value=iter(_messages(plan, rng))), \
         patch.object(pipeline, "create_minio_client", return_value=MagicMock()), \
         patch.object(pipeline, "create_bucket"), \
         patch.object(pipeline, "upload_raw_data") as upload, \
         patch.object(pipeline, "send_to_dlq") as dlq:
        pipeline.run_pipeline()
        create_mart_table.main()
        run_daily_mart_batch.run_batch_for_date(REPLAY_DATE, run_daily_mart_batch.load_upsert_sql())

    dlq.assert_not_called()

    with conn.cursor() as cur:
        cur.execute("SELECT id FROM generation WHERE is_late ORDER BY id")
        detected = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT COUNT(*) FROM trades t JOIN generation g ON t.generation_id = g.id WHERE g.is_late")
        late_used_in_trades = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM trades")
        trade_count = cur.fetchone()[0]
        cur.execute("SELECT SUM(late_generation_kwh), SUM(total_generation_kwh) "
                    "FROM daily_city_trading_summary WHERE summary_date = %s", (REPLAY_DATE,))
        mart_late, mart_total = cur.fetchone()
    conn.close()

    gen_sent = [p[2] for p in plan if p[1] == "generation"]
    print(f"\n발전량 {len(gen_sent)}건 중 지연 주입 {len(injected)}건 → 지연 판정 {len(detected)}건, "
          f"거래 {trade_count}건(지연분 사용 {late_used_in_trades}건), "
          f"마트 지연 발전량 {mart_late:.1f} kWh / 총 {mart_total:.1f} kWh")

    assert detected == sorted(r["id"] for r in injected)                       # 1
    assert late_used_in_trades == 0 and trade_count > 0                         # 2
    assert mart_late == pytest.approx(sum(r["generation_kwh"] for r in injected))  # 3
    # 4: 파이프라인은 GE 배치(10건) 단위로 저장하므로, 마지막에 10건이 안 찬 나머지는 아직 저장 전이다
    saved = {c.args[1][0]["id"] for c in upload.call_args_list if c.args[2] == "generation"}
    assert mart_total == pytest.approx(sum(r["generation_kwh"] for r in gen_sent if r["id"] in saved))
