"""
마트 SQL 통합 테스트 — 실제 PostgreSQL에서 실행

실행 방법:
  ECOSYNC_TEST_DSN="host=localhost port=5433 dbname=ecosync_test user=user password=password" pytest tests/test_mart_sql.py
  (환경변수가 없으면 건너뜀. 테이블을 지우고 다시 만드므로 운영 DB에 쓰지 말 것)

시나리오 (집계 대상일 2026-12-01):
  서울: 제때 온 발전 100 + 늦게 온 발전 50, 수요 120
        → 매칭 100 (처리는 다음 날 12-02에 됨), 공급 부족 미매칭 20
  부산: 발전 데이터 없음, 수요 80 → 미수신 미매칭 80
  대구: 늦게 온 발전 30만 있음
  인천: trade_date 컬럼이 비어 있는 예전 거래 1건 (처리 날짜로 대신 집계)
"""
import os
from datetime import date

import psycopg2
import pytest

DSN = os.getenv("ECOSYNC_TEST_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ECOSYNC_TEST_DSN 환경변수가 없어 건너뜀")

TARGET = date(2026, 12, 1)


@pytest.fixture
def mart(monkeypatch):
    import db_client
    import matching_engine
    import run_daily_mart_batch
    import create_mart_table

    connect = lambda: psycopg2.connect(DSN)
    for module in (db_client, matching_engine, run_daily_mart_batch, create_mart_table):
        monkeypatch.setattr(module, "get_connection", connect)

    conn = connect()
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS generation, demand, trades, matching_errors, "
                    "daily_city_trading_summary CASCADE")
    conn.commit()

    db_client.create_table()
    matching_engine.save_trades([], [])   # trades / matching_errors 테이블 생성
    create_mart_table.main()

    def run(target=TARGET):
        run_daily_mart_batch.run_batch_for_date(target, run_daily_mart_batch.load_upsert_sql())
        with conn.cursor() as c:
            c.execute("SELECT * FROM daily_city_trading_summary WHERE summary_date = %s", (target,))
            cols = [d[0] for d in c.description]
            return {row[cols.index("city")]: dict(zip(cols, row)) for row in c.fetchall()}

    yield conn, run
    conn.close()


def _seed(conn):
    with conn.cursor() as cur:
        gen = [
            ("g-seoul-on", "2026-12-01T10:00:00", "서울", 100.0, False),
            ("g-seoul-late", "2026-12-01T11:00:00", "서울", 50.0, True),
            ("g-daegu-late", "2026-12-01T12:00:00", "대구", 30.0, True),
        ]
        for id_, ts, city, kwh, late in gen:
            cur.execute("INSERT INTO generation (id, timestamp, city, location_lat, location_lon, generation_kwh, is_late)"
                        " VALUES (%s, %s, %s, 0, 0, %s, %s)", (id_, ts, city, kwh, late))
        for id_, ts, city, kwh in [("d-seoul", "2026-12-01T10:10:00", "서울", 120.0),
                                   ("d-busan", "2026-12-01T10:20:00", "부산", 80.0)]:
            cur.execute("INSERT INTO demand (id, timestamp, city, location_lat, location_lon, demand_kwh)"
                        " VALUES (%s, %s, %s, 0, 0, %s)", (id_, ts, city, kwh))
        # 12-01 데이터의 매칭이 다음 날 새벽에 처리됨 → trade_date 기준이면 12-01에 집계돼야 한다
        cur.execute("INSERT INTO trades (generation_id, demand_id, generation_city, demand_city, matched_kwh,"
                    " distance_km, trade_date, matched_at) VALUES ('g-seoul-on','d-seoul','서울','서울',100,1.2,"
                    " '2026-12-01','2026-12-02T00:05:00')")
        # trade_date가 비어 있는 예전 행 → 처리 날짜로 대신
        cur.execute("INSERT INTO trades (generation_id, demand_id, generation_city, demand_city, matched_kwh,"
                    " distance_km, trade_date, matched_at) VALUES ('old','old','인천','인천',10,0.5,"
                    " NULL,'2026-12-01T09:00:00')")
        cur.execute("INSERT INTO matching_errors (demand_id, demand_city, demand_kwh, unmatched_kwh, trade_date, reason,"
                    " created_at) VALUES ('d-seoul','서울',120,20,'2026-12-01','공급 가용량 부족','2026-12-02T00:05:00')")
        cur.execute("INSERT INTO matching_errors (demand_id, demand_city, demand_kwh, unmatched_kwh, trade_date, reason,"
                    " created_at) VALUES ('d-busan','부산',80,80,'2026-12-01','발전 데이터 미수신','2026-12-01T10:30:00')")
    conn.commit()


def test_trades_are_counted_on_event_date_not_processing_date(mart):
    conn, run = mart
    _seed(conn)
    rows = run()
    assert rows["서울"]["matched_trade_count"] == 1
    assert rows["서울"]["matched_kwh"] == 100
    # 처리 날짜(다음 날)에는 집계되지 않는다
    assert "서울" not in run(date(2026, 12, 2))


def test_late_generation_is_in_total_and_reported_separately(mart):
    conn, run = mart
    _seed(conn)
    seoul = run()["서울"]
    assert seoul["total_generation_kwh"] == 150
    assert seoul["late_generation_kwh"] == 50
    assert seoul["generation_status"] == "ok"


def test_generation_status_late_and_missing(mart):
    conn, run = mart
    _seed(conn)
    rows = run()
    assert rows["대구"]["generation_status"] == "late"
    assert rows["부산"]["generation_status"] == "missing"


def test_match_rate_excludes_missing_data_and_is_null_when_unjudgeable(mart):
    conn, run = mart
    _seed(conn)
    rows = run()
    # 서울: 100 / (100 + 20) — 공급 부족은 분모에 포함
    assert float(rows["서울"]["match_rate_kwh_pct"]) == pytest.approx(83.33)
    # 부산: 전부 미수신 → 판단 불가
    assert rows["부산"]["unmatched_missing_data_kwh"] == 80
    assert rows["부산"]["match_rate_kwh_pct"] is None
    assert rows["부산"]["match_rate_count_pct"] is None


def test_legacy_rows_without_trade_date_fall_back_to_processing_date(mart):
    conn, run = mart
    _seed(conn)
    assert run()["인천"]["matched_trade_count"] == 1


def test_rerun_is_idempotent(mart):
    conn, run = mart
    _seed(conn)
    first = run()
    second = run()
    strip = lambda rows: {c: {k: v for k, v in r.items() if k != "updated_at"} for c, r in rows.items()}
    assert strip(first) == strip(second)
