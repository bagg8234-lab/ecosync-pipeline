-- ============================================================
-- EcoSync 데이터 마트: daily_city_trading_summary
--
-- 목적:
--   generation(발전량)/demand(소비량) 수집기가 각각 독립된 프로세스로
--   실행되는 구조라, raw 테이블을 "최근 N건"처럼 서로 다른 기준으로
--   각각 조회해 비교하면 실제로는 서로 다른 시간대 데이터를 비교하게 될
--   위험이 있다. 일자(city, date) 단위로 미리 집계해두어 모든 화면이
--   동일한 시간 경계·동일한 계산 로직을 참조하도록 한다.
--
--   모든 날짜는 event time(데이터가 실제로 발생한 날짜) 기준이다.
--   처리 시점(matched_at, created_at) 기준으로 묶으면 늦게 처리된 데이터가
--   엉뚱한 날짜에 집계된다.
--
-- 생성 방법:
--   docker exec -it ecosync-app python src/create_mart_table.py
-- ============================================================

CREATE TABLE IF NOT EXISTS daily_city_trading_summary (
    summary_date              DATE          NOT NULL,
    city                      VARCHAR(50)   NOT NULL,

    total_generation_kwh      FLOAT   DEFAULT 0,
    total_demand_kwh          FLOAT   DEFAULT 0,

    matched_trade_count       INT     DEFAULT 0,
    matched_kwh                FLOAT  DEFAULT 0,
    avg_distance_km            FLOAT,
    max_distance_km            FLOAT,

    unmatched_error_count      INT    DEFAULT 0,
    unmatched_kwh              FLOAT  DEFAULT 0,

    match_rate_kwh_pct         FLOAT,
    match_rate_count_pct       FLOAT,

    updated_at                 TIMESTAMP DEFAULT NOW(),

    PRIMARY KEY (summary_date, city)
);


-- 늦게 도착해서 실시간 매칭에 쓰이지 못한 발전량 (total_generation_kwh에 포함됨)
ALTER TABLE daily_city_trading_summary
    ADD COLUMN IF NOT EXISTS late_generation_kwh FLOAT DEFAULT 0;

-- 발전 데이터 상태: ok(제때 도착한 데이터 있음) / late(늦게 도착한 데이터만 있음) / missing(없음)
ALTER TABLE daily_city_trading_summary
    ADD COLUMN IF NOT EXISTS generation_status VARCHAR(10);

-- 미매칭 중 "그 날짜 발전 데이터가 없어서" 생긴 양 (공급 부족과 구분)
ALTER TABLE daily_city_trading_summary
    ADD COLUMN IF NOT EXISTS unmatched_missing_data_kwh FLOAT DEFAULT 0;
