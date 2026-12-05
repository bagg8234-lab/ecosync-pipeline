import streamlit as st
import pandas as pd
from datetime import date, timedelta
from get_all_city_prices import get_all_city_prices
from data_generator import generate_generation_data, generate_demand_data
from db_client import get_connection as get_db_connection

# 페이지 설정
st.set_page_config(
    page_title="EcoSync 대시보드",
    page_icon="⚡",
    layout="wide"
)

st.title("⚡ EcoSync - 실시간 에너지 거래 대시보드")


# ------------------------------------------------------------
# 실시간 스트림용 raw 조회 (최근 N건)
# "지금 이 순간 무슨 일이 일어나고 있는지" 보는 용도라 마트로 바꾸지 않음
# ------------------------------------------------------------

@st.cache_data(ttl=10)  # 10초마다 갱신 (time.sleep과 달리 코드가 멈추지 않음)
def load_trades():
    conn = get_db_connection()
    df = pd.read_sql("SELECT * FROM trades ORDER BY matched_at DESC LIMIT 50", conn)
    conn.close()
    return df


@st.cache_data(ttl=10)
def load_generation():
    conn = get_db_connection()
    df = pd.read_sql("SELECT * FROM generation ORDER BY timestamp DESC LIMIT 50", conn)
    conn.close()
    return df


@st.cache_data(ttl=10)
def load_demand():
    conn = get_db_connection()
    df = pd.read_sql("SELECT * FROM demand ORDER BY timestamp DESC LIMIT 50", conn)
    conn.close()
    return df


# ------------------------------------------------------------
# 일자별 집계 조회 — daily_city_trading_summary 마트에서 조회
# raw 테이블을 그때그때 다른 LIMIT/시간창으로 각각 긁어와 비교하던 방식(수급비율,
# 매칭 성공/실패 집계)은 서로 다른 시간대 데이터를 비교하게 되는 문제가 있어
# 날짜 기준으로 미리 정렬된 마트 테이블을 단일 소스로 사용하도록 교체함.
# ------------------------------------------------------------

@st.cache_data(ttl=60)
def load_mart_summary(start_date: date, end_date: date) -> pd.DataFrame:
    conn = get_db_connection()
    df = pd.read_sql(
        """
        SELECT *
        FROM daily_city_trading_summary
        WHERE summary_date BETWEEN %(start_date)s AND %(end_date)s
        ORDER BY summary_date, city
        """,
        conn,
        params={"start_date": start_date, "end_date": end_date},
    )
    conn.close()
    return df


# 1. 도시별 실시간 가격
st.header("📊 도시별 실시간 가격")

gen_list = generate_generation_data(5)
dem_list = generate_demand_data(5)
cities = ["서울", "부산", "인천", "대구", "대전"]


@st.cache_data(ttl=300)  # 기상/SMP는 분 단위로 급변하지 않으므로 5분 캐싱
def load_all_city_prices(city_gen_dem: tuple) -> list[dict]:
    items = [
        {"city": city, "generation_kwh": gen, "demand_kwh": dem}
        for city, gen, dem in city_gen_dem
    ]
    return get_all_city_prices(items)


city_gen_dem = tuple(
    (cities[i], gen_list[i]['generation_kwh'], dem_list[i]['demand_kwh'])
    for i in range(5)
)
price_data = load_all_city_prices(city_gen_dem)

price_df = pd.DataFrame(price_data)
cols = ['city', 'price']
for col in ['solar_radiation', 'temperature', 'generation_kwh', 'demand_kwh']:
    if col in price_df.columns:
        cols.append(col)
price_df = price_df[cols]
price_df.columns = ['도시', '가격(원/kWh)'] + ['일사량(MJ/m²)', '기온(°C)', '공급(kWh)', '수요(kWh)'][: len(cols) - 2]
# price_df.loc[price_df['도시'] == '대구', '일사량(MJ/m²)'] = None
st.dataframe(price_df, use_container_width=True, hide_index=True)


# ------------------------------------------------------------
# 완전성 체크 — Pinot의 partialResult 개념 차용
# API 응답 자체는 성공(에러 없음)해도, 특정 도시의 필드가
# 전부 None으로 비어있는 "조용한 부분 실패"가 실제로 발생한 적이 있어 추가함.
# 겉보기엔 정상 응답이어도 내용을 직접 검증해야 진짜 상태를 알 수 있다는
# 원칙을 신선도 체크에 이어 완전성 축에도 동일하게 적용함.
# ------------------------------------------------------------
data_cols = [c for c in price_df.columns if c != '도시']
incomplete_mask = price_df[data_cols].isna().any(axis=1)
incomplete_cities = price_df.loc[incomplete_mask, '도시'].tolist()

if incomplete_cities:
    st.warning(
        f"⚠️ 일부 도시({', '.join(incomplete_cities)})의 데이터가 누락되었습니다 — "
        f"API 응답은 성공했지만 값이 비어있는 부분 실패(partial result) 상태입니다."
    )


# 2. 발전량 현황
st.header("☀️ 발전량 현황 (최근 50건)")
gen_df = load_generation()
if not gen_df.empty:
    st.bar_chart(gen_df.groupby('city')['generation_kwh'].mean())


# ------------------------------------------------------------
# 데이터 신선도 체크 — KPX API가 "실시간"으로 명시돼 있음에도
# 실제로는 수 주 단위로 지연된 데이터를 반환하는 걸 확인해 추가함.
# 파이프라인이 정상 작동하는 것과 데이터가 최신인 것은 별개 문제라,
# 신선도를 별도 지표로 노출해 실시간 데이터로 오판하지 않도록 함.
# ------------------------------------------------------------
st.header("📅 데이터 신선도")
if not gen_df.empty:
    latest_ts = pd.to_datetime(gen_df['timestamp']).max()
    delay_days = (pd.Timestamp.now() - latest_ts).days

    col1, col2 = st.columns(2)
    col1.metric("최신 발전량 데이터 기준", latest_ts.strftime("%Y-%m-%d"))

    FRESHNESS_THRESHOLD_DAYS = 7  # 이 기준을 넘으면 "실시간"이라 보기 어렵다고 판단

    if delay_days > FRESHNESS_THRESHOLD_DAYS:
        col2.metric("지연일수", f"{delay_days}일", delta="지연 발생", delta_color="inverse")
        st.error(
            f"⚠️ KPX 발전량 데이터가 {delay_days}일 지연되었습니다 — "
            f"API 스펙상 '실시간'과 실제 데이터 시점이 불일치합니다."
        )
    else:
        col2.metric("지연일수", f"{delay_days}일", delta="정상")
        st.success("✅ 데이터가 신선도 기준 내에 있습니다.")
else:
    st.info("발전량 데이터가 없어 신선도를 확인할 수 없어요.")


# ------------------------------------------------------------
# 날짜 range 선택 (마트 기반 섹션 공통으로 사용)
# ------------------------------------------------------------
st.divider()
col_a, col_b = st.columns(2)
with col_a:
    range_start = st.date_input("조회 시작일", value=date.today() - timedelta(days=6))
with col_b:
    range_end = st.date_input("조회 종료일", value=date.today())

mart_df = load_mart_summary(range_start, range_end)

# 3. 지역별 수급 현황 — 마트 기반 (raw 최근 50건 비교 → 동일 일자 기준 비교로 교체)
st.header("🗺️ 지역별 수급 현황 (일자별 마트 기준)")
if not mart_df.empty:
    supply_demand = (
        mart_df.groupby('city')[['total_generation_kwh', 'total_demand_kwh']]
        .sum()
        .reset_index()
    )
    supply_demand['수급비율'] = (
        supply_demand['total_demand_kwh'] / supply_demand['total_generation_kwh']
    ).round(2)
    supply_demand.columns = ['도시', '총 발전량(kWh)', '총 소비량(kWh)', '수급비율']

    st.dataframe(supply_demand, use_container_width=True, hide_index=True)
    st.bar_chart(supply_demand.set_index('도시')[['총 발전량(kWh)', '총 소비량(kWh)']])
else:
    st.info("선택한 기간에 마트 데이터가 없어요.")


# ------------------------------------------------------------
# 발전 데이터 상태 — "데이터가 안 옴"과 "공급이 0"을 구분해서 보여준다.
# 둘 다 발전량 0·매칭률 0%로 보이면 지연을 공급 부족으로 잘못 해석하게 된다.
#   정상: 제때 도착한 발전 데이터가 있음
#   지연분만 있음: 늦게 도착한 데이터만 있음 (매칭에는 쓰이지 않음)
#   미수신: 그 날짜·도시 발전 데이터가 없음 → 매칭률은 판단 불가(빈칸)
# ------------------------------------------------------------
st.header("⏰ 발전 데이터 상태 (일자·도시별)")
if not mart_df.empty and 'generation_status' in mart_df.columns:
    STATUS_LABEL = {'ok': '정상', 'late': '지연분만 있음', 'missing': '미수신'}
    status_df = mart_df[[
        'summary_date', 'city', 'generation_status',
        'total_generation_kwh', 'late_generation_kwh',
        'unmatched_missing_data_kwh', 'match_rate_kwh_pct',
    ]].copy()
    status_df['generation_status'] = status_df['generation_status'].map(STATUS_LABEL).fillna('-')
    status_df.columns = [
        '날짜', '도시', '발전 데이터 상태',
        '총 발전량(kWh)', '지연 도착 발전량(kWh)',
        '미수신으로 못 맞춘 수요(kWh)', '매칭률(kWh, %)',
    ]
    st.dataframe(status_df, use_container_width=True, hide_index=True)

    late_kwh = mart_df['late_generation_kwh'].fillna(0).sum()
    missing_rows = int((mart_df['generation_status'] == 'missing').sum())
    if late_kwh > 0:
        st.warning(
            f"⚠️ 늦게 도착해서 실시간 매칭에 쓰이지 못한 발전량이 {late_kwh:,.1f} kWh 있어요. "
            f"발전 기록(총 발전량)에는 포함돼 있어요."
        )
    if missing_rows > 0:
        st.warning(
            f"⚠️ 발전 데이터가 없는 일자·도시가 {missing_rows}건 있어요. "
            f"이 경우 매칭률은 공급 부족이 아니라 판단 불가로 비워 둡니다."
        )
else:
    st.info("선택한 기간에 마트 데이터가 없거나, 마트 테이블이 아직 갱신되지 않았어요. "
            "create_mart_table.py를 다시 실행해 주세요.")


# 4. 최근 거래 체결 현황
st.header("🔄 최근 거래 체결 현황 (최근 50건)")
trades_df = load_trades()
if not trades_df.empty:
    st.dataframe(trades_df, use_container_width=True, hide_index=True)

    col1, col2, col3 = st.columns(3)
    with col1:
        st.metric("총 거래 건수", len(trades_df))
    with col2:
        st.metric("평균 거래량", f"{trades_df['matched_kwh'].mean():.1f} kWh")
    with col3:
        st.metric("평균 거래 거리", f"{trades_df['distance_km'].mean():.1f} km")
else:
    st.info("거래 데이터가 없어요. 매칭 엔진을 먼저 실행해주세요.")


# 5. Validator 처리 현황 — 마트 기반 (전체 누적 카운트 → 선택 기간 기준으로 교체)
st.header("✅ Validator 처리 현황 (선택 기간 기준)")
if not mart_df.empty:
    trades_count = int(mart_df['matched_trade_count'].sum())
    errors_count = int(mart_df['unmatched_error_count'].sum())
    total = trades_count + errors_count

    col1, col2, col3 = st.columns(3)
    with col1:
        st.metric("총 처리 건수", total)
    with col2:
        st.metric("매칭 성공", trades_count)
    with col3:
        st.metric("매칭 실패", errors_count)

    chart_data = pd.DataFrame({
        "상태": ["매칭 성공", "매칭 실패"],
        "건수": [trades_count, errors_count]
    })
    st.bar_chart(chart_data.set_index("상태"))

    # 매칭률: "발전 데이터 미수신"으로 못 맞춘 양은 분모에서 뺀다 (마트 계산과 같은 기준)
    matched_kwh = mart_df['matched_kwh'].fillna(0).sum()
    unmatched_kwh = mart_df['unmatched_kwh'].fillna(0).sum()
    missing_kwh = mart_df.get('unmatched_missing_data_kwh', pd.Series(dtype=float)).fillna(0).sum()
    judgeable_kwh = matched_kwh + unmatched_kwh - missing_kwh
    if judgeable_kwh > 0:
        st.caption(
            f"기간 내 매칭률(kWh): {matched_kwh / judgeable_kwh * 100:.2f}% "
            f"— 발전 데이터 미수신으로 못 맞춘 {missing_kwh:,.1f} kWh는 제외"
        )
    elif total > 0:
        st.caption("기간 내 매칭률: 판단 불가 (발전 데이터 미수신)")
else:
    st.info("선택한 기간에 마트 데이터가 없어요.")