# ⚡ EcoSync — 실시간 재생에너지 거래 데이터 파이프라인

**🌐 Language:** [한국어](README.md) | [English](README.en.md)

재생에너지(태양광) 프로슈머와 수요처 간의 실시간 에너지 거래를 중개하고,  
데이터를 수집·검증·매칭하여 에너지 효율을 최적화하는 데이터 파이프라인입니다.

---

## 프로젝트 배경

제주도는 태양광·풍력 발전량이 수요를 초과하는 순간이 잦아, 출력제한이 2015년
3회에서 최근 132회로 급증했고 사업자 손실도 조 단위로 전망됩니다. 근본 원인은
발전량과 수요량이 실시간으로 맞춰지지 못한다는 데 있습니다.

이를 완화할 방향으로 마이크로그리드(지역 내 자체 발전·소비·저장) 방식이
국내에서도 확산되고 있지만, 실제로는 수급 데이터 정산 지연이나 고정 규칙
운영으로 실시간 변동성에 완벽히 대응하지 못하는 한계가 있습니다.

그래서 발전량(KPX API)과 수요량(더미 데이터)을 Kafka로 수집·검증·매칭하고,
변동 가격을 즉시 산출하는 마이크로배치 파이프라인(EcoSync)을 직접 설계하고
검증했습니다.

> 출력제한 횟수·손실 전망은
> [핀포인트뉴스, 2025.11.03](https://www.pinpointnews.co.kr/news/articleView.html?idxno=391320)
> 기준입니다.

---

## 설계 철학

**로컬 검증 → 클라우드 이전** 전략으로 구축했습니다.

1. **환경 독립성** — Docker로 OS 종속 없이 어디서나 동일하게 실행
2. **로직 검증 우선** — 소량 데이터로 파이프라인 무결성 완전 검증 후 클라우드 이전
3. **최소한의 환경 전환 비용** — 연결 정보는 .env로 분리 관리. Kafka(→Event Hubs)·PostgreSQL은 프로토콜 호환으로 연결 정보 교체만으로 전환됐지만, MinIO(→ADLS Gen2)는 API 자체가 달라 SDK를 다시 작성
4. **인프라 코드화** — Terraform으로 Azure 리소스 재현 가능하게 관리

> 로직이 틀린 상태에서 클라우드 자원을 쓰는 건 낭비입니다.  
> 로컬에서 로직을 완전히 검증한 뒤, 연동 대상의 프로토콜 호환 여부에 따라 필요한 만큼만 코드를 수정해 클라우드로 이전했습니다.

---

## 브랜치 구조

| 브랜치 | 환경 | 설명 |
| :--- | :--- | :--- |
| `main` | 로컬 (Docker) | Kafka + MinIO + PostgreSQL |
| `azure` | 클라우드 (Azure) | Event Hubs + ADLS Gen2 + Azure PostgreSQL |

---

## 스크린샷

### Streamlit 대시보드
![dashboard1](docs/images/dashboard1.png)
![dashboard2](docs/images/dashboard2.png)
![dashboard3](docs/images/dashboard3.png)

### Kafka UI
![kafka-ui](docs/images/kafka-ui.png)

---

## 아키텍처

```
[KPX 실제 발전량 API]     [수요량 더미 데이터]
        ↓                        ↓
   [Kafka Producer]──────────────┘
        ↓
      [Kafka]  (generation / demand 토픽)
        ↓
  [Pipeline Consumer]
        ↓
   [Pydantic]          ← 개별 레코드 검증 (타입/범위/필수값)
   ↙              ↘
[data_error DLQ]   [버퍼 적재 (10개 단위)]
(수동 확인 대상)         ↓
                   [Great Expectations]  ← 배치 단위 값 검증 (범위/null)
                   ↙              ↘
            [data_error DLQ]   [PostgreSQL + MinIO]  ← 지연 여부와 상관없이 원본 저장
            (수동 확인 대상)          ↓
                               [지연 판정]  ← 도착 시각 - 발생 시각 > 1시간?
                               ↙         ↘
                         (정상)          (지연) 매칭 제외, is_late 표시
                           ↓                  → 마트 late_generation_kwh로만 집계
                                [매칭 엔진]      ← 같은 날짜 안에서 Haversine 거리 기반
                                     ↓
                            [Dynamic Pricing]  ← 기상청 API + KPX SMP
                                     ↓
                           [Streamlit 대시보드]

     ┌─────────────────────────────────────────────┐
     │         [DLQ Reprocessor] ← Cron (매시 정각)  │
     │   dead-letter 토픽 소비                        │
     │   ├─ error_type = data_error  → 스킵 (로그만)  │
     │   └─ error_type = system_error → 재검증(Pydantic)│
     │        └─ 통과 시 원래 토픽(generation/demand)  │
     │           으로 재발행 → Kafka로 복귀            │
     │              (파이프라인 처음부터 재진입)        │
     └─────────────────────────────────────────────┘

[DB/MinIO 저장 실패]
   ↙                              ↘
연결 장애                        그 외 (제약조건 위반 등)
(OperationalError,               (NotNullViolation,
 EndpointConnectionError)         ClientError 등)
   ↓                                  ↓
[system_error DLQ]              [data_error DLQ]
(위 DLQ Reprocessor가 흡수)      (수동 확인 대상)

[GE 검증 실행 자체 실패] → [system_error DLQ] (배치 내 전체 레코드)
```

---

## 기술 스택

| 분류 | 로컬 (Docker) | 클라우드 (Azure) |
| :--- | :--- | :--- |
| Message Broker | Kafka + Kafka UI | Azure Event Hubs (Kafka 호환) |
| Storage | MinIO (S3 호환) | ADLS Gen2 |
| Database | PostgreSQL v16 | Azure Database for PostgreSQL |
| Visualization | Streamlit | Streamlit + Power BI |
| IaC | Docker Compose | Terraform |

---

## 주요 기능

**1. 데이터 무결성 검증**
- **1단계 (레코드 단위)** Pydantic — 타입/범위/필수값 즉시 검증 (음수 발전량, null 차단)
- **2단계 (배치 단위, 10개 적재 시)** Great Expectations — 발전량·소비량 0~10,000 kWh 범위, 값·도시 null 검사
  - 현재 규칙은 Pydantic과 같은 값 단위 검사라, Pydantic을 통과한 레코드가 여기서 추가로 걸리지는 않습니다. 배치 단위 규칙(도시 결측 비율, 배치 내 중복 id 등)으로 바꾸는 것이 남은 과제입니다.
- 두 단계 중 어디서든 검증 실패 → `data_error` DLQ 격리 (수동 확인 대상, 재처리 없이 로그만 남김)
- **3단계 (저장 단계)** DB/MinIO 저장 시 예외 타입에 따라 분류
  - 연결 장애(`psycopg2.OperationalError`, `botocore.EndpointConnectionError`) → 재처리 시 복구 가능하므로 `system_error`
  - 그 외 예외(`NotNullViolation`, `ClientError` 등 제약조건/설정 문제) → 재처리해도 동일하게 실패하므로 `data_error`
  - GE 검증 실행 자체가 실패한 경우(환경/리소스 문제)도 일시적 문제로 보고 배치 내 전체 레코드를 `system_error`로 분류
  - 위 분류 로직은 mock 기반 단위 테스트 6종으로 검증됨 (`tests/test_process_ge_batch.py`)
- DLQ 재처리 — `dlq-reprocessor` 컨테이너가 Cron으로 매시 정각 실행, `system_error`만 재검증 후 원래 Kafka 토픽으로 재발행하여 파이프라인을 처음부터 다시 통과시킴 (`data_error`는 스킵)

**2. 실시간 거래 매칭 엔진**
- Haversine 공식으로 위도/경도 거리 계산
- 가장 가까운 공급자 우선 매칭
- 공급 부족 시 다음 후보로 자동 넘김
- 매칭 실패 로그 분리 적재

**3. Dynamic Pricing**
- 기상청 API 연동 (실시간 일사량/기온 데이터)
- KPX SMP 실제 데이터 연동 (기존 고정값 150원 → 실제 시장가격)
- 일사량 계수 × 수급 비율 × 기온 보정으로 가격 산출

**4. 실제 데이터 연동**
- KPX 전력거래소 태양광 발전량 API (지역별 시간별) — 제공이 수십 일 늦어(확인 당시 61일), 실시간 처리 검증에는 리플레이 Producer로 재생해서 사용 (아래 6번)
- KPX SMP 계통한계가격 API
- 수요량은 실제 공개 API 부재로 더미 데이터 유지

**5. 데이터 품질 알럿**
- **신선도(Freshness) 체크** — KPX 발전량 API가 "실시간"이라 표기돼 있었지만, 실제로는 배치 형태로 갱신되며 확인 당시 최신 데이터가 61일 전 시점에 멈춰있는 것을 확인. 최신 데이터 시점과 현재 시각의 차이가 임계값(7일)을 넘으면 대시보드에 경고를 띄우도록 구현 (`dashboard.py`, 스크린샷은 위 대시보드 이미지 참고)
- **완전성(Completeness) 체크** — API 응답이 정상(에러 없음)이어도 특정 도시의 필드가 전부 비어있는 부분 실패가 발생할 수 있음을 확인. 도시별 필수 컬럼에 결측값이 있으면 경고를 띄우도록 구현

  ![completeness-alert](docs/images/completeness-alert.png)

- 두 체크 모두 "응답이 성공했다"와 "데이터가 맞다/완전하다"는 서로 다른 문제라는 전제에서 출발함

**6. 지연 데이터 대응 (감지 → 차단 → 보정 → 표시)**

실시간 매칭은 "지금 있는 전력을 지금 배분"하는 일이라 늦게 온 데이터를 쓰면 안 되고, 일별 기록은 "그날 실제로 얼마나 발전했나"라 늦게 와도 남겨야 합니다. 그래서 매칭에서는 빼고, 기록으로는 남깁니다.

| 단계 | 동작 | 코드 |
| :--- | :--- | :--- |
| 감지 | 도착 시각(Kafka 레코드 타임스탬프) − 발생 시각(timestamp) 계산 | `lateness.py` |
| 차단 | 1시간(`LATE_THRESHOLD_MINUTES`) 초과면 저장 후 매칭 버퍼에서 제외, `is_late=TRUE` | `pipeline.py` |
| 보정 | 마트를 event time(`trade_date`) 기준으로 재적재, 지연분은 `late_generation_kwh`로 집계 | `sql/daily_city_trading_summary_upsert.sql` |
| 표시 | 발전 데이터 상태(정상/지연분만 있음/미수신), 미매칭 사유 분리(`발전 데이터 미수신` / `발전 공급량 부족`), 미수신이면 매칭률 판단 불가(NULL) | `matching_engine.py`, `dashboard.py` |

- 기준을 1시간으로 둔 이유: 데이터가 시간 단위라, 한 구간보다 늦으면 그 시간의 배분 판단에 쓸 수 없음
- 지연 데이터는 오류가 아니라 정상 데이터가 늦게 온 것이라 DLQ와 섞지 않음
- 매칭은 버퍼 안의 데이터끼리만 하므로, 이미 미매칭으로 기록된 수요는 나중에 발전량이 와도 다시 매칭되지 않음 (실시간 거래라 의도된 동작)

**리플레이 Producer (`replay_producer.py`)** — KPX 실제 하루치 발전량을 오늘 날짜로 옮겨, 가상 시계(가상 1시간 = 실제 2초)로 0시부터 재생합니다. 값과 시간 패턴은 실제 그대로이고, 일부(기본 20%)는 일부러 2~3시간 늦게·순서를 섞어 보내 지연 판정을 검증합니다. 주입한 지연 id는 `logs/replay_summary.json`에 남습니다.

**검증 결과** — 실제 KPX 발전량 하루치를 리플레이(seed 42, 지연 비율 20%)해 파이프라인에 흘려보낸 결과, 발전량 120건 중 일부러 늦게 보낸 23건이 모두 지연으로 판정됐고, 지연 데이터가 쓰인 거래는 0건이었습니다.

![replay-summary](docs/images/replay-summary.png)
![late-data-query](docs/images/late-data-query.png)
![late-data-status](docs/images/late-data-status.png)

---

## 데이터 마트

### 왜 만들었나

기존 Streamlit 대시보드는 `generation`/`demand`를 각각 "최근 50건" 기준으로 조회해 수급비율을 계산했다. 그런데 두 수집기가 독립된 프로세스로 실행되는 구조라, 두 "최근 50건"이 가리키는 실제 시간 구간이 서로 어긋날 수 있는 정합성 문제가 있었다. 대시보드가 늘어나면(Streamlit + Power BI) 집계 로직이 화면마다 따로 구현되며 갈라질 위험도 있었다.

이를 해결하기 위해 raw 4개 테이블(`generation`/`demand`/`trades`/`matching_errors`)을 일자·도시 단위로 미리 집계하는 마트 테이블 `daily_city_trading_summary`를 도입했다.

### 구조

```
generation ─┐
demand     ─┼─→ 배치 집계(UPSERT) ─→ daily_city_trading_summary ─→ 모든 대시보드가 이 테이블만 조회
trades     ─┤
matching_errors ─┘
```

| 컬럼 | 설명 |
|---|---|
| `summary_date`, `city` | 집계 기준 (PK) |
| `total_generation_kwh`, `total_demand_kwh` | 일자별 발전량/소비량 합계 |
| `matched_trade_count`, `matched_kwh` | 매칭 성공 건수/전력량 |
| `unmatched_error_count`, `unmatched_kwh` | 매칭 실패 건수/전력량 |
| `match_rate_kwh_pct`, `match_rate_count_pct` | 매칭률 (마트에서 한 번만 계산, 모든 화면이 재사용). 분모에서 "발전 데이터 미수신" 미매칭은 제외 |
| `late_generation_kwh` | 늦게 도착해 실시간 매칭에 쓰이지 못한 발전량 (총 발전량에 포함) |
| `generation_status` | 발전 데이터 상태: `ok` / `late`(지연분만 있음) / `missing`(없음) |
| `unmatched_missing_data_kwh` | 미매칭 중 발전 데이터가 없어서 생긴 양 |

모든 날짜는 event time 기준입니다. `trades`·`matching_errors`도 처리 시점(`matched_at`, `created_at`)이 아니라 데이터 발생 날짜(`trade_date`)로 묶습니다.

FULL OUTER JOIN + COALESCE로 raw 테이블 중 일부에만 데이터가 있는 경우도 안전하게 0으로 처리했고, 매칭률 분모가 0인 경우 NULL로 처리해 0으로 나누기 에러를 방지했다.

### 마트를 만들며 발견한 것

1. **매칭 엔진이 처리 시점 기준으로 동작하고 있었다 (event time 버그)** — 백필 중 발전량 0인데 매칭 30건인 행(2026-06-27 대구)을 발견했다. 처음엔 "예전 발전량 재고를 끌어다 쓴다"고 의심했지만 코드에 그런 로직이 없어 기각했고, 실제 원인은 매칭이 날짜를 보지 않고 버퍼가 10건씩 차면 바로 실행되던 것이었다. 레코드 timestamp 기준 `trade_date`로 날짜별로 묶어 같은 날짜끼리만 매칭하도록 고쳤고, 날짜가 다른 데이터는 매칭 0건·같은 날짜는 정상 매칭되는 것을 확인했다.
2. **KPX 발전량 API의 데이터 신선도 이슈** — 공공데이터포털엔 "제공주기: 실시간"으로 명시돼 있었지만, 실제 API 응답을 검증해보니 확인 당시 최신 데이터가 현재 시점 기준 61일 전에 멈춰있었다. 이후 대시보드에 신선도 체크를 추가해, 지연이 임계값(7일)을 넘으면 경고를 띄우도록 대응했다. (검증 과정과 상세 원인은 [벨로그 포스트] 참고)

### 실행 방법

```bash
# 1) 마트 테이블 생성 (최초 1회, 컬럼이 추가된 뒤에도 한 번 더 실행)
docker exec -it ecosync-app python src/create_mart_table.py

# 2) 과거 데이터 백필 (최초 1회)
docker exec -it ecosync-app python src/run_daily_mart_batch.py --backfill 30

# 3) 특정일 재적재
docker exec -it ecosync-app python src/run_daily_mart_batch.py --date 2026-07-31

# 이후 매일 새벽 배치 자동화 (cron 등록 권장)
docker exec -it ecosync-app python src/run_daily_mart_batch.py
```

---

## 데이터베이스 스키마

![erd](docs/images/erd.png)

| 테이블 | 역할 |
| :--- | :--- |
| `generation` | 태양광 발전량 원본 데이터 |
| `demand` | 수요량 데이터 |
| `trades` | 매칭 성공 거래 내역 |
| `matching_errors` | 매칭 실패 로그 |

---

## Azure 이전 (azure 브랜치)

로컬 Docker 환경을 Azure 클라우드로 이전한 버전입니다.

> azure 브랜치는 이전 시점의 코드입니다. Great Expectations 연동, event time 수정, 데이터 마트, 단위 테스트, 지연 데이터 대응은 main 브랜치에만 있습니다.

연동 대상마다 전환 난이도가 달랐습니다. Kafka(→Event Hubs)와 PostgreSQL은
프로토콜이 호환돼 `.env`의 연결 정보만 교체하면 됐지만, MinIO(→ADLS Gen2)는
API 자체가 달라 `boto3` 코드를 `azure-storage-blob` SDK로 다시 작성해야 했습니다.
Azure 리소스는 Terraform으로 프로비저닝합니다.

### Azure 리소스

**Event Hubs** — Kafka 호환 메시지 브로커 (generation / demand / dead-letter)

![eventhub](docs/images/eventhub.png)

**Event Hubs 모니터링** — 실시간 메시지 처리 현황

![eventhubs](docs/images/eventhubs.png)

**ADLS Gen2** — 원본 데이터 레이크 (demand / generation 날짜별 적재)

![storage](docs/images/storage.png)

**Azure Database for PostgreSQL**

![db](docs/images/db.png)

### 인프라 (Terraform)

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

### Power BI 대시보드

Azure PostgreSQL 데이터를 Power BI Desktop으로 연결하여 운영 현황을 시각화합니다.

![powerbi](docs/images/powerbi.png)


### 파이프라인 실행 로그

**Producer — Event Hubs 데이터 발행**

![producer](docs/images/producer실행로그.png)

**Pipeline — 검증·적재·매칭 엔진 실행**

![pipeline](docs/images/pipeline실행로그.png)

### 트러블슈팅

- **Event Hubs Basic 계층** → Kafka 프로토콜 미지원(`NoBrokersAvailable`) → Standard로 변경
- **DLQ 무한 루프** → data_error / system_error 분류로 해결

---

## 폴더 구조

```
ecosync-project/
├── .env.example
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── terraform/
│   ├── main.tf
│   └── variables.tf
├── sql/           
│   ├── daily_city_trading_summary.sql
│   └── daily_city_trading_summary_upsert.sql
├── logs/
│   └── dlq.log
├── docs/
│   └── images/
└── src/
    ├── data_generator.py
    ├── kafka_producer.py
    ├── kafka_consumer.py
    ├── validator.py
    ├── ge_validator.py
    ├── dead_letter_queue.py
    ├── dlq_reprocessor.py
    ├── minio_client.py
    ├── db_client.py
    ├── matching_engine.py
    ├── weather_api.py
    ├── smp_api.py
    ├── generation_api.py
    ├── dynamic_pricing.py
    ├── lateness.py              # 지연 판정
    ├── replay_producer.py       # KPX 리플레이 + 지연 주입
    ├── pipeline.py
    ├── create_mart_table.py     
    ├── run_daily_mart_batch.py   
    ├── get_all_city_prices.py 
    └── dashboard.py
```

---

## 실행 방법

### 로컬 (Docker)

```bash
cp .env.example .env
docker-compose up -d
```

터미널 1:
```bash
docker exec -it ecosync-app python src/pipeline.py
```

터미널 2:
```bash
docker exec -it ecosync-app python src/kafka_producer.py
```

대시보드:
```bash
docker exec -it ecosync-app streamlit run src/dashboard.py --server.address=0.0.0.0
```

Kafka UI: `http://localhost:8080`  
Streamlit: `http://localhost:8501`

리플레이로 실행 (터미널 2 대신):
```bash
docker exec -it ecosync-app python src/replay_producer.py --save-snapshot logs/kpx_snapshot.json
docker exec -it ecosync-app python src/run_daily_mart_batch.py --date $(date +%F)
```

테스트:
```bash
pytest tests                                   # 단위 테스트
ECOSYNC_TEST_DSN="host=localhost port=5433 dbname=ecosync_test user=user password=password" \
  pytest tests/test_mart_sql.py tests/test_replay_e2e.py   # 실제 PostgreSQL 필요, 테이블을 지우고 다시 만듦
```

### Azure (azure 브랜치)

```bash
git checkout azure
cp .env.example .env
# .env에 Azure 연결 정보 입력
```

터미널 1:
```bash
python src/pipeline.py
```

터미널 2:
```bash
python src/kafka_producer.py
```

DLQ 재처리:
```bash
python src/dlq_reprocessor.py
```
