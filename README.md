# Realtime Quote Platform

업비트 공개 체결 데이터를 **수집 → 가공(1분봉) → 배포(REST·WebSocket)** 하는 실시간 시세 플랫폼입니다.
장애가 나도 데이터가 틀리지 않게 하는 데 초점을 두었고, 그 결과를 업비트 공식 분봉과 비교해 숫자로 확인했습니다.

![데모: 시세판이 실시간으로 깜빡이고, 종목을 바꾸면 1분봉 차트가 전환된다](docs/demo.gif)

| 핵심 결과 | |
|---|---|
| 업비트 공식 1분봉 대비 일치율 (5종목·30분) | **수집 공백 제외 100.0% (135/135)**, 전체 90.0% |
| 가공 워커 강제 종료 실험 3종 (3분 정지 / DB 정지 중 연속 6회 / 시나리오 B) | 스트림 원본 재집계와 분봉 **84/84, 93/93, 189/189 모두 일치** (거래량 이중 합산 0) |
| 수집기 네트워크 90초 단절 | 약 20초 만에 감지 → 네트워크 복구 3초 뒤 자동 재연결, 공백 구간 자동 기록 |
| 테스트 | 단위 테스트 44개 (집계 규칙·재시작 모델·백오프·conflation·상태 판정) |

---

## 목차

1. [구성](#1-구성)
2. [실행 방법](#2-실행-방법)
3. [API 사용 예](#3-api-사용-예)
4. [설계 결정과 근거](#4-설계-결정과-근거)
5. [정합성 검증 결과](#5-정합성-검증-결과)
6. [장애 시나리오와 결과](#6-장애-시나리오와-결과)
7. [구현하며 발견하고 고친 문제](#7-구현하며-발견하고-고친-문제)
8. [한계와 다음 단계](#8-한계와-다음-단계)
9. [데이터 이용 고지](#9-데이터-이용-고지)

---

## 1. 구성

```mermaid
flowchart TD
    U[업비트 공개 WebSocket<br/>trade] -->|체결| C
    C["collector (Python asyncio)<br/>ping 20s + 무수신 감시 30s<br/>지수 백오프 + 지터, 상한 10s<br/>Redis 장애 시 메모리 버퍼"] -->|XADD| S[(Redis Stream<br/>ticks, AOF)]
    S -->|XREADGROUP| P["processor<br/>중복 제거 → 1분봉 집계<br/>분봉 + 오프셋 한 트랜잭션"]
    P -->|upsert| M[(MySQL 8<br/>candle_1m, processor_offset)]
    P -->|HSET + PUBLISH| R[(Redis<br/>quotes:latest, quotes/candles 채널)]
    R --> A["api (FastAPI)<br/>REST · WebSocket · /health · /docs<br/>API 키 · 분당 호출 제한"]
    M --> A
    A --> W["web (Next.js)<br/>시세판 · 캔들차트 · 상태 배지"]
```

| 구성요소 | 기술 | 역할 |
|---|---|---|
| `backend/app/collector.py` | Python 3.12, `websockets` | 업비트 체결 수신 → Redis Stream. 수신과 Redis 쓰기를 별도 태스크로 분리 |
| `backend/app/aggregator.py` | 순수 Python | 체결 → 1분봉 집계 규칙 (I/O 없음, 테스트 대상) |
| `backend/app/processor.py` | `redis.asyncio`, `aiomysql` | 스트림 소비, 분봉·오프셋 트랜잭션 커밋, 최신가 배포 |
| `backend/app/api.py` | FastAPI, uvicorn | REST·WebSocket 배포, 인증, 호출 제한, 상태 |
| `web/` | Next.js 16, React 19, lightweight-charts | 시세판, 1분봉 차트(KST), 상태 배지 |
| `scripts/` | bash, Python | 장애 재현(`chaos.sh`), 정합성 검증, API 키 발급 |
| 인프라 | Docker Compose, Redis 7.4, MySQL 8.4 | 한 명령으로 전체 구성 |

```
.
├─ docker-compose.yml        # redis · mysql · collector · processor · api
├─ db/init.sql               # candle_1m · processor_offset · api_client
├─ backend/                  # Python 패키지 하나, 진입점 3개 (같은 이미지)
│  ├─ app/                   # collector · aggregator · processor · api · auth · stream_hub · health
│  └─ tests/                 # pytest 44개
├─ web/                      # Next.js 시세 화면
├─ scripts/                  # chaos.sh · verify_candles.py · check_replay.py · create_api_key.py
└─ docs/results/             # 장애 재현·정합성 검증 실행 결과 원본
```

## 2. 실행 방법

필요한 것: Docker Desktop, Python 3.12와 [uv](https://docs.astral.sh/uv/)(스크립트·테스트용), Node.js 20 이상(화면용)

```bash
# 1) 백엔드 전체 (redis · mysql · collector · processor · api)
cp .env.example .env
docker compose up -d --build
curl http://127.0.0.1:8000/health          # {"status":"OK", ...}

# 2) 스크립트용 Python 환경
cd backend && uv sync && cd ..

# 3) API 키 발급 (원문은 이때 한 번만 출력, DB에는 SHA-512 해시만 저장)
backend/.venv/bin/python scripts/create_api_key.py --name my-client --limit 60
#   Windows: backend\.venv\Scripts\python scripts\create_api_key.py ...

# 4) 화면
cd web
cp .env.example .env.local                 # NEXT_PUBLIC_API_KEY에 낮은 한도의 데모 키를 넣는다
npm install && npm run dev                 # http://localhost:3000
```

테스트: `cd backend && uv run pytest` (44 passed)

> 호스트 포트는 로컬 DB와 충돌하지 않도록 redis `16379`, mysql `13306`, api `8000`이며 모두 `127.0.0.1`에만 열립니다.

### 운영 배포 (Linux VM 한 대)

GCP 무료 e2-micro(메모리 1GB) 기준으로 맞춘 구성입니다. `docker-compose.prod.yml`이 기본 설정 위에 덮어씁니다.

| 기본(로컬) | 운영 |
|---|---|
| api `127.0.0.1:8000` 직접 접속 | **Caddy**가 HTTPS(자동 발급)로 받아 `/v1/*`·`/health`·`/docs` → api, 나머지 → 화면 |
| Next.js 개발 서버 | **정적 파일**(`output: "export"`)을 Caddy가 제공. 화면이 모두 클라이언트 컴포넌트라 Node 서버가 필요 없다 |
| MySQL·Redis 기본 메모리 | MySQL buffer pool 64MB·`performance_schema` 끔, Redis `maxmemory 96mb`(noeviction), 스트림 길이 20,000 |
| — | 서비스별 메모리 상한, 로그 파일 크기 제한, 재부팅 후 자동 시작 |

화면은 Basic Auth 뒤에 둡니다. 브라우저용 데모 키가 화면 코드에 들어 있고, 시세를 불특정 다수에게 재배포하지 않기 위해서입니다. API는 자체 API 키로 인증합니다.

```bash
# 서버 (Ubuntu): 처음 한 번
bash deploy/setup-server.sh                # 스왑 2GB, Docker, 로그 제한
cp .env.example .env && nano .env          # 비밀번호 교체, 운영 값(COMPOSE_FILE·DOMAIN·BASIC_AUTH_*) 채우기
./deploy/deploy.sh                         # git pull → 빌드 → 실행 → /health 확인

# 브라우저용 데모 키 발급 (서버)
docker compose run --rm --no-deps -e PYTHONPATH=/srv -v ./scripts:/srv/scripts:ro \
    api python scripts/create_api_key.py --name demo-web --limit 30

# 화면: 내 PC에서 빌드해 올린다 (서버 메모리로는 Next.js 빌드가 버겁다)
cp deploy/web.env.example deploy/web.env   # 도메인·데모 키·VM 이름 채우기
./deploy/build-web.sh                      # Docker 안의 Node로 web/out 생성
./deploy/upload-web.sh                     # gcloud로 VM에 전송

# 백업: 매일 MySQL 덤프, 7일 보관
crontab -e   # 0 4 * * * cd $HOME/rqp && ./deploy/backup.sh >> $HOME/rqp-backup.log 2>&1
```

## 3. API 사용 예

OpenAPI 문서는 http://127.0.0.1:8000/docs 에서 열리고, Authorize 버튼에 키를 넣으면 바로 호출할 수 있습니다.
**가격·수량·`sid`는 모두 문자열**입니다. 정밀도를 보존하기 위해서이고, 업비트 `sequential_id`는 2^53을 넘어 JavaScript 숫자로 받으면 끝자리가 깨지기 때문입니다.

**최신가**

```bash
curl -H "X-API-Key: $KEY" "http://127.0.0.1:8000/v1/quotes/latest?codes=KRW-BTC,KRW-ETH"
```
```json
{"data":[{"code":"KRW-BTC","price":"80048000.00000000","volume":"0.00012492","ts":1795611262539,
          "sid":"17956112625390000","ask_bid":"BID"}, ...],
 "missing":[]}
```

**1분봉** — 범위 안에서 최근 `limit`개를 오래된 순으로 줍니다. `from`/`to`에 시간대가 있으면 UTC로 변환하고, `limit`은 최대 500입니다.

```bash
curl -H "X-API-Key: $KEY" "http://127.0.0.1:8000/v1/candles/1m?code=KRW-ETH&from=2026-11-25T22:20:00%2B09:00&limit=2"
```
```json
{"code":"KRW-ETH","data":[
  {"t":1795614000,"time":"2026-11-25T13:40:00Z","open":"2236000.00000000","high":"2237000.00000000",
   "low":"2234000.00000000","close":"2235000.00000000","volume":"64.57895127","trade_count":55},
  {"t":1795614060,"time":"2026-11-25T13:41:00Z","open":"2236000.00000000","high":"2236000.00000000",
   "low":"2233000.00000000","close":"2233000.00000000","volume":"8.63293385","trade_count":52}]}
```

**오류 응답**

| 상황 | 응답 |
|---|---|
| 키 없음·틀린 키 | `401` + `WWW-Authenticate: ApiKey` |
| 분당 한도 초과 | `429` + `Retry-After: 13`, `X-RateLimit-Remaining: 0` |
| 지원하지 않는 종목 | `400` |
| `limit=501` | `422` |
| 요청 전체 3초 초과 | `504` |

**WebSocket** — 키는 URL이 아니라 연결 후 첫 메시지로 보냅니다(URL은 접근 로그에 남기 때문).

```bash
npx wscat -c ws://127.0.0.1:8000/v1/stream
> {"api_key":"rqp_...","codes":["KRW-BTC","KRW-ETH"]}
< {"type":"subscribed","codes":["KRW-BTC","KRW-ETH"]}
< {"type":"quote","code":"KRW-BTC","price":"79931000.00000000","volume":"0.00125045",...}
< {"type":"candle","code":"KRW-BTC","bucket":1795611240000,"open":"80039000.00000000",...}
```

| 종료 코드 | 의미 |
|---|---|
| `4401` | 5초 안에 인증 메시지 없음, 또는 틀린 키 |
| `4400` | 지원하지 않는 종목 |
| `4429` | 같은 키로 동시 연결 3개 초과 |
| `4408` | 10초 동안 송신이 막힌 느린 구독자 |

**상태** — `GET /health` (인증 없음, DOWN이면 503)

```json
{"status":"OK","reasons":[],
 "collector":{"connected":true,"last_msg_age_s":0.3,"reconnect_count":0,"buffered":0,"dropped":0},
 "last_tick_age_s":{"KRW-BTC":0.1,"KRW-ETH":0.1,"KRW-XRP":2.3,"KRW-SOL":14.9,"KRW-DOGE":10.5},
 "stream":{"length":2843,"pending":2,"lag":0},
 "processor":{"late_count":0,"dup_count":0,"commit_failing":false,"last_commit_age_s":0.3},
 "distribution":{"hub_connected":true,"subscribers":0,"conflated_count":0,"dropped_clients":0}}
```

## 4. 설계 결정과 근거

### 4.1 «죽었다 살아나도 거래량이 두 번 더해지지 않는다»

가공 워커가 지키는 불변식은 네 가지입니다.

1. **분봉과 오프셋은 한 트랜잭션.** 분봉 upsert와 `processor_offset.last_id` 갱신을 함께 커밋하고, **커밋한 뒤에** XACK합니다. 커밋 후 ACK 전에 죽으면 그 메시지가 다시 오지만 `stream ID ≤ last_id`라서 건너뜁니다.
2. **upsert는 절댓값으로 덮어씁니다.** `volume = new.volume`. `volume = volume + ?`처럼 더하면 1번 설계가 무의미해집니다.
3. **stream ID는 `(ms, seq)` 정수 튜플로 비교합니다.** 문자열로 비교하면 자릿수가 다를 때 틀립니다.
4. **재시작할 때 중복 제거 집합을 복원하되, 이미 반영된 체결(ID ≤ last_id)만 넣습니다.** 아직 반영 안 된 체결을 넣으면 곧 다시 처리할 때 중복으로 오인해 버리게 됩니다.

> consumer group은 이 보장에 필요하지 않습니다. 정확히 한 번 반영의 근거는 «DB 오프셋 + 같은 트랜잭션»이고, consumer group은 pending 수를 적체 지표로 쓰고 나중에 종목별로 워커를 나눌 때를 위해 둡니다.

### 4.2 집계 규칙: 도착 순서가 아니라 체결 시각

- **open/close**는 `(trade_timestamp, sequential_id)`가 가장 작은/큰 체결의 가격입니다. 순서가 뒤바뀌어 도착해도, 같은 밀리초에 체결이 여러 건이어도(BTC에서 흔함) 결과가 같습니다.
- **늦은 체결 판정은 벽시계가 아니라 event time**입니다. 종목별 watermark = 지금까지 본 최대 체결 시각 − 2분. 벽시계 기준이면 워커가 3분 멈췄다 살아날 때 밀린 체결이 전부 버려집니다. 실제로 Docker VM 시계가 약 0.35초 늦어 «수신 시각 < 체결 시각»인 기록이 관찰됐고, 이것도 벽시계를 믿지 않는 근거입니다.

### 4.3 배포: 큐 대신 종목별 최신값(conflation)

Redis 구독은 API 프로세스당 하나만 열고, 클라이언트마다 «종목별 최신값만 남기는 버퍼»를 둡니다. 느린 클라이언트는 중간 시세를 건너뛰고 항상 최신값을 받습니다. 큐에 쌓다가 오래된 것을 버리는 방식과 달리 버퍼 크기가 «구독 종목 수 × 메시지 종류»로 고정되고, 받는 값이 늘 최신입니다.

### 4.4 장애를 다루는 방식

| 결정 | 이유 |
|---|---|
| ping 20s + **무수신 감시 30s** | ping만으로는 짧은 단절을 놓칠 수 있다 |
| 백오프 **상한 10초** (처음엔 30초) | 실험에서 네트워크 복구 뒤에도 재연결이 27초 늦었다 → 상한을 낮춤 |
| 수신 태스크와 Redis 쓰기 태스크 분리 | Redis가 멈춰도 WebSocket 수신이 막히지 않는다 (15초 정지 실험에서 유실 0) |
| 커밋 실패 중에는 **읽기를 멈춤(백프레셔)** | DB 장애 동안 메모리에 끝없이 쌓지 않고 데이터를 스트림에 남긴다 |
| Redis **AOF** 영속화 | Redis 재시작 시 미가공 체결과 consumer group이 사라지지 않게 |
| 계층별 **타임아웃 예산** Redis 0.5s < MySQL 2s < 요청 3s | 안쪽 호출이 바깥보다 먼저 끝나야 원인이 정확히 드러난다 |
| `/health`는 **전 종목 중 가장 최근 체결** 기준 | 종목별로 판정하면 거래가 뜸한 종목 하나 때문에 오탐이 난다 (실측: SOL 14.9초 무체결에도 전체 OK) |
| 호출 제한 카운터 장애 시 **통과(fail-open)** | 시세 조회 자체를 막는 쪽이 더 큰 장애 |
| API 키 **SHA-512 해시**만 저장, 조회는 Redis 60초 캐시 | 키는 충분히 긴 무작위 값이라 느린 해시가 필요 없다. 대가: 비활성화가 최대 60초 늦게 반영 |
| 구조화(JSON) 로그, 직렬화 실패 대비 `default=str` | 필드 단위 검색, 로그 한 줄이 통째로 사라지는 일 방지 |

### 4.5 실무 경험과의 연결

커머스 주문 백엔드를 구축부터 운영까지 맡으며 겪은 문제를 이 도메인에 옮겨 적용했습니다.

| 실무에서 겪은 것 | 이 프로젝트의 설계 |
|---|---|
| 외부 API의 빈 응답·타임아웃을 영구 장애가 아닌 재시도 대상으로 분류 | 피드 단절 시 지수 백오프 + 지터 재연결, 무수신 감시, 끊긴 구간 기록 |
| 결제 버튼 연타, 결제사 중복 승인 | 체결 번호로 중복 제거, 오프셋을 데이터와 같은 트랜잭션에 저장, 절댓값 upsert |
| 동시 요청 데드락을 사용자 단위 락으로 해결 | 락 대신 가공 워커 하나가 상태를 소유. 확장 시 종목별 파티셔닝 |
| 게이트웨이를 거치며 짧은 쪽 타임아웃이 먼저 끊은 연쇄 장애 | 계층별 타임아웃 예산 |
| 운영 로그의 에러 패턴을 분류해 기준선 수립 | `/health` 상태 기준, late·dup·conflation·drop 카운트, 검증 불일치 원인 분류 |
| 로그 포맷 실수로 로그 한 줄이 통째로 사라진 경험 | 구조화(JSON) 로그 |
| 동기 배치 메일 발송을 메시지 큐 비동기로 전환 | 수집과 가공을 Redis Streams로 분리 |

## 5. 정합성 검증 결과

검증 도구는 두 가지이고, 서로 다른 질문에 답합니다.

| 도구 | 질문 | 기대값 |
|---|---|---|
| `scripts/check_replay.py` | 가공 워커가 스트림을 정확히 한 번 반영했는가? (스트림 원본을 같은 규칙으로 다시 집계해 DB와 비교) | 항상 100% |
| `scripts/verify_candles.py` | 우리 분봉이 거래소 공식 분봉과 같은가? (업비트 REST 1분봉과 비교) | 수집 공백 밖에서 100% |

**업비트 공식 1분봉 대비** — 2026-11-25 21:47~22:17 KST, 진행 중인 2분 제외 ([원본](docs/results/verify_candles.md))

| 종목 | 전체 일치율 | 수집 공백 제외 일치율 |
|---|---|---|
| KRW-BTC | 90.0% (27/30) | 100.0% (27/27) |
| KRW-ETH | 90.0% (27/30) | 100.0% (27/27) |
| KRW-XRP | 90.0% (27/30) | 100.0% (27/27) |
| KRW-SOL | 90.0% (27/30) | 100.0% (27/27) |
| KRW-DOGE | 90.0% (27/30) | 100.0% (27/27) |
| **합계** | **90.0% (135/150)** | **100.0% (135/135)** |

불일치 15개는 **모두 수집기가 기록한 공백 구간(`feed:gaps`) 안**에 있습니다. 이 기간에 아래 6장의 네트워크 단절 실험을 했기 때문입니다. 재연결할 때 업비트가 SNAPSHOT으로 주는 것은 마지막 체결 1건뿐이라 공백 동안의 체결은 채워지지 않습니다. 이 수치가 다음 단계 «REST 분봉으로 공백 보정»의 근거입니다.

OHLC는 정확히 같아야 하고, 거래량은 1e-8 이내 차이를 같다고 봅니다. 모든 계산은 `Decimal`로 합니다(`json.loads(..., parse_float=Decimal)`, DB `DECIMAL(20,8)`).

## 6. 장애 시나리오와 결과

`./scripts/chaos.sh a|b|all` ([실행 로그 원본](docs/results/chaos.txt)). 스크립트가 중간에 죽어도 끊어 둔 네트워크와 멈춘 워커를 되돌리도록 `trap`을 걸어 두었습니다.

### A. 수집기 네트워크 90초 단절

`docker network disconnect`로 수집기를 끊습니다. 업비트와 Redis 양쪽에 모두 닿지 못하는 상황입니다.

```
22:13:13  네트워크 끊음
22:13:25  DEGRADED  no_ticks_for_12s, collector_missing
22:14:15  DOWN      no_ticks_for_62s, collector_missing
22:14:45  네트워크 다시 연결
22:14:47  DOWN      collector_reconnecting
22:14:49  OK
```

- 끊김 감지 약 20초(keepalive ping timeout) → 백오프 1.2 → 3.4 → 6.9 → … (상한 10초) → 13번째 시도에 재연결. **네트워크 복구 약 3초 뒤 정상화**
- 데이터 공백 95.0초를 `{"from_ms":…, "to_ms":…, "duration_s": 95.0}`로 기록 → 정합성 검증에서 «공백 제외 일치율»을 낼 수 있음

### B. 가공 워커 강제 종료(SIGKILL) 후 3분 뒤 재시작

3분은 늦은 체결 기준(2분)보다 깁니다. 벽시계로 판정했다면 밀린 체결이 버려졌을 상황입니다.

- 정지 중 상태: DEGRADED (`processor_missing`), 미배달 830건이 스트림에 쌓임
- 재시작: 오프셋, 분봉 19개, 중복 제거용 sid 4,166개 복원 → 밀린 체결 처리, 늦은 체결 0건
- 스트림 재집계 대조: **189/189 일치**

### 추가 실험 (개발 중)

| 실험 | 결과 |
|---|---|
| 워커 SIGKILL 후 3분 정지 (첫 시험) | 밀린 682건 처리, 분봉 84/84 일치 |
| MySQL 정지 중 워커 SIGKILL + 무작위 시점 강제 종료 5회 (pending 63·5·14건 재처리) | 분봉 93/93 일치 |
| MySQL 15초 정지 | 백프레셔로 pending 6건에서 읽기 중단, 미배달 73건은 스트림에 보존 → 복구 직후 0 |
| Redis 15초 정지 (수집기 입장) | 메모리 버퍼에 보관 후 복구 시 전송, 유실 0 |

## 7. 구현하며 발견하고 고친 문제

설계 문서대로 만든 뒤 실험으로 깨 보면서 찾은 것들입니다.

| 발견 | 조치 |
|---|---|
| 백오프 상한 30초 → 네트워크 복구 뒤 재연결이 27초 늦음 | 상한 10초 |
| 끊긴 구간 시작을 «감지 시각»으로 기록 → 실제 공백보다 21초 짧게 기록 | 마지막 수신 시각부터 기록 |
| DB 장애 중에도 워커가 계속 읽어 메모리가 끝없이 늘 수 있음 | 커밋 실패 중 읽기 중단(백프레셔) |
| Redis 영속화가 없어 재시작하면 미가공 체결과 consumer group이 사라짐 | AOF + 볼륨, 그룹 자동 재생성 |
| MySQL 8 기본 인증(`caching_sha2_password`)에 `cryptography` 필요 → API 기동 실패 | 의존성 추가, 그리고 DB가 없어도 프로세스는 뜨고 `/health`가 DOWN을 보고하도록 풀 지연 연결 |
| Windows에서 `localhost`가 IPv6로 먼저 풀려 `127.0.0.1`에만 열린 포트에 연결 타임아웃 | 기본값을 `127.0.0.1`로 |
| 업비트 `sequential_id`가 2^53 초과 | API·화면에서 문자열로 직렬화 |
| 장애 스크립트가 중간에 죽으면 수집기가 끊긴 채 남음 | `trap cleanup EXIT` |

## 8. 한계와 다음 단계

### 알려진 한계

- **수집 공백은 채우지 않습니다.** 재연결 SNAPSHOT은 마지막 체결 1건뿐이라, 공백 구간의 분봉은 거래소와 다릅니다(5장).
- **Redis 자체 유실은 공백 기록에 잡히지 않습니다.** AOF `everysec`이라 Redis가 비정상 종료되면 최대 1초 분량을 잃을 수 있고, 이건 업스트림 단절이 아니라서 `feed:gaps`에 남지 않습니다. 개발 중 Redis 컨테이너를 다시 만든 한 분(21:40 KST)이 4종목에서 불일치한 것이 그 예입니다.
- **스트림 길이 제한(`MAXLEN ~100000`, 5종목 기준 수십 분~1시간)**: 가공 워커가 그보다 오래 멈추면 처리 안 된 체결이 잘립니다.
- **중복 제거 집합은 최근 5,000건/종목**만 기억합니다. 그보다 오래된 체결이 SNAPSHOT으로 다시 오면 중복으로 거르지 못합니다.
- `sequential_id`가 순서를 보장하지 않아 **체결 누락을 감지할 수 없습니다.**
- **«커밋은 됐는데 ACK 전에 죽은» 경우**는 강제 종료 실험에서 한 번도 걸리지 않았습니다(커밋과 ACK 사이가 매우 짧음). 단위 테스트(`test_restart_from_db_state_equals_uninterrupted_run`)로만 보장합니다.
- **conflation은 실측으로 동작을 확인하지 못했습니다.** 메시지가 작아(약 200바이트) OS 소켓 버퍼가 다 받아 주니 8초 동안 안 읽는 구독자에게도 send가 막히지 않았습니다. 동작은 단위 테스트로 보장합니다.
- 호출 제한은 **분 단위 고정 윈도우**라 경계에서 최대 2배까지 몰릴 수 있습니다. WS 동시 연결 수는 API 프로세스 메모리로 세므로 프로세스 1개를 전제합니다.
- 브라우저에 **데모 전용 저한도 키**가 번들로 들어갑니다. 실서비스라면 서버에서 단기 토큰을 발급해 내려줘야 합니다.

### 다음 단계 (우선순위순)

| 순위 | 작업 | 이유 |
|---|---|---|
| 1 | 수집 공백을 업비트 REST 분봉으로 보정 | 공백 구간 일치율 90% → 100%. `feed:gaps`에 구간이 이미 기록돼 있어 바로 붙일 수 있다 |
| 2 | Prometheus 지표 + Grafana·알림 | 지금은 `/health`를 사람이 봐야 한다. late·dup·lag·conflation 카운터가 이미 있어 노출만 하면 된다 |
| 3 | 브라우저용 단기 토큰 발급 | 번들에 키가 들어가는 문제 해소 |
| 4 | 가공 워커를 종목별로 파티셔닝 | 단일 소유자 모델을 유지한 채 수평 확장. consumer group을 이미 쓰고 있다 |
| 5 | 두 번째 소스(증권사 Open API)와 소스별 정규화 어댑터 | 주식·채권·외환 등 다른 자산군, 소스 간 교차 검증 |
| 6 | 고객별 사용량 집계와 요금제 단위 한도, 슬라이딩 윈도우 | 대외 API 상품화 |
| 7 | 뉴스 검색(Elasticsearch)과 종목 연결 | 시세와 뉴스를 함께 보는 단말 기능 |

> Linux VM 배포와 배포·백업 셸 스크립트는 완료했습니다 (2장 «운영 배포»).

## 9. 데이터 이용 고지

시세 데이터는 [업비트 공개 API](https://docs.upbit.com)에서 받습니다. 이 저장소는 학습·포트폴리오 데모 목적으로만 사용하며, 수집한 시세를 재배포하지 않습니다. 실제 운영이나 재배포를 하려면 데이터 제공자의 이용약관을 따라야 합니다.
