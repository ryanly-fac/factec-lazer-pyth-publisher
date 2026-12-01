# factec-lazer-pyth-publisher — 설계안

Binance 크립토 + massive(Polygon 계열) FX/주식 가격을 실시간 수집해 **Pyth Lazer Agent**에
`push_update`로 전송하는 멀티소스·멀티피드 퍼블리셔 설계.

현재 `test_file/publisher.py`는 Binance BTCUSDT 단일 피드 프로토타입으로 이미 동작한다.
이 문서는 이를 **다중 소스 · 다중 피드**로 일반화하는 정식 구조를 제안한다.

---

## 1. 목표와 범위

| 구분 | 내용 |
|---|---|
| 입력 소스 | ① **ccxt.pro** WebSocket (크립토 CEX, `watch_bids_asks` BBO — 거래소 무관 통합) ② massive Forex (FX, quote `C` 또는 FMV) ③ massive Stocks (주식, FMV) |
| 출력 | 로컬 Pyth Lazer Agent JSON-RPC WS로 피드별 `push_update`(notification) |
| 이 프로그램 책임 | 소스 수집 → Pyth 정수 변환 → Agent로 push **만** 담당 |
| Agent 책임(범위 밖) | Ed25519 서명 · 배칭 · relayer 전송 · 키 permissioning |

```
[ccxt.pro CEX WS]  ┐
[massive Forex WS] ┼─> [QuoteStore(피드별 최신값)] ─> [Agent Sink: throttle/keepalive push] ─> [Lazer Agent] ─> relayer
[massive Stocks WS]┘
```

핵심 일반화 포인트 3가지:
1. **피드 N개** — `feed_id=1`(BTC) 하드코딩 → config의 feed 목록으로.
2. **소스 N종** — ccxt.pro(크립토) + massive(Forex) + massive(Stocks), 각자 독립 재연결.
3. **소스 이질성 흡수** — 크립토/FX는 bid·ask 있음, 주식 FMV는 단일가. 공통 `Update` 모델로 통일.

### 크립토 소스: raw Binance WS → ccxt.pro 전환
프로토타입은 Binance `@bookTicker`에 raw websocket + 수동 backoff로 붙었으나, 크립토 소스는
**ccxt.pro**로 간다. 이유:
- **통합 인터페이스** — `binance`/`okx`/`bybit`/`hyperliquid` 등 거래소를 `exchange_id`만 바꿔 지원.
  기존 `factec-pyth-publisher`도 이미 ccxt.pro로 15개 거래소를 watch 중(레퍼런스 존재).
- **`watch_bids_asks(symbols)`** — Binance `@bookTicker`와 동일한 실시간 BBO(best bid/ask)를 통합
  메서드로 제공. price=mid, best_bid/ask에 그대로 매핑. (미지원 거래소는 `watch_order_book` top-of-book 폴백.)
- **재연결 내장** — ccxt.pro가 ws 재연결·구독복구를 내부 처리 → 소스 루프는 `while True: await watch_...`만.
  프로토타입의 수동 exponential backoff 코드 불필요(예외 시 짧은 sleep 후 재시도만).

---

## 2. 추천 구조 (정식 모듈화)

프로토타입의 단일 파일을 유지하기엔 소스가 3종·이질적이라, 기존 `factec_price_publisher`의
provider 패턴을 **Lazer 전용으로 경량화**한 모듈 구조를 추천한다.

```
factec-lazer-pyth-publisher/
├── lazer_publisher/
│   ├── __init__.py
│   ├── __main__.py          # 엔트리포인트: config 로드 → asyncio 실행 → 시그널 처리
│   ├── config.py            # YAML → dataclass (agent / publish / reconnect / feeds[])
│   ├── model.py             # Update(bid?, ask?, price, ts_us), FeedSpec
│   ├── store.py             # QuoteStore: feed_id → 최신 Update 레지스트리 (소스가 쓰고 sink가 읽음)
│   ├── transform.py         # 실가격 → Pyth 정수, push_update payload 빌드
│   ├── agent_sink.py        # Lazer Agent WS 클라이언트: 피드 순회 push, throttle/keepalive, backoff, 에러 리더
│   └── sources/
│       ├── __init__.py
│       ├── base.py          # SourceBase(ABC): run(store) — 재연결 루프 공통화
│       ├── ccxt_source.py   # ccxt.pro 소스: 거래소별 watch_bids_asks(심볼 N개), 재연결 내장
│       └── massive.py       # massive raw WS 소스 (Forex/Stocks 공용, market·구독목록만 다름)
├── config.yaml
├── mock_agent.py            # (기존) 키/relayer 없이 end-to-end 검증
├── requirements.txt
└── DESIGN.md
```

> 대안(경량): 소스가 결국 2~3종으로 고정이라면 프로토타입 단일 파일에 소스 함수만 추가하는
> 방법도 가능하다. 다만 FMV/quote 이질성·피드 매핑·시장시간 처리가 들어가면 파일이 비대해지므로
> 위 모듈 구조를 권장한다.

---

## 3. 데이터 모델

```python
@dataclass
class Update:
    price: int_price          # 실가격(변환 전 float). sink에서 exponent 적용
    bid: float | None         # 없으면(FMV) None
    ask: float | None
    source_ts_us: int         # 소스 이벤트 타임스탬프(μs). 없으면 수신시각
    trading_status: str       # "open" | "closed"
    # market_session 등은 sink에서 FeedSpec 기준으로 채움

@dataclass
class FeedSpec:
    feed_id: int              # Lazer feed id (BTC/USD=1 …)
    exponent: int             # 예: -8
    symbol: str               # 표시용 "Crypto.BTC/USD"
    source: str               # "binance" | "massive_forex" | "massive_stocks"
    source_symbol: str        # 소스별 티커: "btcusdt" / "USD/EUR" / "TSLA"
    kind: str                 # "quote"(bid/ask) | "fmv"(단일가)
```

- **QuoteStore**: `dict[feed_id -> Update]` + 피드별 `asyncio.Event`. 소스는 `store.update(feed_id, upd)`,
  sink는 매 tick마다 전체 피드를 순회하며 `store.get(feed_id)`.

---

## 4. 소스별 처리 규칙

| 소스 | 연결 방식 | 구독/호출 | 가격 | bid/ask | 타임스탬프 |
|---|---|---|---|---|---|
| ccxt.pro 크립토 | `ccxt.pro.<exchange>()` | `watch_bids_asks([syms])` (폴백 `watch_order_book`) | mid=(bid+ask)/2 | 있음 | ccxt `timestamp`(ms→μs) |
| massive Forex (quote) | raw WS `wss://business.massive.com/forex` | `C.USD/EUR …` | mid=(b+a)/2 | 있음 (`b`/`a`) | `t`(ms→μs) |
| massive Stocks (FMV) | raw WS `wss://business.massive.com/stocks` | `FMV.TSLA …` | FMV `fmv` | **없음** | `t`(ns→μs) |

**ccxt.pro 크립토**: 거래소별로 `ex = getattr(ccxt.pro, exchange_id)({})`. 루프에서
`bidsasks = await ex.watch_bids_asks(symbols)` → 심볼별 `{'bid','ask','timestamp'}` 반환.
재연결·구독복구는 ccxt가 내부 처리하므로 예외 시 짧은 sleep 후 재시도만. 종료 시 `await ex.close()`.
`watch_bids_asks` 미지원 거래소는 `watch_order_book`의 top-of-book(`bids[0]`,`asks[0]`)으로 폴백.

**massive** 프로토콜(=Polygon): 연결 → `{"action":"auth","params":KEY}` → `{"action":"subscribe","params":"C.USD/EUR,..."}`
→ 배열 프레임 `[{"ev":"C","p":"USD/EUR","b":..,"a":..,"t":<ms>}, ...]`. `test_file/massiv_fx_ws_raw.py`에
SDK 없는 직접 구현 레퍼런스가 이미 있음 → **SDK 대신 이 raw 방식 채택**(websockets 하나로 통일, 의존성 최소).

**타임스탬프 정규화**: massive의 `t`는 소스 이벤트 시각이므로 프로토타입의 `now_us()` 대신
이 값을 μs로 변환해 `source_timestamp`로 쓰는 것이 지연 측정·정확도 면에서 유리
(`test_file/massiv_fx_delay.py`의 단위 추정 로직 재사용). 단위 혼재(C=ms, FMV=ns) 주의.

---

## 5. 변환 규칙 (transform.py)

| 항목 | quote(크립토·FX) | fmv(주식) |
|---|---|---|
| `price` | `round(mid × 10^-exp)` | `round(fmv × 10^-exp)` |
| `best_bid_price` | `round(bid × 10^-exp)` | 생략(또는 price와 동일값) |
| `best_ask_price` | `round(ask × 10^-exp)` | 생략 |
| `source_timestamp` | 소스 이벤트 μs | 소스 이벤트 μs |
| `trading_status` | "open" | 시장시간에 따라 open/closed |

payload는 프로토타입 `build_push_update`와 동일한 `push_update` notification 형식 유지.

---

## 6. Agent Sink (agent_sink.py)

프로토타입 `run_agent_sink`를 **피드 순회**로 확장:

```
매 send_interval:
  for feed in feeds:
    upd = store.get(feed.feed_id)
    if upd is None: continue
    changed = (upd.bid, upd.ask, upd.price) != last_key[feed_id]
    keepalive_due = now - last_sent[feed_id] >= keepalive
    if changed or keepalive_due:
        ws.send(build_push_update(feed, upd))
        갱신 last_key/last_sent[feed_id]
```

- throttle/keepalive를 **피드별로** 관리(dict).
- 단일 Agent WS 하나로 모든 피드 push(에러 리더 태스크 1개 공유).
- 재연결 backoff는 프로토타입과 동일.

---

## 7. 설정 예시 (config.yaml)

```yaml
agent:
  ws_url: "ws://127.0.0.1:18910/v1/jrpc"

publish:
  send_interval_ms: 50
  keepalive_ms: 3000

reconnect: { initial_delay_s: 1, max_delay_s: 30 }

sources:
  ccxt:
    # 피드의 source_symbol 앞 exchange_id로 라우팅(예: binance:BTC/USDT)
    exchanges: ["binance", "okx", "bybit"]
  massive:
    api_key: "<env로 주입 권장>"
    forex_ws_url: "wss://business.massive.com/forex"
    stocks_ws_url: "wss://business.massive.com/stocks"

feeds:
  - { feed_id: 1,  exponent: -8, symbol: "Crypto.BTC/USD", source: ccxt,           source_symbol: "binance:BTC/USDT", kind: quote }
  - { feed_id: ?,  exponent: ?,  symbol: "FX.EUR/USD",     source: massive_forex,  source_symbol: "USD/EUR",          kind: quote }
  - { feed_id: ?,  exponent: ?,  symbol: "Equity.US.TSLA", source: massive_stocks, source_symbol: "TSLA",             kind: fmv   }

log_level: "INFO"
```

- `feed_id`/`exponent`는 대상 Lazer 네트워크의 `get_metadata`로 확정해야 함(아래 오픈 이슈).

---

## 8. 검증 계획

1. `mock_agent.py`를 격리 포트(예: 8920)에서 기동 → 실제 Agent 오염 없이 push_update 수신·환산 로깅.
   - **개선 필요**: 현재 mock은 BTC exponent(-8) 고정 환산. 피드별 exponent를 반영하도록
     `get_metadata` 응답을 config feeds 기준으로 생성하게 확장.
2. 소스별 단위 검증: massive raw WS(FX/Stocks) 붙여 실제 페이로드 필드(`ev`,`p`,`b`,`a`,`fmv`,`t`) 확인.
3. end-to-end: 3소스 동시 기동 → mock 로그에서 피드별 가격·타임스탬프·throttle 동작 확인.

---

## 9. 오픈 이슈 (구현 전 확정 필요)

1. **Lazer feed_id/exponent 매핑** — FX/주식 심볼의 실제 Lazer feed_id·exponent를 어디서 얻나?
   대상 Agent `get_metadata`로 부트스트랩(자동 조회 후 config 검증) vs config 하드코딩. → **권장: 부트스트랩 + 검증.**
2. **주식/FX 시장시간(trading_status)** — 폐장 시 전송 중단할지, `trading_status:"closed"`로 계속 보낼지.
   FMV는 폐장에도 값이 올 수 있음. relayer/consumer 기대 동작 확인 필요.
3. **FX quote vs FMV 선택** — FX는 `C`(bid/ask)와 `FMV` 둘 다 가능. 피드별로 무엇을 정식 소스로 쓸지.
   (bid/ask 있는 `C` 권장, FMV는 보조.)
4. **massive 심볼 방향** — 소스가 `USD/EUR`인데 Lazer 피드가 `EUR/USD`면 **역수 변환** 필요. 매핑 시 방향 명시.
5. **API 키 관리** — 현재 test 스크립트에 하드코딩됨. env/secret 주입으로 이전.
6. **massive 지연 특성** — `massiv_fx_delay.py` 결과 기준으로 keepalive/throttle 파라미터 튜닝.
7. **크립토 다중거래소 집계 여부** — ccxt.pro로 한 심볼을 여러 거래소에서 watch해 중앙값/이상치 필터로
   집계할지(기존 `factec-pyth-publisher` 방식: `outlier_filter`, 15개 거래소), 아니면 피드당 거래소 1개
   고정으로 시작할지. → **권장: 1차는 피드당 거래소 1개, 이후 집계 레이어 추가.**
8. **ccxt.pro 심볼 규격** — 거래소별 통합 심볼(`BTC/USDT` vs `BTC/USDT:USDT` 무기한)·현물/선물 구분,
   Lazer 피드가 `BTC/USD`면 USDT→USD 취급/보정 정책 확정.

---

## 10. 구현 순서(제안)

1. `config.py` + `model.py` + `store.py` — 골격.
2. `agent_sink.py` — 프로토타입 sink를 피드 순회로 이식 + mock으로 단독 검증(정적 더미 소스).
3. `sources/ccxt_source.py` — `pip install "ccxt>=4"`, 거래소별 `watch_bids_asks` 루프(멀티심볼).
4. `sources/massive.py` — raw WS(auth/subscribe/배열 프레임), FX(quote)·Stocks(FMV) 파싱.
5. `transform.py` — quote/fmv 분기, 타임스탬프 정규화.
6. `mock_agent.py` 확장(피드별 exponent) + end-to-end.
7. 실 Agent 전 오픈 이슈 1·4 확정.
```
