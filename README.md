# factec-lazer-pyth-publisher

Binance BTCUSDT 무기한(Perp)의 best bid/ask를 실시간 수신해 **Pyth Lazer Agent**에
`push_update`로 전송하는 publisher 클라이언트.

서명(Ed25519)·배칭·relayer 전송은 Pyth Lazer Agent가 담당한다. 이 프로그램은 가격을
변환해 로컬 Agent의 JSON-RPC WebSocket에 밀어넣는 publisher 역할만 한다.

```
[Binance Futures WS] --bid/ask--> [변환 ×1e8, μs ts] --push_update(notification)--> [Pyth Lazer Agent] --> relayer
```

## 구성요소
- `publisher.py` — 메인. Binance 소스 태스크 + Agent 싱크 태스크를 asyncio로 동시 실행, 양쪽 독립 backoff 재연결.
- `mock_agent.py` — 테스트용 mock Agent. 받은 `push_update`를 사람이 읽는 가격으로 환산해 로그. 실제 키/등록 없이 검증용.
- `config.yaml` — 엔드포인트·feed·전송 주기 설정.

## 설치
```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
```

## 설정 (`config.yaml`)
| 키 | 의미 |
|---|---|
| `binance.ws_url` | Binance USDⓈ-M Futures bookTicker 스트림 |
| `agent.ws_url` | Pyth Lazer Agent JSON-RPC (`ws://host:port/v1/jrpc`) |
| `feed.feed_id` | Lazer feed id (BTC/USD = 1) |
| `feed.exponent` | 가격 지수 (BTC/USD = -8 → 정수가격 = 실가격 × 1e8) |
| `publish.send_interval_ms` | 최신값 throttle 전송 간격 |
| `publish.keepalive_ms` | 변화 없어도 재전송하는 주기 (relayer 5s drop 방지) |

## 실행
```bash
# 1) 검증: 격리된 빈 포트에서 mock agent로 end-to-end 확인
python mock_agent.py 127.0.0.1 8920
#   다른 터미널에서, agent.ws_url을 ws://127.0.0.1:8920/v1/jrpc 로 바꾼 config로:
python publisher.py config.yaml

# 2) 실제: 로컬 pyth-lazer-agent 기동 후
python publisher.py config.yaml
```

## 변환 규칙
| 항목 | 값 |
|---|---|
| price | `round(((bid+ask)/2) × 1e8)` |
| best_bid_price / best_ask_price | `round(bid × 1e8)` / `round(ask × 1e8)` |
| source_timestamp | `time.time_ns() // 1000` (마이크로초) |
| 전송 | `push_update`, `id` 생략(notification) — 에러는 `id:null`로 반환 |

## ⚠️ 주의 — 운영 Agent 오염 방지
`push_update`를 받은 Agent는 **출처와 무관하게 자신의 키로 서명해 relayer로 전송**한다.
따라서 `agent.ws_url`이 가리키는 포트에 **운영 중인 Agent**가 떠 있으면, 이 publisher가
보낸 Binance 파생 가격이 실제 Pyth Lazer 네트워크로 게시될 수 있다. 검증은 반드시 별도
mock 포트에서 하고, 실제 게시 전 feed 권한(키 permissioning)과 대상 Agent를 확인할 것.
```bash
# 어떤 포트를 누가 점유 중인지 먼저 확인
ss -ltnp | grep -E ':8910|:18910'
ps aux | grep pyth-lazer-agent | grep -v grep
```
