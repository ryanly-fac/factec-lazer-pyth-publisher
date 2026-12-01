"""Pyth Lazer Agent 싱크: 레지스트리를 순회하며 throttle/keepalive 로 push.

- send_interval 마다 깨어나 전체 feed 를 훑고, 값이 바뀌었거나(keepalive 경과분) 만 전송(coalesce).
- 여러 feed 가 한 tick 에 전송 대상이면 push_updates 배치로 한 번에 보낸다.
- 전송은 notification(id 생략) — 정상 시 응답 없음, 에러만 id:null 로 회신되어 리더가 로깅.
- 끊기면 exponential backoff 재연결.
"""

import asyncio
import json
import logging
import time
from dataclasses import replace
from typing import Dict, List, Optional, Tuple

import websockets

from .config import Agent
from .model import FeedSpec, Update
from .store import QuoteStore
from .transform import build_push_update, build_push_updates, now_us

log = logging.getLogger("sink")


async def _read_errors(ws) -> None:
    """Agent 에러 응답(id:null 등) 로깅. 정상 notification 엔 응답이 없다."""
    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                log.warning("Agent 비-JSON 응답: %s", raw)
                continue
            if isinstance(msg, dict) and "error" in msg:
                log.error("Agent 에러 응답: %s", msg["error"])
            else:
                log.debug("Agent 응답: %s", msg)
    except (asyncio.CancelledError, websockets.ConnectionClosed):
        return


def _collect_due(
    feeds: List[FeedSpec],
    store: QuoteStore,
    now: float,
    keepalive: float,
    max_staleness: float,
    last_sent: Dict[int, float],
    last_key: Dict[int, tuple],
    stale_state: Dict[int, bool],
) -> List[Tuple[FeedSpec, Update]]:
    """이번 tick 에 전송할 (feed, upd) 목록. 값 변경분 + keepalive 경과분.

    - 소스 데이터가 max_staleness 초과로 오래됐으면(소스 다운 등) 재전송 중단
      → 오래된 가격을 최신인 척 계속 내보내지 않고 정직하게 drop 되게 둔다.
    - 값 무변화(keepalive) 재전송 시 source_timestamp 를 현재시각으로 갱신 →
      소스가 잠깐 끊겨도(짧은 재연결 공백) publisher 가 stale 로 제외되지 않게 유지.
    """
    due: List[Tuple[FeedSpec, Update]] = []
    for feed in feeds:
        upd = store.get(feed.feed_id)
        if upd is None:
            continue
        age = now - store.updated_at(feed.feed_id)
        if age > max_staleness:
            if not stale_state.get(feed.feed_id):  # 정상→stale 전이만 1회 로깅
                stale_state[feed.feed_id] = True
                log.warning(
                    "feed %s: 소스 %.1fs 무갱신 → 전송 중단(공백 시작)", feed.symbol, age
                )
            continue  # 소스 stale → 재전송 안 함(fail-safe)
        if stale_state.get(feed.feed_id):  # stale→회복 전이 로깅
            stale_state[feed.feed_id] = False
            log.info("feed %s: 소스 회복 → 전송 재개", feed.symbol)
        key = (upd.price, upd.bid, upd.ask)
        changed = key != last_key.get(feed.feed_id)
        keepalive_due = (now - last_sent.get(feed.feed_id, 0.0)) >= keepalive
        if not changed and not keepalive_due:
            continue
        if not changed:
            upd = replace(upd, source_ts_us=now_us())  # keepalive: 타임스탬프 갱신
        due.append((feed, upd))
        last_key[feed.feed_id] = key
        last_sent[feed.feed_id] = now
    return due


async def run_agent_sink(
    agent_cfg: Agent,
    endpoint: str,
    feeds: List[FeedSpec],
    store: QuoteStore,
    initial_delay_s: float = 1.0,
    max_delay_s: float = 30.0,
    batch: bool = True,
    max_staleness_s: float = 5.0,
) -> None:
    """싱크 메인 루프. 끊기면 backoff 재연결(무한)."""
    send_interval = agent_cfg.send_interval_ms / 1000.0
    keepalive = agent_cfg.keepalive_ms / 1000.0
    attempt = 0
    last_sent: Dict[int, float] = {}
    last_key: Dict[int, tuple] = {}
    stale_state: Dict[int, bool] = {}  # feed_id → 현재 stale(전송중단) 여부

    while True:
        try:
            log.info("Agent 연결 시도: %s (feeds=%d)", endpoint, len(feeds))
            async with websockets.connect(
                endpoint, ping_interval=20, ping_timeout=20, max_size=None
            ) as ws:
                attempt = 0
                log.info("Agent 연결됨")
                reader = asyncio.create_task(_read_errors(ws))
                try:
                    while True:
                        await asyncio.sleep(send_interval)
                        now = time.monotonic()
                        due = _collect_due(
                            feeds, store, now, keepalive, max_staleness_s,
                            last_sent, last_key, stale_state,
                        )
                        if not due:
                            continue
                        if batch and len(due) > 1:
                            await ws.send(json.dumps(build_push_updates(due)))
                        else:
                            for feed, upd in due:
                                await ws.send(json.dumps(build_push_update(feed, upd)))
                        log.debug("push %d feeds", len(due))
                finally:
                    reader.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            attempt += 1
            delay = min(initial_delay_s * (2 ** (attempt - 1)), max_delay_s)
            log.warning("Agent 연결 끊김(%s). %.1fs 후 재연결", e, delay)
            await asyncio.sleep(delay)
