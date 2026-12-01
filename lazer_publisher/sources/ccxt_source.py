"""ccxt.pro 크립토 소스: 거래소별 실시간 best bid/ask 를 QuoteStore 에 채운다.

- 우선 watch_bids_asks(BBO) 사용. 미지원 거래소는 watch_order_book top-of-book 로 폴백.
- 재연결/구독복구는 ccxt.pro 가 내부 처리 → 예외 시 짧게 sleep 후 재시도만.
- config 의 datasource_exchange 를 ccxt 거래소 id 로 해석(별칭: gateio→gate 등).
- 지원하지 않는 거래소 id 는 로그 후 스킵.
"""

import asyncio
import logging
from typing import Callable, Dict, List, Tuple

import ccxt.pro as ccxtpro

from ..model import SOURCE_CCXT, FeedSpec, Update
from ..store import QuoteStore

log = logging.getLogger("source.ccxt")

# 심볼 업데이트 콜백: (unified_symbol, bid, ask, ts_ms) → None
OnUpdate = Callable[[str, float, float, object], None]

# watchdog: 이 시간(초) 동안 메시지가 하나도 없으면 silent stall 로 보고 강제 재연결.
# 정상 시 BTC 선물은 초당 수십~수백 건 오므로(정상 최대 지연 ~0.7s) 4s 면 오탐 없이
# staleness 안전장치(5s)보다 먼저 재연결을 걸어 공백을 최소화한다.
STALL_TIMEOUT = 4.0

# config datasource_exchange → ccxt.pro 거래소 id 별칭.
EXCHANGE_ALIASES = {
    "gateio": "gate",
}


def _resolve_exchange_id(name: str) -> str:
    ex = name.strip().lower()
    return EXCHANGE_ALIASES.get(ex, ex)


def _valid(bid, ask) -> bool:
    return (
        bid is not None
        and ask is not None
        and bid > 0
        and ask > 0
        and ask >= bid
    )


async def _watch_bidsasks_loop(ex, symbols: List[str], on_update: OnUpdate, stall_timeout: float):
    """watch_bids_asks 로 여러 심볼 BBO 를 한 루프에서 수신 → on_update 콜백.

    watchdog: stall_timeout 안에 메시지가 없으면 TimeoutError → 상위(_run_exchange)가
    강제 재연결. 오류/취소는 상위로 전파(내부 재시도 안 함 → 재연결 일원화)."""
    log.info("ccxt watch_bids_asks: %s symbols=%d", ex.id, len(symbols))
    while True:
        ba = await asyncio.wait_for(ex.watch_bids_asks(symbols), timeout=stall_timeout)
        for sym, v in ba.items():
            bid, ask = v.get("bid"), v.get("ask")
            if _valid(bid, ask):
                on_update(sym, bid, ask, v.get("timestamp"))


async def _watch_orderbook_loop(ex, symbol: str, on_update: OnUpdate, stall_timeout: float):
    """watch_order_book top-of-book 폴백(심볼 1개) → on_update 콜백. watchdog 동일."""
    while True:
        ob = await asyncio.wait_for(ex.watch_order_book(symbol), timeout=stall_timeout)
        bids, asks = ob.get("bids") or [], ob.get("asks") or []
        bid = bids[0][0] if bids else None
        ask = asks[0][0] if asks else None
        if _valid(bid, ask):
            on_update(symbol, bid, ask, ob.get("timestamp"))


def _make_dispatcher(ex, feeds: List[FeedSpec], store: QuoteStore):
    """구성 티커 매핑 + on_update 콜백 생성.

    반환: (all_symbols, on_update). feed 가 구성 티커 여러 개면 그 심볼들의 최신
    BBO 를 평균내어 store 에 기록(모든 구성요소 값이 모여야 기록). 단일 티커면
    그 값 그대로 기록(기존 동작과 동일).
    """
    feed_syms: Dict[int, List[str]] = {}       # feed_id → [unified sym...]
    feed_by_id: Dict[int, FeedSpec] = {}
    sym_to_feeds: Dict[str, List[FeedSpec]] = {}
    for f in feeds:
        comps: List[str] = []
        for t in (f.tickers or (f.ticker,)):
            try:
                usym = ex.market(t)["symbol"]  # 'BTC/USDT'→'BTC/USDT:USDT'(선물) 정규화
            except Exception:  # noqa: BLE001
                usym = t
            comps.append(usym)
            sym_to_feeds.setdefault(usym, []).append(f)
        feed_syms[f.feed_id] = comps
        feed_by_id[f.feed_id] = f
        if len(comps) > 1:
            log.info("feed %s: %d개 마켓 평균 (%s)", f.symbol, len(comps), ", ".join(comps))

    latest: Dict[str, Tuple[float, float, object]] = {}  # usym → (bid, ask, ts_ms)

    def _recompute(feed: FeedSpec) -> None:
        parts = [latest.get(s) for s in feed_syms[feed.feed_id]]
        if any(p is None for p in parts):
            return  # 아직 모든 구성요소 값이 안 모임 → 기록 보류
        n = len(parts)
        avg_bid = sum(p[0] for p in parts) / n
        avg_ask = sum(p[1] for p in parts) / n
        tss = [p[2] for p in parts if p[2]]
        src_ts = int(max(tss)) * 1000 if tss else 0  # ccxt ts(ms) → μs
        store.update(
            feed.feed_id,
            Update(price=(avg_bid + avg_ask) / 2.0, bid=avg_bid, ask=avg_ask, source_ts_us=src_ts),
        )

    def on_update(sym: str, bid: float, ask: float, ts_ms) -> None:
        latest[sym] = (bid, ask, ts_ms)
        for f in sym_to_feeds.get(sym, ()):  # 이 심볼에 의존하는 feed 재계산
            _recompute(f)

    return list(sym_to_feeds.keys()), on_update


async def _run_exchange(
    exchange_id: str,
    feeds: List[FeedSpec],
    store: QuoteStore,
    retry_delay: float,
    stall_timeout: float = STALL_TIMEOUT,
):
    """한 거래소의 모든 feed 를 수신. watch_bids_asks 우선, 없으면 orderbook 폴백.

    재연결 일원화: 오류/취소/silent stall(watchdog) 시 exchange 를 새로 만들어 재연결한다.
    """
    ccxt_id = _resolve_exchange_id(exchange_id)
    if not hasattr(ccxtpro, ccxt_id):
        log.error("ccxt 미지원 거래소 '%s'(→%s), feeds=%d 스킵", exchange_id, ccxt_id, len(feeds))
        return

    while True:  # 재연결 루프
        ex = getattr(ccxtpro, ccxt_id)({"enableRateLimit": True})
        try:
            # 마켓 로드 후 티커를 unified 심볼로 정규화해 매칭(선물 ':USDT' 접미사 대응).
            await ex.load_markets()
            symbols, on_update = _make_dispatcher(ex, feeds, store)

            if ex.has.get("watchBidsAsks"):
                await _watch_bidsasks_loop(ex, symbols, on_update, stall_timeout)
            elif ex.has.get("watchOrderBook"):
                log.info("ccxt watch_order_book 폴백: %s symbols=%d", ex.id, len(symbols))
                await asyncio.gather(
                    *[_watch_orderbook_loop(ex, s, on_update, stall_timeout) for s in symbols]
                )
            else:
                log.error("%s: watchBidsAsks/watchOrderBook 모두 미지원, 스킵", ex.id)
                return
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            log.warning("%s: %.0fs 무데이터(silent stall) 감지 → 강제 재연결", ccxt_id, stall_timeout)
        except Exception as e:  # noqa: BLE001
            log.warning("%s 수신 오류(%s) → %.1fs 후 재연결", ccxt_id, e, retry_delay)
        finally:
            try:
                await ex.close()
            except Exception:  # noqa: BLE001
                pass
        await asyncio.sleep(retry_delay)


async def run_ccxt_sources(feeds: List[FeedSpec], store: QuoteStore, retry_delay: float = 0.5):
    """SOURCE_CCXT feed 들을 거래소별 태스크로 동시 수신."""
    groups: Dict[str, List[FeedSpec]] = {}
    for f in feeds:
        if f.source == SOURCE_CCXT:
            groups.setdefault(f.exchange.lower(), []).append(f)
    if not groups:
        log.info("ccxt feed 없음")
        return
    log.info("ccxt 소스 시작: %d 거래소 (%s)", len(groups), ", ".join(sorted(groups)))
    await asyncio.gather(
        *[
            _run_exchange(ex, fs, store, retry_delay)
            for ex, fs in groups.items()
        ]
    )
