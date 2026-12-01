"""실가격 → Pyth 정수 변환 및 push_update / push_updates payload 빌드."""

import time
from typing import List, Tuple

from .model import KIND_FMV, FeedSpec, Update


def now_us() -> int:
    return time.time_ns() // 1000


def to_pyth_int(value: float, exponent: int) -> int:
    """실가격 → Pyth 정수. exponent=-8 이면 value × 10^8."""
    return round(value * (10 ** (-exponent)))


def build_update_params(feed: FeedSpec, upd: Update) -> dict:
    """단일 feed 의 push_update params(dict). 단건/배치 공용.

    - quote 종류(crypto/fx)이고 bid/ask 가 있으면 best_bid/ask_price 포함.
    - fmv 종류(stocks) 또는 bid/ask 부재면 price 만.
    """
    update = {
        "type": "price",
        "price": to_pyth_int(upd.price, feed.exponent),
        "trading_status": upd.trading_status,
        "market_session": "regular",
    }
    if feed.kind != KIND_FMV and upd.bid is not None and upd.ask is not None:
        update["best_bid_price"] = to_pyth_int(upd.bid, feed.exponent)
        update["best_ask_price"] = to_pyth_int(upd.ask, feed.exponent)
    return {
        "feed_id": feed.feed_id,
        "source_timestamp": upd.source_ts_us or now_us(),
        "update": update,
    }


def build_push_update(feed: FeedSpec, upd: Update) -> dict:
    """단건 push_update notification(id 생략)."""
    return {
        "jsonrpc": "2.0",
        "method": "push_update",
        "params": build_update_params(feed, upd),
    }


def build_push_updates(items: List[Tuple[FeedSpec, Update]]) -> dict:
    """배치 push_updates notification(id 생략). items=[(feed, upd), ...]."""
    return {
        "jsonrpc": "2.0",
        "method": "push_updates",
        "params": [build_update_params(f, u) for f, u in items],
    }
