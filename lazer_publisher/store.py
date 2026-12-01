"""QuoteStore: feed_id → 최신 Update 보관함.

소스 태스크가 고빈도로 쓰고(update), 싱크 태스크가 주기적으로 읽는다(get).
단일 asyncio 이벤트루프에서만 접근하므로 별도 락은 필요 없다.
"""

import time
from typing import Dict, Optional

from .model import Update


class QuoteStore:
    def __init__(self) -> None:
        self._quotes: Dict[int, Update] = {}
        self._updated_at: Dict[int, float] = {}  # feed_id → 마지막 수신 시각(monotonic)

    def update(self, feed_id: int, upd: Update) -> None:
        """최신 Update 로 덮어쓰기(coalesce). 이전 값은 버린다."""
        self._quotes[feed_id] = upd
        self._updated_at[feed_id] = time.monotonic()

    def get(self, feed_id: int) -> Optional[Update]:
        return self._quotes.get(feed_id)

    def updated_at(self, feed_id: int) -> float:
        """마지막으로 소스 데이터를 받은 시각(monotonic). 없으면 0.0."""
        return self._updated_at.get(feed_id, 0.0)

    def __len__(self) -> int:
        return len(self._quotes)
