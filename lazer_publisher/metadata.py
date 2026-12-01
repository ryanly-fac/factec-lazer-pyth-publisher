"""get_metadata 부트스트랩: config product × Lazer 메타데이터 → FeedSpec 레지스트리.

흐름:
    1. Agent(/v1/jrpc) 에 get_metadata(읽기 전용) 요청 → 전체 피드 메타 획득
       (또는 로컬 캐시 파일 사용).
    2. metadata 의 `symbol` 필드로 인덱싱 (config symbol 과 완전일치).
    3. config product 를 순회하며 symbol 매칭 → feed_id(pyth_lazer_id)·exponent 해석,
       datasource_exchange 로 소스 분류 → FeedSpec 생성.
    4. 매칭 실패 심볼은 unmatched 로 분리(로그/스킵).
"""

import asyncio
import json
import logging
import os
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional

import websockets

from .config import Config, Product
from .model import FeedSpec, classify_source, kind_for_source

log = logging.getLogger("metadata")

# get_metadata 응답이 수 MB 라 기본 프레임 한도(1MB)를 넘음 → max_size 해제 필요.
_WS_MAX_SIZE = None

# metadata 캐시 유효기간(초). 이 시간 이내면 파일 재사용, 지나면 재요청.
CACHE_TTL_SEC = 15 * 60


async def fetch_metadata(
    endpoint: str, params: Optional[dict] = None, timeout: float = 10.0
) -> List[dict]:
    """Agent 에 get_metadata 를 요청해 피드 메타 리스트 반환. push 는 하지 않음."""
    req = {
        "jsonrpc": "2.0",
        "method": "get_metadata",
        "params": params or {},
        "id": 1,
    }
    async with websockets.connect(
        endpoint, open_timeout=5, max_size=_WS_MAX_SIZE
    ) as ws:
        await ws.send(json.dumps(req))
        raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
    resp = json.loads(raw)
    if "error" in resp:
        raise RuntimeError(f"get_metadata error: {resp['error']}")
    result = resp.get("result")
    if not isinstance(result, list):
        raise RuntimeError(f"unexpected get_metadata result: {str(resp)[:200]}")
    return result


# --------------------------------------------------------------------------- #
# 공유 캐시: 응답 데이터 안에 fetched_at(타임스탬프)을 함께 저장.
# 여러 config(샤드) 프로세스가 같은 파일을 공유하며, TTL 이내면 재요청하지 않는다.
# 콜드스타트에 여러 프로세스가 동시에 켜져도 file lock 으로 요청은 1회만 나가게 직렬화.
# --------------------------------------------------------------------------- #
def default_cache_path(endpoint: str) -> str:
    """엔드포인트(포트)별 공유 캐시 경로. 같은 Agent 를 보는 모든 샤드가 공유."""
    port = endpoint.split(":")[2].split("/")[0]
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return os.path.join(here, "config", f"lazer_metadata.{port}.json")


def read_cache(cache_path: str) -> Optional[dict]:
    """캐시 파일 로드 → {"fetched_at": <epoch>, "feeds": [...]}. 없으면 None.

    구 포맷(list) 도 허용: fetched_at 은 파일 mtime 으로 간주."""
    if not cache_path or not os.path.exists(cache_path):
        return None
    with open(cache_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, list):  # 구 포맷 호환
        return {"fetched_at": os.path.getmtime(cache_path), "feeds": data}
    return data


def write_cache(cache_path: str, feeds: List[dict]) -> None:
    """feeds 를 fetched_at 과 함께 원자적으로 저장(temp→rename, 부분쓰기 방지)."""
    payload = {"fetched_at": int(time.time()), "feeds": feeds}
    tmp = f"{cache_path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    os.replace(tmp, cache_path)
    log.info("metadata 저장: %s (%d feeds, fetched_at=%d)", cache_path, len(feeds), payload["fetched_at"])


def _fresh(cache: Optional[dict], ttl: float) -> Optional[float]:
    """캐시가 신선하면 age(초) 반환, 아니면 None."""
    if not cache:
        return None
    age = time.time() - cache.get("fetched_at", 0)
    return age if age < ttl else None


async def load_metadata(
    endpoint: Optional[str] = None,
    cache_path: Optional[str] = None,
    ttl: float = CACHE_TTL_SEC,
    refresh: bool = False,
    lock_timeout: float = 30.0,
) -> List[dict]:
    """metadata 확보(공유 TTL 캐시 + 프로세스 간 락).

    fast path : 캐시가 신선(age<ttl)하면 락 없이 즉시 반환.
    slow path : 만료/부재 시 file lock 획득 → 락 안에서 재확인(다른 샤드가 방금 갱신했을 수 있음)
                → 여전히 만료면 get_metadata 1회 요청 후 저장.
    폴백      : 요청 실패/락 타임아웃 시 만료 캐시라도 있으면 사용(부트스트랩이 죽지 않게).
    """
    cache = read_cache(cache_path) if cache_path else None
    if not refresh:
        age = _fresh(cache, ttl)
        if age is not None:
            log.info("metadata 캐시 사용 (age=%.0fs < ttl=%.0fs): %s", age, ttl, cache_path)
            return cache["feeds"]

    if not endpoint:
        if cache:
            log.warning("endpoint 없음 → 만료 캐시로 대체: %s", cache_path)
            return cache["feeds"]
        raise ValueError("metadata 캐시가 없고 endpoint 도 없음")

    # slow path: 콜드스타트 스탬피드 방지용 file lock (같은 캐시 경로 = 같은 락)
    from filelock import FileLock, Timeout  # 지역 import (선택적 의존성)

    lock = FileLock(f"{cache_path}.lock") if cache_path else None
    try:
        if lock is not None:
            lock.acquire(timeout=lock_timeout)
        # 락 획득 후 재확인: 대기 중 다른 프로세스가 갱신했을 수 있음
        if not refresh:
            cache = read_cache(cache_path) if cache_path else None
            age = _fresh(cache, ttl)
            if age is not None:
                log.info("다른 프로세스가 갱신함, 캐시 사용 (age=%.0fs): %s", age, cache_path)
                return cache["feeds"]
        log.info("get_metadata 요청: %s", endpoint)
        try:
            feeds = await fetch_metadata(endpoint)
        except Exception as e:  # noqa: BLE001
            if cache:
                log.warning("get_metadata 실패(%s) → 만료 캐시로 폴백", e)
                return cache["feeds"]
            raise
        if cache_path:
            write_cache(cache_path, feeds)
        return feeds
    except Timeout:
        # 다른 프로세스가 요청 중 → 그 사이 저장됐을 캐시 사용
        cache = read_cache(cache_path) if cache_path else None
        if cache:
            log.warning("락 타임아웃 → 기존 캐시 사용: %s", cache_path)
            return cache["feeds"]
        raise
    finally:
        if lock is not None and lock.is_locked:
            lock.release()


def index_by_symbol(metadata: List[dict]) -> Dict[str, dict]:
    """metadata 를 symbol 기준으로 인덱싱 (config symbol 과 완전일치용)."""
    return {m["symbol"]: m for m in metadata if m.get("symbol")}


@dataclass
class Registry:
    feeds: List[FeedSpec] = field(default_factory=list)
    unmatched: List[Product] = field(default_factory=list)  # symbol 이 metadata 에 없음

    def by_source(self) -> Dict[str, List[FeedSpec]]:
        """소스 카테고리별 FeedSpec 그룹."""
        groups: Dict[str, List[FeedSpec]] = {}
        for f in self.feeds:
            groups.setdefault(f.source, []).append(f)
        return groups


def build_registry(products: List[Product], metadata: List[dict]) -> Registry:
    """config product 를 metadata 로 해석해 FeedSpec 레지스트리 생성."""
    index = index_by_symbol(metadata)
    reg = Registry()
    for pr in products:
        m = index.get(pr.symbol)
        if m is None:
            reg.unmatched.append(pr)
            continue
        source = classify_source(pr.datasource_exchange)
        # 대표 티커 + average_with 를 구성 티커 튜플로(중복 제거, 순서 유지)
        tickers = tuple(
            dict.fromkeys([pr.datasource_ticker, *(pr.average_with or [])])
        )
        reg.feeds.append(
            FeedSpec(
                feed_id=int(m["pyth_lazer_id"]),
                exponent=int(m["exponent"]),
                symbol=pr.symbol,
                source=source,
                exchange=pr.datasource_exchange,
                ticker=pr.datasource_ticker,
                kind=kind_for_source(source),
                fee=pr.fee,
                amount_by_quote=pr.amount_by_quote,
                tickers=tickers,
            )
        )
    return reg


def save_unmatched(unmatched: List[Product], path: str) -> None:
    """매칭 실패 config product 를 검토용 JSON 으로 저장. push_update 에선 이미 제외됨."""
    rows = [
        {
            "symbol": p.symbol,
            "datasource_exchange": p.datasource_exchange,
            "datasource_ticker": p.datasource_ticker,
        }
        for p in unmatched
    ]
    with open(path, "w", encoding="utf-8") as f:
        json.dump(
            {"count": len(rows), "saved_at": int(time.time()), "unmatched": rows},
            f,
            ensure_ascii=False,
            indent=2,
        )
    log.info("매칭 실패 %d개 저장: %s", len(rows), path)


async def bootstrap(
    config: Config,
    endpoint: Optional[str] = None,
    cache_path: Optional[str] = None,
    ttl: float = CACHE_TTL_SEC,
    unmatched_path: Optional[str] = None,
    refresh: bool = False,
) -> Registry:
    """config → get_metadata(TTL 캐시) → FeedSpec 레지스트리(부트스트랩 진입점).

    unmatched_path 지정 시 매칭 실패 product 를 그 파일로 저장(검토용). 매칭 실패분은
    reg.feeds 에 없으므로 이후 push_update 대상에서 자동 제외된다.
    """
    metadata = await load_metadata(endpoint, cache_path, ttl, refresh)
    reg = build_registry(config.product, metadata)
    groups = reg.by_source()
    log.info(
        "부트스트랩 완료: feeds=%d (%s), unmatched=%d",
        len(reg.feeds),
        ", ".join(f"{k}:{len(v)}" for k, v in sorted(groups.items())),
        len(reg.unmatched),
    )
    if reg.unmatched:
        log.warning(
            "매칭 실패(push 생략) %d개: %s%s",
            len(reg.unmatched),
            ", ".join(p.symbol for p in reg.unmatched[:10]),
            " ..." if len(reg.unmatched) > 10 else "",
        )
        if unmatched_path:
            save_unmatched(reg.unmatched, unmatched_path)
    return reg
