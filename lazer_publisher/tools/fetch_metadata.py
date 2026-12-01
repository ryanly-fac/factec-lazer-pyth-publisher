#!/usr/bin/env python3
"""Pyth Lazer Agent 에 get_metadata(읽기 전용)를 요청해 로컬에 캐시.

- push_update 는 절대 보내지 않는다(운영 Agent 오염 방지). get_metadata 만 사용.
- 여러 params 변형을 시도해 "전체 피드 목록"을 최대한 확보한다.
- 성공 시 결과를 config/lazer_metadata.<port>.json 으로 저장.

사용:
    python -m lazer_publisher.tools.fetch_metadata ws://127.0.0.1:8910/v1/jrpc
    python -m lazer_publisher.tools.fetch_metadata           # 기본: 8910 과 18910 둘 다
"""
import asyncio
import json
import os
import sys
from typing import Optional

import websockets

OUT_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
    "config",
)

# get_metadata 는 필터가 필수일 수도 있어, 넓게 잡은 변형들을 순서대로 시도.
PARAM_VARIANTS = [
    {},
    {"asset_types": ["crypto", "fx", "equity", "metal", "rates", "commodity"]},
    {"names": []},
]


async def _one_request(ws, params: dict, req_id: int) -> Optional[dict]:
    req = {"jsonrpc": "2.0", "method": "get_metadata", "params": params, "id": req_id}
    await ws.send(json.dumps(req))
    raw = await asyncio.wait_for(ws.recv(), timeout=10)
    return json.loads(raw)


async def fetch(endpoint: str) -> Optional[list]:
    print(f"\n=== {endpoint} ===")
    try:
        async with websockets.connect(endpoint, open_timeout=5, max_size=None) as ws:
            for i, params in enumerate(PARAM_VARIANTS, start=1):
                try:
                    resp = await _one_request(ws, params, i)
                except asyncio.TimeoutError:
                    print(f"  params={params}: 타임아웃")
                    continue
                if resp is None:
                    continue
                if "error" in resp:
                    print(f"  params={params}: error={resp['error']}")
                    continue
                result = resp.get("result")
                if isinstance(result, list) and result:
                    print(f"  params={params}: OK, feeds={len(result)}")
                    return result
                print(f"  params={params}: 빈/예상외 응답 -> {str(resp)[:200]}")
    except Exception as e:  # noqa: BLE001
        print(f"  연결/요청 실패: {type(e).__name__}: {e}")
    return None


async def main():
    endpoints = sys.argv[1:] or [
        "ws://127.0.0.1:8910/v1/jrpc",
        "ws://127.0.0.1:18910/v1/jrpc",
    ]
    for ep in endpoints:
        result = await fetch(ep)
        if result:
            # 런타임과 동일한 공유 캐시 포맷(fetched_at 포함)으로 저장.
            from lazer_publisher.metadata import default_cache_path, write_cache

            out = default_cache_path(ep)
            write_cache(out, result)
            print(f"  저장: {out} ({len(result)} feeds)")
            # 샘플 몇 개 출력
            for m in result[:3]:
                print(
                    f"    - id={m.get('pyth_lazer_id')} name={m.get('name')!r} "
                    f"exp={m.get('exponent')} type={m.get('asset_type')}"
                )


if __name__ == "__main__":
    asyncio.run(main())
