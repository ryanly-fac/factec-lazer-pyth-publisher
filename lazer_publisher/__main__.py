#!/usr/bin/env python3
"""엔트리포인트: config 로드 → get_metadata 부트스트랩 → 소스/싱크 태스크 실행.

    python -m lazer_publisher config/config.factec.01.toml            # 기본: both(18910+8910)
    python -m lazer_publisher config/config.factec.01.toml --env prod # pythnet(18910)만
    python -m lazer_publisher base.toml shard.toml --refresh --log-level DEBUG

흐름:
    1. config(단일/다중 TOML) 로드.
    2. --env 로 게시 대상 엔드포인트 선택. both=pythnet+pythtest 동시, prod=pythnet, test=pythtest.
    3. get_metadata 부트스트랩(TTL 캐시) → symbol 매칭된 FeedSpec 레지스트리(엔드포인트 무관, 공유).
    4. QuoteStore·소스·레지스트리는 1벌 공유. 소스가 쓰고, 엔드포인트별 싱크가 각자 읽어 push.
    5. SIGINT/SIGTERM 시 태스크 취소 후 정리.

주의: prod/both 는 pythnet Agent(운영)로 실제 게시된다. 검증만 할 땐 --env test 또는 mock 포트를 쓸 것.
전제: pythnet·pythtest 두 Agent 가 심볼별 feed_id/exponent 를 동일하게 쓴다(로컬 동일 feed 레지스트리).
"""

import argparse
import asyncio
import logging
import os
import signal
import sys
from typing import List

from . import config as config_mod
from . import metadata as metadata_mod
from .model import SOURCE_CCXT, FeedSpec
from .sources.ccxt_source import run_ccxt_sources
from .store import QuoteStore
from .agent_sink import run_agent_sink

log = logging.getLogger("main")

# 이 프로그램이 실제로 수집을 구현한 소스 카테고리.
# (massive_forex/massive_stocks 등은 소스 미구현 → 부트스트랩엔 잡히나 데이터가 안 채워짐)
IMPLEMENTED_SOURCES = {SOURCE_CCXT}


def _endpoints(agent: config_mod.Agent, env: str) -> List[str]:
    """--env → 게시 대상 엔드포인트 목록. both 는 pythnet+pythtest 동시(중복 제거)."""
    if env == "both":
        eps = [agent.pythnet_endpoint, agent.pythtest_endpoint]
        return list(dict.fromkeys(eps))  # 두 엔드포인트가 같으면 하나로
    return [agent.endpoint(env)]


def _config_dir() -> str:
    """패키지 옆 config/ 디렉터리(캐시·unmatched 산출물 위치)."""
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return os.path.join(here, "config")


def _shard_tag(config_paths: List[str]) -> str:
    """unmatched 산출물 파일명용 태그. config.factec.12.toml → "12", 그 외 stem."""
    stem = os.path.basename(config_paths[-1])
    for suffix in (".toml",):
        if stem.endswith(suffix):
            stem = stem[: -len(suffix)]
    prefix = "config.factec."
    if stem.startswith(prefix):
        return stem[len(prefix):]
    return stem


async def _run_sources(reg: metadata_mod.Registry, store: QuoteStore) -> List[asyncio.Task]:
    """구현된 소스별 수집 태스크를 생성. 미구현 소스는 로그만 남기고 스킵."""
    tasks: List[asyncio.Task] = []
    groups = reg.by_source()

    ccxt_feeds = groups.get(SOURCE_CCXT, [])
    if ccxt_feeds:
        tasks.append(
            asyncio.create_task(run_ccxt_sources(ccxt_feeds, store), name="ccxt")
        )

    for source, feeds in sorted(groups.items()):
        if source not in IMPLEMENTED_SOURCES:
            log.warning(
                "소스 '%s' 미구현 → feeds=%d 개 push 안 됨 (예: %s)",
                source,
                len(feeds),
                ", ".join(f.symbol for f in feeds[:5]),
            )
    return tasks


async def main_async(args: argparse.Namespace) -> None:
    # 1) config 로드 (단일/다중)
    cfg = config_mod.load_files(args.config)
    log.info("config 로드: %s (product=%d)", ", ".join(args.config), len(cfg.product))

    # 2) 게시 대상 엔드포인트 목록 (both=pythnet+pythtest 동시)
    endpoints = _endpoints(cfg.agent, args.env)
    log.info("게시 대상(env=%s): %s", args.env, ", ".join(endpoints))

    # 3) 부트스트랩: get_metadata(TTL 캐시) → FeedSpec 레지스트리.
    #    두 Agent 의 feed_id/exponent 가 동일하므로 첫 엔드포인트 기준 1회만 부트스트랩해 공유.
    cfg_dir = _config_dir()
    boot_endpoint = endpoints[0]
    cache_path = metadata_mod.default_cache_path(boot_endpoint)
    unmatched_path = os.path.join(cfg_dir, f"lazer_unmatched.{_shard_tag(args.config)}.json")
    reg = await metadata_mod.bootstrap(
        cfg,
        endpoint=boot_endpoint,
        cache_path=cache_path,
        unmatched_path=unmatched_path,
        refresh=args.refresh,
    )
    if not reg.feeds:
        log.error("매칭된 feed 가 없음. 종료.")
        return

    # 4) 공유 스토어 + 소스 태스크(1벌) + 엔드포인트별 싱크 태스크
    store = QuoteStore()
    tasks = await _run_sources(reg, store)
    for ep in endpoints:
        port = ep.split(":")[2].split("/")[0]
        tasks.append(
            asyncio.create_task(
                run_agent_sink(cfg.agent, ep, reg.feeds, store), name=f"sink:{port}"
            )
        )
    log.info(
        "실행 시작: 태스크 %d개 (feeds=%d, sinks=%d)",
        len(tasks), len(reg.feeds), len(endpoints),
    )

    # 5) 시그널 대기 → 정리
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass  # 일부 플랫폼 미지원

    await stop.wait()
    log.info("종료 신호 수신, 정리 중...")
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


def parse_args(argv: List[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="python -m lazer_publisher",
        description="Pyth Lazer 멀티소스 퍼블리셔",
    )
    p.add_argument("config", nargs="+", help="config TOML 경로(여러 개면 순서대로 병합)")
    p.add_argument(
        "--env",
        default="both",
        choices=["both", "test", "prod"],
        help="게시 대상. both=pythnet+pythtest 동시(기본), prod=pythnet, test=pythtest",
    )
    p.add_argument(
        "--refresh", action="store_true", help="metadata 캐시 무시하고 재요청"
    )
    p.add_argument("--log-level", default="INFO", help="로그 레벨(기본 INFO)")
    return p.parse_args(argv)


def main() -> None:
    args = parse_args(sys.argv[1:])
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
