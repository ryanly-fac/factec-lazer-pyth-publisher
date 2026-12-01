"""Config 스키마 및 로더 (typed_settings + TOML).

확정 스키마(config/config.factec.NN.toml):

    [publisher]

    [publisher.agent]
    pythnet_endpoint  = "ws://127.0.0.1:18910/v1/jrpc"
    pythtest_endpoint = "ws://127.0.0.1:8910/v1/jrpc"
    send_interval_ms  = 25
    keepalive_ms      = 1000

    [[publisher.product]]
    symbol = 'Crypto.BTC/USD'
    datasource_exchange = 'binance'
    datasource_ticker = 'BTC/USDT'
    fee = 0.00075
    amount_by_quote = 650000

typed_settings 는 appname="publisher" 기준으로 최상위 [publisher] 테이블을
Config 로 매핑한다(=example_publisher 와 동일 방식).
"""

from typing import List, Optional

import typed_settings as ts


# --------------------------------------------------------------------------- #
# Product
# --------------------------------------------------------------------------- #
@ts.settings
class ConversionInfo:
    """합성/변환 피드용 경유 티커. (예: synthetic 소스에서 A→B→C 로 곱셈 변환)"""

    exchange: str
    ticker: str


@ts.settings
class Product:
    # 게시할 Lazer 심볼 표기. 예: "Crypto.BTC/USD"
    symbol: str
    # 데이터 소스 거래소/마켓 식별자. 예: "binance"(ccxt), "fx"/"stocks"(massive) …
    datasource_exchange: str
    # 소스측 티커. 예: "BTC/USDT", "USD/EUR", "TSLA"
    datasource_ticker: str
    # 수수료(호가 보정용, 레거시). 가격식 확정 전까지 보존.
    fee: float
    # 호가 depth(레거시). 가격식 확정 전까지 보존.
    amount_by_quote: float
    # 합성 변환 경로(선택). 없으면 단일 소스.
    conversion_info: Optional[List[ConversionInfo]] = ts.option(default=None)
    # 평균 소스(선택). datasource_ticker 와 함께 평균낼 같은 거래소의 추가 티커들.
    # 예: datasource_ticker='BTC/USDT', average_with=['BTC/USDC'] → 두 마켓 BBO 평균.
    average_with: Optional[List[str]] = ts.option(default=None)


# --------------------------------------------------------------------------- #
# Agent (Pyth Lazer Agent 연결 + 전송 파라미터)
# --------------------------------------------------------------------------- #
@ts.settings
class Agent:
    # 메인넷용 Lazer Agent JSON-RPC 엔드포인트 (/v1/jrpc)
    pythnet_endpoint: str
    # 테스트넷용 엔드포인트 (/v1/jrpc)
    pythtest_endpoint: str
    # 최신 quote throttle 전송 간격(ms)
    send_interval_ms: int = ts.option(default=25)
    # 무변화 시 강제 재전송 주기(ms, relayer drop 방지)
    keepalive_ms: int = ts.option(default=1000)

    def endpoint(self, proc_env: str) -> str:
        """proc_env 로 게시 대상 엔드포인트 선택. prod → pythnet, 그 외 → pythtest."""
        return self.pythnet_endpoint if proc_env == "prod" else self.pythtest_endpoint


# --------------------------------------------------------------------------- #
# Config (최상위 [publisher])
# --------------------------------------------------------------------------- #
@ts.settings
class Config:
    agent: Agent
    # [[publisher.product]] 배열
    product: List[Product] = ts.option(factory=list)


def load(config_path: str) -> Config:
    """단일 TOML(config_path) 을 Config 로 로드."""
    return ts.load(cls=Config, appname="publisher", config_files=[config_path])


def load_files(config_paths: List[str]) -> Config:
    """다중 TOML 을 순서대로 병합 로드(뒤 파일이 앞을 override). base+shard 확장용."""
    return ts.load(cls=Config, appname="publisher", config_files=config_paths)
