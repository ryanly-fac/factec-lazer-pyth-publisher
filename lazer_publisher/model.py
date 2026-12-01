"""런타임 데이터 모델: 소스 분류, FeedSpec(부트스트랩 산출물), Update(공유 상태 단위)."""

from dataclasses import dataclass
from typing import Optional, Tuple

# --------------------------------------------------------------------------- #
# 소스 카테고리
# --------------------------------------------------------------------------- #
SOURCE_CCXT = "ccxt"
SOURCE_MASSIVE_FOREX = "massive_forex"
SOURCE_MASSIVE_STOCKS = "massive_stocks"

KIND_QUOTE = "quote"  # bid/ask 있음 (crypto, fx)
KIND_FMV = "fmv"      # 단일가 (stocks)


def classify_source(datasource_exchange: str) -> str:
    """config 의 datasource_exchange 문자열을 소스 카테고리로 분류.

    fx/stocks 만 massive 로 보내고, 그 외 거래소 값은 전부 ccxt 로 취급한다
    (ccxt 가 지원하지 않는 id 는 ccxt 소스 태스크에서 로깅 후 스킵)."""
    ex = datasource_exchange.strip().lower()
    if ex == "fx":
        return SOURCE_MASSIVE_FOREX
    if ex == "stocks":
        return SOURCE_MASSIVE_STOCKS
    return SOURCE_CCXT


def kind_for_source(source: str) -> str:
    """소스 카테고리별 기본 업데이트 종류. stocks=FMV(단일가), 그 외=quote(bid/ask)."""
    return KIND_FMV if source == SOURCE_MASSIVE_STOCKS else KIND_QUOTE


# --------------------------------------------------------------------------- #
# FeedSpec: 부트스트랩(config × metadata) 산출물. 소스/싱크가 공유하는 피드 정의.
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class FeedSpec:
    feed_id: int          # Lazer pyth_lazer_id (get_metadata 로 해석)
    exponent: int         # Lazer exponent (get_metadata 로 해석)
    symbol: str           # config/metadata 공통 심볼. 예: "Crypto.BTC/USD"
    source: str           # 소스 카테고리 (SOURCE_*)
    exchange: str         # 원본 datasource_exchange (ccxt 거래소 id 또는 "fx"/"stocks")
    ticker: str           # 소스측 대표 티커. 예: "BTC/USDT", "USD/EUR", "TSLA"
    kind: str             # KIND_QUOTE | KIND_FMV
    fee: float            # 레거시(호가 보정). 가격식 확정 전까지 보존
    amount_by_quote: float  # 레거시(호가 depth)
    # 평균낼 구성 티커들(같은 거래소). 보통 (ticker,) 1개, average_with 지정 시 다수.
    tickers: Tuple[str, ...] = ()


# --------------------------------------------------------------------------- #
# Update: 소스가 QuoteStore 에 쓰고 싱크가 읽는 최신 가격 단위.
# --------------------------------------------------------------------------- #
@dataclass
class Update:
    price: float                  # 실가격(변환 전 float). 싱크에서 exponent 적용
    bid: Optional[float] = None   # FMV 등 없으면 None
    ask: Optional[float] = None
    source_ts_us: int = 0         # 소스 이벤트 시각(마이크로초). 없으면 수신시각
    trading_status: str = "open"  # "open" | "closed"
