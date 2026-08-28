"""날짜별 순매수 데이터 수집 완료 여부 판정.

DailyRoutineService(자동 백필 갭 감지)와 backfill.py(기간 백필 대상 스캔)가
공유하는 "이 날짜, DB(SSOT)에 다 있나?" 판정 로직. 예전에는 backfill.py가
관심종목 CSV 파일 존재 여부로 별도 판단해 DB와 기준이 어긋날 수 있었다.
"""
from typing import List, Tuple

from core.domain.models import Investor, Market
from core.ports.market_data_store_port import MarketDataStorePort

MARKET_INVESTOR_COMBOS: List[Tuple[Market, Investor]] = [
    (Market.KOSPI, Investor.FOREIGNER),
    (Market.KOSPI, Investor.INSTITUTIONS),
    (Market.KOSDAQ, Investor.FOREIGNER),
    (Market.KOSDAQ, Investor.INSTITUTIONS),
]


def is_date_missing(market_data_store: MarketDataStorePort, date_str: str) -> bool:
    """해당 날짜의 데이터가 DB(SSOT)에 없는지 확인합니다.

    4개 조합(시장×투자자) 중 하나라도 비어있으면 누락으로 취급합니다. 조회는
    로컬 SQLite 파일 읽기라 KRX 웹 요청과 달리 지연(sleep) 없이 4번 불러도 됩니다.
    """
    return any(
        market_data_store.get_netbuy(market, investor, date_str).empty
        for market, investor in MARKET_INVESTOR_COMBOS
    )
