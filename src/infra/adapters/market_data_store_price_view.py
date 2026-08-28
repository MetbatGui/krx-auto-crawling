from typing import Dict, List, Optional

from core.ports.market_data_store_port import MarketDataStorePort
from core.ports.price_data_port import PriceDataPort, StockPriceInfo


class MarketDataStorePriceView(PriceDataPort):
    """MarketDataStorePort의 가격 스냅샷을 PriceDataPort 인터페이스로 노출하는 얇은 뷰.

    HighPriceIndicatorService는 PriceDataPort만 알면 되므로, 신고가 조회 대상을
    (네이버 등 실시간 조회) price_port에서 fetch 시점에 저장된 DB 스냅샷으로 바꾸기 위해 사용.
    """

    def __init__(self, market_data_store: MarketDataStorePort):
        self.market_data_store = market_data_store

    def get_price_info(self, ticker: str, date_str: str) -> Optional[StockPriceInfo]:
        return self.market_data_store.get_price_info([ticker], date_str).get(ticker)

    def get_bulk_price_info(self, tickers: List[str], date_str: str) -> Dict[str, StockPriceInfo]:
        return self.market_data_store.get_price_info(tickers, date_str)
