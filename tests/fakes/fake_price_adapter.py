from typing import Dict, List, Optional

from core.ports.price_data_port import PriceDataPort, StockPriceInfo


class FakePriceAdapter(PriceDataPort):
    """테스트용 Fake 가격 데이터 어댑터. 미리 주입된 종목코드->가격정보 맵을 반환합니다."""

    def __init__(self, price_map: Optional[Dict[str, StockPriceInfo]] = None):
        self.price_map = price_map or {}

    def get_price_info(self, ticker: str, date_str: str) -> Optional[StockPriceInfo]:
        return self.price_map.get(ticker)

    def get_bulk_price_info(self, tickers: List[str], date_str: str) -> Dict[str, StockPriceInfo]:
        return {t: self.price_map[t] for t in tickers if t in self.price_map}
