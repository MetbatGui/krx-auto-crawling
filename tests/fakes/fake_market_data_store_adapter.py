from typing import Dict, List, Optional, Tuple

import pandas as pd

from core.domain.models import Investor, KrxData, Market
from core.ports.market_data_store_port import MarketDataStorePort
from core.ports.price_data_port import StockPriceInfo

NETBUY_COLUMNS = ["rank", "stock_code", "stock_name", "net_buy_amount"]


class FakeMarketDataStoreAdapter(MarketDataStorePort):
    """테스트용 인메모리 MarketDataStorePort 구현체"""

    def __init__(self):
        self.netbuy: Dict[Tuple[str, str, str], pd.DataFrame] = {}
        self.price_info: Dict[str, Dict[str, StockPriceInfo]] = {}

    def upsert_netbuy(self, date_str: str, data_list: List[KrxData]) -> None:
        for item in data_list:
            if item.data.empty:
                continue
            rows = []
            for i, (_, row) in enumerate(item.data.iterrows()):
                rows.append(
                    {
                        "rank": i + 1,
                        "stock_code": row["종목코드"],
                        "stock_name": row["종목명"],
                        "net_buy_amount": row["순매수_거래대금"],
                    }
                )
            key = (item.market.value, item.investor.value, date_str)
            self.netbuy[key] = pd.DataFrame(rows, columns=NETBUY_COLUMNS)

    def upsert_price_info(self, date_str: str, price_map: Dict[str, StockPriceInfo]) -> None:
        self.price_info[date_str] = dict(price_map)

    def get_netbuy(self, market: Market, investor: Investor, date_str: str) -> pd.DataFrame:
        key = (market.value, investor.value, date_str)
        return self.netbuy.get(key, pd.DataFrame(columns=NETBUY_COLUMNS)).copy()

    def get_netbuy_range(
        self, market: Market, investor: Investor, start_date: str, end_date: str
    ) -> Dict[str, pd.DataFrame]:
        result = {}
        for (m, inv, date_str), df in self.netbuy.items():
            if m == market.value and inv == investor.value and start_date <= date_str <= end_date:
                result[date_str] = df.copy()
        return result

    def get_previous_trading_date(
        self, market: Market, investor: Investor, before_date: str
    ) -> Optional[str]:
        dates = self._dates_for(market, investor)
        earlier = [d for d in dates if d < before_date]
        return max(earlier) if earlier else None

    def get_recent_trading_dates(
        self, market: Market, investor: Investor, before_date: str, limit: int
    ) -> List[str]:
        dates = self._dates_for(market, investor)
        earlier = sorted((d for d in dates if d < before_date), reverse=True)
        return earlier[:limit]

    def get_price_info(self, stock_codes: List[str], date_str: str) -> Dict[str, StockPriceInfo]:
        day_map = self.price_info.get(date_str, {})
        return {code: day_map[code] for code in stock_codes if code in day_map}

    def _dates_for(self, market: Market, investor: Investor) -> List[str]:
        return [
            date_str
            for (m, inv, date_str) in self.netbuy.keys()
            if m == market.value and inv == investor.value
        ]
