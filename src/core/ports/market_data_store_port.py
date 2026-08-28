"""수집된 순매수/가격 데이터를 SSOT로 저장·조회하기 위한 포트 인터페이스"""

from abc import ABC, abstractmethod
from typing import Dict, List, Optional

import pandas as pd

from core.domain.models import Investor, KrxData, Market
from core.ports.price_data_port import StockPriceInfo


class MarketDataStorePort(ABC):
    """일자별 순매수/가격 데이터를 멱등하게 저장하고 조회하는 포트 인터페이스"""

    @abstractmethod
    def upsert_netbuy(self, date_str: str, data_list: List[KrxData]) -> None:
        """해당 날짜의 순매수 top-30 데이터를 저장합니다 (동일 키 재호출 시 덮어씀)."""
        pass

    @abstractmethod
    def upsert_price_info(self, date_str: str, price_map: Dict[str, StockPriceInfo]) -> None:
        """해당 날짜의 종목 가격 스냅샷을 저장합니다 (동일 키 재호출 시 덮어씀)."""
        pass

    @abstractmethod
    def get_netbuy(self, market: Market, investor: Investor, date_str: str) -> pd.DataFrame:
        """특정 (시장, 투자자, 날짜)의 순매수 top-30을 rank 오름차순으로 조회합니다."""
        pass

    @abstractmethod
    def get_netbuy_range(
        self, market: Market, investor: Investor, start_date: str, end_date: str
    ) -> Dict[str, pd.DataFrame]:
        """기간 내 존재하는 모든 날짜의 순매수 데이터를 date_str→DataFrame으로 조회합니다."""
        pass

    @abstractmethod
    def get_previous_trading_date(
        self, market: Market, investor: Investor, before_date: str
    ) -> Optional[str]:
        """before_date보다 이전인 날짜 중 실제로 데이터가 존재하는 가장 최근 날짜를 반환합니다."""
        pass

    @abstractmethod
    def get_recent_trading_dates(
        self, market: Market, investor: Investor, before_date: str, limit: int
    ) -> List[str]:
        """before_date보다 이전(불포함)인 실제 거래일을 최근순으로 최대 limit개 반환합니다."""
        pass

    @abstractmethod
    def get_price_info(self, stock_codes: List[str], date_str: str) -> Dict[str, StockPriceInfo]:
        """해당 날짜에 저장된 종목 가격 스냅샷을 조회합니다."""
        pass
