"""순위표 이전 순위/연속 등장 스트릭 분석 서비스"""

import datetime
from typing import Dict

from core.domain.models import Investor, Market
from core.ports.market_data_store_port import MarketDataStorePort

# (레이아웃 키 -> 시장/투자자) - 순위표가 다루는 4개 시장×투자자 조합 고정.
_KEY_TO_MARKET_INVESTOR = {
    "KOSPI_foreigner": (Market.KOSPI, Investor.FOREIGNER),
    "KOSPI_institutions": (Market.KOSPI, Investor.INSTITUTIONS),
    "KOSDAQ_foreigner": (Market.KOSDAQ, Investor.FOREIGNER),
    "KOSDAQ_institutions": (Market.KOSDAQ, Investor.INSTITUTIONS),
}


class RankingHistoryService:
    """순위표 렌더링에 필요한 이전 순위/연속 등장 스트릭을 DB(SSOT)에서 분석하는 서비스.

    Excel 등 리포트 포맷과 무관한 순수 비즈니스 로직만 포함합니다.
    """

    def __init__(self, market_data_store: MarketDataStorePort):
        self.market_data_store = market_data_store

    def get_previous_rankings(self, report_date: datetime.date) -> Dict[str, Dict[str, int]]:
        """DB에서 실제로 존재하는 직전 거래일을 조회하여 이전 순위를 계산합니다.

        갭이 있어도(예: 20260105, 20260110만 존재) 존재하지 않는 날짜(20260109)가 아니라
        실제 존재하는 날짜(20260105)를 직전 거래일로 사용합니다.
        """
        rankings = {}
        date_str = report_date.strftime('%Y%m%d')

        for key, (market, investor) in _KEY_TO_MARKET_INVESTOR.items():
            prev_date = self.market_data_store.get_previous_trading_date(market, investor, date_str)
            if not prev_date:
                rankings[key] = {}
                continue

            prev_df = self.market_data_store.get_netbuy(market, investor, prev_date)
            rankings[key] = {
                row['stock_name']: int(row['rank']) for _, row in prev_df.iterrows()
            }

        return rankings

    def get_consecutive_streaks(self, report_date: datetime.date) -> Dict[str, Dict[str, int]]:
        """DB에 실제로 존재하는 최근 거래일만 조회하여 연속 등장 횟수를 계산합니다.

        갭(휴장/수집 누락 등)이 있어도 존재하는 거래일만 카운트하므로 며칠 쉬어도
        연속으로 오카운트되지 않습니다.
        """
        streaks = {}
        date_str = report_date.strftime('%Y%m%d')

        for key, (market, investor) in _KEY_TO_MARKET_INVESTOR.items():
            # 최근 5거래일이면 충분 (5+가 최대 등급이므로)
            recent_dates = self.market_data_store.get_recent_trading_dates(
                market, investor, date_str, limit=5
            )

            if not recent_dates:
                streaks[key] = {}
                continue

            # history_dfs[0] = 직전 거래일, [1] = 그 이전 거래일...
            history_dfs = [
                set(self.market_data_store.get_netbuy(market, investor, d)['stock_name'])
                for d in recent_dates
            ]

            # "오늘 만약 A가 등장한다면, 직전 거래일에도 A가 있었는가? 그 이전에도?"를 미리 카운트.
            potential_streaks = {}
            previous_stocks = history_dfs[0]
            for stock in previous_stocks:
                count = 1  # 직전 거래일에 등장했으므로 최소 1 (오늘 등장시 2가 됨)
                for past_stocks in history_dfs[1:]:
                    if stock in past_stocks:
                        count += 1
                    else:
                        break  # 연속 끊김
                potential_streaks[stock] = count

            streaks[key] = potential_streaks

        return streaks
