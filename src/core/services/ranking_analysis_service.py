"""순위표 생성 및 분석 오케스트레이션 서비스"""

import datetime
from typing import Dict, List

import pandas as pd

from core.domain.models import KrxData
from core.services.high_price_indicator_service import HighPriceIndicatorService
from core.services.ranking_data_service import RankingDataService
from core.services.ranking_history_service import RankingHistoryService
from core.ports.ranking_report_port import RankingReportPort
from core.logger import logger


class RankingAnalysisService:
    """순위표 워크플로우를 조율하는 오케스트레이션 서비스.

    비즈니스 로직(RankingDataService, RankingHistoryService, HighPriceIndicatorService)과
    리포트 생성(RankingReportPort)을 조합하여 전체 순위표 업데이트 프로세스를 관리합니다.
    report_port는 이미 계산된 값을 렌더링만 하며 데이터 조회 포트를 알 필요가 없습니다.

    Attributes:
        data_service (RankingDataService): 공통 종목 등 순위 데이터 분석 서비스
        history_service (RankingHistoryService): 이전 순위/연속 등장 스트릭 분석 서비스
        high_price_service (HighPriceIndicatorService): 신고가 지표 분석 서비스
        report_port (RankingReportPort): 리포트 생성 포트
    """

    def __init__(
        self,
        data_service: RankingDataService,
        history_service: RankingHistoryService,
        high_price_service: HighPriceIndicatorService,
        report_port: RankingReportPort
    ):
        """RankingAnalysisService 초기화.

        Args:
            data_service: 공통 종목 등 순위 데이터 분석 서비스
            history_service: 이전 순위/연속 등장 스트릭 분석 서비스
            high_price_service: 신고가 지표 분석 서비스
            report_port: 리포트 생성 포트 (Excel, PDF 등)
        """
        self.data_service = data_service
        self.history_service = history_service
        self.high_price_service = high_price_service
        self.report_port = report_port
        logger.info("[Service:RankingAnalysis] 초기화 완료")

    def update_ranking_report(self, data_list: List[KrxData]) -> None:
        """순위표 전체 업데이트 워크플로우를 실행합니다.

        다음 단계를 수행합니다:
        1. 데이터 검증
        2. 공통 종목/이전 순위/연속 등장 스트릭/신고가 지표 계산 (비즈니스 로직)
        3. 리포트 생성 (Port에 위임, 렌더링만)

        Args:
            data_list (List[KrxData]): 업데이트할 KRX 데이터 리스트.
        """
        if not self.data_service.validate_data(data_list):
            return

        data_map = self._build_data_map(data_list)
        report_date = self._extract_date(data_list[0].date_str)
        common_stocks = self.data_service.calculate_common_stocks(data_map)
        previous_rankings = self.history_service.get_previous_rankings(report_date)
        streaks = self.history_service.get_consecutive_streaks(report_date)

        ticker_map = self._create_ticker_map(data_map)
        date_str = data_list[0].date_str
        high_price_indicators = self.high_price_service.analyze_high_price_indicators(ticker_map, date_str)

        self._execute_report_update(
            report_date, data_map, common_stocks, previous_rankings, streaks, high_price_indicators
        )

    def _build_data_map(self, data_list: List[KrxData]) -> dict:
        """데이터 리스트를 딕셔너리로 변환합니다."""
        return {item.key: item.data for item in data_list if not item.data.empty}

    def _extract_date(self, date_str: str) -> datetime.date:
        """날짜 문자열을 date 객체로 변환합니다."""
        return datetime.datetime.strptime(date_str, '%Y%m%d').date()

    def _create_ticker_map(self, data_map: Dict[str, pd.DataFrame]) -> Dict[str, str]:
        """데이터맵에서 종목명-종목코드 매핑을 생성합니다.

        Args:
            data_map (Dict[str, pd.DataFrame]): 데이터 딕셔너리 (종목코드 컬럼 포함).

        Returns:
            Dict[str, str]: 종목명 -> 종목코드 매핑.
        """
        ticker_map = {}

        for df in data_map.values():
            if df is None or df.empty:
                continue

            if '종목코드' in df.columns and '종목명' in df.columns:
                for _, row in df.iterrows():
                    stock_name = row['종목명']
                    ticker = row['종목코드']

                    if stock_name and ticker:
                        if isinstance(ticker, (int, float)):
                            ticker = f"{int(ticker):06d}"
                        else:
                            ticker = str(ticker).strip().zfill(6)

                        ticker_map[stock_name] = ticker

        logger.info(f"[Service:RankingAnalysis] 종목코드 매핑 생성 완료 ({len(ticker_map)}개)")
        return ticker_map

    def _execute_report_update(
        self,
        report_date: datetime.date,
        data_map: dict,
        common_stocks: dict,
        previous_rankings: dict,
        streaks: dict,
        high_price_indicators: dict
    ):
        """리포트 업데이트를 실행합니다."""
        logger.info("    -> [Service:RankingAnalysis] 순위표 업데이트 시작...")

        success = self.report_port.update_report(
            report_date, data_map, common_stocks, previous_rankings, streaks, high_price_indicators
        )

        status = "[OK] 순위표 업데이트 완료" if success else "[Error] 순위표 업데이트 실패"
        logger.info(f"    -> [Service:RankingAnalysis] {status}")
