"""순위표 리포트 생성 포트 인터페이스"""

from abc import ABC, abstractmethod
from typing import Dict, Optional, Set
import pandas as pd
import datetime


class RankingReportPort(ABC):
    """순위표 리포트 생성을 위한 포트 인터페이스
    
    Excel, PDF, HTML 등 다양한 형식으로 순위표를 생성할 수 있도록
    추상화된 인터페이스를 제공합니다.
    """
    
    @abstractmethod
    def update_report(
        self,
        report_date: datetime.date,
        data_map: Dict[str, pd.DataFrame],
        common_stocks: Dict[str, Set[str]],
        previous_rankings: Dict[str, Dict[str, int]],
        streaks: Dict[str, Dict[str, int]],
        high_price_indicators: Dict[str, Dict[str, Optional[str]]]
    ) -> bool:
        """순위표 리포트를 업데이트합니다.

        분석(이전 순위/연속 등장 스트릭/신고가 지표)은 모두 호출부에서 미리 계산해 전달합니다.
        구현체는 렌더링(Excel/PDF/HTML 등)만 담당하며 데이터 조회 포트를 알 필요가 없습니다.

        Args:
            report_date (datetime.date): 리포트 작성 날짜.
            data_map (Dict[str, pd.DataFrame]): 시장별 데이터 {key: DataFrame}.
            common_stocks (Dict[str, Set[str]]): 시장별 공통 종목 {'KOSPI': {...}, 'KOSDAQ': {...}}.
            previous_rankings (Dict[str, Dict[str, int]]): 레이아웃 키별 이전 순위 {종목명: 순위}.
            streaks (Dict[str, Dict[str, int]]): 레이아웃 키별 어제까지의 연속 등장 횟수 {종목명: 횟수}.
            high_price_indicators (Dict[str, Dict[str, Optional[str]]]): 종목명별 신고가 지표
                {'text': 표시 텍스트, 'color': 색상 코드}.

        Returns:
            bool: 업데이트 성공 여부.
        """
        pass
