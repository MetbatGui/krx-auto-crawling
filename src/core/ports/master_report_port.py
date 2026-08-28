"""마스터 리포트(월별 워크북) 생성 포트 인터페이스"""

from abc import ABC, abstractmethod
import pandas as pd


class MasterReportPort(ABC):
    """마스터 리포트 생성을 위한 포트 인터페이스

    Excel 등 기술 구현 세부사항으로부터 MasterReportService를 분리하기 위한
    추상화입니다. Ranking 쪽 RankingReportPort와 동일한 역할을 합니다.
    """

    @abstractmethod
    def save_workbook(
        self,
        file_path: str,
        sheet_name: str,
        pivot_sheet_name: str,
        raw_data: pd.DataFrame,
        pivot_data: pd.DataFrame,
        date_int: int
    ) -> bool:
        """마스터 리포트 워크북을 생성/갱신하고 저장합니다.

        Args:
            file_path (str): 파일 경로 (상대 경로).
            sheet_name (str): Raw 데이터 시트 이름.
            pivot_sheet_name (str): 피벗 시트 이름.
            raw_data (pd.DataFrame): 해당 월 전체 Raw 데이터.
            pivot_data (pd.DataFrame): 피벗 테이블 데이터.
            date_int (int): 기준 날짜.

        Returns:
            bool: 저장 성공 여부.
        """
        pass
