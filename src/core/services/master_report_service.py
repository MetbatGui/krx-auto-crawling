"""
마스터 리포트 비즈니스 로직 서비스

전체 워크플로우를 오케스트레이션하고 다른 서비스/어댑터에 위임
"""
import calendar
import pandas as pd
import datetime
from typing import Dict, List, Optional
from pathlib import Path

from core.ports.storage_port import StoragePort
from core.ports.market_data_store_port import MarketDataStorePort
from core.domain.models import Investor, KrxData, Market
from core.services.master_data_service import MasterDataService
from infra.adapters.excel.master_workbook_adapter import MasterWorkbookAdapter
from core.logger import logger


class MasterReportService:
    """마스터 리포트 워크플로우 오케스트레이션 서비스.

    전체 워크플로우를 오케스트레이션하고 다른 서비스/어댑터에 위임합니다.

    Attributes:
        storage (StoragePort): 파일 저장/로드 포트.
        data_service (MasterDataService): 데이터 처리 서비스.
        workbook_adapter (MasterWorkbookAdapter): 워크북 어댑터.
        market_data_store (MarketDataStorePort): 순매수 데이터 SSOT 조회 포트.
        file_map (Dict[str, str]): 리포트 키와 파일명 매핑.
    """

    def __init__(
        self,
        source_storage: StoragePort,
        target_storages: List[StoragePort],
        data_service: MasterDataService,
        workbook_adapter: MasterWorkbookAdapter,
        market_data_store: MarketDataStorePort
    ):
        """MasterReportService 초기화.

        Args:
            source_storage (StoragePort): 데이터 로드용 저장소 (예: LocalStorageAdapter).
            target_storages (List[StoragePort]): 데이터 저장용 저장소 리스트 (예: [LocalStorage, GoogleDrive]).
            data_service (MasterDataService): 데이터 처리 서비스.
            workbook_adapter (MasterWorkbookAdapter): 워크북 어댑터.
            market_data_store (MarketDataStorePort): 순매수 데이터 SSOT 조회 포트.
        """
        self.source_storage = source_storage
        self.target_storages = target_storages
        self.data_service = data_service
        self.workbook_adapter = workbook_adapter
        self.market_data_store = market_data_store

        # 파일명 매핑 (파일명 생성용 기본 이름)
        self.file_map: Dict[str, str] = {
            'KOSPI_foreigner': '코스피외국인순매수도',
            'KOSDAQ_foreigner': '코스닥외국인순매수도',
            'KOSPI_institutions': '코스피기관순매수도',
            'KOSDAQ_institutions': '코스닥기관순매수도',
        }
        
    def update_reports(self, data_list: List[KrxData], force: bool = False) -> Dict[str, List[str]]:
        """마스터 리포트 전체 업데이트 워크플로우를 실행합니다.
        
        Args:
            data_list (List[KrxData]): 업데이트할 KRX 데이터 리스트.
            force (bool): True일 경우 기존 피벗 시트 존재 여부와 관계없이 덮어씁니다.
            
        Returns:
            Dict[str, List[str]]: 각 리포트의 Top 20 종목 딕셔너리.
        """
        logger.info("[Service:MasterReport] 마스터 리포트 업데이트 시작...")

        top_stocks_map = {}

        for item in data_list:
            if item.data.empty:
                logger.warning(f"  [Service:MasterReport] {item.key} 데이터가 비어있어 건너뜁니다.")
                continue

            try:
                report_date = datetime.datetime.strptime(item.date_str, '%Y%m%d').date()
                top_stocks = self._update_single_report(
                    item.key, report_date, item.market, item.investor, force=force
                )

                if top_stocks:
                    top_stocks_map[item.key] = top_stocks
            except Exception as e:
                logger.error(f"  [Service:MasterReport] {item.key} 업데이트 실패: {e}")
        
        return top_stocks_map
    
    def _update_single_report(
        self,
        report_key: str,
        report_date: datetime.date,
        market: Market,
        investor: Investor,
        force: bool = False
    ) -> List[str]:
        """단일 리포트를 업데이트하고 Top 20 종목을 반환합니다.

        Args:
            report_key (str): 리포트 키.
            report_date (datetime.date): 리포트 날짜.
            market (Market): 시장 구분.
            investor (Investor): 투자자 구분.
            force (bool): 강제 업데이트 여부.

        Returns:
            List[str]: Top 20 종목 리스트.
        """
        base_name = self.file_map.get(report_key)
        if not base_name:
            logger.error(f"    -> [Service:MasterReport] 알 수 없는 리포트 키: {report_key}")
            return []
        
        # 동적 경로 및 파일명 생성
        # 구조: {Year}년/{Month}월/{BaseName}_{YYYYMM}.xlsx
        year = report_date.year
        month = report_date.month
        yyyymm = report_date.strftime('%Y%m')
        
        subdir = f"{year}년/{month:02d}월"
        file_name = f"{base_name}_{yyyymm}.xlsx"
        file_path = f"{subdir}/{file_name}"
        
        # 디렉토리 확인 및 생성 (타겟 저장소별)
        for storage in self.target_storages:
            storage.ensure_directory(subdir)
        
        # Locale 독립적인 월 이름 생성 (항상 JAN, FEB, ..., DEC)
        MONTH_NAMES = ["", "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]
        sheet_name = MONTH_NAMES[report_date.month]
        pivot_sheet_name = report_date.strftime('%m%d')
        date_int = int(report_date.strftime('%Y%m%d'))
        
        logger.info(f"    -> [Service:MasterReport] {file_name} 업데이트 시작... (경로: {subdir})")
        
        # 1. 이미 존재하는 피벗 시트 확인 (최적화)
        # force=True인 경우 기존 피벗 시트 확인을 건너뛰고 덮어씁니다.
        if not force:
            existing_top_stocks = self._check_existing_pivot(file_path, pivot_sheet_name)
            if existing_top_stocks is not None:
                return existing_top_stocks
        
        # 2. 데이터 업데이트 및 피벗 생성
        return self._process_update(
            file_path,
            sheet_name,
            pivot_sheet_name,
            date_int,
            market,
            investor
        )

    def _check_existing_pivot(self, file_path: str, pivot_sheet_name: str) -> Optional[List[str]]:
        """이미 존재하는 피벗 시트가 있는지 확인하고, 있다면 Top 20 종목을 반환합니다.
        
        Args:
            file_path (str): 파일 경로.
            pivot_sheet_name (str): 피벗 시트 이름.
            
        Returns:
            Optional[List[str]]: Top 20 종목 리스트, 없으면 None.
        """
        if not self.source_storage.path_exists(file_path):
            return None
            
        try:
            # load_dataframe을 사용하여 시트 로드 시도
            existing_pivot = self.source_storage.load_dataframe(
                file_path, 
                sheet_name=pivot_sheet_name,
                engine='openpyxl',
                header=2,
                index_col=0
            )
            
            if not existing_pivot.empty:
                logger.warning(f"    -> [Service:MasterReport] {pivot_sheet_name} 피벗 시트가 이미 존재하여 업데이트를 건너뜁니다.")
                return self.data_service.extract_top_stocks(existing_pivot, top_n=30)

        except Exception as e:
            logger.error(f"    -> [Service:MasterReport] 피벗 시트 확인 중 오류 (무시하고 진행): {e}")
            
        return None

    def _process_update(
        self,
        file_path: str,
        sheet_name: str,
        pivot_sheet_name: str,
        date_int: int,
        market: Market,
        investor: Investor
    ) -> List[str]:
        """DB(market_data_store)에서 그 달 전체 데이터를 조회하여 피벗을 재계산하고 저장합니다.

        fetch 단계에서 이미 당일 데이터가 upsert되어 있으므로, DB 조회 결과가 곧
        "기존 데이터 + 신규 데이터"이며 별도의 병합/중복 제거가 필요 없습니다.

        Args:
            file_path (str): 파일 경로.
            sheet_name (str): 시트 이름.
            pivot_sheet_name (str): 피벗 시트 이름.
            date_int (int): 날짜 정수.
            market (Market): 시장 구분.
            investor (Investor): 투자자 구분.

        Returns:
            List[str]: Top 20 종목 리스트.
        """
        month_start, month_end = self._month_range(date_int)
        range_data = self.market_data_store.get_netbuy_range(market, investor, month_start, month_end)
        full_data = self._to_excel_schema(range_data)

        pivot_data = self.data_service.calculate_pivot(full_data, date_int)

        self.workbook_adapter.save_workbook(
            file_path, sheet_name, pivot_sheet_name,
            full_data, pivot_data, date_int
        )

        # Top 30 반환
        return self.data_service.extract_top_stocks(pivot_data, top_n=30)

    def _to_excel_schema(self, range_data: Dict[str, pd.DataFrame]) -> pd.DataFrame:
        """DB 조회 결과(날짜별 순매수 DataFrame)를 마스터 엑셀 스키마(일자/종목/금액)로 변환합니다.

        Args:
            range_data (Dict[str, pd.DataFrame]): date_str -> (rank, stock_code, stock_name, net_buy_amount).

        Returns:
            pd.DataFrame: 일자/종목/금액 컬럼의 통합 DataFrame.
        """
        if not range_data:
            return pd.DataFrame(columns=self.data_service.excel_columns)

        frames = []
        for date_str in sorted(range_data.keys()):
            df = range_data[date_str].rename(
                columns={"stock_name": "종목명", "net_buy_amount": "순매수_거래대금"}
            )
            frames.append(self.data_service.transform_to_excel_schema(df, int(date_str)))

        return pd.concat(frames, ignore_index=True)

    @staticmethod
    def _month_range(date_int: int) -> tuple[str, str]:
        """date_int가 속한 달의 (첫날, 마지막날) YYYYMMDD 문자열을 반환합니다."""
        date_str = str(date_int)
        year, month = int(date_str[:4]), int(date_str[4:6])
        last_day = calendar.monthrange(year, month)[1]
        return f"{year}{month:02d}01", f"{year}{month:02d}{last_day:02d}"
