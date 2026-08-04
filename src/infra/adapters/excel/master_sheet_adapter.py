"""
마스터 리포트 Raw 데이터 시트 어댑터

openpyxl을 사용하여 Raw 데이터 시트 생성 및 업데이트
"""
import pandas as pd
import openpyxl
from openpyxl.workbook.workbook import Workbook
from openpyxl.utils.dataframe import dataframe_to_rows
from core.logger import logger


class MasterSheetAdapter:
    """Raw 데이터 시트 생성 및 업데이트 전용 어댑터"""
    
    def update_raw_sheet(
        self,
        book: Workbook,
        sheet_name: str,
        new_data: pd.DataFrame,
        sheet_exists: bool
    ) -> None:
        """Raw 데이터 시트를 업데이트합니다.
        
        Args:
            book (Workbook): openpyxl Workbook.
            sheet_name (str): 시트 이름.
            new_data (pd.DataFrame): 추가할 데이터.
            sheet_exists (bool): 시트 존재 여부.
        """
        # 날짜 컬럼 포맷팅 강제 변환 (datetime -> str 'YYYYMMDD')
        if '일자' in new_data.columns:
            # datetime 객체인 경우에만 변환, 이미 문자열/숫자면 그대로 둘 수도 있지만 안전하게 처리
            if pd.api.types.is_datetime64_any_dtype(new_data['일자']):
                new_data['일자'] = new_data['일자'].dt.strftime('%Y%m%d')
            else:
                 # 타임스탬프 문자열이나 다른 형식일 수 있으므로 datetime으로 변환 후 다시 포맷팅
                try:
                    # 이미 포맷된 문자열(20251229)이 아닌 경우 등 처리
                    temp_dates = pd.to_datetime(new_data['일자'], errors='coerce')
                    # NaT가 아닌 것들만 변환
                    mask = temp_dates.notna()
                    new_data.loc[mask, '일자'] = temp_dates[mask].dt.strftime('%Y%m%d')
                except Exception as e:
                    logger.warning(f"    -> [Adapter:MasterSheet] 날짜 변환 중 경고: {e}")

        if sheet_exists and sheet_name in book.sheetnames:
            # 기존 시트에 추가
            ws = book[sheet_name]
            logger.info(f"    -> [Adapter:MasterSheet] '{sheet_name}' 시트에 데이터 추가")
            for row in dataframe_to_rows(new_data, index=False, header=False):
                ws.append(row)
        else:
            # 새 시트 생성 (마지막 시트 앞에)
            data_sheet_index = max(0, len(book.sheetnames) - 1) if book.sheetnames else 0
            ws = book.create_sheet(title=sheet_name, index=data_sheet_index)
            logger.info(f"    -> [Adapter:MasterSheet] '{sheet_name}' 시트 생성")
            
            ws.append([])  # A1 빈 행
            ws.append(list(new_data.columns))  # A2 헤더
            for row in dataframe_to_rows(new_data, index=False, header=False):
                ws.append(row)
        
        # A열(날짜) 텍스트/숫자 서식 보정
        # 이미 문자열로 넣었으므로 number_format='@' (Text) 또는 General로 충분
        # 1행: 빈 행, 2행: 헤더, 3행부터 데이터
        # for row in ws.iter_rows(min_row=3, max_row=ws.max_row, min_col=1, max_col=1):
        #    for cell in row:
        #        cell.number_format = 'General'  # 혹시 모를 서식 초기화
        
        # 컬럼 자동 너비 조정
        from infra.adapters.excel.excel_formatter import ExcelFormatter
        ExcelFormatter.apply_autofit(ws)

        logger.info("    -> [Adapter:MasterSheet] Raw 시트 업데이트 완료")

    def rewrite_raw_sheet(
        self,
        book: Workbook,
        sheet_name: str,
        full_data: pd.DataFrame
    ) -> None:
        """Raw 데이터 시트를 DB 조회 결과로 완전히 재생성합니다 (append 아님, 통째로 교체).

        DB가 SSOT가 된 이후 raw 시트는 "그때그때 다시 만들 수 있는 스냅샷"이므로,
        해당 월 시트를 지우고 전달받은 전체 데이터로 새로 씁니다. 매 빌드마다 호출해도
        중복 누적 없이 멱등합니다.

        Args:
            book (Workbook): openpyxl Workbook.
            sheet_name (str): 시트 이름.
            full_data (pd.DataFrame): 해당 월 전체 데이터 (DB 조회 결과).
        """
        if sheet_name in book.sheetnames:
            data_sheet_index = book.sheetnames.index(sheet_name)
            book.remove(book[sheet_name])
        else:
            data_sheet_index = max(0, len(book.sheetnames) - 1) if book.sheetnames else 0

        ws = book.create_sheet(title=sheet_name, index=data_sheet_index)
        logger.info(f"    -> [Adapter:MasterSheet] '{sheet_name}' 시트 재생성 (DB 기준 {len(full_data)}줄)")

        ws.append([])  # A1 빈 행
        ws.append(list(full_data.columns))  # A2 헤더
        for row in dataframe_to_rows(full_data, index=False, header=False):
            ws.append(row)

        from infra.adapters.excel.excel_formatter import ExcelFormatter
        ExcelFormatter.apply_autofit(ws)

        logger.info("    -> [Adapter:MasterSheet] Raw 시트 재생성 완료")
