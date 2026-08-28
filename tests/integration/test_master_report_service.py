import pytest
import pandas as pd
from core.services.master_report_service import MasterReportService
from core.services.master_data_service import MasterDataService
from core.domain.models import KrxData, Market, Investor
from infra.adapters.excel.master_workbook_adapter import MasterWorkbookAdapter
from infra.adapters.excel.master_sheet_adapter import MasterSheetAdapter
from infra.adapters.excel.master_pivot_sheet_adapter import MasterPivotSheetAdapter
from tests.fakes.fake_storage_adapter import FakeStorageAdapter
from tests.fakes.fake_market_data_store_adapter import FakeMarketDataStoreAdapter

@pytest.fixture
def fake_storage():
    return FakeStorageAdapter()

@pytest.fixture
def fake_market_data_store():
    return FakeMarketDataStoreAdapter()

@pytest.fixture
def master_service(fake_storage, fake_market_data_store):
    # 어댑터 조립
    sheet_adapter = MasterSheetAdapter()
    pivot_adapter = MasterPivotSheetAdapter()
    workbook_adapter = MasterWorkbookAdapter(
        source_storage=fake_storage,
        target_storages=[fake_storage],
        sheet_adapter=sheet_adapter,
        pivot_sheet_adapter=pivot_adapter
    )

    data_service = MasterDataService()

    return MasterReportService(
        source_storage=fake_storage,
        target_storages=[fake_storage],
        data_service=data_service,
        workbook_adapter=workbook_adapter,
        market_data_store=fake_market_data_store
    )

def test_master_report_update_creates_new_file_if_not_exists(master_service, fake_storage, fake_market_data_store):
    """파일이 없을 때 새로 생성하는지 검증"""
    # Given
    df = pd.DataFrame({'종목코드': ['005930'], '종목명': ['삼성전자'], '순매수_거래대금': [1000]})
    data = KrxData(Market.KOSPI, Investor.FOREIGNER, "20260101", df)
    fake_market_data_store.upsert_netbuy("20260101", [data])  # fetch 단계에서 이미 저장됐다고 가정

    # When
    master_service.update_reports([data])
    
    # Then
    expected_filename = "2026년/01월/코스피외국인순매수도_202601.xlsx"
    assert expected_filename in fake_storage.workbooks
    
    # 시트 생성 확인 (JAN 시트)
    wb = fake_storage.workbooks[expected_filename]
    assert "JAN" in wb.sheetnames
    assert "0101" in wb.sheetnames # 피벗 시트

def test_master_report_update_appends_to_existing_file(master_service, fake_storage, fake_market_data_store):
    """이미 파일이 있을 때 데이터를 추가하는지 검증"""
    # Given
    # 1. 먼저 파일 생성 (1월 1일 데이터)
    df1 = pd.DataFrame({'종목코드': ['005930'], '종목명': ['삼성전자'], '순매수_거래대금': [1000]})
    data1 = KrxData(Market.KOSPI, Investor.FOREIGNER, "20260101", df1)
    fake_market_data_store.upsert_netbuy("20260101", [data1])
    master_service.update_reports([data1])

    # 2. 새로운 데이터 추가 (1월 2일 데이터)
    df2 = pd.DataFrame({'종목코드': ['000660'], '종목명': ['SK하이닉스'], '순매수_거래대금': [2000]})
    data2 = KrxData(Market.KOSPI, Investor.FOREIGNER, "20260102", df2)
    fake_market_data_store.upsert_netbuy("20260102", [data2])

    # When
    master_service.update_reports([data2])
    
    # Then
    expected_filename = "2026년/01월/코스피외국인순매수도_202601.xlsx"
    wb = fake_storage.workbooks[expected_filename]
    
    # 시트 확인
    assert "JAN" in wb.sheetnames
    assert "0102" in wb.sheetnames
    
    # JAN 시트에 데이터가 누적되었는지 확인 (헤더 포함 최소 3행 이상이어야 함)
    ws = wb["JAN"]
    assert ws.max_row >= 3 

def test_master_report_pivot_uses_full_month_from_db(master_service, fake_storage, fake_market_data_store):
    """피벗이 DB에 저장된 그 달 전체 날짜의 데이터를 반영하는지 검증"""
    df1 = pd.DataFrame({'종목코드': ['005930'], '종목명': ['삼성전자'], '순매수_거래대금': [1000]})
    data1 = KrxData(Market.KOSPI, Investor.FOREIGNER, "20260101", df1)
    df2 = pd.DataFrame({'종목코드': ['005930'], '종목명': ['삼성전자'], '순매수_거래대금': [500]})
    data2 = KrxData(Market.KOSPI, Investor.FOREIGNER, "20260102", df2)
    fake_market_data_store.upsert_netbuy("20260101", [data1])
    fake_market_data_store.upsert_netbuy("20260102", [data2])

    top_stocks_map = master_service.update_reports([data2])

    # 총계 = 1000 + 500 = 1500 이어야 상위종목으로 잡힘
    assert top_stocks_map["KOSPI_foreigner"] == ["삼성전자"]

    expected_filename = "2026년/01월/코스피외국인순매수도_202601.xlsx"
    wb = fake_storage.workbooks[expected_filename]
    pivot_ws = wb["0102"]
    # 헤더(3~4행) 다음 5행부터 데이터, A열은 종목명
    assert pivot_ws["A5"].value == "삼성전자"


def test_master_report_rewrite_raw_sheet_is_idempotent(master_service, fake_storage, fake_market_data_store):
    """같은 날짜로 두 번 빌드해도 raw 시트 행이 중복 누적되지 않는지 검증"""
    df = pd.DataFrame({'종목코드': ['005930'], '종목명': ['삼성전자'], '순매수_거래대금': [1000]})
    data = KrxData(Market.KOSPI, Investor.FOREIGNER, "20260101", df)
    fake_market_data_store.upsert_netbuy("20260101", [data])

    master_service.update_reports([data], force=True)
    master_service.update_reports([data], force=True)

    expected_filename = "2026년/01월/코스피외국인순매수도_202601.xlsx"
    wb = fake_storage.workbooks[expected_filename]
    ws = wb["JAN"]
    # 빈행(1) + 헤더(1) + 데이터(1) = 3행. 중복 누적됐다면 더 늘어남.
    assert ws.max_row == 3


def test_master_report_skips_empty_data(master_service, fake_storage):
    """빈 데이터는 처리를 건너뛰는지 검증"""
    # Given
    empty_df = pd.DataFrame()
    data = KrxData(Market.KOSPI, Investor.FOREIGNER, "20260101", empty_df)
    
    # When
    master_service.update_reports([data])
    
    # Then
    # 파일이 생성되지 않아야 함
    assert len(fake_storage.workbooks) == 0
