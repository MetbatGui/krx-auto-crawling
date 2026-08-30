import pytest
import pandas as pd
from core.services.daily_routine_service import DailyRoutineService
from core.services.krx_fetch_service import KrxFetchService
from core.services.master_report_service import MasterReportService
from core.services.master_data_service import MasterDataService
from core.services.ranking_analysis_service import RankingAnalysisService
from core.services.ranking_data_service import RankingDataService
from core.services.ranking_history_service import RankingHistoryService
from core.services.high_price_indicator_service import HighPriceIndicatorService

from infra.adapters.market_data_store_price_view import MarketDataStorePriceView
from infra.adapters.watchlist_file_adapter import WatchlistFileAdapter
from infra.adapters.ranking_excel_adapter import RankingExcelAdapter
from infra.adapters.excel.master_workbook_adapter import MasterWorkbookAdapter
from infra.adapters.excel.master_sheet_adapter import MasterSheetAdapter
from infra.adapters.excel.master_pivot_sheet_adapter import MasterPivotSheetAdapter

from core.domain.models import Market, Investor
from tests.fakes.fake_storage_adapter import FakeStorageAdapter
from tests.fakes.fake_krx_adapter import FakeKrxAdapter
from tests.fakes.fake_market_data_store_adapter import FakeMarketDataStoreAdapter

@pytest.fixture
def fake_storage():
    return FakeStorageAdapter()

@pytest.fixture
def fake_krx():
    # 테스트용 엑셀 바이너리 데이터 (실제 내용은 중요하지 않음, 파싱 에러만 안 나면 됨)
    # 하지만 pandas read_excel이 실패하지 않으려면 최소한의 헤더는 있어야 함.
    # 여기서는 간단히 빈 바이트를 넘기고, Adapter나 Service에서 예외처리가 되는지 보거나,
    # 아니면 FakeKrxAdapter가 DataFrame을 리턴하도록 수정해야 할 수도 있음.
    # KrxHttpAdapter는 bytes를 리턴하고, KrxFetchService가 이를 pd.read_excel로 읽음.
    # 따라서 bytes는 유효한 엑셀 파일이어야 함.
    
    # 간단한 엑셀 파일 생성
    df = pd.DataFrame({'종목코드': ['005930'], '종목명': ['삼성전자'], '거래대금_순매수': [1000]})
    import io
    output = io.BytesIO()
    with pd.ExcelWriter(output, engine='xlsxwriter') as writer:
        df.to_excel(writer, index=False)
    excel_bytes = output.getvalue()
    
    return FakeKrxAdapter(fake_data=excel_bytes)

@pytest.fixture
def fake_storage():
    storage = FakeStorageAdapter()
    
    # RankingExcelAdapter는 기존 파일의 시트를 복사해서 사용하므로, 초기 파일이 필요함
    from openpyxl import Workbook
    wb = Workbook()
    ws = wb.active
    ws.title = "Template"
    storage.save_workbook(wb, "2025년/일별수급정리표/2025일별수급순위정리표.xlsx")
    
    return storage

@pytest.fixture
def fake_market_data_store():
    return FakeMarketDataStoreAdapter()


@pytest.fixture
def daily_routine_service(fake_storage, fake_krx, fake_market_data_store):
    # 1. Adapters
    save_storages = [fake_storage]
    source_storage = fake_storage
    
    watchlist_adapter = WatchlistFileAdapter(storages=save_storages)
    
    master_sheet_adapter = MasterSheetAdapter()
    master_pivot_sheet_adapter = MasterPivotSheetAdapter()
    master_workbook_adapter = MasterWorkbookAdapter(
        source_storage=source_storage, 
        target_storages=save_storages,
        sheet_adapter=master_sheet_adapter,
        pivot_sheet_adapter=master_pivot_sheet_adapter
    )
    
    ranking_report_adapter = RankingExcelAdapter(
        source_storage=source_storage,
        target_storages=save_storages
    )

    # 2. Services
    fetch_service = KrxFetchService(krx_port=fake_krx, request_delay_seconds=0)
    master_data_service = MasterDataService()
    master_service = MasterReportService(
        source_storage=source_storage,
        target_storages=save_storages,
        data_service=master_data_service,
        workbook_adapter=master_workbook_adapter,
        market_data_store=fake_market_data_store
    )

    ranking_data_service = RankingDataService(top_n=20)
    ranking_service = RankingAnalysisService(
        data_service=ranking_data_service,
        history_service=RankingHistoryService(fake_market_data_store),
        high_price_service=HighPriceIndicatorService(MarketDataStorePriceView(fake_market_data_store)),
        report_port=ranking_report_adapter
    )
    
    return DailyRoutineService(
        fetch_service=fetch_service,
        master_port=master_service,
        ranking_port=ranking_service,
        watchlist_port=watchlist_adapter,
        market_data_store=fake_market_data_store
    )


def test_daily_routine_execution_flow(daily_routine_service, fake_storage):
    """전체 루틴이 에러 없이 실행되고, 결과 파일들이 저장소에 생성되는지 검증"""
    # Given
    target_date = "20250101"
    
    # When
    daily_routine_service.execute(date_str=target_date, auto_backfill=False)

    # Then
    # 저장된 파일 경로들 확인
    saved_files = list(fake_storage.dataframes.keys()) + list(fake_storage.workbooks.keys()) + list(fake_storage.files.keys())
    
    # 2. 관심종목 파일 생성 확인 (CSV)
    watchlist_files = [f for f in saved_files if "관심종목" in f and "20250101" in f]
    assert len(watchlist_files) >= 1
    
    # 3. 마스터 리포트 생성 확인 (Workbook)
    # MasterReportService는 기존 파일이 없으면 생성함.
    master_files = [f for f in saved_files if "순매수도_202501.xlsx" in f]
    assert len(master_files) >= 4
    
    # 4. 랭킹 리포트 생성 확인
    ranking_files = [f for f in saved_files if "일별수급순위정리표.xlsx" in f]
    assert len(ranking_files) >= 1


def test_daily_routine_upserts_netbuy_into_market_data_store(daily_routine_service, fake_market_data_store):
    """수집 단계에서 순매수 데이터가 market_data_store에 저장되는지 검증"""
    target_date = "20250101"

    daily_routine_service.execute(date_str=target_date, auto_backfill=False)

    stored = fake_market_data_store.get_netbuy(Market.KOSPI, Investor.FOREIGNER, target_date)
    assert not stored.empty
    assert stored.iloc[0]["stock_name"] == "삼성전자"


def test_daily_routine_upserts_price_info_when_price_port_given(
    fake_storage, fake_krx, fake_market_data_store
):
    """price_port가 주어지면 수집 단계에서 가격 스냅샷도 함께 저장되는지 검증"""
    from core.ports.price_data_port import StockPriceInfo
    from tests.fakes.fake_price_adapter import FakePriceAdapter

    watchlist_adapter = WatchlistFileAdapter(storages=[fake_storage])
    master_sheet_adapter = MasterSheetAdapter()
    master_pivot_sheet_adapter = MasterPivotSheetAdapter()
    master_workbook_adapter = MasterWorkbookAdapter(
        source_storage=fake_storage,
        target_storages=[fake_storage],
        sheet_adapter=master_sheet_adapter,
        pivot_sheet_adapter=master_pivot_sheet_adapter
    )
    ranking_report_adapter = RankingExcelAdapter(
        source_storage=fake_storage,
        target_storages=[fake_storage]
    )
    fetch_service = KrxFetchService(krx_port=fake_krx, request_delay_seconds=0)
    master_service = MasterReportService(
        source_storage=fake_storage,
        target_storages=[fake_storage],
        data_service=MasterDataService(),
        workbook_adapter=master_workbook_adapter,
        market_data_store=fake_market_data_store
    )
    ranking_service = RankingAnalysisService(
        data_service=RankingDataService(top_n=20),
        history_service=RankingHistoryService(fake_market_data_store),
        high_price_service=HighPriceIndicatorService(MarketDataStorePriceView(fake_market_data_store)),
        report_port=ranking_report_adapter
    )
    price_port = FakePriceAdapter({
        "005930": StockPriceInfo(ticker="005930", close_price=100, high_52w=120, all_time_high=150)
    })

    service = DailyRoutineService(
        fetch_service=fetch_service,
        master_port=master_service,
        ranking_port=ranking_service,
        watchlist_port=watchlist_adapter,
        market_data_store=fake_market_data_store,
        price_port=price_port
    )

    service.execute(date_str="20250101", auto_backfill=False)

    stored_price = fake_market_data_store.get_price_info(["005930"], "20250101")
    assert stored_price["005930"].close_price == 100


def test_execute_auto_backfills_recent_missing_weekdays(daily_routine_service, fake_krx, fake_market_data_store):
    """auto_backfill=True(기본값)면 실행일 이전 최근 영업일 중 DB에 없는 날짜도 함께 수집해야 한다."""
    target_date = "20250107"  # 화요일

    # 갭 후보 중 하나(20250103, 금요일)는 4개 조합 전부 이미 DB에 있다고 미리 채워둠
    # -> 재수집 대상에서 제외돼야 함
    df = pd.DataFrame({'종목코드': ['005930'], '종목명': ['삼성전자'], '순매수_거래대금': [1]})
    from core.domain.models import KrxData
    fake_market_data_store.upsert_netbuy(
        "20250103",
        [
            KrxData(Market.KOSPI, Investor.FOREIGNER, "20250103", df),
            KrxData(Market.KOSPI, Investor.INSTITUTIONS, "20250103", df),
            KrxData(Market.KOSDAQ, Investor.FOREIGNER, "20250103", df),
            KrxData(Market.KOSDAQ, Investor.INSTITUTIONS, "20250103", df),
        ]
    )

    daily_routine_service.execute(date_str=target_date, auto_backfill=True)

    fetched_dates = {call['date_str'] for call in fake_krx.call_history}
    # 20250106(월), 20250102(목), 20250101(수), 20241231(화) - 주말/이미 있는 20250103 제외
    assert "20250103" not in fetched_dates  # 이미 DB에 있어 재수집 안 됨
    assert "20250106" in fetched_dates
    assert "20250102" in fetched_dates
    assert target_date in fetched_dates
    # 주말은 애초에 후보에도 없어야 함
    assert "20250104" not in fetched_dates  # 토요일
    assert "20250105" not in fetched_dates  # 일요일

    # 갭으로 채운 날짜도 실제로 DB에 upsert 됐는지 확인
    assert not fake_market_data_store.get_netbuy(Market.KOSPI, Investor.FOREIGNER, "20250106").empty


def test_execute_treats_partially_collected_date_as_still_missing(
    daily_routine_service, fake_krx, fake_market_data_store
):
    """4개 조합 중 일부만 DB에 있으면(부분 수집 실패) 여전히 누락으로 보고 재수집해야 한다."""
    from core.domain.models import KrxData

    target_date = "20250107"  # 화요일
    partial_date = "20250106"  # 월요일 - 이 날만 KOSPI 외국인만 있고 나머지 3개는 없음
    df = pd.DataFrame({'종목코드': ['005930'], '종목명': ['삼성전자'], '순매수_거래대금': [1]})
    fake_market_data_store.upsert_netbuy(
        partial_date, [KrxData(Market.KOSPI, Investor.FOREIGNER, partial_date, df)]
    )

    daily_routine_service.execute(date_str=target_date, auto_backfill=True)

    fetched_dates = {call['date_str'] for call in fake_krx.call_history}
    assert partial_date in fetched_dates  # 일부만 있었으므로 다시 수집 대상이어야 함


def test_execute_auto_backfill_false_only_processes_given_date(daily_routine_service, fake_krx):
    """auto_backfill=False면 갭을 훑지 않고 지정된 날짜만 처리해야 한다 (기간 백필용)."""
    target_date = "20250107"

    daily_routine_service.execute(date_str=target_date, auto_backfill=False)

    fetched_dates = {call['date_str'] for call in fake_krx.call_history}
    assert fetched_dates == {target_date}


def test_execute_returns_routine_result_with_processed_dates(daily_routine_service):
    """execute()는 orchestration_guide.md §1의 값 객체 반환 패턴을 따라야 한다."""
    result = daily_routine_service.execute(date_str="20250107", auto_backfill=False)

    assert result.success is True
    assert result.dates_processed == ["20250107"]
    assert result.drive_synced_files == 0  # drive_storage 미주입 시 0


def test_execute_returns_failed_result_when_no_data_fetched(
    fake_storage, fake_market_data_store
):
    """수집 실패로 fetched가 비면 success=False인 RoutineResult를 반환해야 한다(예외 아님)."""
    from tests.fakes.fake_krx_adapter import FakeKrxAdapter

    empty_krx = FakeKrxAdapter(fake_data=b"")  # 파싱 실패를 유도해 빈 데이터 흐름을 만듦
    fetch_service = KrxFetchService(krx_port=empty_krx, request_delay_seconds=0)
    watchlist_adapter = WatchlistFileAdapter(storages=[fake_storage])
    master_sheet_adapter = MasterSheetAdapter()
    master_pivot_sheet_adapter = MasterPivotSheetAdapter()
    master_workbook_adapter = MasterWorkbookAdapter(
        source_storage=fake_storage,
        target_storages=[fake_storage],
        sheet_adapter=master_sheet_adapter,
        pivot_sheet_adapter=master_pivot_sheet_adapter
    )
    ranking_report_adapter = RankingExcelAdapter(source_storage=fake_storage, target_storages=[fake_storage])
    master_service = MasterReportService(
        source_storage=fake_storage,
        target_storages=[fake_storage],
        data_service=MasterDataService(),
        workbook_adapter=master_workbook_adapter,
        market_data_store=fake_market_data_store
    )
    ranking_service = RankingAnalysisService(
        data_service=RankingDataService(top_n=20),
        history_service=RankingHistoryService(fake_market_data_store),
        high_price_service=HighPriceIndicatorService(MarketDataStorePriceView(fake_market_data_store)),
        report_port=ranking_report_adapter
    )
    service = DailyRoutineService(
        fetch_service=fetch_service,
        master_port=master_service,
        ranking_port=ranking_service,
        watchlist_port=watchlist_adapter,
        market_data_store=fake_market_data_store
    )

    result = service.execute(date_str="20250107", auto_backfill=False)

    assert result.success is False
    assert result.dates_processed == []


def test_execute_syncs_to_drive_when_drive_storage_injected(
    fake_krx, fake_market_data_store
):
    """drive_storage가 주입되면 execute() 종료 시 오케스트레이터가 직접 Drive 동기화까지
    수행해야 한다(orchestration_guide.md §1 - 업로드도 오케스트레이터 소유)."""
    fake_storage = FakeStorageAdapter()
    from openpyxl import Workbook
    wb = Workbook()
    wb.active.title = "Template"
    fake_storage.save_workbook(wb, "2025년/일별수급정리표/2025일별수급순위정리표.xlsx")

    drive_storage = FakeStorageAdapter()

    watchlist_adapter = WatchlistFileAdapter(storages=[fake_storage])
    master_sheet_adapter = MasterSheetAdapter()
    master_pivot_sheet_adapter = MasterPivotSheetAdapter()
    master_workbook_adapter = MasterWorkbookAdapter(
        source_storage=fake_storage,
        target_storages=[fake_storage],
        sheet_adapter=master_sheet_adapter,
        pivot_sheet_adapter=master_pivot_sheet_adapter
    )
    ranking_report_adapter = RankingExcelAdapter(source_storage=fake_storage, target_storages=[fake_storage])
    fetch_service = KrxFetchService(krx_port=fake_krx, request_delay_seconds=0)
    master_service = MasterReportService(
        source_storage=fake_storage,
        target_storages=[fake_storage],
        data_service=MasterDataService(),
        workbook_adapter=master_workbook_adapter,
        market_data_store=fake_market_data_store
    )
    ranking_service = RankingAnalysisService(
        data_service=RankingDataService(top_n=20),
        history_service=RankingHistoryService(fake_market_data_store),
        high_price_service=HighPriceIndicatorService(MarketDataStorePriceView(fake_market_data_store)),
        report_port=ranking_report_adapter
    )

    # FakeStorageAdapter는 실제 파일시스템이 아니라 mtime 개념이 없으므로 sync_recent_changes_to_drive를
    # 직접 검증하지 않는다 - 대신 base_path에 존재하는 실제 임시 디렉토리로 이 회귀만 별도 확인한다.
    # composition.py가 실제로 하는 것과 동일하게 sync_to_drive를 클로저로 감싸 주입한다.
    import tempfile, os
    from infra.adapters.storage.drive_sync import sync_recent_changes_to_drive
    with tempfile.TemporaryDirectory() as tmp_base:
        os.makedirs(os.path.join(tmp_base, "logs"), exist_ok=True)
        with open(os.path.join(tmp_base, "watchlist.csv"), "w") as f:
            f.write("dummy")

        def sync_to_drive(since):
            return sync_recent_changes_to_drive(tmp_base, since, drive_storage)

        service = DailyRoutineService(
            fetch_service=fetch_service,
            master_port=master_service,
            ranking_port=ranking_service,
            watchlist_port=watchlist_adapter,
            market_data_store=fake_market_data_store,
            sync_to_drive=sync_to_drive,
        )

        result = service.execute(date_str="20250107", auto_backfill=False)

        assert result.drive_synced_files == 1
        assert result.drive_sync_failed == 0
        assert drive_storage.get_file("watchlist.csv") == b"dummy"


def test_execute_reports_drive_sync_failures_in_result(daily_routine_service):
    """sync_to_drive 콜백이 실패를 보고하면 RoutineResult에 그대로 드러나야 한다 -
    호출부(CLI)가 이걸로 exit code를 결정해 업로드 실패를 조용히 넘기지 않게 한다."""
    daily_routine_service.sync_to_drive = lambda since: (0, 3)  # 3건 업로드 실패 모사

    result = daily_routine_service.execute(date_str="20250107", auto_backfill=False)

    assert result.success is True  # 데이터 수집/빌드 자체는 성공
    assert result.drive_sync_failed == 3
