import typer
import datetime
import os
import time
from typing import Optional, List
from dotenv import load_dotenv
from core.logger import logger

# 백필 시 날짜 사이에 두는 지연 시간(초). 단기간에 여러 영업일을 연속으로 웹 수집할 때
# KRX 서버에 몰아치는 요청으로 인한 차단 위험을 완화하기 위함.
BACKFILL_DATE_DELAY_SECONDS = 2.0

# Ports & Services
from core.services.daily_routine_service import DailyRoutineService
from core.services.krx_fetch_service import KrxFetchService
from core.services.master_report_service import MasterReportService
from core.services.master_data_service import MasterDataService
from core.services.ranking_analysis_service import RankingAnalysisService
from core.services.ranking_data_service import RankingDataService
from core.services.ranking_history_service import RankingHistoryService
from core.services.high_price_indicator_service import HighPriceIndicatorService

# Adapters
from infra.adapters.storage import LocalStorageAdapter
from infra.adapters.native_krx_adapter import NativeKrxAdapter
from infra.adapters.naver_price_adapter import NaverPriceDataAdapter
from infra.adapters.storage.google_drive_adapter import GoogleDriveAdapter
from infra.adapters.watchlist_file_adapter import WatchlistFileAdapter
from infra.adapters.ranking_excel_adapter import RankingExcelAdapter
from infra.adapters.market_data_store_price_view import MarketDataStorePriceView
from infra.adapters.excel.master_workbook_adapter import MasterWorkbookAdapter
from infra.adapters.excel.master_sheet_adapter import MasterSheetAdapter
from infra.adapters.excel.master_pivot_sheet_adapter import MasterPivotSheetAdapter
from infra.adapters.db.sqlite_market_data_adapter import SqliteMarketDataAdapter
from infra.adapters.storage.drive_sync import sync_recent_changes_to_drive

def backfill(
    start: str = typer.Option(..., "--start", "-s", help="시작 날짜 (YYYYMMDD)"),
    end: str = typer.Option(None, "--end", "-e", help="종료 날짜 (YYYYMMDD, 기본값: 오늘)"),
    drive: bool = typer.Option(False, "--drive", "-d", help="Google Drive 연동 여부"),
    force: bool = typer.Option(True, "--force/--no-force", "-f", help="기존 파일 존재 여부와 관계없이 강제 실행 (DB가 SSOT이므로 기본값 True)"),
    use_raw: bool = typer.Option(False, "--use-raw", help="이미 존재하는 로컬/원격 raw 파일을 캐시로 활용하여 웹 수집 건너뛰기"),
    dry_run: bool = typer.Option(False, "--dry-run", help="실제 저장을 수행하지 않는 모의 백필 실행 여부")
):
    """기간 백필: --start~--end 범위를 사람이 직접 지정해 누락 데이터를 수집합니다.

    '관심종목' 폴더의 누적상위종목 파일 존재 여부를 기준으로 누락분을 판단합니다.

    `crawl` 명령이 매번 자동으로 수행하는 "최근 영업일 갭 백필"과는 별개입니다 - 그쪽은
    크론이 며칠 못 돈 경우를 스스로 따라잡기 위한 짧은 자동 스윕이고, 이 명령은 임의의
    긴 기간을 사람이 명시적으로 채워 넣을 때 씁니다.
    """
    load_dotenv()
    
    # 1. 날짜 범위 설정
    start_date = datetime.datetime.strptime(start, "%Y%m%d").date()
    if end:
        end_date = datetime.datetime.strptime(end, "%Y%m%d").date()
    else:
        end_date = datetime.date.today()
        
    logger.info(f"[CLI:Backfill] 범위 설정: {start_date} ~ {end_date}")
    
    # 2. 저장소 초기화
    BASE_OUTPUT_PATH = "output"
    TOKEN_FILE = "secrets/token.json"
    CLIENT_SECRET_FILE = "secrets/client_secret.json"
    local_storage = LocalStorageAdapter(base_path=BASE_OUTPUT_PATH, dry_run=dry_run)
    save_storages = [local_storage]
    source_storage = local_storage

    if dry_run:
        logger.info("[CLI:Backfill] Running in Dry-run Mode (No files will be written)")

    # Drive 사용 시에도 처리 중에는 로컬 저장소만 읽고 쓴다. Drive는 실행이 끝난 뒤
    # 변경된 파일만 한 번에 동기화하는 대상으로만 쓴다 (crawl.py와 동일한 이유).
    drive_storage = None
    if drive:
        root_folder_id = os.getenv("GOOGLE_DRIVE_ROOT_FOLDER_ID")
        if os.path.exists(TOKEN_FILE):
            drive_storage = GoogleDriveAdapter(
                token_file=TOKEN_FILE,
                root_folder_id=root_folder_id,
                client_secret_file=CLIENT_SECRET_FILE if os.path.exists(CLIENT_SECRET_FILE) else None,
                dry_run=dry_run
            )
            logger.info("[CLI:Backfill] Storage Mode: Local(처리) + Drive(종료 후 동기화)")
    
    # 3. 완료된 날짜 스캔 (관심종목 폴더 활용)
    completed_dates = set()
    years_to_scan = range(start_date.year, end_date.year + 1)
    
    for year in years_to_scan:
        watchlist_dir = f"{year}년/관심종목"
        files = source_storage.list_files(watchlist_dir)
        for f in files:
            # 패턴: YYYYMMDD_누적상위종목.csv
            if "_누적상위종목.csv" in f:
                date_part = f.split("_")[0]
                if len(date_part) == 8 and date_part.isdigit():
                    completed_dates.add(date_part)
    
    logger.info(f"[CLI:Backfill] 스캔 완료: {len(completed_dates)}개 날짜 수집 확인됨")
    
    # 4. 수집 대상 날짜 추출 (평일 & 미수집)
    target_dates = []
    curr = start_date
    while curr <= end_date:
        if curr.weekday() < 5:
            ds = curr.strftime("%Y%m%d")
            if force or (ds not in completed_dates):
                target_dates.append(ds)
        curr += datetime.timedelta(days=1)
    
    if not target_dates:
        logger.info("[CLI:Backfill] 수집할 누락 데이터가 없습니다. 종료합니다.")
        return
        
    logger.info(f"[CLI:Backfill] 총 {len(target_dates)}개 영업일 누락 발견: {target_dates}")
    
    # 5. 어댑터 및 서비스 초기화 (crawl.py 로직 준수)
    unified_krx_adapter = NativeKrxAdapter()
    watchlist_adapter = WatchlistFileAdapter(storages=save_storages)
    market_data_store = SqliteMarketDataAdapter(storage_port=source_storage)

    master_sheet_adapter = MasterSheetAdapter()
    master_pivot_sheet_adapter = MasterPivotSheetAdapter()
    master_workbook_adapter = MasterWorkbookAdapter(
        source_storage=source_storage,
        target_storages=save_storages,
        sheet_adapter=master_sheet_adapter,
        pivot_sheet_adapter=master_pivot_sheet_adapter
    )

    fetch_service = KrxFetchService(
        krx_port=unified_krx_adapter,
        storage_port=source_storage,
        use_raw=use_raw
    )
    master_data_service = MasterDataService()
    master_service = MasterReportService(
        source_storage=source_storage,
        target_storages=save_storages,
        data_service=master_data_service,
        workbook_adapter=master_workbook_adapter,
        market_data_store=market_data_store
    )

    ranking_data_service = RankingDataService(top_n=30)
    naver_price_adapter = NaverPriceDataAdapter(max_workers=10)
    ranking_report_adapter = RankingExcelAdapter(
        source_storage=source_storage,
        target_storages=save_storages
    )
    ranking_service = RankingAnalysisService(
        data_service=ranking_data_service,
        history_service=RankingHistoryService(market_data_store),
        high_price_service=HighPriceIndicatorService(MarketDataStorePriceView(market_data_store)),
        report_port=ranking_report_adapter
    )

    routine_service = DailyRoutineService(
        fetch_service=fetch_service,
        master_port=master_service,
        ranking_port=ranking_service,
        watchlist_port=watchlist_adapter,
        market_data_store=market_data_store,
        price_port=naver_price_adapter
    )
    
    # 6. 실행
    success_count = 0
    fail_count = 0
    run_started_at = datetime.datetime.now() - datetime.timedelta(seconds=2)

    for i, ds in enumerate(target_dates):
        try:
            logger.info(f"[Backfill] {ds} 처리 중...")
            # 기간 백필은 이미 명시적 날짜 범위를 순회하므로, execute()의 자동 백필
            # (실행일 이전 최근 영업일 스윕)은 끄고 해당 날짜만 처리한다.
            routine_service.execute(date_str=ds, force=force, auto_backfill=False)
            success_count += 1
        except Exception as e:
            logger.error(f"[Backfill] [Error] {ds} 처리 중 치명적 오류: {e}", exc_info=True)
            fail_count += 1

        # 날짜 간 지연 (연속 KRX 웹 요청으로 인한 차단 위험 완화). use_raw 모드에서는
        # 로컬 캐시만 사용하는 경우가 많아 건너뜀.
        if not use_raw and i < len(target_dates) - 1:
            time.sleep(BACKFILL_DATE_DELAY_SECONDS)
            
    logger.info(f"[Backfill] 완료 - 성공: {success_count}, 실패: {fail_count}")
    if target_dates:
         logger.info(f"[Backfill] 대상: {target_dates}")

    # 7. Drive 동기화 (이번 실행에서 바뀐 파일 + DB만 마지막에 한 번 업로드)
    if drive_storage:
        logger.info("[CLI:Backfill] Google Drive 동기화 시작")
        sync_recent_changes_to_drive(BASE_OUTPUT_PATH, run_started_at, drive_storage)
