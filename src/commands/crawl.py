import typer
import datetime
from dotenv import load_dotenv
import os
from core.logger import logger

# Services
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

def crawl(
    date: str = typer.Argument(None, help="대상 날짜 (YYYYMMDD 형식, 기본값: 오늘)"),
    drive: bool = typer.Option(False, "--drive", "-d", help="Google Drive에도 저장할지 여부"),
    force: bool = typer.Option(True, "--force/--no-force", "-f", help="이미 생성된 피벗 시트가 있더라도 강제로 덮어쓰기 (DB가 SSOT이므로 기본값 True)"),
    use_raw: bool = typer.Option(False, "--use-raw", help="이미 존재하는 로컬/원격 raw 파일을 캐시로 활용하여 웹 수집 건너뛰기"),
    dry_run: bool = typer.Option(False, "--dry-run", help="실제 저장을 수행하지 않는 모의 실행 여부")
):
    """일일 크롤링 루틴을 실행합니다.

    KRX 데이터를 수집하고, 일별 리포트, 마스터 리포트, 순위 리포트 등을 생성하여 저장합니다.
    기본적으로 로컬에 저장하며, `--drive` 옵션 사용 시 실행 종료 후 변경분을 Google Drive에도
    동기화합니다.

    실행할 때마다 대상 날짜 이전 최근 영업일 중 DB에 없는 날짜가 있으면 자동으로 먼저
    채웁니다(크론이 며칠 못 돈 경우 자동 복구). 임의의 긴 기간을 직접 지정해 채우려면
    `backfill` 명령(기간 백필)을 쓰세요.

    Args:
        date (str): 대상 날짜 (YYYYMMDD). 기본값은 오늘 날짜.
        drive (bool): Google Drive 저장 여부.
        force (bool): 강제 덮어쓰기 여부.
        use_raw (bool): 기존 raw 파일 캐시 활용 여부.
        dry_run (bool): 모의 실행 여부.
    """
    # 1. 환경 변수 로드
    load_dotenv()
    
    # 2. 날짜 처리
    if date:
        target_date = date
        # 간단한 날짜 형식 검증
        if len(target_date) != 8 or not target_date.isdigit():
            logger.error(f"[CLI] 잘못된 날짜 형식입니다: {target_date}. YYYYMMDD 형식을 사용해주세요.")
            typer.echo(f"[CLI] 잘못된 날짜 형식입니다: {target_date}. YYYYMMDD 형식을 사용해주세요.", err=True)
            raise typer.Exit(code=1)
    else:
        target_date = datetime.date.today().strftime('%Y%m%d')

    # 3. 기본 경로 및 설정
    BASE_OUTPUT_PATH = "output"
    TOKEN_FILE = "secrets/token.json"
    CLIENT_SECRET_FILE = "secrets/client_secret.json"
    
    # 4. StoragePort 인스턴스 생성
    local_storage = LocalStorageAdapter(base_path=BASE_OUTPUT_PATH, dry_run=dry_run)
    
    save_storages = [local_storage]
    source_storage = local_storage

    if dry_run:
        logger.info("--- [CLI] Running in Dry-run Mode (No files will be written) ---")

    # Drive 사용 시에도 처리 중에는 로컬 저장소만 읽고 쓴다(source_storage/save_storages는
    # local_storage 그대로) - DB/워크북을 메서드 호출마다 Drive와 왕복하면 느리기 때문.
    # Drive는 실행이 끝난 뒤 변경된 파일만 한 번에 동기화하는 대상으로만 쓴다.
    drive_storage = None
    if drive:
        root_folder_id = os.getenv("GOOGLE_DRIVE_ROOT_FOLDER_ID")
        try:
            if os.path.exists(TOKEN_FILE):
                logger.info(f"[CLI] Google Drive 인증 (OAuth Token) 사용 ({TOKEN_FILE})")
                drive_storage = GoogleDriveAdapter(
                    token_file=TOKEN_FILE,
                    root_folder_id=root_folder_id,
                    client_secret_file=CLIENT_SECRET_FILE if os.path.exists(CLIENT_SECRET_FILE) else None,
                    dry_run=dry_run
                )
                logger.info("--- [CLI] Storage Mode: Local(처리) + Drive(종료 후 동기화) ---")
            else:
                logger.error(f"[CLI] Google Drive 토큰 파일 없음 ({TOKEN_FILE})")
                logger.error("`netbuy auth` 명령어를 실행하여 인증을 먼저 진행해주세요.")
                raise typer.Exit(code=1)

        except Exception as e:
            logger.error(f"[CLI] Google Drive 초기화 실패: {e}")
            raise typer.Exit(code=1)

    else:
        # Local Mode (Default)
        logger.info(f"--- [CLI] Storage Mode: Local Only ---")
    
    # 5. 어댑터(Adapters) 인스턴스 생성 및 의존성 주입
    # (Infra Layer)
    unified_krx_adapter = NativeKrxAdapter()

    watchlist_adapter = WatchlistFileAdapter(storages=save_storages)
    market_data_store = SqliteMarketDataAdapter(storage_port=source_storage)

    # Master 관련 어댑터들
    master_sheet_adapter = MasterSheetAdapter()
    master_pivot_sheet_adapter = MasterPivotSheetAdapter()
    master_workbook_adapter = MasterWorkbookAdapter(
        source_storage=source_storage,
        target_storages=save_storages,
        sheet_adapter=master_sheet_adapter,
        pivot_sheet_adapter=master_pivot_sheet_adapter
    )

    # 6. 서비스(Services) 인스턴스 생성 및 의존성 주입
    # (Core Layer)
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

    # Ranking 서비스 조립 (헥사고날 아키텍처)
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

    # 7. 메인 루틴 실행
    run_started_at = datetime.datetime.now() - datetime.timedelta(seconds=2)
    try:
        routine_service.execute(date_str=target_date, force=force)
    except Exception as e:
        logger.error(f"[CLI] [Critical] Critical Error during execution: {e}")
        raise typer.Exit(code=1)

    # 8. Drive 동기화 (이번 실행에서 바뀐 파일 + DB만 마지막에 한 번 업로드)
    if drive_storage:
        logger.info("--- [CLI] Google Drive 동기화 시작 ---")
        sync_recent_changes_to_drive(BASE_OUTPUT_PATH, run_started_at, drive_storage)
 
if __name__ == "__main__":
    typer.run(crawl)
