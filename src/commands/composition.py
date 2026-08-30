"""crawl/backfill이 공유하는 컴포지션 루트.

두 커맨드가 거의 동일하게 조립하던 어댑터/서비스 그래프를 한 곳으로 모은다.
"""
import os
from typing import List, Optional

import typer

import config
from core.logger import logger
from core.services.daily_routine_service import DailyRoutineService
from core.services.high_price_indicator_service import HighPriceIndicatorService
from core.services.krx_fetch_service import KrxFetchService
from core.services.master_data_service import MasterDataService
from core.services.master_report_service import MasterReportService
from core.services.ranking_analysis_service import RankingAnalysisService
from core.services.ranking_data_service import RankingDataService
from core.services.ranking_history_service import RankingHistoryService
from core.ports.storage_port import StoragePort
from infra.adapters.db.sqlite_market_data_adapter import SqliteMarketDataAdapter
from infra.adapters.excel.master_pivot_sheet_adapter import MasterPivotSheetAdapter
from infra.adapters.excel.master_sheet_adapter import MasterSheetAdapter
from infra.adapters.excel.master_workbook_adapter import MasterWorkbookAdapter
from infra.adapters.market_data_store_price_view import MarketDataStorePriceView
from infra.adapters.native_krx_adapter import NativeKrxAdapter
from infra.adapters.naver_price_adapter import NaverPriceDataAdapter
from infra.adapters.ranking_excel_adapter import RankingExcelAdapter
from infra.adapters.storage.drive_sync import sync_recent_changes_to_drive
from infra.adapters.storage.google_drive_adapter import GoogleDriveAdapter
from infra.adapters.watchlist_file_adapter import WatchlistFileAdapter


def resolve_drive_storage(drive: bool, dry_run: bool) -> Optional[GoogleDriveAdapter]:
    """--drive 옵션에 따라 GoogleDriveAdapter를 생성합니다.

    drive가 False면 None을 반환합니다. drive가 True인데 토큰 파일이 없거나
    초기화에 실패하면 에러를 로깅하고 typer.Exit(1)로 종료합니다.
    """
    if not drive:
        return None

    root_folder_id = os.getenv("GOOGLE_DRIVE_ROOT_FOLDER_ID")

    if not os.path.exists(config.TOKEN_FILE):
        logger.error(f"[CLI] Google Drive 토큰 파일 없음 ({config.TOKEN_FILE})")
        logger.error("`netbuy auth` 명령어를 실행하여 인증을 먼저 진행해주세요.")
        raise typer.Exit(code=1)

    try:
        logger.info(f"[CLI] Google Drive 인증 (OAuth Token) 사용 ({config.TOKEN_FILE})")
        drive_storage = GoogleDriveAdapter(
            token_file=config.TOKEN_FILE,
            root_folder_id=root_folder_id,
            client_secret_file=config.CLIENT_SECRET_FILE if os.path.exists(config.CLIENT_SECRET_FILE) else None,
            dry_run=dry_run
        )
        logger.info("--- [CLI] Storage Mode: Local(처리) + Drive(종료 후 동기화) ---")
        return drive_storage
    except Exception as e:
        logger.error(f"[CLI] Google Drive 초기화 실패: {e}")
        raise typer.Exit(code=1)


def build_routine_service(
    source_storage: StoragePort,
    save_storages: List[StoragePort],
    use_raw: bool,
    dry_run: bool,
    drive_storage: Optional[StoragePort] = None,
    base_path: Optional[str] = None,
) -> DailyRoutineService:
    """crawl/backfill이 공통으로 쓰는 어댑터/서비스 그래프를 조립합니다.

    drive_storage/base_path가 둘 다 주어지면 DailyRoutineService.execute()가 종료 시점에
    직접 Drive 동기화까지 하도록 클로저(sync_to_drive)로 감싸 주입한다 - infra 구현체를
    core 계층에 직접 노출하지 않기 위함(core/ 어디에도 infra import가 없는 게 이 프로젝트의
    기존 관례).
    """
    sync_to_drive = None
    if drive_storage and base_path:
        def sync_to_drive(since):
            return sync_recent_changes_to_drive(base_path, since, drive_storage)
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

    return DailyRoutineService(
        fetch_service=fetch_service,
        master_port=master_service,
        ranking_port=ranking_service,
        watchlist_port=watchlist_adapter,
        market_data_store=market_data_store,
        price_port=naver_price_adapter,
        sync_to_drive=sync_to_drive,
    )
