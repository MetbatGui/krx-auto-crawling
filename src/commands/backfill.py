import typer
import datetime
import time
from typing import List
from dotenv import load_dotenv
from core.logger import logger

import config
from commands.composition import build_routine_service, resolve_drive_storage
from core.ports.market_data_store_port import MarketDataStorePort
from core.services.collection_status import is_date_missing
from infra.adapters.storage import LocalStorageAdapter
from infra.adapters.storage.drive_sync import sync_db_years_from_drive, sync_recent_changes_to_drive

# 백필 시 날짜 사이에 두는 지연 시간(초). 단기간에 여러 영업일을 연속으로 웹 수집할 때
# KRX 서버에 몰아치는 요청으로 인한 차단 위험을 완화하기 위함.
BACKFILL_DATE_DELAY_SECONDS = 2.0


def _scan_target_dates(
    market_data_store: MarketDataStorePort,
    start_date: datetime.date,
    end_date: datetime.date,
    force: bool
) -> List[str]:
    """--start~--end 범위에서 수집이 필요한 평일 날짜 목록을 뽑습니다.

    DB(SSOT)를 직접 조회해 이미 완료된 날짜를 판단합니다(force=True면 완료
    여부와 무관하게 범위 내 평일을 모두 대상으로 삼습니다). DailyRoutineService의
    자동 백필 갭 감지와 동일한 판정 기준(collection_status.is_date_missing)을
    씁니다 - 예전에는 관심종목 CSV 파일 존재 여부로 따로 판단해 DB와 기준이
    어긋날 수 있었습니다.
    """
    target_dates = []
    curr = start_date
    while curr <= end_date:
        if curr.weekday() < 5:
            ds = curr.strftime("%Y%m%d")
            if force or is_date_missing(market_data_store, ds):
                target_dates.append(ds)
        curr += datetime.timedelta(days=1)

    return target_dates


def backfill(
    start: str = typer.Option(..., "--start", "-s", help="시작 날짜 (YYYYMMDD)"),
    end: str = typer.Option(None, "--end", "-e", help="종료 날짜 (YYYYMMDD, 기본값: 오늘)"),
    drive: bool = typer.Option(False, "--drive", "-d", help="Google Drive 연동 여부"),
    force: bool = typer.Option(True, "--force/--no-force", "-f", help="기존 파일 존재 여부와 관계없이 강제 실행 (DB가 SSOT이므로 기본값 True)"),
    use_raw: bool = typer.Option(False, "--use-raw", help="이미 존재하는 로컬/원격 raw 파일을 캐시로 활용하여 웹 수집 건너뛰기"),
    dry_run: bool = typer.Option(False, "--dry-run", help="실제 저장을 수행하지 않는 모의 백필 실행 여부")
):
    """기간 백필: --start~--end 범위를 사람이 직접 지정해 누락 데이터를 수집합니다.

    DB(SSOT)를 직접 조회해 누락분을 판단합니다.

    `crawl` 명령이 매번 자동으로 수행하는 "최근 영업일 갭 백필"과는 별개입니다 - 그쪽은
    크론이 며칠 못 돈 경우를 스스로 따라잡기 위한 짧은 자동 스윕이고, 이 명령은 임의의
    긴 기간을 사람이 명시적으로 채워 넣을 때 씁니다.
    """
    load_dotenv()

    start_date = datetime.datetime.strptime(start, "%Y%m%d").date()
    end_date = datetime.datetime.strptime(end, "%Y%m%d").date() if end else datetime.date.today()

    logger.info(f"[CLI:Backfill] 범위 설정: {start_date} ~ {end_date}")

    local_storage = LocalStorageAdapter(base_path=config.BASE_OUTPUT_PATH, dry_run=dry_run)

    if dry_run:
        logger.info("[CLI:Backfill] Running in Dry-run Mode (No files will be written)")

    drive_storage = resolve_drive_storage(drive, dry_run)
    if drive_storage:
        # 처리 시작 전에 Drive의 DB를 로컬로 먼저 받아온다 - crawl과 동일한 이유
        # (db_ssot_guide.md §6). 대상 범위의 모든 연도 + 경계 조회용 전년도.
        years = {y for y in range(start_date.year - 1, end_date.year + 1)}
        sync_db_years_from_drive(years, drive_storage, local_storage)

    # drive_storage는 주입하지 않는다 - 이 커맨드는 날짜마다 execute()를 반복 호출하므로
    # DailyRoutineService가 매번 자동 동기화하면 안 되고, 배치 전체가 끝난 뒤 이 함수가
    # 직접 한 번만 동기화한다(아래).
    routine_service = build_routine_service(
        source_storage=local_storage,
        save_storages=[local_storage],
        use_raw=use_raw,
        dry_run=dry_run
    )

    target_dates = _scan_target_dates(routine_service.market_data_store, start_date, end_date, force)
    if not target_dates:
        logger.info("[CLI:Backfill] 수집할 누락 데이터가 없습니다. 종료합니다.")
        return

    logger.info(f"[CLI:Backfill] 총 {len(target_dates)}개 영업일 누락 발견: {target_dates}")

    success_count = 0
    fail_count = 0
    run_started_at = datetime.datetime.now() - datetime.timedelta(seconds=2)

    for i, ds in enumerate(target_dates):
        try:
            logger.info(f"[Backfill] {ds} 처리 중...")
            # 기간 백필은 이미 명시적 날짜 범위를 순회하므로, execute()의 자동 백필
            # (실행일 이전 최근 영업일 스윕)은 끄고 해당 날짜만 처리한다.
            result = routine_service.execute(date_str=ds, force=force, auto_backfill=False)
            if result.success:
                success_count += 1
            else:
                fail_count += 1
        except Exception as e:
            logger.error(f"[Backfill] [Error] {ds} 처리 중 치명적 오류: {e}", exc_info=True)
            fail_count += 1

        # 날짜 간 지연 (연속 KRX 웹 요청으로 인한 차단 위험 완화). use_raw 모드에서는
        # 로컬 캐시만 사용하는 경우가 많아 건너뜀.
        if not use_raw and i < len(target_dates) - 1:
            time.sleep(BACKFILL_DATE_DELAY_SECONDS)

    logger.info(f"[Backfill] 완료 - 성공: {success_count}, 실패: {fail_count}")
    logger.info(f"[Backfill] 대상: {target_dates}")

    # Drive 동기화 (이번 실행에서 바뀐 파일 + DB만 마지막에 한 번 업로드)
    drive_sync_failed = 0
    if drive_storage:
        logger.info("[CLI:Backfill] Google Drive 동기화 시작")
        _, drive_sync_failed = sync_recent_changes_to_drive(config.BASE_OUTPUT_PATH, run_started_at, drive_storage)

    if success_count == 0:
        raise typer.Exit(code=1)
    if drive_sync_failed > 0:
        # 로컬은 항상 불신의 대상이라(db_ssot_guide.md §6.1) 다음 실행이 Drive를 무조건
        # 다시 받아 로컬을 덮어쓴다 - 지금 업로드 안 된 로컬 변경분은 그때 사라진다.
        logger.error("[CLI:Backfill] [Critical] Drive 업로드 실패 - 다음 실행 전에 재시도 필요")
        raise typer.Exit(code=1)
