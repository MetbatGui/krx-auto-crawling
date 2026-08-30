import typer
import datetime
from dotenv import load_dotenv
from core.logger import logger

import config
from commands.composition import build_routine_service, resolve_drive_storage
from infra.adapters.storage import LocalStorageAdapter
from infra.adapters.storage.drive_sync import sync_db_years_from_drive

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
    load_dotenv()

    if date:
        target_date = date
        if len(target_date) != 8 or not target_date.isdigit():
            logger.error(f"[CLI] 잘못된 날짜 형식입니다: {target_date}. YYYYMMDD 형식을 사용해주세요.")
            typer.echo(f"[CLI] 잘못된 날짜 형식입니다: {target_date}. YYYYMMDD 형식을 사용해주세요.", err=True)
            raise typer.Exit(code=1)
    else:
        target_date = datetime.date.today().strftime('%Y%m%d')

    local_storage = LocalStorageAdapter(base_path=config.BASE_OUTPUT_PATH, dry_run=dry_run)

    if dry_run:
        logger.info("--- [CLI] Running in Dry-run Mode (No files will be written) ---")

    # Drive 사용 시에도 처리 중에는 로컬 저장소만 읽고 쓴다 - DB/워크북을 메서드 호출마다
    # Drive와 왕복하면 느리기 때문. Drive는 실행이 끝난 뒤 변경된 파일만 한 번에
    # 동기화하는 대상으로만 쓴다.
    drive_storage = resolve_drive_storage(drive, dry_run)
    if not drive:
        logger.info("--- [CLI] Storage Mode: Local Only ---")
    else:
        # 처리 시작 전에 Drive의 DB를 로컬로 먼저 받아온다 - 로컬 output/이 유실됐어도
        # 자동으로 복구되게 함(db_ssot_guide.md §6). 연도 경계 조회(get_previous_trading_date
        # 등)를 위해 전년도 파일도 같이 받는다.
        target_year = int(target_date[:4])
        sync_db_years_from_drive({target_year, target_year - 1}, drive_storage, local_storage)

    # 업로드까지 오케스트레이터(DailyRoutineService)가 소유하도록 drive_storage를 주입한다
    # (orchestration_guide.md §1) - CLI는 조립과 호출만 담당.
    routine_service = build_routine_service(
        source_storage=local_storage,
        save_storages=[local_storage],
        use_raw=use_raw,
        dry_run=dry_run,
        drive_storage=drive_storage,
        base_path=config.BASE_OUTPUT_PATH,
    )

    try:
        result = routine_service.execute(date_str=target_date, force=force)
    except Exception as e:
        logger.error(f"[CLI] [Critical] Critical Error during execution: {e}")
        raise typer.Exit(code=1)

    logger.info(
        f"--- [CLI] 완료: {len(result.dates_processed)}개 날짜 처리, "
        f"Drive 동기화 {result.drive_synced_files}개 파일 (실패 {result.drive_sync_failed}개) ---"
    )
    if not result.success:
        raise typer.Exit(code=1)
    if result.drive_sync_failed > 0:
        # 로컬은 항상 불신의 대상이라(db_ssot_guide.md §6.1) 다음 실행이 Drive를 무조건
        # 다시 받아 로컬을 덮어쓴다 - 지금 업로드 안 된 로컬 변경분은 그때 사라진다.
        # 조용히 넘기지 않고 exit 1로 사람이 즉시 알아채게 한다.
        logger.error("[CLI] [Critical] Drive 업로드 실패 - 다음 실행 전에 재시도 필요")
        raise typer.Exit(code=1)

if __name__ == "__main__":
    typer.run(crawl)
