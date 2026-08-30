"""로컬에서 처리한 결과물을 실행 종료 시점에 한 번만 Drive로 동기화하는 유틸리티.

DB/리포트 조회·저장을 매번 Drive와 왕복하면 느리므로, 처리 중에는 로컬 저장소만
쓰고(source_storage=target_storages=local) 실행이 끝난 뒤 mtime을 기준으로 이번
실행에서 바뀐 파일만 Drive에 업로드한다.

`sync_db_years_from_drive()`는 그 반대 방향 - 처리를 시작하기 전에 Drive의 DB
파일을 로컬로 미리 받아온다. **로컬은 항상 불신의 대상이다** - 로컬에 파일이 이미
있어도 원격에 있으면 항상 다시 받아서 덮어쓴다. "로컬이 더 최신일 수도 있으니
로컬에 있으면 건너뛴다"는 절대 하지 않는다 - 그러면 원격 다운로드 자체가
사실상 무의미해지고(로컬이 한 번이라도 채워지면 다시는 안 받으므로), db_ssot_guide.md
§6.1이 막으려던 정확히 그 문제(로컬을 신뢰해서 정합성이 깨지는 것)로 되돌아간다.

이 원칙의 대가는 명확하다: 직전 실행이 로컬 저장은 성공하고 Drive 업로드만 실패했다면,
이번 실행의 다운로드가 그 로컬 변경분을 Drive의 더 오래된 사본으로 덮어써 지운다.
**이걸 감수할 만한 이유는 업로드 실패를 조용히 넘기지 않기 때문이다** -
`sync_recent_changes_to_drive()`가 실패 건수를 반환하고, 호출부(crawl.py/backfill.py)가
하나라도 실패하면 exit code 1로 끝나 사람이 즉시 알아채고 재실행하도록 강제한다.
즉 "로컬에 아직 안 올라간 데이터가 있는" 창이 다음 크론 주기까지 조용히 남아있는 일
자체를 없애는 것이 목표지, 다운로드를 건너뛰어 그 창을 회피하는 게 목표가 아니다.
"""

import datetime
import os

from core.ports.storage_port import StoragePort
from core.logger import logger

# 동기화 대상에서 제외할 최상위 디렉터리 (로그, 백업, 템플릿은 문서/DB가 아님)
_EXCLUDED_DIRS = {"logs", "template", "_backup_pre_ssot"}


def sync_db_years_from_drive(
    years: set, drive_storage: StoragePort, local_storage: StoragePort, db_path_prefix: str = "market_data"
) -> None:
    """Drive에 있는 연도별 DB 파일을 실행 전에 로컬로 미리 받아온다.

    원격에 파일이 아직 없으면(최초 백필 전) 정상이므로 건너뛴다. 원격에 파일은 있는데
    다운로드가 실패하면 경고만 남기고 기존 로컬 사본으로 계속 진행한다 - 로컬이 이미
    이번 실행의 유일한 작업 사본이므로, 다운로드를 안 하는 것과 동일한 안전한 폴백이다.
    """
    for year in years:
        filename = f"{db_path_prefix}_{year}.db"
        if not drive_storage.path_exists(filename):
            continue  # 원격에 아직 없음 - 정상(최초 백필 전), 로컬 상태 그대로 진행
        data = drive_storage.get_file(filename)
        if data is None:
            logger.warning(
                f"[DriveSync] {filename} 다운로드 실패 - 로컬 사본으로 계속 진행합니다"
                " (이번 실행에서 Drive 최신 상태 반영 안 됨)"
            )
            continue
        local_storage.put_file(filename, data)
        logger.info(f"[DriveSync] 다운로드: {filename}")


def sync_recent_changes_to_drive(
    base_path: str, since: datetime.datetime, drive_storage: StoragePort
) -> tuple:
    """base_path 아래에서 since 이후 수정된 파일을 찾아 drive_storage에 업로드합니다.

    Args:
        base_path (str): 로컬 기준 경로 (예: "output").
        since (datetime.datetime): 이 시각 이후 수정된 파일만 대상으로 합니다.
        drive_storage (StoragePort): 업로드 대상 저장소 (GoogleDriveAdapter).

    Returns:
        tuple[int, int]: (업로드 성공 파일 수, 실패 파일 수). 실패는 절대 조용히 넘기면
            안 된다 - sync_db_years_from_drive()가 로컬을 항상 불신하고 매번 Drive로
            덮어쓰기 때문에, 업로드 실패로 로컬에만 남은 변경분은 다음 실행에서 사라진다.
            호출부가 failed > 0이면 exit code 0이 아닌 값으로 끝내 사람이 즉시 알아채고
            재실행하도록 해야 한다.
    """
    since_ts = since.timestamp()
    uploaded = 0
    failed = 0

    for root, dirs, files in os.walk(base_path):
        rel_root = os.path.relpath(root, base_path)
        top_dir = rel_root.split(os.sep)[0] if rel_root != "." else ""
        if top_dir in _EXCLUDED_DIRS:
            dirs[:] = []
            continue

        for name in files:
            full_path = os.path.join(root, name)
            try:
                mtime = os.path.getmtime(full_path)
            except OSError:
                continue
            if mtime < since_ts:
                continue

            rel_path = os.path.relpath(full_path, base_path).replace(os.sep, "/")
            with open(full_path, "rb") as f:
                data = f.read()

            if drive_storage.put_file(rel_path, data):
                uploaded += 1
                logger.info(f"[DriveSync] 업로드: {rel_path}")
            else:
                failed += 1
                logger.error(f"[DriveSync] 업로드 실패: {rel_path}")

    logger.info(f"[DriveSync] 동기화 완료 (성공 {uploaded}개, 실패 {failed}개)")
    return uploaded, failed
