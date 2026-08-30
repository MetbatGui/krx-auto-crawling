"""로컬에서 처리한 결과물을 실행 종료 시점에 한 번만 Drive로 동기화하는 유틸리티.

DB/리포트 조회·저장을 매번 Drive와 왕복하면 느리므로, 처리 중에는 로컬 저장소만
쓰고(source_storage=target_storages=local) 실행이 끝난 뒤 mtime을 기준으로 이번
실행에서 바뀐 파일만 Drive에 업로드한다.

`sync_db_years_from_drive()`는 그 반대 방향 - 처리를 시작하기 전에, 로컬에 아직
없는 연도의 DB 파일만 Drive에서 미리 받아온다. 이게 없으면 로컬 output/이 디스크
장애나 재배포로 유실됐을 때 자동 복구 경로가 없다(db_ssot_guide.md §6) - Drive엔
데이터가 있어도 아무 코드도 그걸 다시 받아오지 않기 때문.

**로컬에 파일이 이미 있으면 절대 덮어쓰지 않는다** - "Drive와 매번 동기화"가
아니라 "로컬 유실 시에만 복구"가 목적이다. 만약 매번 무조건 다시 받으면, 직전
실행이 로컬 저장은 성공했는데 Drive 업로드만 실패한 경우(네트워크 순단 등) 이번
실행이 Drive의 더 오래된 사본으로 그 로컬 변경분을 그대로 덮어써 지워버리는
사고가 난다 - 로컬이 항상 이번 실행의 유일한 작업 사본이므로 로컬보다 Drive를
더 신뢰할 근거가 없다. 다운로드 실패도 마찬가지로 치명적이지 않다 - 로컬에
파일이 없었던 것과 동일하게 빈 DB로 시작하면 그만이다.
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
    """로컬에 없는 연도의 DB 파일만 Drive에서 실행 전에 미리 받아온다 (재해복구 전용).

    로컬에 이미 파일이 있으면 손대지 않는다 - 직전 실행이 로컬 저장은 성공하고 Drive
    업로드만 실패했을 수 있는데, 그 상태에서 Drive의 더 오래된 사본으로 덮어쓰면 아직
    업로드 안 된 로컬 변경분이 사라진다. 원격에 파일이 아직 없으면(최초 백필 전) 정상이므로
    건너뛴다. 원격에 파일은 있는데 다운로드가 실패하면 경고만 남기고 넘어간다 - 로컬에
    파일이 없었던 상태 그대로이므로(빈 DB로 시작) 치명적이지 않다.
    """
    for year in years:
        filename = f"{db_path_prefix}_{year}.db"
        if local_storage.path_exists(filename):
            continue  # 로컬에 이미 있음 - 더 최신일 수 있으므로 절대 덮어쓰지 않음
        if not drive_storage.path_exists(filename):
            continue  # 원격에도 아직 없음 - 정상(최초 백필 전)
        data = drive_storage.get_file(filename)
        if data is None:
            logger.warning(
                f"[DriveSync] {filename} 다운로드 실패 - 로컬 사본 없이 계속 진행합니다"
                " (빈 DB로 시작)"
            )
            continue
        local_storage.put_file(filename, data)
        logger.info(f"[DriveSync] 다운로드(로컬 유실 복구): {filename}")


def sync_recent_changes_to_drive(
    base_path: str, since: datetime.datetime, drive_storage: StoragePort
) -> int:
    """base_path 아래에서 since 이후 수정된 파일을 찾아 drive_storage에 업로드합니다.

    Args:
        base_path (str): 로컬 기준 경로 (예: "output").
        since (datetime.datetime): 이 시각 이후 수정된 파일만 대상으로 합니다.
        drive_storage (StoragePort): 업로드 대상 저장소 (GoogleDriveAdapter).

    Returns:
        int: 업로드에 성공한 파일 수.
    """
    since_ts = since.timestamp()
    uploaded = 0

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
                logger.error(f"[DriveSync] 업로드 실패: {rel_path}")

    logger.info(f"[DriveSync] 동기화 완료 ({uploaded}개 파일)")
    return uploaded
