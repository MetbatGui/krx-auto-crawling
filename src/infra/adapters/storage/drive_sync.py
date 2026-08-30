"""로컬에서 처리한 결과물을 실행 종료 시점에 한 번만 Drive로 동기화하는 유틸리티.

DB/리포트 조회·저장을 매번 Drive와 왕복하면 느리므로, 처리 중에는 로컬 저장소만
쓰고(source_storage=target_storages=local) 실행이 끝난 뒤 mtime을 기준으로 이번
실행에서 바뀐 파일만 Drive에 업로드한다.

`sync_db_years_from_drive()`는 그 반대 방향 - 처리를 시작하기 전에 Drive의 DB
파일을 로컬로 미리 받아온다. 이게 없으면 로컬 output/이 디스크 장애나 재배포로
유실됐을 때 자동 복구 경로가 없다(db_ssot_guide.md §6) - Drive엔 데이터가 있어도
아무 코드도 그걸 다시 받아오지 않기 때문. 로컬은 여전히 실행 중 계속 신뢰하는
작업 사본이라(§6.1의 "매 세션마다 통째로 새로 받는" 모델과 달리), 다운로드 실패는
치명적이지 않다 - 그냥 기존 로컬 사본으로 계속 진행하면 되므로 세션을 중단할 필요가
없다(fail-open으로 안전함, 빈 DB로 시작하는 게 아니라 이미 있는 로컬로 폴백하는
것이기 때문).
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
