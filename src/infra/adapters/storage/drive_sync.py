"""로컬에서 처리한 결과물을 실행 종료 시점에 한 번만 Drive로 동기화하는 유틸리티.

DB/리포트 조회·저장을 매번 Drive와 왕복하면 느리므로, 처리 중에는 로컬 저장소만
쓰고(source_storage=target_storages=local) 실행이 끝난 뒤 mtime을 기준으로 이번
실행에서 바뀐 파일만 Drive에 업로드한다.
"""

import datetime
import os

from core.ports.storage_port import StoragePort
from core.logger import logger

# 동기화 대상에서 제외할 최상위 디렉터리 (로그, 백업, 템플릿은 문서/DB가 아님)
_EXCLUDED_DIRS = {"logs", "template", "_backup_pre_ssot"}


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
