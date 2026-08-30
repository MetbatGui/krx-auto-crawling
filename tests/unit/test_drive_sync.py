import datetime
import os
import tempfile

from infra.adapters.storage.drive_sync import sync_db_years_from_drive, sync_recent_changes_to_drive
from tests.fakes.fake_storage_adapter import FakeStorageAdapter


class BrokenDownloadStorage(FakeStorageAdapter):
    """원격에 파일은 있지만(path_exists=True) get_file이 실패(None)하는 상황을 모사."""

    def get_file(self, path: str):
        if path in self.files:
            return None
        return super().get_file(path)


def _write(base, rel_path, mtime: datetime.datetime):
    full_path = os.path.join(base, rel_path)
    os.makedirs(os.path.dirname(full_path), exist_ok=True)
    with open(full_path, "wb") as f:
        f.write(b"data")
    ts = mtime.timestamp()
    os.utime(full_path, (ts, ts))


def test_only_uploads_files_modified_after_since():
    with tempfile.TemporaryDirectory() as base:
        since = datetime.datetime(2026, 8, 4, 12, 0, 0)
        _write(base, "2026년/관심종목/old.csv", since - datetime.timedelta(hours=1))
        _write(base, "2026년/관심종목/new.csv", since + datetime.timedelta(hours=1))

        drive = FakeStorageAdapter()
        uploaded, failed = sync_recent_changes_to_drive(base, since, drive)

        assert uploaded == 1
        assert failed == 0
        assert drive.get_file("2026년/관심종목/new.csv") is not None
        assert drive.get_file("2026년/관심종목/old.csv") is None


def test_excludes_logs_template_and_backup_dirs():
    with tempfile.TemporaryDirectory() as base:
        since = datetime.datetime(2026, 8, 4, 12, 0, 0)
        after = since + datetime.timedelta(hours=1)
        _write(base, "logs/app.log", after)
        _write(base, "template/template.xlsx", after)
        _write(base, "_backup_pre_ssot/old.xlsx", after)
        _write(base, "market_data_2026.db", after)

        drive = FakeStorageAdapter()
        uploaded, failed = sync_recent_changes_to_drive(base, since, drive)

        assert uploaded == 1
        assert failed == 0
        assert drive.get_file("market_data_2026.db") is not None
        assert drive.get_file("logs/app.log") is None
        assert drive.get_file("template/template.xlsx") is None
        assert drive.get_file("_backup_pre_ssot/old.xlsx") is None


def test_upload_failure_is_reported_not_swallowed():
    """업로드 실패는 조용히 넘기지 않고 failed 카운트로 드러나야 한다 - 로컬은 항상
    불신의 대상이라(sync_db_years_from_drive가 다음 실행에서 무조건 덮어쓰므로),
    업로드 실패를 놓치면 그 로컬 변경분이 영영 사라진다."""

    class FailingUploadStorage(FakeStorageAdapter):
        def put_file(self, path, data) -> bool:
            return False

    with tempfile.TemporaryDirectory() as base:
        since = datetime.datetime(2026, 8, 4, 12, 0, 0)
        _write(base, "market_data_2026.db", since + datetime.timedelta(hours=1))

        uploaded, failed = sync_recent_changes_to_drive(base, since, FailingUploadStorage())

        assert uploaded == 0
        assert failed == 1


def test_sync_db_years_from_drive_downloads_existing_years():
    drive = FakeStorageAdapter()
    drive.files["market_data_2025.db"] = b"remote-2025-bytes"
    local = FakeStorageAdapter()

    sync_db_years_from_drive({2025, 2026}, drive, local)

    assert local.get_file("market_data_2025.db") == b"remote-2025-bytes"
    assert local.get_file("market_data_2026.db") is None  # 원격에 없음 - 정상


def test_sync_db_years_from_drive_keeps_local_copy_on_download_failure():
    drive = BrokenDownloadStorage()
    drive.files["market_data_2025.db"] = b"remote-bytes-unreachable"
    local = FakeStorageAdapter()
    local.files["market_data_2025.db"] = b"existing-local-copy"

    sync_db_years_from_drive({2025}, drive, local)

    # 다운로드 실패해도 기존 로컬 사본이 그대로 유지돼야 한다 (fail-open, 로컬 폴백)
    assert local.get_file("market_data_2025.db") == b"existing-local-copy"
