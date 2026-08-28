import datetime
import os
import tempfile

from infra.adapters.storage.drive_sync import sync_recent_changes_to_drive
from tests.fakes.fake_storage_adapter import FakeStorageAdapter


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
        uploaded = sync_recent_changes_to_drive(base, since, drive)

        assert uploaded == 1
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
        uploaded = sync_recent_changes_to_drive(base, since, drive)

        assert uploaded == 1
        assert drive.get_file("market_data_2026.db") is not None
        assert drive.get_file("logs/app.log") is None
        assert drive.get_file("template/template.xlsx") is None
        assert drive.get_file("_backup_pre_ssot/old.xlsx") is None
