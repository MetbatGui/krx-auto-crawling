import pytest
import typer

import config
from commands.composition import build_routine_service, resolve_drive_storage
from core.services.daily_routine_service import DailyRoutineService
from infra.adapters.db.sqlite_market_data_adapter import SqliteMarketDataAdapter
from tests.fakes.fake_storage_adapter import FakeStorageAdapter


def test_resolve_drive_storage_returns_none_when_drive_not_requested():
    assert resolve_drive_storage(drive=False, dry_run=False) is None


def test_resolve_drive_storage_exits_when_token_file_missing(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "TOKEN_FILE", str(tmp_path / "no_such_token.json"))

    with pytest.raises(typer.Exit):
        resolve_drive_storage(drive=True, dry_run=False)


def test_build_routine_service_wires_a_usable_daily_routine_service():
    storage = FakeStorageAdapter()

    service = build_routine_service(
        source_storage=storage, save_storages=[storage], use_raw=False, dry_run=False
    )

    assert isinstance(service, DailyRoutineService)
    assert isinstance(service.market_data_store, SqliteMarketDataAdapter)
    assert service.price_port is not None
