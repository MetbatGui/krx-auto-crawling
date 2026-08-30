import pytest

from core.domain.models import Investor, KrxData, Market
from infra.adapters.db.sqlite_market_data_adapter import DbSyncError, SqliteMarketDataAdapter
from tests.fakes.fake_storage_adapter import FakeStorageAdapter


def make_krx_data(date_str, codes, names, amounts, market=Market.KOSPI, investor=Investor.FOREIGNER):
    import pandas as pd
    df = pd.DataFrame({"종목코드": codes, "종목명": names, "순매수_거래대금": amounts})
    return KrxData(market, investor, date_str, df)


class BrokenDownloadStorage(FakeStorageAdapter):
    """원격에 파일은 있지만(path_exists=True) get_file이 실패(None)하는 상황을 모사."""

    def get_file(self, path: str):
        if path in self.files:
            return None
        return super().get_file(path)


class PutFileCountingStorage(FakeStorageAdapter):
    def __init__(self):
        super().__init__()
        self.put_file_calls = 0

    def put_file(self, path: str, data: bytes) -> bool:
        self.put_file_calls += 1
        return super().put_file(path, data)


def test_download_failure_for_existing_remote_file_raises_and_does_not_upload():
    storage = BrokenDownloadStorage()
    storage.files["market_data_2026.db"] = b"pretend-existing-db-bytes"
    adapter = SqliteMarketDataAdapter(storage_port=storage)

    with pytest.raises(DbSyncError):
        adapter.get_netbuy(Market.KOSPI, Investor.FOREIGNER, "20260105")

    # 실패한 세션이 빈 DB를 그대로 덮어쓰지 않았어야 한다 - 원본 바이트 그대로 유지
    assert storage.files["market_data_2026.db"] == b"pretend-existing-db-bytes"


def test_year_not_yet_on_remote_starts_with_empty_db_and_succeeds():
    storage = FakeStorageAdapter()
    adapter = SqliteMarketDataAdapter(storage_port=storage)

    result = adapter.get_netbuy(Market.KOSPI, Investor.FOREIGNER, "20260105")

    assert result.empty


def test_readonly_session_does_not_reupload_db_file():
    storage = PutFileCountingStorage()
    adapter = SqliteMarketDataAdapter(storage_port=storage)
    adapter.upsert_netbuy(
        "20260105", [make_krx_data("20260105", ["005930"], ["삼성전자"], [1000])]
    )
    calls_after_write = storage.put_file_calls
    assert calls_after_write == 1

    adapter.get_netbuy(Market.KOSPI, Investor.FOREIGNER, "20260105")
    adapter.get_previous_trading_date(Market.KOSPI, Investor.FOREIGNER, "20260110")
    adapter.get_recent_trading_dates(Market.KOSPI, Investor.FOREIGNER, "20260110", limit=5)
    adapter.get_price_info(["005930"], "20260105")

    assert storage.put_file_calls == calls_after_write
