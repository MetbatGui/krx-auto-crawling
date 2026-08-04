import pandas as pd
import pytest

from core.domain.models import Investor, KrxData, Market
from core.ports.price_data_port import StockPriceInfo
from infra.adapters.db.sqlite_market_data_adapter import SqliteMarketDataAdapter
from tests.fakes.fake_storage_adapter import FakeStorageAdapter


def make_krx_data(date_str, codes, names, amounts, market=Market.KOSPI, investor=Investor.FOREIGNER):
    df = pd.DataFrame({"종목코드": codes, "종목명": names, "순매수_거래대금": amounts})
    return KrxData(market, investor, date_str, df)


@pytest.fixture
def storage():
    return FakeStorageAdapter()


@pytest.fixture
def adapter(storage):
    return SqliteMarketDataAdapter(storage_port=storage, db_path="market_data.db")


def test_upsert_and_get_netbuy_round_trip(adapter):
    data = make_krx_data("20260105", ["005930", "000660"], ["삼성전자", "SK하이닉스"], [1000, 500])

    adapter.upsert_netbuy("20260105", [data])
    result = adapter.get_netbuy(Market.KOSPI, Investor.FOREIGNER, "20260105")

    assert list(result["stock_name"]) == ["삼성전자", "SK하이닉스"]
    assert list(result["rank"]) == [1, 2]


def test_upsert_netbuy_idempotent(adapter):
    data = make_krx_data("20260105", ["005930"], ["삼성전자"], [1000])

    adapter.upsert_netbuy("20260105", [data])
    adapter.upsert_netbuy("20260105", [data])
    result = adapter.get_netbuy(Market.KOSPI, Investor.FOREIGNER, "20260105")

    assert len(result) == 1


def test_get_netbuy_range_returns_only_dates_with_data(adapter):
    d1 = make_krx_data("20260105", ["005930"], ["삼성전자"], [1000])
    d2 = make_krx_data("20260110", ["000660"], ["SK하이닉스"], [500])
    adapter.upsert_netbuy("20260105", [d1])
    adapter.upsert_netbuy("20260110", [d2])

    result = adapter.get_netbuy_range(Market.KOSPI, Investor.FOREIGNER, "20260101", "20260131")

    assert set(result.keys()) == {"20260105", "20260110"}
    assert result["20260105"]["stock_name"].iloc[0] == "삼성전자"


def test_get_previous_trading_date_skips_gap(adapter):
    d1 = make_krx_data("20260105", ["005930"], ["삼성전자"], [1000])
    d2 = make_krx_data("20260110", ["000660"], ["SK하이닉스"], [500])
    adapter.upsert_netbuy("20260105", [d1])
    adapter.upsert_netbuy("20260110", [d2])

    prev = adapter.get_previous_trading_date(Market.KOSPI, Investor.FOREIGNER, "20260110")

    assert prev == "20260105"


def test_get_previous_trading_date_returns_none_when_no_history(adapter):
    prev = adapter.get_previous_trading_date(Market.KOSPI, Investor.FOREIGNER, "20260110")
    assert prev is None


def test_get_recent_trading_dates_excludes_before_date_and_orders_desc(adapter):
    for ds in ["20260102", "20260103", "20260105", "20260110"]:
        adapter.upsert_netbuy(ds, [make_krx_data(ds, ["005930"], ["삼성전자"], [1000])])

    recent = adapter.get_recent_trading_dates(Market.KOSPI, Investor.FOREIGNER, "20260110", limit=5)

    assert recent == ["20260105", "20260103", "20260102"]


def test_upsert_and_get_price_info_round_trip(adapter):
    price_map = {
        "005930": StockPriceInfo(ticker="005930", close_price=100, high_52w=120, all_time_high=150),
    }
    adapter.upsert_price_info("20260105", price_map)

    result = adapter.get_price_info(["005930", "000660"], "20260105")

    assert "005930" in result
    assert result["005930"].close_price == 100
    assert "000660" not in result


def test_data_persists_across_adapter_instances_via_storage(storage):
    data = make_krx_data("20260105", ["005930"], ["삼성전자"], [1000])
    SqliteMarketDataAdapter(storage_port=storage).upsert_netbuy("20260105", [data])

    fresh_adapter = SqliteMarketDataAdapter(storage_port=storage)
    result = fresh_adapter.get_netbuy(Market.KOSPI, Investor.FOREIGNER, "20260105")

    assert len(result) == 1
    assert storage.get_file("market_data.db") is not None
