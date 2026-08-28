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
    return SqliteMarketDataAdapter(storage_port=storage, db_path_prefix="market_data")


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
    assert storage.get_file("market_data_2026.db") is not None


def test_dates_are_stored_in_separate_per_year_files(adapter, storage):
    adapter.upsert_netbuy("20260101", [make_krx_data("20260101", ["005930"], ["삼성전자"], [1000])])
    adapter.upsert_netbuy("20270101", [make_krx_data("20270101", ["000660"], ["SK하이닉스"], [500])])

    assert storage.get_file("market_data_2026.db") is not None
    assert storage.get_file("market_data_2027.db") is not None


def test_get_previous_trading_date_falls_back_to_previous_year_file(adapter):
    """연초 날짜의 직전 거래일이 작년 파일에만 있어도 정확히 찾아야 한다."""
    adapter.upsert_netbuy("20261230", [make_krx_data("20261230", ["005930"], ["삼성전자"], [1000])])
    adapter.upsert_netbuy("20261231", [make_krx_data("20261231", ["005930"], ["삼성전자"], [1500])])

    prev = adapter.get_previous_trading_date(Market.KOSPI, Investor.FOREIGNER, "20270102")

    assert prev == "20261231"


def test_get_recent_trading_dates_fills_remainder_from_previous_year_file(adapter):
    """올해 파일만으로 limit을 못 채우면 작년 파일에서 나머지를 채워야 한다."""
    for ds in ["20261229", "20261230", "20261231"]:
        adapter.upsert_netbuy(ds, [make_krx_data(ds, ["005930"], ["삼성전자"], [1000])])
    adapter.upsert_netbuy("20270102", [make_krx_data("20270102", ["005930"], ["삼성전자"], [3000])])

    recent = adapter.get_recent_trading_dates(Market.KOSPI, Investor.FOREIGNER, "20270105", limit=5)

    assert recent == ["20270102", "20261231", "20261230", "20261229"]


def test_get_recent_trading_dates_does_not_fall_back_when_year_already_full(adapter):
    """올해 파일만으로 limit을 채웠으면 작년 파일까지 뒤져서 더 채우지 않아야 한다."""
    for ds in ["20261231", "20270102", "20270103", "20270104"]:
        adapter.upsert_netbuy(ds, [make_krx_data(ds, ["005930"], ["삼성전자"], [1000])])

    recent = adapter.get_recent_trading_dates(Market.KOSPI, Investor.FOREIGNER, "20270105", limit=2)

    assert recent == ["20270104", "20270103"]
