import pandas as pd
import pytest

from core.domain.models import Investor, KrxData, Market
from core.services.collection_status import is_date_missing
from tests.fakes.fake_market_data_store_adapter import FakeMarketDataStoreAdapter


def make_krx_data(date_str, codes, names, amounts, market=Market.KOSPI, investor=Investor.FOREIGNER):
    df = pd.DataFrame({"종목코드": codes, "종목명": names, "순매수_거래대금": amounts})
    return KrxData(market, investor, date_str, df)


@pytest.fixture
def market_data_store():
    return FakeMarketDataStoreAdapter()


def test_is_date_missing_when_nothing_collected(market_data_store):
    assert is_date_missing(market_data_store, "20260105") is True


def test_is_date_missing_false_when_all_four_combos_present(market_data_store):
    df = pd.DataFrame({'종목코드': ['005930'], '종목명': ['삼성전자'], '순매수_거래대금': [1]})
    market_data_store.upsert_netbuy(
        "20260105",
        [
            KrxData(Market.KOSPI, Investor.FOREIGNER, "20260105", df),
            KrxData(Market.KOSPI, Investor.INSTITUTIONS, "20260105", df),
            KrxData(Market.KOSDAQ, Investor.FOREIGNER, "20260105", df),
            KrxData(Market.KOSDAQ, Investor.INSTITUTIONS, "20260105", df),
        ]
    )

    assert is_date_missing(market_data_store, "20260105") is False


def test_is_date_missing_true_when_only_partially_collected(market_data_store):
    """4개 조합 중 하나라도 비어있으면 여전히 누락으로 취급해야 한다."""
    market_data_store.upsert_netbuy(
        "20260105", [make_krx_data("20260105", ["005930"], ["삼성전자"], [1])]
    )

    assert is_date_missing(market_data_store, "20260105") is True
