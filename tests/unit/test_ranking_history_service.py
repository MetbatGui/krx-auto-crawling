import datetime

import pandas as pd
import pytest

from core.domain.models import Investor, KrxData, Market
from core.services.ranking_history_service import RankingHistoryService
from tests.fakes.fake_market_data_store_adapter import FakeMarketDataStoreAdapter


def make_krx_data(date_str, codes, names, amounts, market=Market.KOSPI, investor=Investor.FOREIGNER):
    df = pd.DataFrame({"종목코드": codes, "종목명": names, "순매수_거래대금": amounts})
    return KrxData(market, investor, date_str, df)


@pytest.fixture
def market_data_store():
    return FakeMarketDataStoreAdapter()


@pytest.fixture
def service(market_data_store):
    return RankingHistoryService(market_data_store)


def test_previous_ranking_skips_gap(service, market_data_store):
    """20260105, 20260110만 존재(사이 갭)할 때, 20260110 빌드 시 존재하지 않는
    20260109가 아니라 실제 존재하는 20260105를 직전 거래일로 찾아 순위를 계산해야 한다."""
    market_data_store.upsert_netbuy(
        "20260105", [make_krx_data("20260105", ["005930"], ["삼성전자"], [1000])]
    )
    market_data_store.upsert_netbuy(
        "20260110", [make_krx_data("20260110", ["005930"], ["삼성전자"], [500])]
    )

    rankings = service.get_previous_rankings(datetime.date(2026, 1, 10))

    assert rankings["KOSPI_foreigner"] == {"삼성전자": 1}


def test_previous_ranking_empty_when_no_history(service):
    """DB에 아무 데이터도 없으면 빈 이전 순위를 반환해야 한다."""
    rankings = service.get_previous_rankings(datetime.date(2026, 1, 10))

    assert rankings["KOSPI_foreigner"] == {}


def test_streak_counts_only_existing_dates(service, market_data_store):
    """며칠 쉬어도(갭) 실제 존재하는 거래일 수만큼만 연속 등장으로 카운트해야 한다."""
    # 삼성전자가 1/2, 1/3, 1/5(갭)에는 등장, 1/8에는 없음 (연속 3일 -> 오늘 등장 시 4일째)
    for ds, names in [
        ("20260102", ["삼성전자"]),
        ("20260103", ["삼성전자"]),
        ("20260105", ["삼성전자"]),
        ("20260108", ["SK하이닉스"]),  # 삼성전자 연속이 여기서 끊김
    ]:
        market_data_store.upsert_netbuy(
            ds, [make_krx_data(ds, ["005930"] * len(names), names, [1000] * len(names))]
        )

    streaks = service.get_consecutive_streaks(datetime.date(2026, 1, 10))

    # 직전 거래일(1/8)에는 삼성전자가 없었으므로 스트릭에 잡히지 않아야 함
    assert "삼성전자" not in streaks["KOSPI_foreigner"]


def test_streak_counts_consecutive_gap_aware_history(service, market_data_store):
    """직전 거래일부터 역순으로 실제 거래일 3일 연속 등장 시 카운트가 3이어야 한다."""
    for ds in ["20260102", "20260105", "20260108"]:
        market_data_store.upsert_netbuy(
            ds, [make_krx_data(ds, ["005930"], ["삼성전자"], [1000])]
        )

    streaks = service.get_consecutive_streaks(datetime.date(2026, 1, 10))

    assert streaks["KOSPI_foreigner"]["삼성전자"] == 3
