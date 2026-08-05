import datetime

import pandas as pd
import pytest

from core.domain.models import Investor, KrxData, Market
from core.ports.price_data_port import StockPriceInfo
from core.services.high_price_indicator_service import HighPriceIndicatorService
from core.services.ranking_analysis_service import RankingAnalysisService
from core.services.ranking_data_service import RankingDataService
from core.services.ranking_history_service import RankingHistoryService
from infra.adapters.market_data_store_price_view import MarketDataStorePriceView
from tests.fakes.fake_market_data_store_adapter import FakeMarketDataStoreAdapter
from tests.fakes.fake_ranking_report_port import FakeRankingReportPort


def make_krx_data(date_str, codes, names, amounts, market=Market.KOSPI, investor=Investor.FOREIGNER):
    df = pd.DataFrame({"종목코드": codes, "종목명": names, "순매수_거래대금": amounts})
    return KrxData(market, investor, date_str, df)


@pytest.fixture
def market_data_store():
    return FakeMarketDataStoreAdapter()


@pytest.fixture
def report_port():
    return FakeRankingReportPort()


@pytest.fixture
def service(market_data_store, report_port):
    return RankingAnalysisService(
        data_service=RankingDataService(top_n=30),
        history_service=RankingHistoryService(market_data_store),
        high_price_service=HighPriceIndicatorService(MarketDataStorePriceView(market_data_store)),
        report_port=report_port,
    )


def test_update_ranking_report_passes_computed_history_and_high_price_to_report_port(
    service, market_data_store, report_port
):
    """이전 순위/스트릭/신고가 지표를 서비스가 직접 계산해서 report_port에 전달해야 한다
    (어댑터는 더 이상 market_data_store를 몰라도 렌더링만 하면 됨)."""
    market_data_store.upsert_netbuy(
        "20260109", [make_krx_data("20260109", ["005930"], ["삼성전자"], [1000])]
    )
    market_data_store.upsert_price_info(
        "20260110",
        {"005930": StockPriceInfo(ticker="005930", close_price=100, high_52w=90, all_time_high=90)}
    )

    data_list = [make_krx_data("20260110", ["005930"], ["삼성전자"], [500])]

    service.update_ranking_report(data_list)

    assert len(report_port.calls) == 1
    call = report_port.calls[0]
    assert call['report_date'] == datetime.date(2026, 1, 10)
    assert call['previous_rankings']["KOSPI_foreigner"] == {"삼성전자": 1}
    assert call['high_price_indicators']["삼성전자"]["text"] == "역·신"


def test_update_ranking_report_skips_when_data_invalid(service, report_port):
    service.update_ranking_report([])

    assert report_port.calls == []
