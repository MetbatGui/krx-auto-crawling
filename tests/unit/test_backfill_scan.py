import datetime

import pandas as pd

from commands.backfill import _scan_target_dates
from core.domain.models import Investor, KrxData, Market
from tests.fakes.fake_market_data_store_adapter import FakeMarketDataStoreAdapter


def _fully_collected(market_data_store, date_str):
    df = pd.DataFrame({'종목코드': ['005930'], '종목명': ['삼성전자'], '순매수_거래대금': [1]})
    market_data_store.upsert_netbuy(
        date_str,
        [
            KrxData(Market.KOSPI, Investor.FOREIGNER, date_str, df),
            KrxData(Market.KOSPI, Investor.INSTITUTIONS, date_str, df),
            KrxData(Market.KOSDAQ, Investor.FOREIGNER, date_str, df),
            KrxData(Market.KOSDAQ, Investor.INSTITUTIONS, date_str, df),
        ]
    )


def test_scan_target_dates_skips_weekends_and_already_collected_dates():
    """월(1/5)~금(1/9) 범위에서, DB에 이미 4개 조합 전부 있는 날짜는 대상에서 빠져야 한다."""
    market_data_store = FakeMarketDataStoreAdapter()
    _fully_collected(market_data_store, "20260106")  # 화요일, 이미 완료

    target_dates = _scan_target_dates(
        market_data_store,
        datetime.date(2026, 1, 5),  # 월
        datetime.date(2026, 1, 9),  # 금
        force=False
    )

    assert target_dates == ["20260105", "20260107", "20260108", "20260109"]


def test_scan_target_dates_force_includes_already_collected_dates():
    market_data_store = FakeMarketDataStoreAdapter()
    _fully_collected(market_data_store, "20260106")

    target_dates = _scan_target_dates(
        market_data_store,
        datetime.date(2026, 1, 5),
        datetime.date(2026, 1, 9),
        force=True
    )

    assert target_dates == ["20260105", "20260106", "20260107", "20260108", "20260109"]
