import datetime

import pandas as pd
import pytest

from core.domain.models import Investor, KrxData, Market
from infra.adapters.ranking_excel_adapter import RankingExcelAdapter
from tests.fakes.fake_storage_adapter import FakeStorageAdapter


def make_krx_data(date_str, codes, names, amounts, market=Market.KOSPI, investor=Investor.FOREIGNER):
    df = pd.DataFrame({"종목코드": codes, "종목명": names, "순매수_거래대금": amounts})
    return KrxData(market, investor, date_str, df)


@pytest.fixture
def storage():
    storage = FakeStorageAdapter()
    # RankingExcelAdapter는 기존 파일의 시트를 복사해서 사용하므로, 초기 파일이 필요함
    # (템플릿 파일을 디스크에서 찾는 경로를 타지 않도록 미리 워크북을 심어둔다).
    from openpyxl import Workbook
    wb = Workbook()
    wb.active.title = "template"
    storage.save_workbook(wb, "2026년/일별수급정리표/2026일별수급순위정리표.xlsx")
    return storage


@pytest.fixture
def adapter(storage):
    return RankingExcelAdapter(source_storage=storage, target_storages=[storage])


def test_update_report_renders_precomputed_history_and_high_price(adapter, storage):
    """어댑터는 market_data_store를 직접 조회하지 않고, 호출부가 미리 계산해 넘긴
    이전 순위/스트릭/신고가 지표를 그대로 렌더링해야 한다."""
    report_date = datetime.date(2026, 1, 10)
    data_map = {
        "KOSPI_foreigner": pd.DataFrame({
            "종목코드": ["005930"],
            "종목명": ["삼성전자"],
            "순매수_거래대금": [500],
        })
    }

    success = adapter.update_report(
        report_date=report_date,
        data_map=data_map,
        common_stocks={"KOSPI": {"삼성전자"}},
        previous_rankings={"KOSPI_foreigner": {"삼성전자": 5}},
        streaks={"KOSPI_foreigner": {"삼성전자": 2}},
        high_price_indicators={"삼성전자": {"text": "역·신", "color": "all_time_high"}},
    )

    assert success is True

    sheet = storage.workbooks[adapter.file_path]["0110"]
    # 공통 종목(외국인/기관 동시 매수) 표시 -> (쌍) 접미사가 붙어야 함
    assert sheet["E5"].value == "삼성전자 (쌍)"
    assert sheet["G5"].value == "역·신"
    # 스트릭 2(어제까지) + 오늘 1 = 3연속 -> 노란색 하이라이트
    assert sheet["E5"].fill.start_color.rgb == "00FFFF00"
    # 이전 순위 5위 -> 오늘 1위 = 4계단 상승 -> 빨간 세모 + 4
    assert str(sheet["D5"].value) == "▲4"
