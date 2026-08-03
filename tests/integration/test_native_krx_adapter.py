import pytest
from core.domain.models import Market, Investor
from infra.adapters.native_krx_adapter import NativeKrxAdapter

from dotenv import load_dotenv

@pytest.fixture(autouse=True)
def load_env():
    load_dotenv()

@pytest.fixture
def adapter():
    return NativeKrxAdapter()

@pytest.mark.integration
def test_krx_login_success(adapter):
    """최초 인스턴스 생성 시 is_logged_in은 False지만 _login() 호출 후 True로 변경됨을 검증"""
    assert adapter.is_logged_in is False
    adapter._login()
    assert adapter.is_logged_in is True
    assert 'mdc.client_session' in adapter.session.cookies
    assert 'JSESSIONID' in adapter.session.cookies

@pytest.mark.integration
def test_fetch_net_value_data_success(adapter):
    """통합 어댑터로 순매수 엑셀 데이터를 정상적으로 가져오는지 검증"""
    target_date = "20250228"
    
    file_bytes = adapter.fetch_net_value_data(
        market=Market.KOSPI, 
        investor=Investor.FOREIGNER, 
        date_str=target_date
    )
    
    assert file_bytes is not None
    assert type(file_bytes) is bytes
    assert len(file_bytes) > 1000  # 최소 1KB 이상 정상 데이터 응답 확인
