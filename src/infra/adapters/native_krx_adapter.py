"""KRX 순매수 데이터 어댑터"""
import os
import requests
import datetime
import time
from typing import Optional

from core.ports.krx_data_port import KrxDataPort
from core.domain.models import Market, Investor
from core.logger import logger

class NativeKrxAdapter(KrxDataPort):
    """KRX API를 직접 호출하여 투자자별 순매수 데이터를 조회하는 어댑터"""
    
    BASE_URL = "https://data.krx.co.kr"
    
    def __init__(self):
        """NativeKrxAdapter 초기화"""
        super().__init__()
        self.session = requests.Session()
        self.otp_url = f'{self.BASE_URL}/comm/fileDn/GenerateOTP/generate.cmd'
        self.download_url = f'{self.BASE_URL}/comm/fileDn/download_excel/download.cmd'
        
        self.user_agent = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
        self.session.headers.update({
            'User-Agent': self.user_agent,
            'Accept': 'application/json, text/javascript, */*; q=0.01',
            'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
            'Origin': self.BASE_URL,
            'Referer': f'{self.BASE_URL}/contents/MDC/MDI/mdiLoader/index.cmd?menuId=MDC0201',
            'X-Requested-With': 'XMLHttpRequest'
        })
        
        self.username = os.getenv("KRX_USERNAME")
        self.password = os.getenv("KRX_PASSWORD")
        if not self.username or not self.password:
            logger.warning("[Adapter:NativeKrx] 경고: KRX_USERNAME, KRX_PASSWORD 환경변수가 설정되지 않았습니다.")

        self.is_logged_in = False

        logger.info("[Adapter:NativeKrx] 어댑터 초기화 완료")

    # =========================================================================
    # 세션 관리 및 공통 기능 영역
    # =========================================================================

    def _login(self) -> None:
        """KRX 정보데이터시스템 로그인 후 공용 세션 쿠키(JSESSIONID, mdc.client_session) 갱신"""
        _LOGIN_PAGE = f"{self.BASE_URL}/contents/MDC/COMS/client/MDCCOMS001.cmd"
        _LOGIN_JSP  = f"{self.BASE_URL}/contents/MDC/COMS/client/view/login.jsp?site=mdc"
        _LOGIN_URL  = f"{self.BASE_URL}/contents/MDC/COMS/client/MDCCOMS001D1.cmd"
        
        if not self.username or not self.password:
            raise RuntimeError("KRX_USERNAME, KRX_PASSWORD 환경변수가 설정되지 않아 로그인할 수 없습니다.")

        try:
            # 1 & 2. 초기 세션 발급
            self.session.get(_LOGIN_PAGE, timeout=15)
            self.session.get(_LOGIN_JSP, headers={"Referer": _LOGIN_PAGE}, timeout=15)
            
            payload = {
                "mbrNm": "", "telNo": "", "di": "", "certType": "",
                "mbrId": self.username, "pw": self.password,
            }
            headers = {"Referer": _LOGIN_PAGE}
            
            # 3. 로그인 POST
            resp = self.session.post(_LOGIN_URL, data=payload, headers=headers, timeout=15)
            data = resp.json()
            error_code = data.get("_error_code", "")
            
            # 4. CD011 중복 로그인 처리
            if error_code == "CD011":
                payload["skipDup"] = "Y"
                resp = self.session.post(_LOGIN_URL, data=payload, headers=headers, timeout=15)
                data = resp.json()
                error_code = data.get("_error_code", "")
                
            if error_code == "CD001":
                logger.info(f"[NativeKrx] 세션 획득 완료 (회원번호: {data.get('MBR_NO', '')})")
                self.is_logged_in = True
            else:
                logger.error(f"[NativeKrx] 로그인 에러: {data}")
                self.is_logged_in = False
                
            # 기본 쿠키 세팅
            self.session.cookies.set('mdc.client_session', 'true', domain='data.krx.co.kr')
            self.session.cookies.set('lang', 'ko_KR', domain='data.krx.co.kr')
            
        except Exception as e:
            logger.error(f"[NativeKrx] 로그인 요청 실패: {e}")
            self.is_logged_in = False

    # =========================================================================
    # 투자자별 순매수 데이터 다운로드 영역 (KrxDataPort)
    # =========================================================================

    def _create_otp_params(self, market: Market, investor: Investor, target_date: str) -> dict:
        """KRX 순매수내역 엑셀 다운로드를 위한 OTP 요청 파라미터 생성 (MDCSTAT02401)"""
        params = {
            'locale': 'ko_KR',
            'invstTpCd': '',
            'strtDd': target_date,
            'endDd': target_date,
            'share': '1',
            'money': '3',
            'csvxls_isNo': 'false',
            'name': 'fileDown',
            'url': 'dbms/MDC/STAT/standard/MDCSTAT02401'
        }
        
        if market == Market.KOSPI:
            params['mktId'] = 'STK'
        elif market == Market.KOSDAQ:
            params['mktId'] = 'KSQ'
            params['segTpCd'] = 'ALL'
        else:
            raise ValueError(f"Unsupported market: {market}")
        
        if investor == Investor.INSTITUTIONS:
            params['invstTpCd'] = '7050'
        elif investor == Investor.FOREIGNER:
            params['invstTpCd'] = '9000'
        else:
            raise ValueError(f"Unsupported investor type: {investor}")
        return params

    def fetch_net_value_data(
        self, 
        market: Market, 
        investor: Investor, 
        date_str: Optional[str] = None
    ) -> bytes:
        """KrxDataPort 구현: 직접 세션을 사용하여 데이터(Excel Bytes)를 가져옵니다."""
        target_date = date_str or datetime.date.today().strftime('%Y%m%d')
        logger.info(f"[NativeKrx] {target_date} {market.value} {investor.value} 다운로드 시작")

        max_retries = 3
        backoff_base_seconds = 2
        last_error: Exception | None = None

        for attempt in range(max_retries + 1):
            try:
                if not self.is_logged_in:
                    self._login()

                # OTP 발급
                otp_params = self._create_otp_params(market, investor, target_date)
                otp_response = self.session.post(self.otp_url, data=otp_params, timeout=15)
                otp_response.raise_for_status()
                otp_code = otp_response.text.strip()

                if len(otp_code) < 10 or 'LOGOUT' in otp_code:
                     if attempt < max_retries:
                         logger.warning("[NativeKrx] OTP 세션 만료(LOGOUT). 재로그인 후 즉시 재시도...")
                         self.is_logged_in = False
                         continue
                     else:
                        raise ConnectionError(f"OTP 발급 실패: {otp_code[:50]}...")

                # 파일 다운로드
                download_response = self.session.post(
                    self.download_url,
                    data={'code': otp_code},
                    timeout=30
                )
                download_response.raise_for_status()

                file_bytes = download_response.content
                if len(file_bytes) == 0:
                    raise ConnectionError("0 바이트 파일 다운로드됨")

                logger.info(f"[NativeKrx] 다운로드 성공 ({len(file_bytes)} bytes)")
                return file_bytes

            except Exception as e:
                last_error = e
                logger.error(f"[NativeKrx] 다운로드 에러: {e}")
                if attempt < max_retries:
                    wait_seconds = backoff_base_seconds * (2 ** attempt)
                    logger.info(f"[NativeKrx] {wait_seconds}초 대기 후 재시도... ({attempt + 1}/{max_retries})")
                    self.is_logged_in = False
                    time.sleep(wait_seconds)
                    continue
                raise last_error

        raise RuntimeError("다운로드 재시도 루프가 비정상적으로 종료되었습니다.")
