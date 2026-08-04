import datetime
from typing import List, Optional
from core.domain.models import KrxData
from core.services.krx_fetch_service import KrxFetchService
from core.services.master_report_service import MasterReportService
from core.services.ranking_analysis_service import RankingAnalysisService
from core.ports.watchlist_port import WatchlistPort
from core.ports.market_data_store_port import MarketDataStorePort
from core.ports.price_data_port import PriceDataPort
from core.logger import logger


class DailyRoutineService:
    """일일 크롤링 및 리포트 업데이트 루틴을 총괄하는 오케스트레이션 서비스.

    Attributes:
        fetch_service (KrxFetchService): KRX 데이터 수집 서비스.
        master_port (MasterReportService): 마스터 리포트 서비스.
        ranking_port (RankingAnalysisService): 순위 분석 서비스.
        watchlist_port (WatchlistPort): 관심종목 저장 포트.
        market_data_store (MarketDataStorePort): 순매수/가격 데이터 SSOT 저장 포트.
        price_port (Optional[PriceDataPort]): 가격 데이터 조회 포트 (신고가 스냅샷 저장용).
    """

    def __init__(
        self,
        fetch_service: KrxFetchService,
        master_port: MasterReportService,
        ranking_port: RankingAnalysisService,
        watchlist_port: WatchlistPort,
        market_data_store: MarketDataStorePort,
        price_port: Optional[PriceDataPort] = None,
    ):
        """DailyRoutineService 초기화.

        Args:
            fetch_service (KrxFetchService): KRX 데이터 수집 서비스.
            master_port (MasterReportService): 마스터 리포트 서비스.
            ranking_port (RankingAnalysisService): 순위 분석 서비스.
            watchlist_port (WatchlistPort): 관심종목 저장 포트.
            market_data_store (MarketDataStorePort): 순매수/가격 데이터 SSOT 저장 포트.
            price_port (Optional[PriceDataPort]): 가격 데이터 조회 포트. 있으면 수집 시점에
                가격 스냅샷을 함께 저장하여 리포트 재빌드 시에도 값이 바뀌지 않게 합니다.
        """
        self.fetch_service = fetch_service
        self.master_port = master_port
        self.ranking_port = ranking_port
        self.watchlist_port = watchlist_port
        self.market_data_store = market_data_store
        self.price_port = price_port

    def execute(self, date_str: Optional[str] = None, force: bool = False):
        """전체 일일 루틴을 실행합니다.

        Args:
            date_str (Optional[str]): 실행할 날짜 문자열 (YYYYMMDD). None일 경우 오늘 날짜를 사용합니다.
            force (bool): True일 경우 기존 파일 존재 여부와 관계없이 강제 실행 및 덮어쓰기를 수행합니다.
        """
        if date_str is None:
            date_str = datetime.date.today().strftime('%Y%m%d')

        logger.info(f"[DailyRoutineService] 루틴 시작 (Date: {date_str}, Force: {force})")

        data_list = self._fetch(date_str)

        if not data_list:
            logger.error("[DailyRoutineService] 데이터 확보 실패 (수집 불가). 루틴을 종료합니다.")
            return

        logger.info(f"[DailyRoutineService] 데이터 확보 완료 ({len(data_list)}건). 리포트 작업 시작")

        self._build(data_list, date_str, force)

        logger.info("[DailyRoutineService] 모든 루틴이 완료되었습니다.")

    def _fetch(self, date_str: str) -> List[KrxData]:
        """데이터를 수집하고 SSOT(market_data_store)에 저장합니다."""
        logger.info("[DailyRoutineService] KRX 웹 수집을 시작합니다.")
        data_list = self.fetch_service.fetch_all_data(date_str)

        if not data_list:
            return data_list

        self.market_data_store.upsert_netbuy(date_str, data_list)

        if self.price_port:
            tickers = self._extract_tickers(data_list)
            price_map = self.price_port.get_bulk_price_info(tickers, date_str)
            self.market_data_store.upsert_price_info(date_str, price_map)

        return data_list

    def _build(self, data_list: List[KrxData], date_str: str, force: bool):
        """수집된 데이터로 관심종목/마스터/랭킹 리포트를 빌드합니다."""
        logger.info("[DailyRoutineService] [Step 1] 일별 관심종목 파일 저장")
        self.watchlist_port.save_watchlist(data_list)

        logger.info("[DailyRoutineService] [Step 2] 마스터 리포트 업데이트")
        top_stocks_map = self.master_port.update_reports(data_list, force=force)

        logger.info("[DailyRoutineService] [Step 3] 누적 상위종목 watchlist 저장")
        if top_stocks_map:
            self.watchlist_port.save_cumulative_watchlist(top_stocks_map, date_str)
        else:
            logger.warning("[DailyRoutineService] 누적 상위종목 데이터가 없습니다")

        logger.info("[DailyRoutineService] [Step 4] 수급 순위표 업데이트")
        self.ranking_port.update_ranking_report(data_list)

    @staticmethod
    def _extract_tickers(data_list: List[KrxData]) -> List[str]:
        """수집된 데이터에서 6자리 종목코드 리스트(중복 제거)를 추출합니다."""
        tickers: List[str] = []
        seen = set()
        for item in data_list:
            if item.data.empty or '종목코드' not in item.data.columns:
                continue
            for raw_ticker in item.data['종목코드']:
                if isinstance(raw_ticker, (int, float)):
                    ticker = f"{int(raw_ticker):06d}"
                else:
                    ticker = str(raw_ticker).strip().zfill(6)
                if ticker not in seen:
                    seen.add(ticker)
                    tickers.append(ticker)
        return tickers
