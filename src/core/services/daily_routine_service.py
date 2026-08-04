import datetime
from typing import Dict, List, Optional
from core.domain.models import Investor, KrxData, Market
from core.services.krx_fetch_service import KrxFetchService
from core.services.master_report_service import MasterReportService
from core.services.ranking_analysis_service import RankingAnalysisService
from core.ports.watchlist_port import WatchlistPort
from core.ports.market_data_store_port import MarketDataStorePort
from core.ports.price_data_port import PriceDataPort
from core.logger import logger

# 자동 백필이 되돌아볼 최근 영업일 수 (주말은 스킵). 연휴 등으로 크론이 며칠 못 돈
# 경우를 자동으로 따라잡기 위함 - 명시적 범위 지정 백필(backfill.py)과는 별개.
AUTO_BACKFILL_LOOKBACK_BUSINESS_DAYS = 5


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

    def execute(self, date_str: Optional[str] = None, force: bool = False, auto_backfill: bool = True):
        """전체 일일 루틴을 실행합니다.

        Args:
            date_str (Optional[str]): 실행할 날짜 문자열 (YYYYMMDD). None일 경우 오늘 날짜를 사용합니다.
            force (bool): True일 경우 기존 파일 존재 여부와 관계없이 강제 실행 및 덮어쓰기를 수행합니다.
            auto_backfill (bool): True면 date_str 이전 최근 영업일 중 DB에 없는 날짜를 먼저
                자동으로 채웁니다. backfill.py처럼 명시적 날짜 범위를 직접 순회하는 호출부는
                이중으로 과거를 훑지 않도록 False로 호출해야 합니다.
        """
        if date_str is None:
            date_str = datetime.date.today().strftime('%Y%m%d')

        logger.info(f"[DailyRoutineService] 루틴 시작 (Date: {date_str}, Force: {force})")

        fetched: Dict[str, List[KrxData]] = {}

        if auto_backfill:
            for gap_date in self._detect_recent_gaps(date_str):
                gap_data = self._fetch(gap_date)
                if gap_data:
                    fetched[gap_date] = gap_data

        today_data = self._fetch(date_str)
        if today_data:
            fetched[date_str] = today_data

        if not fetched:
            logger.error("[DailyRoutineService] 데이터 확보 실패 (수집 불가). 루틴을 종료합니다.")
            return

        logger.info(f"[DailyRoutineService] 데이터 확보 완료 ({len(fetched)}개 날짜). 리포트 작업 시작")

        for d in sorted(fetched.keys()):
            self._build(fetched[d], d, force)

        logger.info("[DailyRoutineService] 모든 루틴이 완료되었습니다.")

    def _detect_recent_gaps(self, before_date_str: str) -> List[str]:
        """before_date_str 이전 최근 영업일 중 DB에 없는 날짜를 오래된 순으로 반환합니다."""
        before = datetime.datetime.strptime(before_date_str, '%Y%m%d').date()

        candidates = []
        cursor = before - datetime.timedelta(days=1)
        while len(candidates) < AUTO_BACKFILL_LOOKBACK_BUSINESS_DAYS:
            if cursor.weekday() < 5:
                candidates.append(cursor.strftime('%Y%m%d'))
            cursor -= datetime.timedelta(days=1)
        candidates.reverse()

        missing = [d for d in candidates if self._is_missing(d)]
        if missing:
            logger.info(f"[DailyRoutineService] 자동 백필 대상 감지: {missing}")
        return missing

    _ALL_COMBOS = [
        (Market.KOSPI, Investor.FOREIGNER),
        (Market.KOSPI, Investor.INSTITUTIONS),
        (Market.KOSDAQ, Investor.FOREIGNER),
        (Market.KOSDAQ, Investor.INSTITUTIONS),
    ]

    def _is_missing(self, date_str: str) -> bool:
        """해당 날짜의 데이터가 DB에 없는지 확인합니다.

        4개 조합(시장×투자자) 중 하나라도 비어있으면 누락으로 취급합니다. 조회는
        로컬 SQLite 파일 읽기라 KRX 웹 요청과 달리 지연(sleep) 없이 4번 불러도 됩니다.
        """
        return any(
            self.market_data_store.get_netbuy(market, investor, date_str).empty
            for market, investor in self._ALL_COMBOS
        )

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
