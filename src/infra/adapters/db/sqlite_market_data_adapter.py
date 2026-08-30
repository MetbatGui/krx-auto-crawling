"""순매수/가격 데이터를 연도별 SQLite 파일로 저장하는 MarketDataStorePort 구현체.

StoragePort(get_file/put_file)를 재사용하여 "DB 파일 통째로 다운로드 -> 로컬 sqlite3로 조작
-> 통째로 재업로드" 패턴으로 동작합니다. 로컬/Google Drive 등 저장 위치와 무관하게 동작합니다.

DB 파일은 연도별로 분리됩니다(예: market_data_2026.db). 연초 날짜의 "직전 거래일"/"최근
거래일" 조회처럼 연도 경계를 넘어야 하는 조회는 이전 연도 파일로 자동 폴백합니다.
"""

import os
import shutil
import sqlite3
import tempfile
from contextlib import contextmanager
from typing import Dict, List, Optional

import pandas as pd

from core.domain.models import Investor, KrxData, Market
from core.ports.market_data_store_port import MarketDataStorePort
from core.ports.price_data_port import StockPriceInfo
from core.ports.storage_port import StoragePort

class DbSyncError(Exception):
    """원격에 DB 파일이 있는 게 확인됐는데 다운로드에 실패한 경우 (db_ssot_guide.md §6.1).

    빈 DB로 진행하면 그대로 원격을 덮어써 기존 데이터가 사라지므로 세션을 중단한다.
    """


_SCHEMA = """
CREATE TABLE IF NOT EXISTS netbuy (
    date_str    TEXT NOT NULL,
    market      TEXT NOT NULL,
    investor    TEXT NOT NULL,
    rank        INTEGER NOT NULL,
    stock_code  TEXT NOT NULL,
    stock_name  TEXT NOT NULL,
    net_buy_amount INTEGER NOT NULL,
    PRIMARY KEY (date_str, market, investor, rank)
);
CREATE INDEX IF NOT EXISTS idx_netbuy_lookup ON netbuy(market, investor, date_str);

CREATE TABLE IF NOT EXISTS price_info (
    date_str        TEXT NOT NULL,
    stock_code      TEXT NOT NULL,
    stock_name      TEXT NOT NULL,
    close_price     REAL NOT NULL,
    high_52w        REAL,
    all_time_high   REAL,
    PRIMARY KEY (date_str, stock_code)
);
"""


class SqliteMarketDataAdapter(MarketDataStorePort):
    """MarketDataStorePort의 SQLite 구현체 (연도별 파일 분리)"""

    def __init__(self, storage_port: StoragePort, db_path_prefix: str = "market_data"):
        self.storage_port = storage_port
        self.db_path_prefix = db_path_prefix

    def _db_path(self, year: str) -> str:
        return f"{self.db_path_prefix}_{year}.db"

    @contextmanager
    def _session(self, year: str, *, readonly: bool = False):
        """진짜 임시 작업 사본으로 DB를 열고, 성공한 쓰기만 원격에 반영한다 (db_ssot_guide.md §6.1).

        - "원격에 아직 없음"(최초 설치)과 "원격에 있는데 다운로드 실패"를 path_exists()로
          구분해서, 후자는 빈 DB로 진행하지 않고 세션을 중단한다(fail-closed).
        - readonly=True(조회 전용 호출)는 세션이 끝나도 원격에 재업로드하지 않는다 - 예전엔
          get_netbuy 등 순수 조회 호출도 매번 DB 파일을 통째로 재업로드했다.
        """
        db_path = self._db_path(year)
        exists_remote = self.storage_port.path_exists(db_path)

        tmp_dir = tempfile.mkdtemp(prefix="krx_market_data_")
        tmp_path = os.path.join(tmp_dir, os.path.basename(db_path))
        try:
            if exists_remote:
                raw = self.storage_port.get_file(db_path)
                if raw is None:
                    raise DbSyncError(f"{db_path} 다운로드 실패 - 이번 세션 중단")
                with open(tmp_path, "wb") as f:
                    f.write(raw)
            # exists_remote=False면 최초 설치 - 빈 DB로 시작

            conn = sqlite3.connect(tmp_path)
            conn.executescript(_SCHEMA)
            try:
                yield conn
                conn.commit()
            finally:
                conn.close()

            if not readonly:
                with open(tmp_path, "rb") as f:
                    self.storage_port.put_file(db_path, f.read())
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

    def upsert_netbuy(self, date_str: str, data_list: List[KrxData]) -> None:
        with self._session(date_str[:4]) as conn:
            for item in data_list:
                if item.data.empty:
                    continue
                rows = [
                    (
                        date_str,
                        item.market.value,
                        item.investor.value,
                        i + 1,
                        row["종목코드"],
                        row["종목명"],
                        int(row["순매수_거래대금"]),
                    )
                    for i, (_, row) in enumerate(item.data.iterrows())
                ]
                conn.executemany(
                    """INSERT OR REPLACE INTO netbuy
                       (date_str, market, investor, rank, stock_code, stock_name, net_buy_amount)
                       VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    rows,
                )

    def upsert_price_info(self, date_str: str, price_map: Dict[str, StockPriceInfo]) -> None:
        with self._session(date_str[:4]) as conn:
            rows = [
                (date_str, code, code, info.close_price, info.high_52w, info.all_time_high)
                for code, info in price_map.items()
            ]
            conn.executemany(
                """INSERT OR REPLACE INTO price_info
                   (date_str, stock_code, stock_name, close_price, high_52w, all_time_high)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                rows,
            )

    def get_netbuy(self, market: Market, investor: Investor, date_str: str) -> pd.DataFrame:
        with self._session(date_str[:4], readonly=True) as conn:
            df = pd.read_sql_query(
                """SELECT rank, stock_code, stock_name, net_buy_amount FROM netbuy
                   WHERE market=? AND investor=? AND date_str=? ORDER BY rank ASC""",
                conn,
                params=[market.value, investor.value, date_str],
            )
        return df

    def get_netbuy_range(
        self, market: Market, investor: Investor, start_date: str, end_date: str
    ) -> Dict[str, pd.DataFrame]:
        """start_date~end_date 범위를 조회합니다. 범위는 같은 연도 안에 있어야 합니다
        (마스터 리포트의 월별 조회처럼 연도를 넘지 않는 호출만 지원)."""
        with self._session(start_date[:4], readonly=True) as conn:
            df = pd.read_sql_query(
                """SELECT date_str, rank, stock_code, stock_name, net_buy_amount FROM netbuy
                   WHERE market=? AND investor=? AND date_str BETWEEN ? AND ?
                   ORDER BY date_str ASC, rank ASC""",
                conn,
                params=[market.value, investor.value, start_date, end_date],
            )
        result = {}
        for date_str, group in df.groupby("date_str"):
            result[date_str] = group.drop(columns=["date_str"]).reset_index(drop=True)
        return result

    def get_previous_trading_date(
        self, market: Market, investor: Investor, before_date: str
    ) -> Optional[str]:
        found = self._max_date_before(market, investor, before_date[:4], before_date)
        if found:
            return found
        # 올해 파일에 이전 날짜가 없으면(연초) 작년 파일에서 마지막 거래일을 찾는다.
        prev_year = str(int(before_date[:4]) - 1)
        return self._max_date_before(market, investor, prev_year, f"{prev_year}9999")

    def _max_date_before(
        self, market: Market, investor: Investor, year: str, before_date: str
    ) -> Optional[str]:
        with self._session(year, readonly=True) as conn:
            row = conn.execute(
                """SELECT MAX(date_str) FROM netbuy
                   WHERE market=? AND investor=? AND date_str<?""",
                (market.value, investor.value, before_date),
            ).fetchone()
        return row[0] if row and row[0] else None

    def get_recent_trading_dates(
        self, market: Market, investor: Investor, before_date: str, limit: int
    ) -> List[str]:
        dates = self._recent_dates_before(market, investor, before_date[:4], before_date, limit)
        if len(dates) >= limit:
            return dates
        # 올해 파일만으로 limit을 못 채우면(연초) 작년 파일에서 나머지를 채운다.
        prev_year = str(int(before_date[:4]) - 1)
        remaining = limit - len(dates)
        dates += self._recent_dates_before(market, investor, prev_year, f"{prev_year}9999", remaining)
        return dates

    def _recent_dates_before(
        self, market: Market, investor: Investor, year: str, before_date: str, limit: int
    ) -> List[str]:
        with self._session(year, readonly=True) as conn:
            rows = conn.execute(
                """SELECT DISTINCT date_str FROM netbuy
                   WHERE market=? AND investor=? AND date_str<?
                   ORDER BY date_str DESC LIMIT ?""",
                (market.value, investor.value, before_date, limit),
            ).fetchall()
        return [r[0] for r in rows]

    def get_price_info(self, stock_codes: List[str], date_str: str) -> Dict[str, StockPriceInfo]:
        if not stock_codes:
            return {}
        with self._session(date_str[:4], readonly=True) as conn:
            placeholders = ",".join("?" * len(stock_codes))
            rows = conn.execute(
                f"""SELECT stock_code, close_price, high_52w, all_time_high FROM price_info
                    WHERE date_str=? AND stock_code IN ({placeholders})""",
                (date_str, *stock_codes),
            ).fetchall()
        return {
            code: StockPriceInfo(ticker=code, close_price=close, high_52w=h52, all_time_high=ath)
            for code, close, h52, ath in rows
        }
