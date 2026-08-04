"""순매수/가격 데이터를 SQLite 파일로 저장하는 MarketDataStorePort 구현체.

StoragePort(get_file/put_file)를 재사용하여 "DB 파일 통째로 다운로드 -> 로컬 sqlite3로 조작
-> 통째로 재업로드" 패턴으로 동작합니다. 로컬/Google Drive 등 저장 위치와 무관하게 동작합니다.
"""

import os
import sqlite3
import tempfile
from contextlib import contextmanager
from typing import Dict, List, Optional

import pandas as pd

from core.domain.models import Investor, KrxData, Market
from core.ports.market_data_store_port import MarketDataStorePort
from core.ports.price_data_port import StockPriceInfo
from core.ports.storage_port import StoragePort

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
    """MarketDataStorePort의 SQLite 구현체"""

    def __init__(self, storage_port: StoragePort, db_path: str = "market_data.db"):
        self.storage_port = storage_port
        self.db_path = db_path

    @contextmanager
    def _session(self):
        raw = self.storage_port.get_file(self.db_path)
        with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
            if raw:
                tmp.write(raw)
            tmp_path = tmp.name
        conn = sqlite3.connect(tmp_path)
        conn.executescript(_SCHEMA)
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()
            with open(tmp_path, "rb") as f:
                self.storage_port.put_file(self.db_path, f.read())
            os.remove(tmp_path)

    def upsert_netbuy(self, date_str: str, data_list: List[KrxData]) -> None:
        with self._session() as conn:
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
        with self._session() as conn:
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
        with self._session() as conn:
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
        with self._session() as conn:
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
        with self._session() as conn:
            row = conn.execute(
                """SELECT MAX(date_str) FROM netbuy
                   WHERE market=? AND investor=? AND date_str<?""",
                (market.value, investor.value, before_date),
            ).fetchone()
        return row[0] if row and row[0] else None

    def get_recent_trading_dates(
        self, market: Market, investor: Investor, before_date: str, limit: int
    ) -> List[str]:
        with self._session() as conn:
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
        with self._session() as conn:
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
