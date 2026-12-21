"""Raw exchange rates finer than a day, with the daily rate as fallback."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

from graphsenselib.db.utxo import RawDbUtxo

BLOCKS = {
    1: datetime(2018, 6, 27, 12, 59, 59, tzinfo=timezone.utc),
    2: datetime(2018, 6, 27, 13, 0, 0, tzinfo=timezone.utc),
    3: datetime(2018, 6, 27, 13, 59, 59, tzinfo=timezone.utc),
    4: datetime(2018, 6, 28, 3, 0, 0, tzinfo=timezone.utc),
    5: None,
}


def make_db(rates: dict) -> RawDbUtxo:
    rows = {
        d: SimpleNamespace(date=d, fiat_values={"EUR": v}) for d, v in rates.items()
    }
    driver = MagicMock()
    driver.execute_batch = lambda stmt, params: [
        (key, SimpleNamespace(current_rows=[rows[d]] if d in rows else []))
        for key, [d] in params
    ]
    db = RawDbUtxo(MagicMock(), driver)
    db.select_stmt = MagicMock()
    db.select = lambda table: list(rows.values())
    db.get_block_timestamps_batch = lambda batch: {b: BLOCKS[b] for b in batch}
    return db


def rates_of(db, blocks):
    return [r["fiat_values"] for r in db.get_exchange_rates_for_block_batch(blocks)]


def test_hourly_rate_wins_over_daily():
    db = make_db({"2018-06-27": 1.0, "2018-06-27 13:00": 2.0})
    assert rates_of(db, [1, 2, 3, 4, 5]) == [[1.0], [2.0], [2.0], None, None]


def test_latest_rate_within_the_hour():
    db = make_db(
        {
            "2018-06-27": 1.0,
            "2018-06-27 12:40": 2.0,
            "2018-06-27 13:20": 3.0,
            "2018-06-27 13:40": 4.0,
        }
    )
    # block 2 (13:00:00) is before the first rate of its hour
    assert rates_of(db, [1, 2, 3]) == [[2.0], [1.0], [4.0]]


def test_daily_rates_only():
    db = make_db({"2018-06-27": 1.0, "2018-06-28": 3.0})
    assert rates_of(db, [1, 2, 3, 4]) == [[1.0], [1.0], [1.0], [3.0]]


def test_last_exchange_rate_date_ignores_finer_rows():
    db = make_db({"2018-06-27": 1.0, "2018-06-29 13:00": 2.0})
    assert db.get_last_exchange_rate_date() == datetime(2018, 6, 27)
    assert make_db({"2018-06-29 13:00": 2.0}).get_last_exchange_rate_date() is None
