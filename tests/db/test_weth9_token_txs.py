"""The REST API must resolve WETH9 Deposit/Withdrawal rows like Transfers.

The delta updater and Spark book WETH9 deposit() (Deposit(dst, wad)) and
withdraw() (Withdrawal(src, wad)) as token transfers from / to the null
address, because WETH9 emits no Transfer for them. address_transactions then
holds rows whose log_index points at such a log. fetch_token_transaction must
resolve them; otherwise listing the address's transactions raises
NotFoundException ("Found 0 logs for token tx").

Values from Ethereum tx
0x6b1d853e3a60e55fc4f16d12868afdb1a3479c42a1e57ca4e01dbf8f90f8ec0b (block
26451072): Transfer in from a Uniswap V3 pool at log 1532, unwrap at log 1535.
No container needed: the log query is faked.
"""

from types import SimpleNamespace

import pytest

from graphsenselib.db.asynchronous.cassandra import Cassandra
from graphsenselib.errors import NotFoundException
from graphsenselib.utils.constants import (
    NULL_ADDRESS_ACCOUNT_BYTES,
    WETH9_ADDRESS,
    WETH9_DEPOSIT_TOPIC,
    WETH9_WITHDRAWAL_TOPIC,
)

TRANSFER_TOPIC = bytes.fromhex(
    "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
)
POOL = bytes.fromhex("88e6a0c2ddd26feeb64f039a2c41296fcb3f5640")
HOLDER = bytes.fromhex("e1b8484cdbf0471887c37793516af657caeaa465")
USDT = bytes.fromhex("dac17f958d2ee523a2206206994597c13d831ec7")
TX = {
    "block_id": 26451072,
    "block_timestamp": 1795625879,
    "tx_hash": bytes.fromhex(
        "6b1d853e3a60e55fc4f16d12868afdb1a3479c42a1e57ca4e01dbf8f90f8ec0b"
    ),
}
WAD = 4341248686760803


def _row(log_index, topics, address=WETH9_ADDRESS, tx=TX, value=WAD):
    return {
        "block_id": tx["block_id"],
        "tx_hash": tx["tx_hash"],
        "log_index": log_index,
        "address": address,
        "topic0": topics[0],
        "topics": topics,
        "data": value.to_bytes(32, "big"),
    }


LOGS = [
    _row(1532, [TRANSFER_TOPIC, bytes(12) + POOL, bytes(12) + HOLDER]),
    _row(1535, [WETH9_WITHDRAWAL_TOPIC, bytes(12) + HOLDER]),
    _row(1540, [WETH9_DEPOSIT_TOPIC, bytes(12) + HOLDER]),
    # Same event topics on another configured token: not WETH9, ignore.
    _row(1550, [WETH9_DEPOSIT_TOPIC, bytes(12) + HOLDER], address=USDT),
    _row(1551, [WETH9_WITHDRAWAL_TOPIC, bytes(12) + HOLDER], address=USDT),
    # Malformed WETH9 row (no indexed party): skipped, as the transformation does.
    _row(1560, [WETH9_WITHDRAWAL_TOPIC]),
]


ETH_TOKENS = {
    "WETH": {"token_address": WETH9_ADDRESS, "currency_ticker": "WETH"},
    "USDT": {"token_address": USDT, "currency_ticker": "USDT"},
}


def _db(tokens=ETH_TOKENS, logs=LOGS):
    db = Cassandra.__new__(Cassandra)  # bypass __init__ (which connects)
    db.get_token_configuration = lambda currency: tokens
    db.queried_topics = []

    async def get_logs_in_block_eth(
        currency, block_id, topic=None, log_index=None, tx_hash=None
    ):
        db.queried_topics.append(topic)
        rows = [
            r
            for r in logs
            if r["topic0"] == topic and log_index in (None, r["log_index"])
        ]
        return SimpleNamespace(current_rows=rows)

    db.get_logs_in_block_eth = get_logs_in_block_eth
    return db


async def test_withdrawal_log_resolves_as_burn_to_null_address():
    # An unwrap row in address_transactions must resolve, not 404.
    token_tx = await _db().fetch_token_transaction("eth", TX, 1535)
    assert token_tx["from_address"] == HOLDER
    assert token_tx["to_address"] == NULL_ADDRESS_ACCOUNT_BYTES
    assert token_tx["value"] == WAD
    assert token_tx["currency"] == "WETH"
    assert token_tx["token_tx_id"] == 1535


async def test_deposit_log_resolves_as_mint_from_null_address():
    token_tx = await _db().fetch_token_transaction("eth", TX, 1540)
    assert token_tx["from_address"] == NULL_ADDRESS_ACCOUNT_BYTES
    assert token_tx["to_address"] == HOLDER
    assert token_tx["value"] == WAD


async def test_tx_token_list_includes_wrap_and_unwrap_in_log_order():
    token_txs = await _db().fetch_token_transactions("eth", TX)
    assert [t["token_tx_id"] for t in token_txs] == [1532, 1535, 1540]
    assert token_txs[0]["from_address"] == POOL
    assert token_txs[0]["to_address"] == HOLDER


async def test_deposit_withdrawal_topics_of_other_tokens_are_ignored():
    # Only WETH9 has these semantics; a USDT log with the same topic is no
    # token transfer, and a malformed WETH9 row is skipped.
    for log_index in (1550, 1551, 1560):
        with pytest.raises(NotFoundException):
            await _db().fetch_token_transaction("eth", TX, log_index)


async def test_other_token_row_queries_only_the_transfer_topic():
    # A USDT row in address_transactions can never be a WETH9 wrap/unwrap, so
    # resolving it must not cost the two extra log queries.
    db = _db()
    with pytest.raises(NotFoundException):
        await db.fetch_token_transaction("eth", TX, 1550, token_currency="USDT")
    assert db.queried_topics == [TRANSFER_TOPIC]

    db = _db()
    await db.fetch_token_transaction("eth", TX, 1535, token_currency="WETH")
    assert set(db.queried_topics) == {
        TRANSFER_TOPIC,
        WETH9_DEPOSIT_TOPIC,
        WETH9_WITHDRAWAL_TOPIC,
    }


# WTRX on Tron is a WETH9 clone (same Deposit/Withdrawal topics). Values from
# Tron tx c2df0171...9e8bab: Transfer of WTRX into the unwrapper, then
# Withdrawal; block id and log indices are not the on-chain ones.
WTRX = bytes.fromhex("891cdb91d149f23b1a45d9c5ca78a88d0cb44c18")
TRON_USDT = bytes.fromhex("a614f803b6fd780986a42c78ec9c7f77e6ded13c")
TRX_TX = {
    "block_id": 70000000,
    "block_timestamp": 1765000000,
    "tx_hash": bytes.fromhex(
        "c2df0171cffe832f1257b1edd9faaaa2dce5e653665e28f0516aace04c9e8bab"
    ),
}
UNWRAP_SENDER = bytes.fromhex("b50b027637ab9a7f2ba5b70a24f778f8438bb279")
UNWRAPPER = bytes.fromhex("18ff186cb1973d4b29700f2aac6b1eec9e55ffbd")
SAD = 184384569960
TRX_TOKENS = {
    "USDT": {"token_address": TRON_USDT, "currency_ticker": "USDT"},
    "WTRX": {"token_address": WTRX, "currency_ticker": "WTRX"},
}
TRX_LOGS = [
    _row(
        3,
        [TRANSFER_TOPIC, bytes(12) + UNWRAP_SENDER, bytes(12) + UNWRAPPER],
        WTRX,
        TRX_TX,
        SAD,
    ),
    _row(4, [WETH9_WITHDRAWAL_TOPIC, bytes(12) + UNWRAPPER], WTRX, TRX_TX, SAD),
]


async def test_wtrx_withdrawal_log_resolves_as_burn_to_null_address():
    # The transformation books WTRX unwraps on Tron as burns, so their
    # address_transactions rows must resolve too, not 404.
    db = _db(TRX_TOKENS, TRX_LOGS)
    token_tx = await db.fetch_token_transaction("trx", TRX_TX, 4, token_currency="wtrx")
    assert token_tx["from_address"] == UNWRAPPER
    assert token_tx["to_address"] == NULL_ADDRESS_ACCOUNT_BYTES
    assert token_tx["value"] == SAD
    assert token_tx["currency"] == "WTRX"
    token_txs = await _db(TRX_TOKENS, TRX_LOGS).fetch_token_transactions("trx", TRX_TX)
    assert [t["token_tx_id"] for t in token_txs] == [3, 4]


async def test_usdt_row_on_tron_queries_only_the_transfer_topic():
    # A Tron USDT row can never be a WTRX wrap/unwrap: no extra log queries.
    db = _db(TRX_TOKENS, TRX_LOGS)
    with pytest.raises(NotFoundException):
        await db.fetch_token_transaction("trx", TRX_TX, 4, token_currency="USDT")
    assert db.queried_topics == [TRANSFER_TOPIC]
