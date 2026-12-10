"""WETH9 balances must count wraps and unwraps, not only Transfer events.

WETH9 (0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2) changes balances in three
ways, but only transfer/transferFrom emit Transfer. deposit() emits
Deposit(dst, wad) and withdraw(wad) emits Withdrawal(src, wad), with no
Transfer. A balance built from Transfer events alone is too high after an
unwrap and too low (even negative) after a wrap.

The values come from Ethereum tx
0x6b1d853e3a60e55fc4f16d12868afdb1a3479c42a1e57ca4e01dbf8f90f8ec0b
(block 26451072): a Uniswap V3 pool sends WETH to a contract by Transfer, and
the contract unwraps the same amount in the same tx.
"""

from collections import defaultdict
from io import StringIO

import pandas as pd
import pytest

from graphsenselib.deltaupdate.update.account.createdeltas import (
    balance_updates_tokens,
    relationdelta_from_tokentransfer,
)
from graphsenselib.deltaupdate.update.account.modelsraw import Log
from graphsenselib.deltaupdate.update.account.tokens import ERC20Decoder
from graphsenselib.utils.constants import (
    NULL_ADDRESS_ACCOUNT_BYTES,
    WETH9_ADDRESS,
    WETH9_DEPOSIT_TOPIC,
    WETH9_WITHDRAWAL_TOPIC,
)

pytest.importorskip("web3")

SUPPORTED_TOKENS = """
currency_ticker,assettype,decimals,token_address,peg_currency
USDT,ERC20,6,0xdac17f958d2ee523a2206206994597c13d831ec7,USD
WETH,ERC20,18,0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2,ETH
"""

TRANSFER_TOPIC = bytes.fromhex(
    "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
)
USDT_ADDRESS = bytes.fromhex("dac17f958d2ee523a2206206994597c13d831ec7")
POOL = bytes.fromhex("88e6a0c2ddd26feeb64f039a2c41296fcb3f5640")
HOLDER = bytes.fromhex("e1b8484cdbf0471887c37793516af657caeaa465")
TX_HASH = bytes.fromhex(
    "6b1d853e3a60e55fc4f16d12868afdb1a3479c42a1e57ca4e01dbf8f90f8ec0b"
)
BLOCK = 26451072
WAD = 4341248686760803


def _log(log_index, topics, value, address=WETH9_ADDRESS, tx_hash=TX_HASH):
    return Log(
        block_id=BLOCK,
        tx_hash=tx_hash,
        log_index=log_index,
        address=address,
        topics=topics,
        data=value.to_bytes(32, "big"),
    )


def _transfer(log_index, src, dst, value, address=WETH9_ADDRESS, tx_hash=TX_HASH):
    return _log(
        log_index,
        [TRANSFER_TOPIC, bytes(12) + src, bytes(12) + dst],
        value,
        address,
        tx_hash,
    )


def _deposit(log_index, dst, value, address=WETH9_ADDRESS, tx_hash=TX_HASH):
    return _log(
        log_index, [WETH9_DEPOSIT_TOPIC, bytes(12) + dst], value, address, tx_hash
    )


def _withdrawal(log_index, src, value, address=WETH9_ADDRESS, tx_hash=TX_HASH):
    return _log(
        log_index, [WETH9_WITHDRAWAL_TOPIC, bytes(12) + src], value, address, tx_hash
    )


def _decode(logs, currency="eth", tokens=SUPPORTED_TOKENS):
    decoder = ERC20Decoder(currency, pd.read_csv(StringIO(tokens)))
    return [t for t in (decoder.log_to_transfer(log) for log in logs) if t]


def _token_balances(logs, currency="eth", tokens=SUPPORTED_TOKENS):
    """Run logs through the delta updater's token balance path."""
    rates = {BLOCK: [1.0, 1.0]}
    relations = [
        relationdelta_from_tokentransfer(t, rates)
        for t in _decode(logs, currency, tokens)
    ]
    addresses = sorted(
        {r.src_identifier for r in relations} | {r.dst_identifier for r in relations}
    )
    address_to_id = {a: i for i, a in enumerate(addresses)}
    balances = defaultdict(lambda: defaultdict(int))
    for delta in balance_updates_tokens(relations, address_to_id):
        for asset, value in delta.asset_balances.items():
            balances[addresses[delta.identifier]][asset] += value.value
    return balances


def test_weth9_unwrap_after_transfer_in_leaves_zero_balance():
    # Transfer in of X, then withdraw(X): balanceOf is 0. Without reading
    # Withdrawal, the balance stays at X (the reported bug).
    balances = _token_balances(
        [_transfer(1532, POOL, HOLDER, WAD), _withdrawal(1535, HOLDER, WAD)]
    )
    assert balances[HOLDER]["WETH"] == 0
    assert balances[POOL]["WETH"] == -WAD


def test_weth9_wrap_then_transfer_out_leaves_zero_balance():
    # deposit() of X, then Transfer out of X: balanceOf is 0. Without reading
    # Deposit, the balance goes to -X.
    balances = _token_balances(
        [_deposit(1, HOLDER, WAD), _transfer(2, HOLDER, POOL, WAD)]
    )
    assert balances[HOLDER]["WETH"] == 0
    assert balances[POOL]["WETH"] == WAD


def test_weth9_deposit_and_withdrawal_decode_as_mint_and_burn():
    # Deposit is a mint from the null address, Withdrawal a burn to it, the
    # same shape as a minting or burning Transfer of any other token.
    deposit, withdrawal = _decode(
        [_deposit(7, HOLDER, WAD), _withdrawal(8, HOLDER, WAD)]
    )
    assert (deposit.from_address, deposit.to_address) == (
        NULL_ADDRESS_ACCOUNT_BYTES,
        HOLDER,
    )
    assert (withdrawal.from_address, withdrawal.to_address) == (
        HOLDER,
        NULL_ADDRESS_ACCOUNT_BYTES,
    )
    assert (deposit.asset, deposit.value, deposit.log_index) == ("WETH", WAD, 7)
    assert (withdrawal.asset, withdrawal.value, withdrawal.log_index) == (
        "WETH",
        WAD,
        8,
    )
    assert deposit.coin_equivalent and withdrawal.coin_equivalent


def test_deposit_withdrawal_topics_ignored_for_other_tokens():
    # Only WETH9 is known to emit these events with these semantics. The same
    # topic on another configured token must not move its balance.
    assert (
        _decode(
            [
                _deposit(1, HOLDER, WAD, address=USDT_ADDRESS),
                _withdrawal(2, HOLDER, WAD, address=USDT_ADDRESS),
            ]
        )
        == []
    )


# WTRX on Tron (TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR) is a WETH9 clone: same
# Deposit/Withdrawal topics, no mint/burn Transfer on wrap/unwrap. Token config
# as in Spark's TrxTokenSet. Values from Tron txs c2df0171...9e8bab (unwrap)
# and 38c36834...1292aa (wrap); block id and log indices are not the on-chain
# ones (the decoder ignores them).
SUPPORTED_TOKENS_TRX = """
currency_ticker,assettype,decimals,token_address,peg_currency
USDT,TRC20,6,0xa614f803b6fd780986a42c78ec9c7f77e6ded13c,USD
USDC,TRC20,6,0x3487b63d30b5b2c87fb7ffa8bcfade38eaac1abe,USD
WTRX,TRC20,6,0x891cdb91d149f23b1a45d9c5ca78a88d0cb44c18,TRX
"""
WTRX_ADDRESS = bytes.fromhex("891cdb91d149f23b1a45d9c5ca78a88d0cb44c18")
TRON_USDT_ADDRESS = bytes.fromhex("a614f803b6fd780986a42c78ec9c7f77e6ded13c")
UNWRAP_TX = bytes.fromhex(
    "c2df0171cffe832f1257b1edd9faaaa2dce5e653665e28f0516aace04c9e8bab"
)
UNWRAP_SENDER = bytes.fromhex("b50b027637ab9a7f2ba5b70a24f778f8438bb279")
UNWRAPPER = bytes.fromhex("18ff186cb1973d4b29700f2aac6b1eec9e55ffbd")
UNWRAP_SAD = 184384569960
WRAP_TX = bytes.fromhex(
    "38c36834987f9e7f0a0e0a1d6e5a1e0f67388ca4e06a9ade1a9070d2c11292aa"
)
WRAPPER = bytes.fromhex("610cac41f4f41803ddb005686e7327996a1dc839")
WRAP_SAD = 90000000


def _wtrx_balances(logs):
    return _token_balances(logs, currency="trx", tokens=SUPPORTED_TOKENS_TRX)


def test_wtrx_unwrap_after_transfer_in_leaves_zero_balance():
    # Same bug as WETH9 on Tron: without reading WTRX Withdrawal, the
    # unwrapper keeps a WTRX balance it no longer has.
    balances = _wtrx_balances(
        [
            _transfer(1, UNWRAP_SENDER, UNWRAPPER, UNWRAP_SAD, WTRX_ADDRESS, UNWRAP_TX),
            _withdrawal(2, UNWRAPPER, UNWRAP_SAD, WTRX_ADDRESS, UNWRAP_TX),
        ]
    )
    assert balances[UNWRAPPER]["WTRX"] == 0
    assert balances[UNWRAP_SENDER]["WTRX"] == -UNWRAP_SAD
    assert balances[NULL_ADDRESS_ACCOUNT_BYTES]["WTRX"] == UNWRAP_SAD


def test_wtrx_wrap_then_transfer_out_leaves_zero_balance():
    # Without reading WTRX Deposit, a wrap followed by a Transfer out drives
    # the wrapper's WTRX balance negative.
    balances = _wtrx_balances(
        [
            _deposit(1, WRAPPER, WRAP_SAD, WTRX_ADDRESS, WRAP_TX),
            _transfer(2, WRAPPER, UNWRAP_SENDER, WRAP_SAD, WTRX_ADDRESS, WRAP_TX),
        ]
    )
    assert balances[WRAPPER]["WTRX"] == 0
    assert balances[NULL_ADDRESS_ACCOUNT_BYTES]["WTRX"] == -WRAP_SAD


def test_wtrx_mint_is_booked_like_a_trc20_mint_transfer():
    # A WTRX Deposit must look exactly like Transfer(0x0 -> dst) of a TRC-20
    # token on Tron (same 20-byte null address), so both pipelines treat it
    # like any other mint.
    (deposit,) = _decode(
        [_deposit(5, WRAPPER, WRAP_SAD, WTRX_ADDRESS, WRAP_TX)],
        "trx",
        SUPPORTED_TOKENS_TRX,
    )
    (mint,) = _decode(
        [
            _transfer(
                5,
                NULL_ADDRESS_ACCOUNT_BYTES,
                WRAPPER,
                WRAP_SAD,
                WTRX_ADDRESS,
                WRAP_TX,
            )
        ],
        "trx",
        SUPPORTED_TOKENS_TRX,
    )
    assert deposit == mint
    assert deposit.asset == "WTRX" and deposit.coin_equivalent


def test_deposit_withdrawal_topics_ignored_for_other_trc20_tokens():
    # USDT on Tron does not wrap TRX; the same topics there must not move its
    # balance.
    assert (
        _decode(
            [
                _deposit(1, WRAPPER, WRAP_SAD, TRON_USDT_ADDRESS, WRAP_TX),
                _withdrawal(2, UNWRAPPER, UNWRAP_SAD, TRON_USDT_ADDRESS, UNWRAP_TX),
            ],
            "trx",
            SUPPORTED_TOKENS_TRX,
        )
        == []
    )
