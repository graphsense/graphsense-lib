import pytest
from eth_abi import encode as abi_encode
from eth_utils import keccak

from graphsenselib.datatypes.abi import decode_logs_dict
from graphsenselib.defi.models import Trace
from graphsenselib.defi.swaps import (
    extract_asset_flows,
    get_other_venues,
    get_swap_edges,
    get_swap_from_decoded_logs,
    get_unlisted_swap_venues,
)
from graphsenselib.utils.function_call_parser import (
    function_signatures,
    parse_function_call,
)


def test_1inch_eth_to_token_swap_is_detected_from_call_and_flows():
    sender = "0xedcea136f0f7e5d51e1834bd96937847089fcdd4"
    router = "0x111111125421ca6dc452d289314280a0f8842a65"
    executor = "0x111116053f09d34a7eae8102887004445176ca11"
    weth = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
    token = "0xe92f673ca36c5e2efd2de7628f815f84807e803f"
    amount = 2000000000000000
    weth_amount = 1950000000000000
    token_amount = 13848866016157488

    dlogs = [
        {
            "name": "Deposit",
            "address": weth,
            "parameters": {"dst": executor, "wad": weth_amount},
            "log_def": {"tags": ["weth", "wrap", "token"]},
        },
        {
            "name": "Approval",
            "address": weth,
            "parameters": {"owner": executor, "spender": router, "value": weth_amount},
            "log_def": {"tags": ["token", "erc20"]},
        },
        {
            "name": "Transfer",
            "address": token,
            "parameters": {
                "from": "0x67336cec42645f55059eff241cb02ea5cc52ff86",
                "to": router,
                "value": token_amount,
            },
            "log_def": {"tags": ["token", "erc20"]},
        },
        {
            "name": "Transfer",
            "address": weth,
            "parameters": {
                "from": executor,
                "to": "0x67336cec42645f55059eff241cb02ea5cc52ff86",
                "value": weth_amount,
            },
            "log_def": {"tags": ["token", "erc20"]},
        },
        {
            "name": "Transfer",
            "address": token,
            "parameters": {"from": router, "to": sender, "value": token_amount},
            "log_def": {"tags": ["token", "erc20"]},
        },
    ]
    tx_hash = bytes.fromhex(
        "3e6538270a0b7dbb9bc00a80ee9c4ac5487b9a4dd94c73e753e45538219f0cf2"
    )
    logs_raw = [
        {"tx_hash": tx_hash, "log_index": log_index}
        for log_index in (1858, 1859, 1860, 1862, 1864)
    ]
    traces = [
        Trace(
            from_address=sender,
            to_address=router,
            value=amount,
            is_call=True,
            moves_value=True,
            trace_index=0,
            trace_address="",
        ),
        Trace(
            from_address=router,
            to_address=executor,
            value=amount,
            is_call=True,
            moves_value=True,
            trace_index=1,
            trace_address="1",
        ),
        Trace(
            from_address=executor,
            to_address=weth,
            value=weth_amount,
            is_call=True,
            moves_value=True,
            trace_index=2,
            trace_address="9",
        ),
    ]
    transaction_input = bytes.fromhex("07ed2379") + abi_encode(
        [
            "address",
            "(address,address,address,address,uint256,uint256,uint256)",
            "bytes",
        ],
        [
            executor,
            (
                "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                token,
                executor,
                sender,
                amount,
                13431294583590000,
                0,
            ),
            b"\x01",
        ],
    )

    result = get_swap_from_decoded_logs(
        "eth", dlogs, logs_raw, traces, transaction_input=transaction_input
    )

    assert len(result) == 1
    assert result[0].fromAddress == sender
    assert result[0].toAddress == sender
    assert result[0].fromAsset == "native"
    assert result[0].toAsset == token
    assert result[0].fromAmount == amount
    assert result[0].toAmount == token_amount
    assert result[0].fromPayment.endswith("_I0")
    assert result[0].toPayment.endswith("_T1864")


# synthetic txs as raw logs, decoded with the signature tables

TX_HASH = bytes.fromhex("ab" * 32)
USER = "0x" + "aa" * 20
ROUTER = "0x" + "bb" * 20
POOL = "0x" + "cc" * 20
POOL_2 = "0x" + "c2" * 20
RELAYER = "0x" + "dd" * 20
MAKER = "0x" + "ee" * 20
RESOLVER = "0x" + "ef" * 20
SETTLER = "0x" + "5e" * 20
FILLER = "0x" + "f1" * 20
REACTOR = "0x" + "4e" * 20
FEE_RECIPIENT = "0x" + "fe" * 20
TOKEN_A = "0x" + "a0" * 20
TOKEN_B = "0x" + "b0" * 20
TOKEN_C = "0x" + "c0" * 20
BRIDGE = "0x" + "b1" * 20
ZERO = "0x" + "00" * 20


def raw_log(log_index, address, signature, topics=(), types=(), values=()):
    """A log row as stored; topic0 is the hash of the event signature."""
    return {
        "tx_hash": TX_HASH,
        "log_index": log_index,
        "address": bytes.fromhex(address[2:]),
        "topics": [keccak(text=signature)]
        + [bytes.fromhex(topic[2:]).rjust(32, b"\0") for topic in topics],
        "data": abi_encode(list(types), list(values)),
    }


def transfer(log_index, token, sender, receiver, value):
    return raw_log(
        log_index,
        token,
        "Transfer(address,address,uint256)",
        topics=(sender, receiver),
        types=("uint256",),
        values=(value,),
    )


def call(trace_index, sender, receiver, value=0, trace_address=""):
    return Trace(
        from_address=sender,
        to_address=receiver,
        value=value,
        is_call=True,
        moves_value=True,
        trace_index=trace_index,
        trace_address=trace_address,
    )


def function_call(name, types, values):
    """The input of a tx that calls the function with these values."""
    selector = keccak(text=f"{name}({','.join(types)})")[:4]
    return selector + abi_encode(list(types), list(values))


def detect(logs_raw, traces, transaction_input=None, network="eth"):
    """As _conversions_from_logs calls the detection."""
    dlogs, raw = zip(*decode_logs_dict(logs_raw))
    return get_swap_from_decoded_logs(
        network,
        list(dlogs),
        list(raw),
        traces,
        transaction_input=transaction_input,
        unlisted_swap_venues=get_unlisted_swap_venues(logs_raw),
        other_venues=get_other_venues(logs_raw),
    )


def test_pancakeswap_v3_pool_swap_is_detected():
    """The Swap event of a PancakeSwap v3 pool has two fields more than
    Uniswap v3's (the protocol fees), so it has a topic of its own."""
    logs = [
        transfer(10, TOKEN_B, POOL, USER, 998),
        transfer(11, TOKEN_A, USER, POOL, 1000),
        raw_log(
            12,
            POOL,
            "Swap(address,address,int256,int256,uint160,uint128,int24,uint128,uint128)",
            topics=(ROUTER, USER),
            types=(
                "int256",
                "int256",
                "uint160",
                "uint128",
                "int24",
                "uint128",
                "uint128",
            ),
            values=(1000, -998, 2**96, 10**18, -1, 0, 0),
        ),
    ]

    swaps = detect(logs, [call(0, USER, ROUTER)])

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 998)
    assert swaps[0].fromPayment.endswith("_T11")
    assert swaps[0].toPayment.endswith("_T10")


def test_0x_otc_order_fill_is_detected():
    """A 0x OTC order filled through a relayer: maker and taker pay each other
    directly, so only the OtcOrderFilled event of the exchange proxy marks the
    swap. The relayer moves nothing; the taker sends the first transfer."""
    logs = [
        transfer(10, TOKEN_A, USER, MAKER, 1000),
        transfer(11, TOKEN_B, MAKER, USER, 998),
        raw_log(
            12,
            ROUTER,
            "OtcOrderFilled(bytes32,address,address,address,address,uint128,uint128)",
            types=(
                "bytes32",
                "address",
                "address",
                "address",
                "address",
                "uint128",
                "uint128",
            ),
            values=(b"\x01" * 32, MAKER, USER, TOKEN_B, TOKEN_A, 998, 1000),
        ),
    ]

    swaps = detect(logs, [call(0, RELAYER, ROUTER)])

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 998)
    assert swaps[0].fromPayment.endswith("_T10")
    assert swaps[0].toPayment.endswith("_T11")


def test_1inch_limit_order_fill_is_detected():
    """A 1inch limit order filled by a resolver from its own funds: no pool
    is involved, so only the OrderFilled event of the 1inch router marks the
    swap. The account that sends the tx moves nothing; the maker of the order
    sends the first transfer."""
    logs = [
        raw_log(
            10,
            ROUTER,
            "OrderFilled(address,bytes32,uint256)",
            topics=(USER,),
            types=("bytes32", "uint256"),
            values=(b"\x01" * 32, 0),
        ),
        transfer(11, TOKEN_A, USER, RESOLVER, 1000),
        transfer(12, TOKEN_B, RESOLVER, USER, 998),
    ]

    swaps = detect(logs, [call(0, RELAYER, RESOLVER)])

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 998)
    assert swaps[0].fromPayment.endswith("_T11")
    assert swaps[0].toPayment.endswith("_T12")


def test_0x_allowance_holder_call_marks_a_swap():
    """A swap of the 0x Settler, entered through the AllowanceHolder (exec).
    The Settler fills from any liquidity source, whether its events are known
    or not, so the call itself marks the swap."""
    logs = [
        transfer(10, TOKEN_A, USER, SETTLER, 1000),
        transfer(11, TOKEN_A, SETTLER, POOL, 1000),
        transfer(12, TOKEN_B, POOL, SETTLER, 998),
        transfer(13, TOKEN_B, SETTLER, USER, 998),
    ]
    tx_input = function_call(
        "exec",
        ("address", "address", "uint256", "address", "bytes"),
        (SETTLER, TOKEN_A, 1000, SETTLER, b"\x01"),
    )

    swaps = detect(logs, [call(0, USER, ROUTER)], tx_input)

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 998)
    assert swaps[0].fromPayment.endswith("_T10")
    assert swaps[0].toPayment.endswith("_T13")


def test_a_call_that_only_marks_a_swap_is_not_parsed_for_the_tx_endpoints():
    """The tx endpoints decode the input with function_signatures. The calls
    that only mark a swap are not in that table, so their answers stay as
    they are."""
    tx_input = function_call(
        "exec",
        ("address", "address", "uint256", "address", "bytes"),
        (SETTLER, TOKEN_A, 1000, SETTLER, b"\x01"),
    )

    assert parse_function_call(tx_input, function_signatures) is None


META_TXN = (
    "executeMetaTxn",
    ("(address,address,uint256)", "bytes[]", "bytes32", "address", "bytes"),
)


def meta_txn(signer, buy_token):
    """The input of a 0x Settler swap that a relayer submits for its signer."""
    return function_call(
        *META_TXN,
        ((signer, buy_token, 990), [b"\x01"], b"\x02" * 32, signer, b"\x03"),
    )


def test_0x_meta_transaction_marks_a_swap():
    """A gasless swap of the 0x Settler: a relayer submits what the user
    signed (executeMetaTxn). As with exec, the call itself marks the swap."""
    logs = [
        transfer(10, TOKEN_A, USER, SETTLER, 1000),
        transfer(11, TOKEN_A, SETTLER, POOL, 1000),
        transfer(12, TOKEN_B, POOL, SETTLER, 998),
        transfer(13, TOKEN_B, SETTLER, USER, 998),
    ]

    swaps = detect(logs, [call(0, RELAYER, SETTLER)], meta_txn(USER, TOKEN_B))

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 998)


def test_0x_meta_transaction_swaps_for_its_signer_not_for_the_pool():
    """A Uniswap v3 pool pays out before it pulls its input, so the first
    transfer of the tx is the pool's. The relayer moves nothing, and the
    swapper is the signer named in the call, not the pool."""
    logs = [
        transfer(10, TOKEN_B, POOL, SETTLER, 998),
        transfer(11, TOKEN_A, USER, POOL, 1000),
        raw_log(
            12,
            POOL,
            "Swap(address,address,int256,int256,uint160,uint128,int24)",
            topics=(SETTLER, SETTLER),
            types=("int256", "int256", "uint160", "uint128", "int24"),
            values=(1000, -998, 2**96, 10**18, -1),
        ),
        transfer(13, TOKEN_B, SETTLER, USER, 998),
    ]

    swaps = detect(logs, [call(0, RELAYER, SETTLER)], meta_txn(USER, TOKEN_B))

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 998)
    assert swaps[0].fromPayment.endswith("_T11")
    assert swaps[0].toPayment.endswith("_T13")


def test_uniswapx_fill_is_the_swap_of_the_swapper_of_the_order():
    """A filler fills a UniswapX order from its own funds: no pool is
    involved, so only the Fill event of the reactor marks the swap. The
    filler sends the tx and also pays the fee of the order; the swap is the
    one of the swapper that the event names, not the one of the filler."""
    logs = [
        transfer(10, TOKEN_A, USER, FILLER, 1000),
        transfer(11, TOKEN_B, FILLER, USER, 998),
        transfer(12, TOKEN_B, FILLER, FEE_RECIPIENT, 2),
        raw_log(
            13,
            REACTOR,
            "Fill(bytes32,address,address,uint256)",
            topics=("0x" + "01" * 32, FILLER, USER),
            types=("uint256",),
            values=(7,),
        ),
    ]

    swaps = detect(logs, [call(0, FILLER, REACTOR)])

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 998)
    assert swaps[0].fromPayment.endswith("_T10")
    assert swaps[0].toPayment.endswith("_T11")


def test_named_swapper_is_found_in_a_tx_shaped_like_one_of_an_mev_bot():
    """The sender only pays in: it sends a few wei to its own contract, which
    then trades. Such a tx is normally the arbitrage of an MEV bot and no
    swap is reported. Here the contract fills a UniswapX order, and the Fill
    event names the swapper."""
    logs = [
        transfer(10, TOKEN_A, FILLER, POOL, 900),
        transfer(11, TOKEN_B, POOL, FILLER, 1000),
        transfer(12, TOKEN_A, USER, FILLER, 1000),
        transfer(13, TOKEN_B, FILLER, USER, 998),
        raw_log(
            14,
            REACTOR,
            "Fill(bytes32,address,address,uint256)",
            topics=("0x" + "01" * 32, FILLER, USER),
            types=("uint256",),
            values=(7,),
        ),
    ]

    swaps = detect(logs, [call(0, RELAYER, FILLER, value=77)])

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 998)
    assert swaps[0].fromPayment.endswith("_T12")
    assert swaps[0].toPayment.endswith("_T13")


def test_sender_swap_is_found_when_the_named_swapper_did_not_swap():
    """Any contract can emit a Fill event, so the address that it names can
    be one that moves nothing in the tx. The swap of the sender is then found
    as in a tx that names nobody."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, USER, 998),
        uniswap_v2_swap(12, POOL, ROUTER, USER),
        raw_log(
            13,
            REACTOR,
            "Fill(bytes32,address,address,uint256)",
            topics=("0x" + "01" * 32, FILLER, MAKER),
            types=("uint256",),
            values=(7,),
        ),
    ]

    swaps = detect(logs, [call(0, USER, ROUTER)])

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 998)


def test_1inch_order_is_found_in_a_tx_shaped_like_one_of_an_mev_bot():
    """A resolver fills a 1inch order through a pool and sends a few wei to
    its own contract, like an MEV bot. The swap is the one of the maker of
    the order, named in the OrderFilled event."""
    logs = [
        raw_log(
            10,
            ROUTER,
            "OrderFilled(address,bytes32,uint256)",
            topics=(USER,),
            types=("bytes32", "uint256"),
            values=(b"\x01" * 32, 0),
        ),
        transfer(11, TOKEN_A, USER, POOL, 1000),
        transfer(12, TOKEN_B, POOL, RESOLVER, 1000),
        transfer(13, TOKEN_B, RESOLVER, USER, 998),
    ]

    swaps = detect(logs, [call(0, RELAYER, RESOLVER, value=77)])

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 998)
    assert swaps[0].fromPayment.endswith("_T11")
    assert swaps[0].toPayment.endswith("_T13")


def test_a_sender_whose_swap_fills_a_1inch_order_is_the_swapper():
    """An aggregator routes the swap of the sender of the tx through a 1inch
    limit order. The maker of the order swaps too, the other way round, but
    the swap of the tx is the one of its sender (the tx
    0x8e4078e4cbd05fc6d7df1556f97f1b7af62cd5de7a88301fe5dd615b4c4aad58)."""
    logs = [
        transfer(10, TOKEN_A, USER, ROUTER, 1000),
        transfer(11, TOKEN_A, ROUTER, MAKER, 1000),
        transfer(12, TOKEN_B, MAKER, ROUTER, 998),
        raw_log(
            13,
            RESOLVER,
            "OrderFilled(address,bytes32,uint256)",
            topics=(MAKER,),
            types=("bytes32", "uint256"),
            values=(b"\x01" * 32, 0),
        ),
        transfer(14, TOKEN_B, ROUTER, USER, 998),
    ]

    swaps = detect(logs, [call(0, USER, ROUTER)])

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 998)


def uniswap_v2_swap(log_index, pool, sender, receiver):
    return raw_log(
        log_index,
        pool,
        "Swap(address,uint256,uint256,uint256,uint256,address)",
        topics=(sender, receiver),
        types=("uint256", "uint256", "uint256", "uint256"),
        values=(1, 0, 0, 1),
    )


def test_sell_split_over_two_routes_is_one_swap_of_the_sums():
    """An aggregator splits a sell over two pools: the user sends the sell
    token in two transfers and gets the buy token in two transfers. That is
    one swap of the two sums; its payments are the biggest transfer of each
    side, here the second."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 400),
        transfer(11, TOKEN_B, POOL, USER, 395),
        uniswap_v2_swap(12, POOL, ROUTER, USER),
        transfer(13, TOKEN_A, USER, POOL_2, 600),
        transfer(14, TOKEN_B, POOL_2, USER, 590),
        uniswap_v2_swap(15, POOL_2, ROUTER, USER),
    ]

    swaps = detect(logs, [call(0, USER, ROUTER)])

    assert len(swaps) == 1
    assert (swaps[0].fromAddress, swaps[0].toAddress) == (USER, USER)
    assert (swaps[0].fromAsset, swaps[0].fromAmount) == (TOKEN_A, 1000)
    assert (swaps[0].toAsset, swaps[0].toAmount) == (TOKEN_B, 985)
    assert swaps[0].fromPayment.endswith("_T13")
    assert swaps[0].toPayment.endswith("_T14")


def test_called_contract_that_swaps_in_several_transfers_is_the_swapper():
    """The sender of the tx moves nothing. The contract it calls sells one
    token for another in two rounds with a pool: it is the swapper, of the
    net amounts, and not the pool that sends the first transfer."""
    logs = [
        transfer(10, TOKEN_B, POOL, ROUTER, 590),
        transfer(11, TOKEN_A, ROUTER, POOL, 600),
        uniswap_v2_swap(12, POOL, ROUTER, ROUTER),
        transfer(13, TOKEN_B, POOL, ROUTER, 395),
        transfer(14, TOKEN_A, ROUTER, POOL, 400),
        uniswap_v2_swap(15, POOL, ROUTER, ROUTER),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert swap.fromAddress == ROUTER
    assert (swap.fromAsset, swap.fromAmount) == (TOKEN_A, 1000)
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 985)


def test_a_contract_that_swaps_in_another_ones_tx_is_the_swapper():
    """Neither the sender nor the contract it calls moved an asset. A router
    sells a token it holds in two transfers and keeps what it bought: it is
    the swapper, of the sums, though it sends and gets several transfers."""
    logs = [
        transfer(10, TOKEN_B, POOL, ROUTER, 590),
        transfer(11, TOKEN_A, ROUTER, POOL, 600),
        uniswap_v2_swap(12, POOL, ROUTER, ROUTER),
        transfer(13, TOKEN_B, POOL, ROUTER, 395),
        transfer(14, TOKEN_A, ROUTER, POOL, 400),
        uniswap_v2_swap(15, POOL, ROUTER, ROUTER),
    ]

    [swap] = detect(logs, [call(0, USER, RELAYER)])

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (
        ROUTER,
        TOKEN_A,
        1000,
    )
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 985)


def test_a_contract_that_only_passes_assets_on_is_not_the_swapper():
    """A relayer's contract sells the user's token and passes the bought
    token on, keeping a fee in it: the user swapped, not the contract."""
    logs = [
        transfer(10, TOKEN_A, USER, ROUTER, 1000),
        transfer(11, TOKEN_A, ROUTER, POOL, 1000),
        transfer(12, TOKEN_B, POOL, ROUTER, 990),
        uniswap_v2_swap(13, POOL, ROUTER, ROUTER),
        transfer(14, TOKEN_B, ROUTER, USER, 980),
    ]

    [swap] = detect(logs, [call(0, RELAYER, ROUTER)])

    assert (swap.fromAddress, swap.fromAsset, swap.toAsset) == (USER, TOKEN_A, TOKEN_B)
    assert (swap.fromAmount, swap.toAmount) == (1000, 980)


def test_several_transfers_of_the_same_asset_both_ways_are_no_swap():
    """The sender of an arbitrage sends ether along and gets it back together
    with its profit. It only moves ether, in several transfers; summing them
    would make a swap of ether for ether. (The router, which sold a token of
    its own at the pool, swapped.)"""
    logs = [
        transfer(10, TOKEN_A, ROUTER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, ROUTER, 998),
        uniswap_v2_swap(12, POOL, ROUTER, ROUTER),
    ]
    traces = [
        call(0, USER, ROUTER, value=50),
        call(1, ROUTER, USER, value=50, trace_address="0"),
        call(2, ROUTER, USER, value=7, trace_address="1"),
    ]

    [swap] = detect(logs, traces)

    assert (swap.fromAddress, swap.fromAsset, swap.toAsset) == (
        ROUTER,
        TOKEN_A,
        TOKEN_B,
    )


def test_two_tokens_sold_for_one_at_two_pools_are_two_swaps():
    """The user sells two tokens for one in a single tx. There is no single
    sell asset: what it paid each pool and got from it is a swap."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 600),
        transfer(11, TOKEN_B, POOL, USER, 590),
        uniswap_v2_swap(12, POOL, ROUTER, USER),
        transfer(13, TOKEN_C, USER, POOL_2, 400),
        transfer(14, TOKEN_B, POOL_2, USER, 395),
        uniswap_v2_swap(15, POOL_2, ROUTER, USER),
    ]

    swaps = detect(logs, [call(0, USER, ROUTER)])

    assert [
        (swap.fromAddress, swap.fromAsset, swap.fromAmount, swap.toAsset, swap.toAmount)
        for swap in swaps
    ] == [(USER, TOKEN_A, 600, TOKEN_B, 590), (USER, TOKEN_C, 400, TOKEN_B, 395)]


STARGATE_POOL = "0x" + "5a" * 20


def stargate_swap(log_index, pool, sender):
    """The Swap event of a Stargate pool: a bridge transfer, with neither a
    sender nor a to field."""
    return raw_log(
        log_index,
        pool,
        "Swap(uint16,uint256,address,uint256,uint256,uint256,uint256,uint256)",
        types=(
            "uint16",
            "uint256",
            "address",
            "uint256",
            "uint256",
            "uint256",
            "uint256",
            "uint256",
        ),
        values=(110, 1, sender, 1000, 0, 1, 0, 1),
    )


def test_a_swap_event_without_sender_does_not_crash_the_detection():
    """A user swaps and bridges the bought token with Stargate in one tx.
    The Stargate Swap event has no sender field; reading one raised a
    KeyError, so the conversions endpoint answered HTTP 500."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, USER, 990),
        uniswap_v2_swap(12, POOL, ROUTER, USER),
        stargate_swap(13, STARGATE_POOL, ROUTER),
    ]

    swaps = detect(logs, [call(0, USER, ROUTER)])

    assert [(s.fromAsset, s.toAsset) for s in swaps] == [(TOKEN_A, TOKEN_B)]


def test_swap_edges_skip_the_fields_an_event_does_not_have():
    logs = [
        uniswap_v2_swap(12, POOL, ROUTER, USER),
        stargate_swap(13, STARGATE_POOL, ROUTER),
    ]
    dlogs = [dlog for dlog, _ in decode_logs_dict(logs)]

    assert get_swap_edges(dlogs) == [(ROUTER, POOL), (POOL, USER)]


POOL_MANAGER = "0x" + "40" * 20


def uniswap_v4_swap(log_index, sender):
    return raw_log(
        log_index,
        POOL_MANAGER,
        "Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)",
        topics=("0x" + "11" * 32, sender),
        types=("int128", "int128", "uint160", "uint128", "int24", "uint24"),
        values=(-1000, 990, 1, 1, 0, 500),
    )


def test_ether_for_a_token_at_a_uniswap_v4_pool_is_a_swap():
    """At a Uniswap v4 pool the user pays ether by calls and gets the token
    in one transfer. One token transfer is enough when ether moves too."""
    logs = [transfer(10, TOKEN_B, POOL_MANAGER, USER, 990), uniswap_v4_swap(11, ROUTER)]
    traces = [
        call(0, USER, ROUTER, value=1000),
        call(1, ROUTER, POOL_MANAGER, value=1000, trace_address="0"),
    ]

    [swap] = detect(logs, traces)

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (USER, "native", 1000)
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 990)


def test_ether_moved_only_between_contracts_is_no_swap():
    """The sender moves nothing and no token is transferred, so there is no
    transfer to take the swapper from. That used to raise an IndexError."""
    logs = [uniswap_v2_swap(10, POOL, ROUTER, ROUTER)]
    traces = [
        call(0, USER, ROUTER),
        call(1, ROUTER, POOL, value=5, trace_address="0"),
        call(2, POOL, ROUTER, value=3, trace_address="1"),
    ]

    assert detect(logs, traces) == []


def test_ether_refunded_to_the_swapper_is_netted():
    """The user sends ether to the router and gets the token; the router
    sends back the ether it did not need. The swap is of the net ether."""
    logs = [
        transfer(10, TOKEN_B, POOL, USER, 990),
        uniswap_v2_swap(11, POOL, ROUTER, USER),
    ]
    traces = [
        call(0, USER, ROUTER, value=1000),
        call(1, ROUTER, POOL, value=900, trace_address="0"),
        call(2, ROUTER, USER, value=100, trace_address="1"),
    ]

    [swap] = detect(logs, traces)

    assert (swap.fromAsset, swap.fromAmount) == ("native", 900)
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 990)
    assert swap.fromPayment.endswith("_I0")


WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"


def weth_withdrawal(log_index, owner, value):
    return raw_log(
        log_index,
        WETH,
        "Withdrawal(address,uint256)",
        topics=(owner,),
        types=("uint256",),
        values=(value,),
    )


def weth_deposit(log_index, owner, value, emitter=WETH):
    return raw_log(
        log_index,
        emitter,
        "Deposit(address,uint256)",
        topics=(owner,),
        types=("uint256",),
        values=(value,),
    )


STAKING = "0x" + "57" * 20


@pytest.mark.parametrize(
    "emitter, traces, wraps",
    [
        (WETH, [call(0, USER, WETH, 500)], True),
        # a staking contract logs Deposit for a token it stakes for the
        # user (as in tx
        # 0x9f705e369ea1fe3f28e2f0afcc096e6d8529fd2d81177ee56a5959225078b60f)
        (STAKING, [call(0, USER, ROUTER)], False),
    ],
    ids=["weth", "staking"],
)
def test_a_deposit_wraps_the_ether_paid_in(emitter, traces, wraps):
    logs = [weth_deposit(10, USER, 500, emitter)]
    dlogs, raw = zip(*decode_logs_dict(logs))

    _, _, deposits, _ = extract_asset_flows(list(dlogs), list(raw), traces, WETH)

    assert [(d.from_address, d.to_address, d.amount) for d in deposits] == (
        [(emitter, USER, 500)] if wraps else []
    )


@pytest.mark.parametrize(
    "traces, wraps",
    [
        ([call(0, USER, ROUTER), call(1, WETH, USER, 500, "0")], True),
        ([call(0, USER, ROUTER)], False),
    ],
    ids=["ether paid out", "none paid out"],
)
def test_a_withdrawal_unwraps_the_ether_paid_out(traces, wraps):
    logs = [weth_withdrawal(10, USER, 500)]
    dlogs, raw = zip(*decode_logs_dict(logs))

    _, withdrawals, _, _ = extract_asset_flows(list(dlogs), list(raw), traces, WETH)

    assert len(withdrawals) == (1 if wraps else 0)


def test_ether_and_weth_got_are_one_asset():
    """The user sells a token and is paid partly in WETH and partly in ether,
    which the router unwraps from WETH. Both are ether: one swap of the sum,
    reported in the asset of the bigger payment."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, WETH, POOL, USER, 500),
        transfer(12, WETH, POOL, ROUTER, 300),
        weth_withdrawal(13, ROUTER, 300),
        uniswap_v2_swap(14, POOL, ROUTER, USER),
    ]
    traces = [
        call(0, USER, ROUTER),
        call(1, WETH, ROUTER, value=300, trace_address="0"),
        call(2, ROUTER, USER, value=300, trace_address="1"),
    ]

    [swap] = detect(logs, traces)

    assert (swap.fromAsset, swap.fromAmount) == (TOKEN_A, 1000)
    assert (swap.toAsset, swap.toAmount) == (WETH, 800)
    assert swap.toPayment.endswith("_T11")


def test_ether_paid_and_partly_refunded_for_a_token_sent_on_is_one_swap():
    """The user pays ether, gets some of it back and has the bought token
    sent to a bridge: one swap of the ether paid net, no swap of ether for
    ether."""
    logs = [
        transfer(10, TOKEN_B, POOL, BRIDGE, 990),
        uniswap_v2_swap(11, POOL, ROUTER, BRIDGE),
    ]
    traces = [
        call(0, USER, ROUTER, value=10**18),
        call(1, ROUTER, USER, value=10**16, trace_address="0"),
        call(2, ROUTER, POOL, value=99 * 10**16, trace_address="1"),
    ]

    [swap] = detect(logs, traces)

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (
        USER,
        "native",
        99 * 10**16,
    )
    assert (swap.toAddress, swap.toAsset, swap.toAmount) == (BRIDGE, TOKEN_B, 990)


BOT = "0x" + "b0" * 19 + "07"
FILLER_EOA = "0x" + "f0" * 20
OWNER = "0x" + "0e" * 20


def test_a_contract_that_swaps_for_itself_is_the_swapper_not_the_pool():
    """The sender of the tx moves nothing: it calls a trading contract that
    swaps with its own tokens. The pool pays out first, so taking the sender
    of the first transfer made the pool the swapper, with the assets reversed."""
    logs = [
        transfer(10, TOKEN_B, POOL, BOT, 990),
        transfer(11, TOKEN_A, BOT, POOL, 1000),
        uniswap_v2_swap(12, POOL, BOT, BOT),
    ]

    [swap] = detect(logs, [call(0, USER, BOT)])

    assert (swap.fromAddress, swap.toAddress) == (BOT, BOT)
    assert (swap.fromAsset, swap.fromAmount) == (TOKEN_A, 1000)
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 990)


def test_a_contract_that_fills_an_order_is_not_the_swapper():
    """A filler's contract swaps the token of an order's owner and keeps a
    part of the proceeds. It passes the sold token on and only gains WETH:
    it did not swap, the owner did."""
    logs = [
        transfer(10, TOKEN_A, OWNER, BOT, 1000),
        transfer(11, TOKEN_A, BOT, POOL, 1000),
        transfer(12, WETH, POOL, BOT, 520),
        uniswap_v2_swap(13, POOL, BOT, BOT),
        transfer(14, WETH, BOT, OWNER, 500),
    ]

    [swap] = detect(logs, [call(0, FILLER_EOA, BOT)])

    assert swap.fromAddress == OWNER
    assert (swap.fromAsset, swap.fromAmount) == (TOKEN_A, 1000)
    assert (swap.toAsset, swap.toAmount) == (WETH, 500)


def test_a_swap_with_a_payment_from_outside_into_the_pool_is_found():
    """The user swaps at a pool that also gets a payment from an address that
    gets nothing back. Such a dangling payer marked txs of MEV bots and made
    the detection give up, even though the sender of the tx swapped."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, USER, 990),
        uniswap_v2_swap(12, POOL, ROUTER, USER),
        transfer(13, TOKEN_B, FEE_RECIPIENT, POOL, 5),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert swap.fromAddress == USER
    assert (swap.fromAsset, swap.toAsset) == (TOKEN_A, TOKEN_B)


def nft_transfer(log_index, token, sender, receiver, token_id):
    """An ERC721 Transfer: the same signature as an ERC20 one, with the id
    of the NFT as an indexed third field."""
    return raw_log(
        log_index,
        token,
        "Transfer(address,address,uint256)",
        topics=(sender, receiver, "0x" + token_id.to_bytes(32, "big").hex()),
    )


def test_the_nft_transfer_of_a_hybrid_token_is_no_amount():
    """Some tokens (ERC404) emit an NFT Transfer next to the token Transfer.
    The id of the NFT is no amount of the token: the swap is of the tokens."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, USER, 990),
        nft_transfer(12, TOKEN_B, ZERO, USER, 2**255 + 7),
        uniswap_v2_swap(13, POOL, ROUTER, USER),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 990)


def test_adding_liquidity_is_no_swap():
    """The user pays a token into a pool and gets the pool's liquidity token,
    minted for it: a deposit, not a swap."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, POOL, ZERO, USER, 30),
        uniswap_v2_swap(12, POOL, ROUTER, ROUTER),
    ]

    assert detect(logs, [call(0, USER, ROUTER)]) == []


def test_removing_liquidity_is_no_swap():
    """The user returns the liquidity token, which the pool burns, and gets a
    token out of the pool: a withdrawal, not a swap."""
    logs = [
        transfer(10, POOL, USER, POOL, 30),
        transfer(11, POOL, POOL, ZERO, 30),
        transfer(12, TOKEN_A, POOL, USER, 1000),
        uniswap_v2_swap(13, POOL, ROUTER, ROUTER),
    ]

    assert detect(logs, [call(0, USER, ROUTER)]) == []


def test_a_token_that_burns_a_share_of_what_is_sold_is_still_a_swap():
    """The user sells a token that burns 2.5 % of each transfer and keeps as
    much as a tax (as in tx
    0x83d799b19c1a542667437e0ff94a1cb572f7b18754fb3071ad2d156ff10c747c): the
    pool buys the rest, a swap of all the user paid. Only a token the tx
    burns most of what the user paid of is no traded asset (see
    test_removing_liquidity_is_no_swap)."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 950),
        transfer(11, TOKEN_A, USER, TOKEN_A, 25),
        transfer(12, TOKEN_A, USER, ZERO, 25),
        transfer(13, TOKEN_B, POOL, USER, 2000),
        uniswap_v2_swap(14, POOL, ROUTER, USER),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (USER, TOKEN_A, 1000)
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 2000)


def test_a_token_that_mints_a_share_of_what_is_bought_is_still_a_swap():
    """The token the user buys mints a reward of 1 % on top of what the pool
    pays out: the pool sells the rest, a swap. Only a token the tx mints most
    of what the user got of is no traded asset (see
    test_adding_liquidity_is_no_swap)."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, USER, 2000),
        transfer(12, TOKEN_B, ZERO, USER, 20),
        uniswap_v2_swap(13, POOL, ROUTER, USER),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert (swap.fromAsset, swap.fromAmount) == (TOKEN_A, 1000)
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 2020)


def test_a_pool_is_never_the_guessed_swapper():
    """A filler's contract swaps an owner's token at a pool that pays out
    first. Neither the sender nor the called contract swapped, so the swapper
    is guessed from the transfers: the pool's is skipped, being the venue of
    the swap, and the owner's is taken."""
    logs = [
        transfer(10, TOKEN_B, POOL, BOT, 990),
        transfer(11, TOKEN_A, OWNER, BOT, 1000),
        transfer(12, TOKEN_A, BOT, POOL, 1000),
        uniswap_v2_swap(13, POOL, BOT, BOT),
        transfer(14, TOKEN_B, BOT, OWNER, 990),
    ]

    [swap] = detect(logs, [call(0, FILLER_EOA, BOT)])

    assert swap.fromAddress == OWNER
    assert (swap.fromAsset, swap.fromAmount) == (TOKEN_A, 1000)
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 990)


def test_a_token_contract_is_never_the_guessed_swapper():
    """The user only transfers a tax token; its contract takes the tax and
    sells the tax it holds at a pool. The token contract paid one token and
    got another, but it makes the asset it pays: it is never the swapper."""
    logs = [
        transfer(10, TOKEN_A, USER, TOKEN_A, 100),
        transfer(11, TOKEN_A, USER, OWNER, 900),
        transfer(12, TOKEN_A, TOKEN_A, POOL, 5000),
        transfer(13, TOKEN_B, POOL, TOKEN_A, 50),
        uniswap_v2_swap(14, POOL, TOKEN_A, TOKEN_A),
    ]

    assert detect(logs, [call(0, USER, TOKEN_A)]) == []


def test_the_zero_address_is_never_the_guessed_swapper():
    """A reflection token mints a reward to the buyer, and the pool burns a
    fee of the bought token (as in tx
    0xe905a9e4d48148d823de2e5fa174fbd8a611e2514fed5682261e3505df6a1281). Seen
    from its transfers, the zero address paid the reward token for the
    burned one, and its transfer is the first one: it is never the swapper."""
    logs = [
        transfer(10, TOKEN_C, ZERO, USER, 50),
        transfer(11, TOKEN_A, USER, POOL, 1000),
        transfer(12, TOKEN_B, POOL, ZERO, 10),
        transfer(13, TOKEN_B, POOL, USER, 980),
        uniswap_v2_swap(14, POOL, ROUTER, USER),
    ]

    [swap] = detect(logs, [call(0, RELAYER, ROUTER)])

    assert (swap.fromAddress, swap.fromAsset, swap.toAsset) == (USER, TOKEN_A, TOKEN_B)
    assert (swap.fromAmount, swap.toAmount) == (1000, 980)


def test_the_called_contract_is_the_swapper_before_a_maker_that_pays_first():
    """A relayer calls the user's smart wallet, which trades with a market
    maker that pays first. Both paid one token for another; the wallet the
    tx calls is the swapper, not its counterparty."""
    wallet = "0x" + "3b" * 20
    logs = [
        transfer(10, TOKEN_B, MAKER, wallet, 990),
        transfer(11, TOKEN_A, wallet, MAKER, 1000),
        uniswap_v2_swap(12, POOL, ROUTER, ROUTER),
    ]

    [swap] = detect(logs, [call(0, RELAYER, wallet)])

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (
        wallet,
        TOKEN_A,
        1000,
    )


def test_a_swap_next_to_an_unrelated_transfer_is_found():
    """The tx also moves a token between two other addresses, so its flows
    fall apart into two groups. The swap of the sender is still found."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, USER, 990),
        uniswap_v2_swap(12, POOL, ROUTER, USER),
        transfer(13, TOKEN_C, RELAYER, FEE_RECIPIENT, 7),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert (swap.fromAddress, swap.fromAsset, swap.toAsset) == (USER, TOKEN_A, TOKEN_B)


def uniswap_v1_token_purchase(log_index, exchange, buyer, eth_sold, tokens_bought):
    """Uniswap v1 exchanges index all three fields of their trade events."""
    return raw_log(
        log_index,
        exchange,
        "TokenPurchase(address,uint256,uint256)",
        topics=(buyer, f"0x{eth_sold:064x}", f"0x{tokens_bought:064x}"),
    )


def test_ether_for_a_token_at_a_uniswap_v1_exchange_is_a_swap():
    logs = [
        transfer(10, TOKEN_B, POOL, USER, 990),
        uniswap_v1_token_purchase(11, POOL, USER, 1000, 990),
    ]

    [swap] = detect(logs, [call(0, USER, POOL, value=1000)])

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (USER, "native", 1000)
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 990)


def test_a_uniswap_v1_exchange_is_never_the_guessed_swapper():
    """A bot buys a token at a Uniswap v1 exchange and sells it at a second
    pool, and its sender keeps the profit in ether (as tx
    0x45679c6dc6ee5b9cbc401d0e7325bff568044e02ddaa522cadbbe75121df1f1a).
    No one but the two venues swapped: the exchange is a venue, too."""
    logs = [
        transfer(10, TOKEN_A, POOL, BOT, 1000),
        uniswap_v1_token_purchase(11, POOL, BOT, 1000, 1000),
        transfer(12, TOKEN_A, BOT, POOL_2, 1000),
        uniswap_v2_swap(13, POOL_2, BOT, BOT),
    ]
    traces = [
        call(0, FILLER_EOA, BOT),
        call(1, POOL_2, BOT, value=1010, trace_address="0"),
        call(2, BOT, POOL, value=1000, trace_address="1"),
        call(3, BOT, FILLER_EOA, value=10, trace_address="2"),
    ]

    assert detect(logs, traces) == []


VAULT = "0x" + "ba" * 20


def balancer_v2_swap(log_index, token_in, token_out):
    """The Swap event of the Balancer v2 vault, which log_signatures does not
    decode."""
    return raw_log(
        log_index,
        VAULT,
        "Swap(bytes32,address,address,uint256,uint256)",
        topics=("0x" + "22" * 32, token_in, token_out),
        types=("uint256", "uint256"),
        values=(1000, 990),
    )


def test_a_swap_event_log_signatures_does_not_decode_marks_a_swap():
    """The vault's Swap event is not decoded, but its topic is a known swap
    event: the tx is detected as a swap from its transfers."""
    logs = [
        transfer(10, TOKEN_A, USER, VAULT, 1000),
        transfer(11, TOKEN_B, VAULT, USER, 990),
        balancer_v2_swap(12, TOKEN_A, TOKEN_B),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert (swap.fromAddress, swap.fromAsset, swap.toAsset) == (USER, TOKEN_A, TOKEN_B)
    assert get_unlisted_swap_venues(logs) == {VAULT}


BUILDER = "0x" + "9b" * 20


def test_a_tip_to_the_block_builder_is_no_paid_asset():
    """A bot pays a token for another and tips the block builder in ether:
    the bot swapped the token, the tip is a side payment."""
    logs = [
        transfer(10, TOKEN_A, BOT, POOL, 1000),
        transfer(11, TOKEN_B, POOL, BOT, 990),
        uniswap_v2_swap(12, POOL, BOT, BOT),
    ]
    traces = [call(0, FILLER_EOA, BOT), call(1, BOT, BUILDER, 7, trace_address="0")]

    [swap] = detect(logs, traces)

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (BOT, TOKEN_A, 1000)
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 990)


def test_a_payment_to_a_venue_is_no_side_payment():
    """The user pays two tokens into the pool and gets a third: two paid
    assets, no swap of one for another."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_C, USER, POOL, 50),
        transfer(12, TOKEN_B, POOL, USER, 990),
        uniswap_v2_swap(13, POOL, ROUTER, USER),
    ]

    assert detect(logs, [call(0, USER, ROUTER)]) == []


DEBT_TOKEN = "0x" + "de" * 20
A_TOKEN_A = "0x" + "a7" * 20
A_TOKEN_B = "0x" + "b7" * 20


def test_a_burned_asset_is_no_side_payment():
    """A bot sells collateral at a pool, repays its loan with part of what it
    got (its debt token is burned) and withdraws more collateral (its aToken
    is burned), as in the tx
    0xcf8bb0852f4ea94c3cd09c9ed8548d7c5ab8b8d8a41953605b6a84376b6bc874. The
    burns went to the zero address, which pays nothing, but they are no side
    payments: the swap is the trade at the pool, not the bot's net amounts
    (100 TOKEN_A for 100 TOKEN_B)."""
    logs = [
        transfer(10, TOKEN_B, POOL, BOT, 500),
        transfer(11, TOKEN_A, BOT, POOL, 1000),
        uniswap_v2_swap(12, POOL, BOT, BOT),
        transfer(13, DEBT_TOKEN, BOT, ZERO, 400),
        transfer(14, TOKEN_B, BOT, A_TOKEN_B, 400),
        transfer(15, A_TOKEN_A, BOT, ZERO, 900),
        transfer(16, TOKEN_A, A_TOKEN_A, BOT, 900),
    ]

    [swap] = detect(logs, [call(0, FILLER_EOA, BOT)])

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (BOT, TOKEN_A, 1000)
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 500)


def test_a_sender_that_only_pays_a_bot_is_not_the_swapper():
    """The sender pays the bot it calls a dust amount of ether, and a contract
    of the bot swaps: that contract is the swapper."""
    logs = [
        transfer(10, TOKEN_B, POOL, FILLER, 990),
        transfer(11, TOKEN_A, FILLER, POOL, 1000),
        uniswap_v2_swap(12, POOL, FILLER, FILLER),
    ]

    [swap] = detect(logs, [call(0, USER, BOT, value=1)])

    assert (swap.fromAddress, swap.fromAsset, swap.toAsset) == (
        FILLER,
        TOKEN_A,
        TOKEN_B,
    )


def sync(log_index, pool):
    """The Sync event of Uniswap v2 pairs, which log_signatures does not
    decode."""
    return raw_log(
        log_index,
        pool,
        "Sync(uint112,uint112)",
        types=("uint112", "uint112"),
        values=(5, 6),
    )


def test_a_pool_that_emits_only_a_venue_event_is_never_the_swapper():
    """A filler's contract swaps an owner's token at a pool whose swap event
    is unknown; the pool emits Sync, which marks a venue. A swap event of a
    second pool makes the tx a swap tx. The owner is the swapper."""
    logs = [
        transfer(10, TOKEN_B, POOL, BOT, 990),
        transfer(11, TOKEN_A, OWNER, BOT, 1000),
        transfer(12, TOKEN_A, BOT, POOL, 1000),
        sync(13, POOL),
        balancer_v2_swap(14, TOKEN_C, TOKEN_C),
        transfer(15, TOKEN_B, BOT, OWNER, 990),
    ]

    [swap] = detect(logs, [call(0, FILLER_EOA, BOT)])

    assert (swap.fromAddress, swap.fromAsset, swap.toAsset) == (OWNER, TOKEN_A, TOKEN_B)
    assert get_other_venues(logs) == {POOL}


EKUBO_CORE = "0xe0e0e08a6a4b9dc7bd67bcb7aade5cf48157d444"


AMBIENT = "0xaaaaaaaaa24eeeb8d57d431224f73832bc34f688"


@pytest.mark.parametrize("venue", [EKUBO_CORE, AMBIENT], ids=["ekubo", "ambient"])
def test_a_venue_known_by_address_is_never_the_swapper(venue):
    """Ekubo Core logs its swaps without a topic and Ambient's CrocSwapDex
    logs none, so only their address marks them as venues."""
    logs = [
        transfer(10, TOKEN_B, venue, BOT, 990),
        transfer(11, TOKEN_A, OWNER, BOT, 1000),
        transfer(12, TOKEN_A, BOT, venue, 1000),
        balancer_v2_swap(13, TOKEN_C, TOKEN_C),
        transfer(14, TOKEN_B, BOT, OWNER, 990),
    ]

    [swap] = detect(logs, [call(0, FILLER_EOA, BOT)])

    assert swap.fromAddress == OWNER


CARBON_CONTROLLER = "0xc537e898cd774e2dcba3b14ea6f34c93d5ea45e1"


def test_a_carbon_trade_is_a_swap_at_a_venue():
    """The user trades at the Carbon DeFi controller and has the bought
    token sent to a second address (as in tx
    0x7f9ea1e15645ef67f8dff5e1bd094dbda3ab088775ae693865be2b62bc4e662e).
    TokensTraded, which log_signatures does not decode, marks the swap and
    the controller as its venue, which paid one token and got another."""
    logs = [
        transfer(10, TOKEN_A, USER, CARBON_CONTROLLER, 1000),
        transfer(11, TOKEN_B, CARBON_CONTROLLER, OWNER, 990),
        raw_log(
            12,
            CARBON_CONTROLLER,
            "TokensTraded(address,address,address,uint256,uint256,uint128,bool)",
            topics=(USER, TOKEN_A, TOKEN_B),
            types=("uint256", "uint256", "uint128", "bool"),
            values=(1000, 990, 1, False),
        ),
    ]

    [swap] = detect(logs, [call(0, USER, CARBON_CONTROLLER)])

    assert (swap.fromAddress, swap.fromAsset) == (USER, TOKEN_A)
    assert (swap.toAddress, swap.toAsset) == (OWNER, TOKEN_B)


ALLBRIDGE = "0x609c690e8f7d68a59885c9132e812eebdaaf0c9e"
MESSENGER = "0x" + "3e" * 20


def allbridge_bridging(log_index):
    """A user bridges TOKEN_A with Allbridge Core (as in tx
    0xaeb6c1e92da806e30488a6d638fff51d3b4bfb014fbcdf474000773589d011cd): the
    bridge takes a fee in the token and pays its messenger in ether."""
    logs = [
        transfer(log_index, TOKEN_A, USER, ROUTER, 1000),
        transfer(log_index + 1, TOKEN_A, ROUTER, ALLBRIDGE, 10),
        transfer(log_index + 2, TOKEN_A, ROUTER, POOL, 990),
        raw_log(
            log_index + 3,
            ALLBRIDGE,
            "TokensSent(uint256,bytes32,uint256,bytes32,uint256,uint8)",
            types=("uint256", "bytes32", "uint256", "bytes32", "uint256", "uint8"),
            values=(990, b"\x01" * 32, 1, b"\x02" * 32, 7, 1),
        ),
        balancer_v2_swap(log_index + 4, TOKEN_C, TOKEN_C),
    ]
    traces = [call(0, USER, ROUTER), call(1, ALLBRIDGE, MESSENGER, 5, "0")]
    return logs, traces


def test_the_fee_a_bridge_pays_its_messenger_is_no_bought_asset():
    """The user only paid the token, and the messenger got ether from a
    venue: but the bridge is marked by a venue event only, it pays out no
    swap. Bridging is no swap. Nor is the bridge, which got the token and
    paid ether, the swapper: it is a venue (its TokensSent event marks it)."""
    logs, traces = allbridge_bridging(10)

    assert detect(logs, traces) == []


def test_a_called_venue_is_never_the_swapper():
    """The user calls a Uniswap v1 exchange and has the bought token sent to
    another address: the exchange paid one asset and got another, but it is
    the venue, not the swapper."""
    logs = [
        transfer(10, TOKEN_B, POOL, RELAYER, 990),
        uniswap_v1_token_purchase(11, POOL, USER, 10**18, 990),
    ]

    [swap] = detect(logs, [call(0, USER, POOL, value=10**18)])

    assert (swap.fromAddress, swap.toAddress, swap.toAsset) == (USER, RELAYER, TOKEN_B)


def test_a_token_bought_for_another_address_is_a_swap_to_that_address():
    """The user sells a token and has the bought token sent to a second
    address (swap and send): the swap is from the user to that address."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, OWNER, 990),
        uniswap_v2_swap(12, POOL, ROUTER, OWNER),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (USER, TOKEN_A, 1000)
    assert (swap.toAddress, swap.toAsset, swap.toAmount) == (OWNER, TOKEN_B, 990)


def test_dust_of_ether_paid_to_a_bot_is_no_swap():
    """The sender pays its bot 1 wei to call it, and the bot ends up with a
    token: the sender paid for no swap."""
    logs = [
        transfer(10, TOKEN_A, BOT, POOL, 1000),
        transfer(11, TOKEN_B, POOL, BOT, 990),
        uniswap_v2_swap(12, POOL, BOT, BOT),
        transfer(13, TOKEN_A, POOL_2, BOT, 1000),
        transfer(14, TOKEN_B, BOT, POOL_2, 980),
        uniswap_v2_swap(15, POOL_2, BOT, BOT),
    ]

    assert detect(logs, [call(0, FILLER_EOA, BOT, value=1)]) == []


def test_a_bribe_to_the_block_builder_pays_for_no_swap():
    """The bot the sender calls only bribes the block builder, and a pool
    pays a token out to another address in the tx (as in tx
    0xa28b1d967f70a79b5115480e41690708efe7b4b0e736c62a74c5bc256986ecd7): the
    bribe went to an address that pays nothing and is no venue, it bought
    nothing."""
    logs = [
        transfer(10, TOKEN_A, ROUTER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, OWNER, 990),
        uniswap_v2_swap(12, POOL, ROUTER, OWNER),
    ]
    traces = [call(0, USER, BOT), call(1, BOT, BUILDER, 5 * 10**16, "0")]

    assert detect(logs, traces) == []


def test_the_gas_refund_of_an_entry_point_pays_for_no_swap():
    """An ERC-4337 entry point refunds the bundler that sends the tx its gas,
    and a smart account swaps for another address (as in tx
    0xfa7822716a6cd8d8247689320937ae9c3e95b963f683bd1e7edf7d7e88b5bf86): the
    refund is no payment for that swap."""
    logs = [
        transfer(10, TOKEN_A, MAKER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, OWNER, 990),
        uniswap_v2_swap(12, POOL, MAKER, OWNER),
    ]
    traces = [
        call(0, RELAYER, REACTOR),
        call(1, REACTOR, MAKER, trace_address="0"),
        call(2, REACTOR, RELAYER, 10**14, "1"),
    ]

    assert detect(logs, traces) == []


@pytest.mark.parametrize("bought", [TOKEN_B, WETH])
def test_the_builder_tip_of_a_payer_is_not_what_it_bought(bought):
    """The user pays a token for another sent to a second address, and tips
    the block builder more wei than the bought amount: the builder is not the
    receiver, the tip went straight from the user. That holds also when the
    bought token is WETH, netted as ether like the tip."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, bought, POOL, OWNER, 990),
        uniswap_v2_swap(12, POOL, ROUTER, OWNER),
    ]
    traces = [call(0, USER, ROUTER), call(1, USER, BUILDER, 10**15, trace_address="0")]

    [swap] = detect(logs, traces)

    assert (swap.toAddress, swap.toAsset) == (OWNER, bought)


def test_a_payer_that_passes_the_bought_token_on_swaps_to_its_receiver():
    """The contract the sender calls pays a token, gets the bought token from
    the pool, takes no cut and sends it on to a second address (as in tx
    0x6d03f67a5c4cfc51a698faa2dde0417d5760934d1fb3ce5ffc3a300818322bea). The
    token went straight from the payer to that address, but the payer only
    passed it on: it is what the payer bought, not a side payment."""
    logs = [
        transfer(10, TOKEN_B, POOL, BOT, 990),
        transfer(11, TOKEN_A, BOT, POOL, 1000),
        uniswap_v2_swap(12, POOL, BOT, BOT),
        transfer(13, TOKEN_B, BOT, OWNER, 990),
    ]

    [swap] = detect(logs, [call(0, USER, BOT)])

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (BOT, TOKEN_A, 1000)
    assert (swap.toAddress, swap.toAsset, swap.toAmount) == (OWNER, TOKEN_B, 990)


def test_a_wei_kept_of_a_passed_on_token_is_not_what_was_bought():
    """The contract the sender calls sells a token at a pool and forwards
    all but 1 wei of what it got to its bot (as in tx
    0x4fd16ecacb47e57e611a2228eaedd876273397b1ae09efbe5e77f67788533edb).
    Its net amounts are 1000 TOKEN_A for 1 wei of TOKEN_B; the swap is its
    trade at the pool."""
    logs = [
        transfer(10, TOKEN_A, ROUTER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, ROUTER, 10**18),
        uniswap_v2_swap(12, POOL, ROUTER, ROUTER),
        transfer(13, TOKEN_B, ROUTER, BOT, 10**18 - 1),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (
        ROUTER,
        TOKEN_A,
        1000,
    )
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 10**18)


def test_a_payer_that_keeps_a_fee_of_the_bought_token_swaps_to_its_receiver():
    """The contract the sender calls pays a token into a route of two pools,
    keeps 0.01 % of the bought token and forwards the rest (as in tx
    0xc6fd61c1b1e2ca5d1a3477dd55b64ce81533133d02f4d2cf9c3e66621184c4f8). It
    passed the bought token on: the swap goes to the receiver of the rest."""
    logs = [
        transfer(10, TOKEN_A, ROUTER, POOL, 1000),
        transfer(11, TOKEN_C, POOL, POOL_2, 500),
        uniswap_v2_swap(12, POOL, ROUTER, POOL_2),
        transfer(13, TOKEN_B, POOL_2, ROUTER, 100_000),
        uniswap_v2_swap(14, POOL_2, ROUTER, ROUTER),
        transfer(15, TOKEN_B, ROUTER, OWNER, 99_990),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (
        ROUTER,
        TOKEN_A,
        1000,
    )
    assert (swap.toAddress, swap.toAsset, swap.toAmount) == (OWNER, TOKEN_B, 99_990)


def test_a_bot_short_of_a_rounding_error_of_a_token_paid_for_no_swap():
    """A bot trades a token round two pools, gets back all but 1 wei of it
    and sends its profit in ether to its owner, the sender of the tx (as in
    tx 0xa14fcfd493624eea736e8d5360ad306873ea270dec16a684ddc5b08603dc6c3e).
    The 1 wei it is short is no payment for the ether."""
    logs = [
        transfer(10, TOKEN_A, BOT, POOL, 10**18),
        transfer(11, TOKEN_C, POOL, BOT, 500),
        uniswap_v2_swap(12, POOL, BOT, BOT),
        transfer(13, TOKEN_C, BOT, POOL_2, 500),
        transfer(14, TOKEN_A, POOL_2, BOT, 10**18 - 1),
        uniswap_v2_swap(15, POOL_2, BOT, BOT),
    ]
    traces = [
        call(0, FILLER_EOA, BOT),
        call(1, POOL_2, BOT, 10**16, "0"),
        call(2, BOT, FILLER_EOA, 10**16, "1"),
    ]

    assert detect(logs, traces) == []


def test_of_receivers_of_the_bought_token_the_one_that_got_most_is_the_receiver():
    """The router pays a fee of the bought token before it pays the rest to
    the user's second address (as in tx
    0xfffcc2ba410234675b08276a056c69332760934aab6b1bb799913e1c721905be): the
    receiver of the rest got the swap, not the fee recipient."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, ROUTER, 990),
        uniswap_v2_swap(12, POOL, ROUTER, ROUTER),
        transfer(13, TOKEN_B, ROUTER, FEE_RECIPIENT, 10),
        transfer(14, TOKEN_B, ROUTER, OWNER, 980),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert (swap.toAddress, swap.toAsset, swap.toAmount) == (OWNER, TOKEN_B, 980)


def test_of_two_receivers_of_as_much_the_first_is_the_receiver():
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, OWNER, 495),
        transfer(12, TOKEN_B, POOL, RELAYER, 495),
        uniswap_v2_swap(13, POOL, ROUTER, ROUTER),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert swap.toAddress == OWNER


def test_a_token_a_token_contract_hands_out_is_not_what_the_payer_bought():
    """In the tx a token contract sends a huge amount of its token to a third
    address (e.g. by a transfer hook): no venue paid it out, so that address
    is not the receiver of the swap."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, OWNER, 990),
        uniswap_v2_swap(12, POOL, ROUTER, OWNER),
        transfer(13, TOKEN_C, TOKEN_C, RELAYER, 10**30),
    ]

    [swap] = detect(logs, [call(0, USER, ROUTER)])

    assert (swap.toAddress, swap.toAsset) == (OWNER, TOKEN_B)


def test_the_ether_a_tax_token_sends_out_is_not_what_the_payer_bought():
    """The user sells a tax token for WETH sent to a second address. In the
    tx the token contract sells its tax at the pool too and sends the ether
    to its marketing wallet (as in tx
    0x035260c933928121c56a3c8788d1df144383981c60d5f94b65f93aca839d01f1). A
    venue paid out ether, but the wallet got it from the token contract, so
    it is not the receiver of the swap, though it got more."""
    marketing = "0x" + "3a" * 20
    logs = [
        transfer(10, TOKEN_A, TOKEN_A, POOL, 5000),
        transfer(11, WETH, POOL, ROUTER, 10**18),
        uniswap_v2_swap(12, POOL, ROUTER, ROUTER),
        weth_withdrawal(13, ROUTER, 10**18),
        transfer(14, TOKEN_A, USER, TOKEN_A, 100),
        transfer(15, TOKEN_A, USER, POOL, 900),
        transfer(16, WETH, POOL, OWNER, 10**15),
        uniswap_v2_swap(17, POOL, ROUTER, OWNER),
    ]
    traces = [
        call(0, USER, ROUTER),
        call(1, WETH, ROUTER, 10**18, "0"),
        call(2, ROUTER, TOKEN_A, 10**18, "1"),
        call(3, TOKEN_A, marketing, 10**18, "2"),
    ]

    [swap] = detect(logs, traces)

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (USER, TOKEN_A, 1000)
    assert (swap.toAddress, swap.toAsset, swap.toAmount) == (OWNER, WETH, 10**15)


def test_ether_unwrapped_from_weth_is_what_the_payer_bought():
    """The bought WETH goes to a second address, which unwraps it: the WETH
    contract pays it the ether, but that is no token contract handing out
    its token."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, WETH, POOL, OWNER, 500),
        uniswap_v2_swap(12, POOL, ROUTER, OWNER),
        transfer(13, WETH, OWNER, WETH, 500),
    ]
    traces = [call(0, USER, ROUTER), call(1, WETH, OWNER, 500, "0")]

    [swap] = detect(logs, traces)

    assert (swap.fromAddress, swap.toAddress, swap.toAsset) == (USER, OWNER, WETH)


def test_receivers_of_different_assets_make_no_swap():
    """Two addresses get two different assets for the user's payment: which
    one got the swap does not follow from amounts of different assets."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, OWNER, 490),
        uniswap_v2_swap(12, POOL, ROUTER, OWNER),
        transfer(13, TOKEN_C, POOL_2, RELAYER, 500),
        uniswap_v2_swap(14, POOL_2, ROUTER, RELAYER),
    ]

    assert detect(logs, [call(0, USER, ROUTER)]) == []


def test_a_token_paid_on_as_it_was_paid_is_no_swap():
    """The user pays a fee and a token to a contract that emits a swap event
    and forwards the token to another address (as in tx
    0x5d0e068afb592c3c01c5fdd33a54e6077b46d9a171f112fd9e5dde01abd028a0).
    That address got the asset the user paid: nothing was bought."""
    logs = [
        transfer(10, TOKEN_A, USER, FEE_RECIPIENT, 10),
        transfer(11, TOKEN_A, USER, ROUTER, 990),
        transfer(12, TOKEN_A, ROUTER, OWNER, 990),
        uniswap_v2_swap(13, ROUTER, ROUTER, OWNER),
    ]

    assert detect(logs, [call(0, USER, ROUTER)]) == []


def test_the_zero_address_is_never_the_receiver():
    """The router burns the bought token, e.g. to bridge it (as in tx
    0x1f3df5afd37de8c3362f2704e5114f46a6cbd781a3cce54b49047bc84640f8f2): the
    zero address only got it, but a burn is not where the swap went."""
    logs = [
        transfer(10, TOKEN_A, USER, POOL, 1000),
        transfer(11, TOKEN_B, POOL, ROUTER, 990),
        uniswap_v2_swap(12, POOL, ROUTER, ROUTER),
        transfer(13, TOKEN_B, ROUTER, ZERO, 990),
    ]

    swaps = detect(logs, [call(0, USER, ROUTER)])

    assert ZERO not in {swap.toAddress for swap in swaps}


def test_a_bot_that_buys_several_tokens_swaps_at_each_pool():
    """A bot pays WETH at three pools for three tokens (as in tx
    0xf51ed7605a07f8786973b54b68f6caaf6ed4720231c677d6f4e0de17cd900d7c):
    three swaps, of what it paid each pool."""
    token_d = "0x" + "d0" * 20
    logs = [
        transfer(10, WETH, BOT, POOL, 100),
        transfer(11, TOKEN_A, POOL, BOT, 1000),
        uniswap_v2_swap(12, POOL, BOT, BOT),
        transfer(13, WETH, BOT, POOL_2, 200),
        transfer(14, TOKEN_B, POOL_2, BOT, 2000),
        uniswap_v2_swap(15, POOL_2, BOT, BOT),
        transfer(16, WETH, BOT, STARGATE_POOL, 300),
        transfer(17, token_d, STARGATE_POOL, BOT, 3000),
        uniswap_v2_swap(18, STARGATE_POOL, BOT, BOT),
    ]

    swaps = detect(logs, [call(0, FILLER_EOA, BOT, value=1)])

    assert [(s.fromAddress, s.fromAmount, s.toAsset, s.toAmount) for s in swaps] == [
        (BOT, 100, TOKEN_A, 1000),
        (BOT, 200, TOKEN_B, 2000),
        (BOT, 300, token_d, 3000),
    ]


def test_the_trades_of_a_cyclic_arbitrage_are_no_swaps():
    """A bot trades WETH for a token at one pool and the token back for more
    WETH at another, one unit of the token short (as in tx
    0x8c6697cf1c84ef604471751fd36eabc20abdb79661c8c98bb86d2381d7494618). It
    keeps only its profit in WETH: the trades are the hops of a cycle, an
    arbitrage, no swap."""
    logs = [
        transfer(10, WETH, BOT, POOL, 1000),
        transfer(11, TOKEN_A, POOL, BOT, 10**6),
        uniswap_v2_swap(12, POOL, BOT, BOT),
        transfer(13, TOKEN_A, BOT, POOL_2, 10**6 + 1),
        transfer(14, WETH, POOL_2, BOT, 1010),
        uniswap_v2_swap(15, POOL_2, BOT, BOT),
    ]

    assert detect(logs, [call(0, FILLER_EOA, BOT)]) == []


def test_a_trade_off_the_cycle_of_an_arbitrage_is_a_swap():
    """Next to the arbitrage WETH -> token A -> WETH, the bot buys token B
    with WETH at a third pool and keeps it: that trade is a swap, the hops
    of the cycle are not."""
    pool_3 = "0x" + "c3" * 20
    logs = [
        transfer(10, WETH, BOT, POOL, 1000),
        transfer(11, TOKEN_A, POOL, BOT, 10**6),
        uniswap_v2_swap(12, POOL, BOT, BOT),
        transfer(13, TOKEN_A, BOT, POOL_2, 10**6 + 1),
        transfer(14, WETH, POOL_2, BOT, 1010),
        uniswap_v2_swap(15, POOL_2, BOT, BOT),
        transfer(16, WETH, BOT, pool_3, 300),
        transfer(17, TOKEN_B, pool_3, BOT, 3000),
        uniswap_v2_swap(18, pool_3, BOT, BOT),
    ]

    [swap] = detect(logs, [call(0, FILLER_EOA, BOT)])

    assert (swap.fromAddress, swap.fromAsset, swap.fromAmount) == (BOT, WETH, 300)
    assert (swap.toAsset, swap.toAmount) == (TOKEN_B, 3000)


def test_the_rest_of_a_trade_whose_proceeds_go_back_to_the_pool_is_no_swap():
    """A contract sells half of its token at a pool and adds the proceeds and
    the other half to the same pool as liquidity, for the pool's liquidity
    token (as in trx tx
    6a0d93c7d629f77c2c427fbe16d5841467542f977d1e5bbefc8b82c4b6bfe7b9). Of
    what it bought it keeps a rounding rest: that rest is no bought amount,
    the trade with the pool is no swap."""
    logs = [
        transfer(10, TOKEN_A, BOT, POOL, 500),
        transfer(11, TOKEN_B, POOL, BOT, 100000),
        uniswap_v2_swap(12, POOL, BOT, BOT),
        transfer(13, TOKEN_A, BOT, POOL, 498),
        transfer(14, TOKEN_B, BOT, POOL, 99990),
        transfer(15, POOL, ZERO, BOT, 30),
    ]

    assert detect(logs, [call(0, FILLER_EOA, BOT)]) == []


def test_a_token_that_its_token_contract_sells_is_no_swap():
    """The user pays ether to a token contract that emits a swap event and
    hands out its own token (as in tx
    0x4932d4a3e7609411652be8ee6586e4fc0f43c7ec0b008c4f4930ecc5709f40e2): a
    sale by the issuer, no counterparty trades the token."""
    logs = [
        transfer(10, TOKEN_A, TOKEN_A, USER, 2000),
        raw_log(
            11,
            TOKEN_A,
            "LOG_SWAP(address,address,address,uint256,uint256)",
            topics=(USER, WETH, TOKEN_A),
            types=("uint256", "uint256"),
            values=(10**18, 2000),
        ),
    ]

    assert detect(logs, [call(0, USER, TOKEN_A, value=10**18)]) == []


WTRX = "0x891cdb91d149f23b1a45d9c5ca78a88d0cb44c18"
USDT_TRX = "0xa614f803b6fd780986a42c78ec9c7f77e6ded13c"


def test_a_trx_swap_sends_the_bought_token_to_another_address():
    """TRX for USDT at a SunSwap v2 pair, with the USDT sent to another
    address (tx
    0x23d5de9ee0072cc5d3818e5c4fe148eac0c7d082db47c12f2789dd5330871a66). The
    router wraps the TRX to WTRX and pays the rest back. 2.16 TRX is no
    dust: the dust limit of the native coin is per network (0.1 TRX, but
    0.00001 ether, which in wei is 10 million TRX in sun)."""
    user = "0x75fed5a31a7d9f232c2cf69e82aefd0358c74710"
    router = "0xe95812d8d5b5412d2b9f3a4d5a87ca15c5c51f33"
    pair = "0x3a10321a4e97a64d9376af42ec07d5fa50294b35"
    receiver = "0xe7736f477a7eed160a086ca0405ae600a8a84a88"
    logs = [
        weth_deposit(63, router, 2162646, emitter=WTRX),
        transfer(64, WTRX, router, pair, 2162646),
        transfer(65, USDT_TRX, pair, receiver, 645100),
        sync(66, pair),
        uniswap_v2_swap(67, pair, router, receiver),
    ]
    traces = [
        call(None, user, router, 2184484),
        call(2, router, WTRX, 2162646, None),
        call(8, router, user, 21838, None),
    ]

    [swap] = detect(logs, traces, network="trx")

    assert (swap.fromAddress, swap.toAddress) == (user, receiver)
    assert (swap.fromAsset, swap.fromAmount) == ("native", 2162646)
    assert (swap.toAsset, swap.toAmount) == (USDT_TRX, 645100)
    # the TRX the tx pays is the tx itself: a trx tx has no trace of its own,
    # and _I0 would name the first trace of the block
    assert (swap.fromPayment, swap.toPayment) == (
        "0x" + "ab" * 32,
        "0x" + "ab" * 32 + "_T65",
    )


def test_a_justswap_exchange_pays_trx_for_a_token():
    """A token for TRX at a JustSwap (SunSwap v1) exchange (tx
    0xf592da5390d10db1c456b51b378557aeb4305c4e9642cabd101f5162478ad76f).
    Its TrxPurchase event, the EthPurchase of Uniswap v1 renamed, is not in
    log_signatures, so the tx had no swap. The exchange pays the TRX in a
    trace."""
    user = "0xf69b9e59d15a07dd89c6daa56569ea88bac091a5"
    exchange = "0xb0ce0bbf95323b5dad05ce82accc41d206268f02"
    token = "0xf5f71179ddf6329a02fb1b4736e5a3ceaf8e7a85"
    logs = [
        transfer(16, token, user, exchange, 1000000),
        raw_log(
            17,
            exchange,
            "TrxPurchase(address,uint256,uint256)",
            topics=(user, f"0x{1000000:064x}", f"0x{3082790:064x}"),
        ),
    ]
    traces = [call(None, user, exchange), call(24, exchange, user, 3082790, None)]

    [swap] = detect(logs, traces, network="trx")

    assert (swap.fromAddress, swap.toAddress) == (user, user)
    assert (swap.fromAsset, swap.fromAmount) == (token, 1000000)
    assert (swap.toAsset, swap.toAmount) == ("native", 3082790)


def test_a_tron_pool_buys_a_reward_token_for_the_buyer():
    """TRX for USDT at a pool contract on Tron (tx
    0x920610dd0784549a1032919b7affb7ec168f81da3ad43ac28a939f8d22132438).
    The pool keeps 9 TRX as a fee and spends 1 TRX of it at a second pool
    on a reward token for the buyer. Both pools log a TokenPurchase with
    five arguments, which log_signatures does not know, so the tx had no
    swap. The reward is no second bought asset: the buyer swaps with the
    pool it paid (get_legs)."""
    user = "0x00f061315b175da0c583a3220642cdc310b76d2a"
    pool = "0xfa18f5262327fad5b2fa319dc0119cf4c370e3f6"
    reward_pool = "0x7bd2ea6bdcd8f2a6e3593f28683d79d5d451a69c"
    reward = "0x15ac2ac5e7e512d1a8f5b982fadd0a0a4a28e14e"
    fee_receiver = "0x599d6d8430a035b3f19b2070f1da460279b990fa"

    def purchase(log_index, emitter, tokens, trx, fee):
        return raw_log(
            log_index,
            emitter,
            "TokenPurchase(address,uint256,uint256,uint256,uint256)",
            topics=(user, f"0x{tokens:064x}", f"0x{trx:064x}"),
            types=("uint256", "uint256"),
            values=(0, fee),
        )

    logs = [
        transfer(24, reward, reward_pool, user, 832946),
        purchase(27, reward_pool, 832946, 1000000, 10000),
        transfer(28, USDT_TRX, pool, user, 24835732),
        purchase(31, pool, 24835732, 1000000000, 9000000),
    ]
    traces = [
        call(None, user, pool, 1000000000),
        call(16, pool, reward_pool, 1000000),
        call(18, reward_pool, user, 1),
        call(20, reward_pool, fee_receiver, 10000),
        call(23, pool, user, 4),
        call(25, pool, fee_receiver, 9000000),
    ]

    [swap] = detect(logs, traces, network="trx")

    assert (swap.fromAddress, swap.toAddress) == (user, user)
    assert (swap.fromAsset, swap.fromAmount) == ("native", 999999996)
    assert (swap.toAsset, swap.toAmount) == (USDT_TRX, 24835732)


def test_a_swapx_pool_pays_trx_for_a_token():
    """A token for TRX at a SwapX (BNKRSWAP) pool on Tron (tx
    0xa1823f9a81f8a0abcd2b1c65641a54f0872958cf4a550cc0dae35bd946f5b764). The
    pool logs onTrxPurchase, which log_signatures does not know, so the tx had
    no swap."""
    user = "0xb3f3fba567a5efeaa08a2e974acd6f96c4bc54a8"
    pool = "0x0bf515389a27ba991f09f92cd1bd1b85ad8aade1"
    token = "0x67da83cfc7d0a1894bb52d7fb12ac8f536b0716f"
    logs = [
        transfer(55, token, user, pool, 56082937),
        raw_log(
            56,
            pool,
            "onTrxPurchase(address,uint256,uint256)",
            topics=(user, f"0x{56082937:064x}", f"0x{106612130:064x}"),
        ),
    ]
    traces = [call(None, user, pool), call(77, pool, user, 106612130)]

    [swap] = detect(logs, traces, network="trx")

    assert (swap.fromAddress, swap.toAddress) == (user, user)
    assert (swap.fromAsset, swap.fromAmount) == (token, 56082937)
    assert (swap.toAsset, swap.toAmount) == ("native", 106612130)
