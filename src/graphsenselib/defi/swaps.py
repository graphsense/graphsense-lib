from dataclasses import dataclass
from typing import Dict, List, Optional, Any, Tuple
from graphsenselib.utils.accountmodel import ETH_PLACEHOLDER_ADDRESS

try:
    import networkx as nx
    import matplotlib.pyplot as plt
    from matplotlib.patches import Patch
except ImportError:
    raise Exception(
        "Please install graphsense-lib with conversions optional dependencies."
    )
from graphsenselib.utils.logging import logger

from graphsenselib.utils.accountmodel import (
    NULL_ADDRESS,
    ensure_0x_prefix,
    normalize_asset,
)
from graphsenselib.utils.transactions import (
    SubTransactionIdentifier,
    SubTransactionType,
)
from graphsenselib.defi.swapping.models import (
    ExternalSwap,
    SwapStrategy,
    get_swap_strategy_from_decoded_logs,
    is_cow_trade,
)
from graphsenselib.defi.models import Trace
from graphsenselib.defi.swapping.swap_events import (
    UNLISTED_SWAP_EVENTS,
    VENUE_ADDRESSES,
    VENUE_EVENTS,
)
from graphsenselib.utils.function_call_parser import (
    function_signatures,
    parse_function_call,
)

# Calls that mark a swap of an aggregator whose fills do not all emit an event
# of log_signatures. They are kept out of function_signatures: that table also
# decodes the input that the tx endpoints show, which must not change here.
swap_function_signatures = {
    **function_signatures,
    "0x2213bc0b": [  # 0x AllowanceHolder exec(...), the entry to the 0x Settler
        {
            "name": "exec",
            "inputs": [
                {"name": "operator", "type": "address"},
                {"name": "token", "type": "address"},
                {"name": "amount", "type": "uint256"},
                {"name": "target", "type": "address"},
                {"name": "data", "type": "bytes"},
            ],
            "tags": ["swap", "0x"],
        }
    ],
    "0xfd3ad6d4": [  # 0x Settler executeMetaTxn(...), sent by a relayer
        {
            "name": "executeMetaTxn",
            "inputs": [
                {"name": "slippage", "type": "(address,address,uint256)"},
                {"name": "actions", "type": "bytes[]"},
                {"name": "zidAndAffiliate", "type": "bytes32"},
                {"name": "msgSender", "type": "address"},
                {"name": "sig", "type": "bytes"},
            ],
            "tags": ["swap", "0x"],
        }
    ],
}


def get_named_swapper(
    dlogs: List[Dict[str, Any]], parsed_input: Optional[Dict[str, Any]]
) -> Optional[str]:
    """The address that the tx itself names as the one that swaps, if it
    names exactly one.

    A relayer sends a 0x meta transaction for the user that signed it. A
    filler sends the fill of a UniswapX order for the swapper of the order.
    (The maker of a 1inch limit order is no named swapper: see
    get_order_maker.)"""
    swappers = {
        dlog["parameters"]["swapper"]
        for dlog in dlogs
        if dlog["name"] == "Fill" and "uniswapx" in dlog["log_def"]["tags"]
    }
    if parsed_input is not None and parsed_input["name"] == "executeMetaTxn":
        swappers.add(parsed_input["parameters"]["msgSender"])
    return swappers.pop() if len(swappers) == 1 else None


def get_order_maker(dlogs: List[Dict[str, Any]]) -> Optional[str]:
    """The maker of the 1inch limit orders that the tx fills, if it is one.

    A resolver sends the fill of an order for its maker, but a user whose
    swap an aggregator routes through an order sends the tx too: the maker
    is the swapper only if the sender of the tx did not swap (see
    get_swaps_from_flows)."""
    makers = {
        dlog["parameters"]["maker"]
        for dlog in dlogs
        if dlog["name"] == "OrderFilled" and "1inch" in dlog["log_def"]["tags"]
    }
    return makers.pop() if len(makers) == 1 else None


@dataclass
class AssetFlow:
    """Represents an asset flow between addresses.

    source_index: the log index of a token transfer, the trace index of a
    trace; None for the value of a trx tx, which has no trace of its own.
    asset_class: the asset the amount is netted as, the native coin for the
    wrapped native coin of the network (WRAPPED_NATIVE), else asset."""

    from_address: str
    to_address: str
    asset: str
    amount: int
    source_type: str
    source_index: Optional[int]
    asset_class: str

    @property
    def is_wrapped_native(self) -> bool:
        """The asset is the wrapped native coin of the network, e.g. WETH."""
        return self.asset.lower() != self.asset_class


def is_token_transfer(dlog: Dict[str, Any]) -> bool:
    """A Transfer of an amount of a fungible token. The Transfer of an NFT
    (ERC721) has the same signature, but its third field is indexed and is
    the id of the NFT, not an amount."""
    return dlog["name"] == "Transfer" and not any(
        field["name"] == "value" and field.get("indexed")
        for field in dlog["log_def"].get("inputs", ())
    )


def extract_asset_flows(
    dlogs: List[Dict[str, Any]],
    logs_raw: List[Dict[str, Any]],
    traces: List[Trace],
    wrapped_native: str,
) -> Tuple[List[AssetFlow], List[AssetFlow], List[AssetFlow], List[AssetFlow]]:
    """Extract asset flows from transfers, withdrawals, deposits and traces.

    wrapped_native: the wrapped native coin of the network
    (WRAPPED_NATIVE), whose amounts are netted as the native coin."""

    def netted_as(asset: str) -> str:
        return ETH_PLACEHOLDER_ADDRESS if asset == wrapped_native else asset

    if len(dlogs) != len(logs_raw):
        logger.warning(
            "Decoded logs and raw logs length mismatch; using shortest length for flow extraction"
        )
    logs_by_dlog_index = {i: logs_raw[i] for i in range(min(len(dlogs), len(logs_raw)))}
    # A wrapped coin (WETH) logs Deposit when it gets an amount of the native
    # coin and Withdrawal when it pays one out. Other contracts log events
    # of the same signatures (e.g. a staking contract): they wrap nothing.
    paid_in = {
        (trace.to_address.lower(), trace.value)
        for trace in traces
        if trace.moves_value and trace.value and trace.to_address is not None
    }
    paid_out = {
        (trace.from_address.lower(), trace.value)
        for trace in traces
        if trace.moves_value and trace.value
    }

    # Extract transfers
    transfer_asset_flows = [
        AssetFlow(
            from_address=dlog["parameters"]["from"],
            to_address=dlog["parameters"]["to"],
            asset=dlog["address"].lower(),
            amount=dlog["parameters"]["value"],
            source_type="erc20",
            source_index=logs_by_dlog_index[i]["log_index"],
            asset_class=netted_as(dlog["address"].lower()),
        )
        for i, dlog in enumerate(dlogs)
        if is_token_transfer(dlog)
    ]

    # Extract withdrawals
    withdrawals = [
        (i, dlog) for i, dlog in enumerate(dlogs) if dlog["name"] == "Withdrawal"
    ]
    withdrawal_asset_flows: List[AssetFlow] = []
    for dlog_index, dlog in withdrawals:  # WETH to WETH contract
        params = dlog.get("parameters", {})
        from_address = params.get("src") or params.get("from")
        amount = params.get("value")
        if amount is None:
            amount = params.get("wad")
        if from_address is None or amount is None:
            continue
        if dlog_index not in logs_by_dlog_index:
            continue
        if (dlog["address"].lower(), amount) not in paid_out:
            continue
        withdrawal_asset_flows.append(
            AssetFlow(
                from_address=from_address,
                to_address=dlog["address"].lower(),
                asset=dlog["address"].lower(),
                amount=amount,
                source_type="erc20",
                source_index=logs_by_dlog_index[dlog_index]["log_index"],
                asset_class=netted_as(dlog["address"].lower()),
            )
        )

    # Extract deposits
    deposits = [(i, dlog) for i, dlog in enumerate(dlogs) if dlog["name"] == "Deposit"]
    deposit_asset_flows: List[AssetFlow] = []
    for dlog_index, dlog in deposits:
        params = dlog.get("parameters", {})
        to_address = (
            params.get("dst")
            or params.get("to")
            or params.get("recipient")
            or params.get("account")
        )
        amount = params.get("wad")
        if amount is None:
            amount = params.get("value")
        # Ignore unrelated Deposit events with different schemas.
        if to_address is None or amount is None:
            continue
        if dlog_index not in logs_by_dlog_index:
            continue
        if (dlog["address"].lower(), amount) not in paid_in:
            continue
        deposit_asset_flows.append(
            AssetFlow(
                from_address=dlog["address"].lower(),
                to_address=to_address,
                asset=dlog["address"].lower(),
                amount=amount,
                source_type="erc20",
                source_index=logs_by_dlog_index[dlog_index]["log_index"],
                asset_class=netted_as(dlog["address"].lower()),
            )
        )

    # Extract traces
    relevant_traces = [
        trace for trace in traces if trace.moves_value and trace.value != 0
    ]
    traces_asset_flows = [
        AssetFlow(
            from_address=trace.from_address,
            to_address=trace.to_address,
            asset=ETH_PLACEHOLDER_ADDRESS,
            amount=trace.value,
            source_type="trace",
            source_index=trace.trace_index,
            asset_class=ETH_PLACEHOLDER_ADDRESS,
        )
        for trace in relevant_traces
    ]

    return (
        transfer_asset_flows,
        withdrawal_asset_flows,
        deposit_asset_flows,
        traces_asset_flows,
    )


# Less of the native coin than this pays for no swap: a sender pays a bot
# such amounts to call it. 0.00001 ether, 0.1 TRX (1 TRX is 10**6 sun): about
# the same value.
NATIVE_DUST = {"eth": 10**13, "trx": 10**5}

# A net amount below 1/PASSED_ON_DIVISOR of what an address got or paid of an
# asset is no amount it paid or bought (see NetAmount.passed_on).
PASSED_ON_DIVISOR = 1000

# A swapper's bought asset is minted (its paid asset burned) if the tx mints
# (burns) at least 1/MADE_OR_DESTROYED_DIVISOR of the amount: no counterparty
# trades it (see get_swaps_from_flows). A token that burns or mints a share
# of each transfer, as a tax or a reward, stays a traded asset.
MADE_OR_DESTROYED_DIVISOR = 2

# The wrapped native coin of a network: WETH, WTRX. Wrapping or unwrapping
# the native coin is no swap: a swapper's native and wrapped coin are netted
# as one asset.
WRAPPED_NATIVE = {
    "eth": "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",
    "trx": "0x891cdb91d149f23b1a45d9c5ca78a88d0cb44c18",
}


@dataclass
class NetAmount:
    """What an address gave or got of one asset over a tx: the net amount,
    the biggest of its flows, whose asset and source a swap reports, and
    the sum of all its flows of that asset, in and out."""

    amount: int
    biggest: AssetFlow
    moved: int

    def passed_on(self) -> bool:
        """The net amount is below 1/PASSED_ON_DIVISOR of what the address
        got or paid of the asset, which is half of moved (in and out): it
        passed the asset on, e.g. a router that keeps 1 wei of what it
        forwards, or a bot that buys a token and sells all but a rounding
        error of it."""
        return 2 * self.amount * PASSED_ON_DIVISOR < self.moved


class TxFlows:
    """The asset flows of a tx, by the addresses they move between, so that
    looking at one address does not walk all flows of the tx."""

    def __init__(self, flows: List[AssetFlow]):
        self.flows = flows
        self.by_address: Dict[str, List[AssetFlow]] = {}
        for flow in flows:
            sender, receiver = flow.from_address.lower(), flow.to_address.lower()
            self.by_address.setdefault(sender, []).append(flow)
            if receiver != sender:
                self.by_address.setdefault(receiver, []).append(flow)
        # the addresses that pay anything in the tx
        self.payers = frozenset(flow.from_address.lower() for flow in flows)

    def of(self, address: str) -> List[AssetFlow]:
        """The flows from or to address, in their order."""
        return self.by_address.get(address.lower(), [])


def get_net_amounts(
    address: str, all_asset_flows: List[AssetFlow]
) -> Tuple[Dict[str, NetAmount], Dict[str, NetAmount]]:
    """(given, got) of address per asset class: what it paid more than it got
    back, and what it got more than it paid. Flows to itself do not count."""
    address = address.lower()
    net: Dict[str, int] = {}
    moved: Dict[str, int] = {}
    biggest_out: Dict[str, AssetFlow] = {}
    biggest_in: Dict[str, AssetFlow] = {}
    for flow in all_asset_flows:
        sender, receiver = flow.from_address.lower(), flow.to_address.lower()
        if sender == receiver or address not in (sender, receiver):
            continue
        cls = flow.asset_class
        biggest = biggest_out if sender == address else biggest_in
        net[cls] = net.get(cls, 0) + (
            flow.amount if receiver == address else -flow.amount
        )
        moved[cls] = moved.get(cls, 0) + flow.amount
        if cls not in biggest or flow.amount > biggest[cls].amount:
            biggest[cls] = flow
    given = {
        c: NetAmount(-n, biggest_out[c], moved[c]) for c, n in net.items() if n < 0
    }
    got = {c: NetAmount(n, biggest_in[c], moved[c]) for c, n in net.items() if n > 0}
    return given, got


def get_traded_assets(address: str, tx_flows: TxFlows, venues: frozenset) -> set:
    """The asset classes address paid to an address that pays in the tx, a
    venue or the zero address (a burn): no side payment (see
    get_trade_amounts)."""
    address = address.lower()
    return {
        flow.asset_class
        for flow in tx_flows.of(address)
        if flow.from_address.lower() == address
        and (
            flow.to_address.lower() in tx_flows.payers
            or flow.to_address.lower() in venues
            or flow.to_address.lower() == NULL_ADDRESS
        )
    }


def get_trade_amounts(
    address: str, tx_flows: TxFlows, venues: frozenset
) -> Tuple[Dict[str, NetAmount], Dict[str, NetAmount]]:
    """(given, got) of address as get_net_amounts, without side payments.

    A side payment is no paid asset: one that went only to addresses that
    pay nothing in the tx and are no venue (venues: see
    get_swaps_from_flows), e.g. a tip to the block builder in ether
    next to a swap of tokens. Only one paid asset is kept that way. An
    asset burned (sent to the zero address) is no side payment: its token
    contract destroys it, e.g. as a loan is repaid next to a swap."""
    address = address.lower()
    given, got = get_net_amounts(address, tx_flows.of(address))
    if len(given) > 1:
        traded = get_traded_assets(address, tx_flows, venues)
        side_payments = {cls for cls in given if cls not in traded}
        if len(given) - len(side_payments) == 1:
            given = {c: a for c, a in given.items() if c not in side_payments}
    return given, got


def get_swap_amounts(
    address: str, tx_flows: TxFlows, venues: frozenset
) -> Optional[Tuple[Tuple[str, NetAmount], Tuple[str, NetAmount]]]:
    """((asset class, amount) paid, (asset class, amount) bought) if address
    paid one asset and got another, net (see get_trade_amounts), and passed
    neither on (NetAmount.passed_on); else None."""
    given, got = get_trade_amounts(address, tx_flows, venues)
    if len(given) != 1 or len(got) != 1:
        return None
    [paid] = given.items()
    [bought] = got.items()
    if paid[1].passed_on() or bought[1].passed_on():
        return None
    return paid, bought


def get_split_swap(
    payers: List[Optional[str]],
    tx_flows: TxFlows,
    venues: frozenset,
    not_swappers: frozenset,
    swap_venues: frozenset,
    native_dust: int,
) -> Optional[Tuple[str, str, Tuple[str, NetAmount], Tuple[str, NetAmount]]]:
    """(payer, receiver, paid, bought) of a swap whose bought asset goes to
    another address than the payer's (swap and send, swap and bridge).

    The payer is the first of payers that only paid, one asset (see
    get_trade_amounts), no side payment, no dust of the native coin (less
    than native_dust, see NATIVE_DUST) and not
    an amount it passed on (NetAmount.passed_on); what it got it passed on.

    The receiver only got, an asset the payer did not pay that one of
    swap_venues paid out in the tx (not one a token contract made up, e.g.
    by a hook, nor the fee a bridge pays its messenger). It got
    it not from a token contract (other than WETH, which unwraps), and not
    straight from the payer if the payer paid that asset net (that is a side
    payment, e.g. a tip; the payer can pass the bought asset on). Of several
    receivers of that asset, it is the one that got the most (the first in
    the flows of those that got as much); receivers of different assets make
    no swap, their amounts do not compare. Neither is one of not_swappers."""
    payer = None
    for address in payers:
        if address is None or address.lower() in not_swappers:
            continue
        given, got = get_trade_amounts(address, tx_flows, venues)
        kept = [amount for amount in got.values() if not amount.passed_on()]
        if len(given) == 1 and not kept:
            [paid] = given.items()
            if paid[0] == ETH_PLACEHOLDER_ADDRESS and paid[1].amount < native_dust:
                continue  # e.g. the 1 wei a bot's sender pays the bot
            if paid[1].passed_on():
                continue  # e.g. a bot left with a rounding error of a token
            if paid[0] not in get_traded_assets(address, tx_flows, venues):
                continue  # only a side payment, e.g. a bribe to the builder
            payer = address.lower()
            break
    if payer is None:
        return None
    # what the payer paid of the assets it paid net, e.g. a tip to the block
    # builder; an asset it only passed on (the bought one) does not count
    paid_net, _ = get_net_amounts(payer, tx_flows.of(payer))
    paid_by_payer = {
        (flow.to_address.lower(), flow.asset_class)
        for flow in tx_flows.of(payer)
        if flow.from_address.lower() == payer and flow.asset_class in paid_net
    }
    paid_out_by_venues = {
        flow.asset_class
        for flow in tx_flows.flows
        if flow.from_address.lower() in swap_venues
    }
    # a token contract that pays out (e.g. the ether a tax token sells its
    # tax for, to its marketing wallet) pays no swap; WETH pays unwrapped ether
    tokens = {
        flow.asset.lower() for flow in tx_flows.flows if not flow.is_wrapped_native
    } - venues
    got_from_tokens = {
        (flow.to_address.lower(), flow.asset_class)
        for flow in tx_flows.flows
        if flow.from_address.lower() in tokens
    }
    receipts = []
    for address in dict.fromkeys(flow.to_address.lower() for flow in tx_flows.flows):
        if address == payer or address in not_swappers:
            continue
        given, got = get_net_amounts(address, tx_flows.of(address))
        if given:
            continue
        receipts += [
            (amount.amount, address, (cls, amount))
            for cls, amount in got.items()
            if cls != paid[0]
            and (address, cls) not in paid_by_payer
            and cls in paid_out_by_venues
            and (address, cls) not in got_from_tokens
        ]
    if len({cls for _, _, (cls, _) in receipts}) != 1:
        return None  # nothing bought, or amounts of assets that do not compare
    _, receiver, bought = max(receipts, key=lambda receipt: receipt[0])
    return payer, receiver, paid, bought


def create_payment_identifier(
    tx_hash_hex: str, source_type: str, source_index: Optional[int]
) -> str:
    """Create a payment identifier based on transaction hash, source type, and
    index. A trace without an index is the tx itself (the value of a trx tx):
    its identifier is the tx hash."""
    txh0x = ensure_0x_prefix(tx_hash_hex)

    if source_index is None:
        return txh0x
    if source_type == "erc20":
        payment = SubTransactionIdentifier(
            tx_hash=txh0x,
            tx_type=SubTransactionType.ERC20,
            sub_index=source_index,
        ).to_string()
    else:  # trace
        payment = SubTransactionIdentifier(
            tx_hash=txh0x,
            tx_type=SubTransactionType.InternalTx,
            sub_index=source_index,
        ).to_string()

    return payment


def get_legs(
    address: str, tx_flows: TxFlows
) -> List[Tuple[Tuple[str, NetAmount], Tuple[str, NetAmount]]]:
    """(paid, bought) of each counterparty of address (in the order of the
    flows) that address paid one asset and got another from, net: the swaps
    of a bot that buys several tokens at several pools. A counterparty it
    passed the paid or the bought asset on to (NetAmount.passed_on) made no
    such trade, e.g. the pool a contract sells a token at and then adds the
    proceeds to as liquidity: the rest it keeps is no bought amount."""
    address = address.lower()
    with_counterparty: Dict[str, List[AssetFlow]] = {}
    for flow in tx_flows.of(address):
        sender, receiver = flow.from_address.lower(), flow.to_address.lower()
        counterparty = receiver if sender == address else sender
        with_counterparty.setdefault(counterparty, []).append(flow)
    legs = []
    for flows in with_counterparty.values():
        given, got = get_net_amounts(address, flows)
        if len(given) == 1 and len(got) == 1:
            [paid] = given.items()
            [bought] = got.items()
            if paid[1].passed_on() or bought[1].passed_on():
                continue
            legs.append((paid, bought))
    return legs


def drop_cycle_hops(
    legs: List[Tuple[Tuple[str, NetAmount], Tuple[str, NetAmount]]],
    given: Dict[str, NetAmount],
    got: Dict[str, NetAmount],
) -> List[Tuple[Tuple[str, NetAmount], Tuple[str, NetAmount]]]:
    """legs (see get_legs) without the hops of a cycle: a leg whose bought
    asset the other legs trade back into its paid asset, and that pays or
    buys an asset the address did not keep (given or got, and not passed on,
    see NetAmount.passed_on). E.g. of the arbitrage WETH -> A -> B -> WETH
    all three legs are hops: the address keeps only its profit in WETH."""
    kept = {cls for cls, amount in {**given, **got}.items() if not amount.passed_on()}
    trades = nx.DiGraph([(paid, bought) for (paid, _), (bought, _) in legs])
    swap_legs = []
    for leg in legs:
        (paid, _), (bought, _) = leg
        if {paid, bought} <= kept or not nx.has_path(trades, bought, paid):
            swap_legs.append(leg)
    return swap_legs


def get_swaps_from_flows(
    all_asset_flows: List[AssetFlow],
    transfer_asset_flows: List[AssetFlow],
    traces: List[Trace],
    logs_raw: List[Dict[str, Any]],
    venues: frozenset,
    swap_venues: frozenset,
    native_dust: int,
    swapper: Optional[str] = None,
    order_maker: Optional[str] = None,
) -> List[ExternalSwap]:
    """The swaps in a tx whose asset flows are all_asset_flows.

    swap_venues: the venues that pay out swaps, those that emit swap events
    or are known by address; a venue marked only by a venue event (the rest
    of venues), e.g. a bridge, pays out no bought asset (see get_split_swap).

    swapper: the address that swaps, when the tx names it (get_named_swapper).
    Otherwise it is the first that swapped (see get_swap_amounts) of the
    sender of the tx, order_maker (the maker of the 1inch limit order the tx
    fills, get_order_maker), the contract the sender called (a smart wallet
    or a trading contract that swaps for itself) and the senders of the
    flows, in this order. One that
    paid and got several assets swaps at each counterparty it paid one asset
    and got another from (get_legs), a swap each, but for the hops of a cycle
    (drop_cycle_hops); if all are hops, it made an arbitrage and the tx has
    no swap. A venue (venues: the
    addresses that emit the swap events) or a token contract is never the
    swapper: a pool pays out first, a token contract can sell its fees in the
    tx. Nor is a contract that only passes assets on, keeping no more than
    one of them (e.g. a filler's profit): it swaps for someone else. The
    other side of the swap (a maker, a pool whose events are unknown) is not
    reported. If no address swapped, the swap can be one whose bought asset
    goes to another address (get_split_swap)."""
    trace0 = traces[0]
    assert (
        trace0.trace_address == ""
    )  # this means the trace is the first trace of the tx
    tx_hash = logs_raw[0]["tx_hash"].hex()

    not_swappers = venues | {flow.asset for flow in all_asset_flows} | {NULL_ADDRESS}
    tx_flows = TxFlows(all_asset_flows)
    trades = []  # (swapper, receiver, paid, bought)
    if swapper is not None:
        # What the swapper paid and got, net: refunds, fees and a sell split
        # over several routes are several transfers of one asset.
        amounts = get_swap_amounts(swapper, tx_flows, venues)
        if amounts is None:
            logger.warning(f"{swapper} did not pay one asset for another, {tx_hash}")
            return []
        trades.append((swapper, swapper, *amounts))
    else:
        candidates = [trace0.from_address, order_maker, trace0.to_address] + [
            flow.from_address for flow in all_asset_flows
        ]
        for address in dict.fromkeys(a.lower() for a in candidates if a is not None):
            if address in not_swappers:
                continue
            amounts = get_swap_amounts(address, tx_flows, venues)
            if amounts is not None:
                trades = [(address, address, *amounts)]
                break
            given, got = get_trade_amounts(address, tx_flows, venues)
            legs = get_legs(address, tx_flows) if given and got else []
            if not legs:
                continue
            swap_legs = drop_cycle_hops(legs, given, got)
            if not swap_legs:
                logger.warning(f"Arbitrage, all trades are hops of a cycle, {tx_hash}")
                return []
            trades = [(address, address, *leg) for leg in swap_legs]
            break
        if not trades:
            split = get_split_swap(
                [trace0.from_address, trace0.to_address],
                tx_flows,
                venues,
                not_swappers,
                swap_venues,
                native_dust,
            )
            if split is None:
                logger.warning(f"No address paid one asset for another, {tx_hash}")
                return []
            trades.append(split)
    minted: Dict[str, int] = {}  # what the tx mints of an asset
    burned: Dict[str, int] = {}  # what the tx burns of an asset
    for flow in transfer_asset_flows:
        cls = flow.asset_class
        if flow.from_address.lower() == NULL_ADDRESS:
            minted[cls] = minted.get(cls, 0) + flow.amount
        if flow.to_address.lower() == NULL_ADDRESS:
            burned[cls] = burned.get(cls, 0) + flow.amount
    swaps = []
    for from_address, to_address, (paid_asset, paid), (bought_asset, bought) in trades:
        if (
            MADE_OR_DESTROYED_DIVISOR * minted.get(bought_asset, 0) >= bought.amount
            or MADE_OR_DESTROYED_DIVISOR * burned.get(paid_asset, 0) >= paid.amount
        ):
            # adding or removing liquidity, staking, a vault deposit: the
            # token contract makes or destroys the asset, no counterparty
            # trades it
            logger.warning(f"Swapper's asset is minted or burned, no swap, {tx_hash}")
            continue
        seller = bought.biggest.from_address.lower()
        if (
            seller == bought.biggest.asset.lower()
            and not bought.biggest.is_wrapped_native
        ):
            # a sale by the issuer, e.g. a presale: the token contract hands
            # out its own token (WETH hands out the WETH it wraps)
            logger.warning(f"Token contract sold its own token, no swap, {tx_hash}")
            continue
        swaps.append(
            ExternalSwap(
                fromAddress=from_address,
                toAddress=to_address,
                fromAsset=normalize_asset(paid.biggest.asset),
                toAsset=normalize_asset(bought.biggest.asset),
                fromAmount=paid.amount,  # type: ignore[arg-type]
                toAmount=bought.amount,  # type: ignore[arg-type]
                fromPayment=create_payment_identifier(
                    tx_hash, paid.biggest.source_type, paid.biggest.source_index
                ),
                toPayment=create_payment_identifier(
                    tx_hash, bought.biggest.source_type, bought.biggest.source_index
                ),
            )
        )
    return swaps


def visualize_graph(
    G,
    tx_hash: str = "unknown",
    swap_edges: Optional[List[Tuple[str, str]]] = None,
    transfer_edges: Optional[List[Tuple[str, str]]] = None,
    tx_sender: Optional[str] = None,
):
    plt.figure(figsize=(10, 8))
    pos = nx.spring_layout(G)
    plt.title(f"Transaction {tx_hash}")

    # Prepare edge colors
    swap_edges = swap_edges or []
    transfer_edges = transfer_edges or []

    # Convert to sets for easier comparison (normalize to lowercase)
    swap_edges_set = {(edge[0].lower(), edge[1].lower()) for edge in swap_edges}
    transfer_edges_set = {(edge[0].lower(), edge[1].lower()) for edge in transfer_edges}

    # Create edge color list matching the order of edges in the graph
    edge_colors = []
    for edge in G.edges():
        edge_normalized = (edge[0].lower(), edge[1].lower())
        if edge_normalized in swap_edges_set:
            if edge_normalized in transfer_edges_set:
                edge_colors.append("green")  # swap+transfer edges
            else:
                edge_colors.append("red")  # swap-only edges
        else:
            edge_colors.append("black")  # other edges

    # Create node color list
    node_colors = []
    for node in G.nodes():
        if tx_sender and node.lower() == tx_sender.lower():
            node_colors.append("orange")  # highlight tx sender
        else:
            node_colors.append("lightblue")  # default color

    # Draw the graph with colored edges and nodes
    nx.draw(
        G,
        pos,
        with_labels=True,
        node_color=node_colors,
        node_size=1500,
        edge_color=edge_colors,
        arrowsize=20,
        font_size=8,
        width=2,
        connectionstyle="arc3,rad=0.1",
    )

    # Add legend

    legend_elements = [
        Patch(facecolor="orange", label="Transaction Sender"),
        Patch(facecolor="lightblue", label="Other Addresses"),
        Patch(facecolor="green", label="Swap + Transfer Edges"),
        Patch(facecolor="red", label="Swap-only Edges"),
        Patch(facecolor="black", label="Other Edges"),
    ]
    plt.legend(handles=legend_elements, loc="upper right", bbox_to_anchor=(0.1, 0.1))

    # add enough padding
    plt.savefig(f"graph_{tx_hash}.png")
    plt.close()


def get_swap_edges(dlogs: List[Dict[str, Any]]) -> List[Tuple[str, str]]:
    """(sender, pool) and (pool, receiver) of each Swap event, for the picture
    of visualize_graph. Swap events of different protocols have different
    fields: one without a sender or receiver adds no edge for it."""
    edges = []
    for dlog in dlogs:
        if dlog["name"] != "Swap":
            continue
        params = dlog["parameters"]
        pool = dlog["address"].lower()
        sender = params.get("sender")
        receiver = params.get("to", sender)
        if sender is not None:
            edges.append((sender.lower(), pool))
        if receiver is not None:
            edges.append((pool, receiver.lower()))
    return edges


def handle_general_swap(
    network: str,
    dlogs: List[Dict[str, Any]],
    logs_raw: List[Dict[str, Any]],
    traces: List[Trace],
    visualize: bool = False,
    swapper: Optional[str] = None,
    unlisted_swap_venues: frozenset = frozenset(),
    other_venues: frozenset = frozenset(),
    order_maker: Optional[str] = None,
) -> List[ExternalSwap]:
    """Handle general swap detection from the asset flows of the tx.

    swapper, order_maker: see get_swaps_from_flows. unlisted_swap_venues,
    other_venues: see get_swap_from_decoded_logs."""

    tx_hash = logs_raw[0]["tx_hash"].hex()

    # Extract all asset flows
    (
        transfer_asset_flows,
        withdrawal_asset_flows,
        deposit_asset_flows,
        traces_asset_flows,
    ) = extract_asset_flows(dlogs, logs_raw, traces, WRAPPED_NATIVE[network])

    all_asset_flows = (
        transfer_asset_flows
        + traces_asset_flows
        + withdrawal_asset_flows
        + deposit_asset_flows
    )

    # A swap moves two assets. One of them can be ether, paid by calls and
    # not by a token transfer, e.g. at a Uniswap v4 pool.
    if len(all_asset_flows) < 2:
        logger.warning(f"Not enough transfers to detect a general swap , {tx_hash}")
        return []
    swap_venues = (
        unlisted_swap_venues
        | VENUE_ADDRESSES
        | frozenset(
            dlog["address"].lower()
            for dlog in dlogs
            if "swap" in dlog["log_def"]["tags"]
        )
    )

    if visualize:
        G = nx.DiGraph()
        G.add_edges_from(
            (flow.from_address, flow.to_address) for flow in all_asset_flows
        )
        tx_sender = None
        if traces and traces[0].trace_address == "":
            tx_sender = traces[0].from_address
        transfer_edges = [
            (flow.from_address, flow.to_address) for flow in transfer_asset_flows
        ]
        visualize_graph(G, tx_hash, get_swap_edges(dlogs), transfer_edges, tx_sender)

    return get_swaps_from_flows(
        all_asset_flows,
        transfer_asset_flows,
        traces,
        logs_raw,
        venues=swap_venues | other_venues,
        swap_venues=swap_venues,
        native_dust=NATIVE_DUST[network],
        swapper=swapper,
        order_maker=order_maker,
    )


def handle_cow_settlement(
    dlogs: List[Dict[str, Any]],
    logs_raw: List[Dict[str, Any]],
    traces: List[Trace],
) -> List[ExternalSwap]:
    """One swap per order of a CoW Protocol settlement (see cow_order_swaps)."""
    return [swap for _, swap in cow_order_swaps(dlogs, logs_raw, traces)]


def cow_order_swaps(
    dlogs: List[Dict[str, Any]],
    logs_raw: List[Dict[str, Any]],
    traces: List[Trace],
) -> List[Tuple[Dict[str, Any], ExternalSwap]]:
    """(Trade event, swap) per order of a CoW Protocol settlement.

    A settlement batches the orders of several owners. Each order emits a
    Trade event of the settlement contract (owner, sellToken, buyToken,
    sellAmount, buyAmount, feeAmount). The owner's sell tokens are pulled
    into the settlement contract and the buy tokens are sent from it to the
    order's receiver, which may differ from the owner; native ETH is paid
    out by an internal call. Everything else in the tx (the solver's
    interactions with AMMs) is not part of any order.

    An order is matched to the first unused transfer of its sell token from
    the owner into the contract for sellAmount (or sellAmount + feeAmount,
    for orders whose fee is pulled on top), and to the first unused payout
    of buyAmount of its buy token. Orders without both are skipped.

    Orders of ETH sells placed through CoW's eth-flow contract have that
    contract as owner; the user who sent the ETH is only visible in the
    earlier order placement tx.
    """
    tx_hash = logs_raw[0]["tx_hash"].hex()
    log_index = {id(dlog): raw["log_index"] for dlog, raw in zip(dlogs, logs_raw)}

    transfers = [
        dlog
        for dlog in dlogs
        if dlog["name"] == "Transfer"
        and {"from", "to", "value"} <= set(dlog.get("parameters", {}))
    ]
    payouts = [trace for trace in traces if trace.is_call and trace.value]
    used_transfers, used_traces = set(), set()

    def lower(address) -> str:
        return str(address).lower()

    def take_transfer(token, sender, receiver, amounts):
        for dlog in transfers:
            params = dlog["parameters"]
            if (
                id(dlog) not in used_transfers
                and lower(dlog["address"]) == token
                and lower(params["from"]) == sender
                and (receiver is None or lower(params["to"]) == receiver)
                and params["value"] in amounts
            ):
                used_transfers.add(id(dlog))
                return dlog
        return None

    def take_payout(sender, amount):
        for trace in payouts:
            if (
                trace.trace_index not in used_traces
                and lower(trace.from_address) == sender
                and trace.value == amount
            ):
                used_traces.add(trace.trace_index)
                return trace
        return None

    swaps = []
    for trade in dlogs:
        if not is_cow_trade(trade):
            continue
        settlement = lower(trade["address"])
        params = trade["parameters"]
        owner = lower(params["owner"])
        sell_token, buy_token = lower(params["sellToken"]), lower(params["buyToken"])
        sell_amount, buy_amount = params["sellAmount"], params["buyAmount"]
        fee_amount = params.get("feeAmount") or 0

        sold = take_transfer(
            sell_token, owner, settlement, {sell_amount, sell_amount + fee_amount}
        )
        if buy_token == ETH_PLACEHOLDER_ADDRESS:
            payout = take_payout(settlement, buy_amount)
            bought = None
        else:
            payout = None
            bought = take_transfer(buy_token, settlement, None, {buy_amount})
        if sold is None or (bought is None and payout is None):
            logger.warning(
                f"CoW order of {owner} ({sell_token} -> {buy_token}) not matched "
                f"to its transfers, {tx_hash}"
            )
            continue

        if bought is not None:
            receiver = lower(bought["parameters"]["to"])
            to_payment = create_payment_identifier(
                tx_hash, "erc20", log_index[id(bought)]
            )
        else:
            receiver = lower(payout.to_address)
            to_payment = create_payment_identifier(tx_hash, "trace", payout.trace_index)
        swaps.append(
            (
                trade,
                ExternalSwap(
                    fromAddress=owner,
                    toAddress=receiver,
                    fromAsset=normalize_asset(sell_token),
                    toAsset=normalize_asset(buy_token),
                    fromAmount=sold["parameters"]["value"],
                    toAmount=buy_amount,
                    fromPayment=create_payment_identifier(
                        tx_hash, "erc20", log_index[id(sold)]
                    ),
                    toPayment=to_payment,
                ),
            )
        )
    return swaps


def emitters_of(logs_raw: List[Dict[str, Any]], events: Dict[str, str]) -> frozenset:
    """The addresses that emit one of events (by topic0) among a tx's raw
    logs (rows of the log table)."""
    return frozenset(
        ensure_0x_prefix(bytes(log["address"]).hex()).lower()
        for log in logs_raw
        if log["topics"] and ensure_0x_prefix(bytes(log["topics"][0]).hex()) in events
    )


def get_unlisted_swap_venues(logs_raw: List[Dict[str, Any]]) -> frozenset:
    """The addresses that emit a swap event log_signatures does not decode
    (UNLISTED_SWAP_EVENTS) among a tx's raw logs."""
    return emitters_of(logs_raw, UNLISTED_SWAP_EVENTS)


def get_other_venues(logs_raw: List[Dict[str, Any]]) -> frozenset:
    """The addresses that emit one of VENUE_EVENTS among a tx's raw logs:
    venues that emit no swap event."""
    return emitters_of(logs_raw, VENUE_EVENTS)


def get_swap_from_decoded_logs(
    network: str,
    dlogs: List[Dict[str, Any]],
    logs_raw: List[Dict[str, Any]],
    traces: List[Trace],
    visualize: bool = False,
    transaction_input: Optional[bytes] = None,
    cow_protocol: bool = True,
    unlisted_swap_venues: frozenset = frozenset(),
    other_venues: frozenset = frozenset(),
) -> List[ExternalSwap]:
    """
    Main function to extract swap information from decoded logs.

    cow_protocol: detect the orders of CoW Protocol settlements (see
    handle_cow_settlement); False ignores settlements.
    unlisted_swap_venues: the emitters of swap events that log_signatures
    does not decode (get_unlisted_swap_venues); a tx with one is a swap tx.
    other_venues: venues that emit no swap event (get_other_venues).
    """
    # Sort dlogs and raw logs
    dlogs_sorted, logs_raw_sorted = zip(
        *sorted(zip(dlogs, logs_raw), key=lambda x: x[1]["log_index"])
    )
    dlogs = list(dlogs_sorted)
    logs_raw = list(logs_raw_sorted)

    # Determine strategy
    parsed_input = parse_function_call(transaction_input, swap_function_signatures)
    strategy = get_swap_strategy_from_decoded_logs(
        dlogs, parsed_input, cow_protocol=cow_protocol
    )
    if strategy == SwapStrategy.UNKNOWN and unlisted_swap_venues:
        strategy = SwapStrategy.SWAP

    swaps = []

    if strategy == SwapStrategy.SWAP:
        swapper = get_named_swapper(dlogs, parsed_input)
        order_maker = get_order_maker(dlogs)
        general_swaps = handle_general_swap(
            network,
            dlogs,
            logs_raw,
            traces,
            visualize,
            swapper,
            unlisted_swap_venues,
            other_venues,
            order_maker,
        )
        if not general_swaps and swapper is not None:
            # the address that the tx names did not swap in it: detect as for
            # a tx that names nobody
            general_swaps = handle_general_swap(
                network,
                dlogs,
                logs_raw,
                traces,
                visualize,
                None,
                unlisted_swap_venues,
                other_venues,
                order_maker,
            )
        swaps += general_swaps
    elif strategy == SwapStrategy.COW_SETTLEMENT:
        swaps += handle_cow_settlement(dlogs, logs_raw, traces)

    return swaps
