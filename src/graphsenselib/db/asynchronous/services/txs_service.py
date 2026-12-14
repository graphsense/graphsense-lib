import asyncio
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Protocol, Union, Tuple

from graphsenselib.defi import Bridge, ExternalSwap
from graphsenselib.defi.conversions import get_conversions_from_db
from graphsenselib.defi.bridging.thorchain import UTXO_NETWORKS
from graphsenselib.errors import (
    BadUserInputException,
    NotFoundException,
    TransactionNotFoundException,
)
from graphsenselib.errors.errors import NetworkNotFoundException
from graphsenselib.utils.accountmodel import hex_to_bytes, strip_0x
from graphsenselib.utils.address import address_to_user_format
from graphsenselib.utils.function_call_parser import (
    parse_function_call,
    function_signatures as function_call_signatures,
)
from graphsenselib.utils.transactions import (
    SubTransactionIdentifier,
    SubTransactionType,
)
from graphsenselib.utils.rest_utils import is_eth_like, parse_asset_list
from graphsenselib.config import currency_to_schema_type

from .common import std_tx_from_row
from .heuristics_service import CoinJoinDbCallbacks, calculate_heuristics
from .models import (
    ExternalConversion,
    TxAccount,
    TxRef,
    TxUtxo,
    TxValue,
    Txs,
)
from .rates_service import RatesService
from graphsenselib.utils.constants import (
    replace_tron_dummy_address_with_valid_null_address,
)


from .tags_service import TagsService


def is_supported_asset(
    asset_address: str, token_config: Optional[Dict[str, Any]]
) -> bool:
    """
    Check if the asset address is supported based on the token configuration.
    """
    if token_config is None:
        supported_tokens = set()
    else:
        supported_tokens = {x["token_address"].hex() for x in token_config.values()}

    return (
        strip_0x(asset_address.lower()) in supported_tokens or asset_address == "native"
    )


async def _raw_trace_to_std_tx(
    currency: str,
    result: Dict[str, Any],
    tx_timestamp: int,
    rates,
    tokenConfig,
    trace_index: Optional[int],
    is_first_trace: bool,
) -> Dict[str, Any]:
    result["type"] = "internal"
    result["timestamp"] = tx_timestamp
    # result["is_tx_trace"] = False
    if "input" in result:
        result["input_parsed"] = parse_function_call(
            result["input"], function_call_signatures
        )

    if currency == "trx":
        result["from_address"] = result["caller_address"]
        result["to_address"] = replace_tron_dummy_address_with_valid_null_address(
            result["transferto_address"],
            replace_empty=(result["note"] == "voteWitness"),
        )
        result["value"] = result["call_value"]
    else:
        result["contract_creation"] = result["trace_type"] == "create"

        if trace_index is None or is_first_trace:
            result["type"] = "external"
        else:
            # if trace_index is not None:
            is_external = (
                result["trace_address"] is None or result["trace_address"].strip() == ""
            )

            # if they are the same, then we know it is external
            if is_external:
                result["type"] = "external"

    return await std_tx_from_row(currency, result, rates.rates, tokenConfig)


class DatabaseProtocol(Protocol):
    async def get_tx_by_hash(
        self, currency: str, tx_hash_bytes: bytes
    ) -> Optional[Dict[str, Any]]: ...

    async def get_tx(self, currency: str, tx_hash: str) -> Optional[Dict[str, Any]]: ...

    def get_token_configuration(self, currency: str) -> Any: ...

    async def list_token_txs(
        self,
        currency: str,
        tx_hash: str,
        log_index: Optional[int] = None,
        tx: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]: ...

    async def fetch_transaction_traces(
        self, currency: str, tx: Dict[str, Any]
    ) -> List[Dict[str, Any]]: ...

    async def get_spent_in_txs(
        self, currency: str, tx_hash: str, io_index: Optional[int] = None
    ) -> Any: ...

    async def get_spending_txs(
        self, currency: str, tx_hash: str, io_index: Optional[int] = None
    ) -> Any: ...

    async def list_matching_txs(
        self, currency: str, expression: str
    ) -> List[Dict[str, Any]]: ...

    async def fetch_transaction_trace(
        self, currency: str, tx: Dict[str, Any], trace_index: Optional[int]
    ) -> Optional[Dict[str, Any]]: ...

    async def get_address(
        self, currency: str, address: str
    ) -> Optional[Dict[str, Any]]: ...


@dataclass(frozen=True)
class TxConversions:
    """The conversions of a tx (TxsService.get_conversions), and the bridges
    graphsense-lib finds only half of (defi/bridging/delegated.py), which an
    external backend may complete."""

    conversions: Tuple[ExternalConversion, ...] = ()
    half_bridges: Tuple[ExternalConversion, ...] = ()
    whole_tx: bool = False
    # the bridges the tx may be a fill of (delegated.possible_fills)
    possible_fills: Tuple[str, ...] = ()
    # the transfers every swap of the tx names, also when a sub-tx request
    # answers none of them: a bridge route is cut where they are (D-51)
    swap_transfers: frozenset[str] = frozenset()


class TxsService:
    def __init__(
        self,
        db: DatabaseProtocol,
        rates_service: RatesService,
        logger: Any,
        tags_service: TagsService = None,
    ):
        self.db = db
        self.rates_service = rates_service
        self.logger = logger
        self.tags_service = tags_service

    async def get_tx(
        self,
        currency: str,
        tx_hash: str,
        token_tx_id: Optional[int] = None,
        include_io: bool = False,
        include_nonstandard_io: bool = False,
        include_io_index: bool = False,
        include_heuristics: list[str] = [],
        tagstore_groups: list[str] = [],
        trace_account_chains: bool = False,
    ) -> Union[TxAccount, TxUtxo]:
        trace_index = None
        tx_ident = tx_hash

        try:
            subtxIdent = SubTransactionIdentifier.from_string(tx_hash)
        except ValueError as e:
            raise BadUserInputException(str(e))

        if subtxIdent.tx_type == SubTransactionType.InternalTx:
            tx_hash = subtxIdent.tx_hash
            trace_index = subtxIdent.sub_index
        elif subtxIdent.tx_type == SubTransactionType.ERC20:
            tx_hash = subtxIdent.tx_hash
            if token_tx_id is None:
                token_tx_id = subtxIdent.sub_index

        if token_tx_id is not None:
            if is_eth_like(currency):
                results = await self.list_token_txs(currency, tx_hash, token_tx_id)
                if len(results):
                    return results[0]
                else:
                    raise TransactionNotFoundException(currency, tx_ident, token_tx_id)
            else:
                raise BadUserInputException(
                    f"{currency} does not support token transactions."
                )
        elif trace_index is not None:
            if is_eth_like(currency):
                tx = await self.db.get_tx(currency, tx_hash)
                res = await self._get_trace_txs(currency, tx, trace_index)
                if res:
                    return res
                else:
                    raise TransactionNotFoundException(currency, tx_ident, token_tx_id)
            else:
                raise BadUserInputException(
                    f"{currency} does not support trace transactions."
                )
        else:
            result = await self.db.get_tx(currency, tx_hash)
            rates = await self.rates_service.get_rates(currency, result["block_id"])
            # Legacy default (``trace_account_chains=False``): only ETH resolves
            # to its first trace here, preserving the historical response shape
            # of the public ``GET /{currency}/txs/{tx_hash}`` endpoint. Internal
            # callers that need a normalised account tx for every account-model
            # chain (e.g. TRX), such as ``/graph/compare`` and
            # ``get_asset_flows_within_tx``, opt in via
            # ``trace_account_chains=True``.
            use_first_trace = (
                currency_to_schema_type.get(currency) == "account"
                if trace_account_chains
                else currency == "eth"
            )
            if use_first_trace:
                return await self._get_trace_txs(
                    currency, result, None, get_first_trace=True
                )

            if result:
                result["type"] = "external"

            if len(include_heuristics) > 0:

                async def _get_spent_in(tx_hash_hex, io_index):
                    return await self.get_spent_in_txs(currency, tx_hash_hex, io_index)

                async def _get_tx(tx_hash_hex):
                    return await self.db.get_tx(currency, tx_hash_hex)

                get_tag_summaries = None
                if self.tags_service is not None:

                    async def _get_tag_summaries(curr: str, addrs: list[str]):
                        return await self.tags_service.get_tag_summaries_by_subject_ids(
                            curr,
                            addrs,
                            tagstore_groups=tagstore_groups,
                            include_best_cluster_tag=True,
                        )

                    get_tag_summaries = _get_tag_summaries

                result["heuristics"] = await calculate_heuristics(
                    result,
                    currency,
                    self.db,
                    include_heuristics,
                    coinjoin_callbacks=CoinJoinDbCallbacks(
                        get_spent_in=_get_spent_in,
                        get_tx=_get_tx,
                        get_tag_summaries=get_tag_summaries,
                    ),
                )

            return await std_tx_from_row(
                currency,
                result,
                rates.rates,
                self.db.get_token_configuration(currency),
                include_io,
                include_nonstandard_io,
                include_io_index,
            )

    async def get_asset_flows_within_tx(
        self,
        network: str,
        tx_hash: str,
        include_token_txs: bool = True,
        include_internal_txs: bool = True,
        include_zero_value: bool = True,
        include_base_transaction: bool = True,
        include_io: bool = True,
        include_nonstandard_io: bool = True,
        include_io_index: bool = True,
        asset: Optional[str] = None,
        page: Optional[int] = None,
        page_size: Optional[int] = None,
    ) -> Txs:
        tx = await self.db.get_tx(network, tx_hash)
        tokenConfig = self.db.get_token_configuration(network)

        results_list = []
        if is_eth_like(network):
            # The rates lookup, the traces scan (or, when internal txs are
            # excluded, the plain tx fetch that takes its place) and the
            # token-log scan are mutually independent - none of them consumes
            # another's result - so run them concurrently instead of one
            # after another.
            coros = [self.rates_service.get_rates(network, tx["block_id"])]
            if include_internal_txs:
                coros.append(self.db.fetch_transaction_traces(network, tx))
            else:
                coros.append(self.get_tx(network, tx_hash, trace_account_chains=True))
            if include_token_txs:
                coros.append(self.db.list_token_txs(network, tx_hash, tx=tx))

            gathered = await asyncio.gather(*coros)
            rates = gathered[0]
            traces_or_tx = gathered[1]
            tokens = gathered[2] if include_token_txs else None

            if include_internal_txs:
                traces = traces_or_tx
                traces_converted = await asyncio.gather(
                    *[
                        _raw_trace_to_std_tx(
                            network,
                            result,
                            tx["block_timestamp"],
                            rates,
                            tokenConfig,
                            trace_index=result["trace_index"],
                            is_first_trace=(i == 0),
                        )
                        for i, result in enumerate(traces)
                    ]
                )

                results_list.extend(traces_converted)
            else:
                results_list.append(traces_or_tx)

            if include_token_txs:
                tokens_converted = await asyncio.gather(
                    *[
                        std_tx_from_row(network, result, rates.rates, tokenConfig)
                        for result in tokens
                    ]
                )

                results_list.extend(tokens_converted)

            if not include_zero_value:
                results_list = [x for x in results_list if x.value.value != 0]

            if not include_base_transaction:
                results_list = [x for x in results_list if x.is_external is not True]

        else:
            rates = await self.rates_service.get_rates(network, tx["block_id"])
            results_list.append(
                await std_tx_from_row(
                    network,
                    tx,
                    rates,
                    tokenConfig,
                    include_io=include_io,
                    include_nonstandard_io=include_nonstandard_io,
                    include_io_index=include_io_index,
                )
            )

        requested_assets = parse_asset_list(asset)
        if requested_assets is not None:
            results_list = [
                x
                for x in results_list
                if x.currency.strip().upper() in requested_assets
            ]

        next_page = None
        if page is not None and page_size is not None:
            page = page - 1
            start = page * page_size
            end = start + page_size
            if end < len(results_list):
                next_page = page + 2
            results_list = results_list[start:end]

        return Txs(txs=results_list, next_page=next_page)

    async def get_tx_io(
        self,
        currency: str,
        tx_hash: str,
        io: str,
        include_nonstandard_io: bool = False,
        include_io_index: bool = False,
    ) -> Optional[List[TxValue]]:
        if is_eth_like(currency):
            raise NotFoundException("get_tx_io not implemented for ETH")

        if io not in {"inputs", "outputs"}:
            raise BadUserInputException(
                "Invalid io value. Expected one of: inputs, outputs"
            )

        result = await self.get_tx(
            currency,
            tx_hash,
            include_io=True,
            include_nonstandard_io=include_nonstandard_io,
            include_io_index=include_io_index,
        )
        return getattr(result, io)

    async def list_token_txs(
        self, currency: str, tx_hash: str, token_tx_id: Optional[int] = None
    ) -> List[TxAccount]:
        results = await self.db.list_token_txs(currency, tx_hash, log_index=token_tx_id)
        if not results:
            return []

        # Fetch rates once per unique block height instead of per result
        unique_heights = {r["block_id"] for r in results}
        rates_by_height = {}
        for height, rates in zip(
            unique_heights,
            await asyncio.gather(
                *[self.rates_service.get_rates(currency, h) for h in unique_heights]
            ),
        ):
            rates_by_height[height] = rates

        token_config = self.db.get_token_configuration(currency)

        # Resolve fetched per-block rates for unpegged tokens so their fiat
        # value is priced; missing rate -> None -> zero fiat fallback.
        def _is_unpegged(ticker):
            if not token_config:
                return False
            cfg = token_config.get(ticker) or token_config.get(ticker.upper())
            if cfg is None:
                return False
            peg = cfg["peg_currency"]
            return peg is None or (isinstance(peg, str) and peg.strip() == "")

        rate_pairs = list(
            {
                (r["currency"], r["block_id"])
                for r in results
                if _is_unpegged(r.get("currency"))
            }
        )
        if rate_pairs:
            resolved = await asyncio.gather(
                *[self.db.get_token_rate(currency, a, b) for a, b in rate_pairs]
            )
            token_rate_map = dict(zip(rate_pairs, resolved))
            for r in results:
                r["token_rate"] = token_rate_map.get((r["currency"], r["block_id"]))

        txs = list(
            await asyncio.gather(
                *[
                    std_tx_from_row(
                        currency,
                        result,
                        rates_by_height[result["block_id"]].rates,
                        token_config,
                    )
                    for result in results
                ]
            )
        )

        return txs

    async def get_spent_in_txs(
        self, currency: str, tx_hash: str, io_index: Optional[int]
    ) -> List[TxRef]:
        results = await self.db.get_spent_in_txs(currency, tx_hash, io_index=io_index)

        return [
            TxRef(
                input_index=t["spending_input_index"],
                output_index=t["spent_output_index"],
                tx_hash=t["spending_tx_hash"].hex(),
            )
            for t in results.current_rows
        ]

    async def get_spending_txs(
        self, currency: str, tx_hash: str, io_index: Optional[int]
    ) -> List[TxRef]:
        results = await self.db.get_spending_txs(currency, tx_hash, io_index=io_index)

        return [
            TxRef(
                input_index=t["spending_input_index"],
                output_index=t["spent_output_index"],
                tx_hash=t["spent_tx_hash"].hex(),
            )
            for t in results.current_rows
        ]

    async def list_matching_txs(self, currency: str, expression: str) -> List[str]:
        results = await self.db.list_matching_txs(currency, expression)

        leading_zeros = 0
        pos = 0
        while pos < len(expression) and expression[pos] == "0":
            pos += 1
            leading_zeros += 1

        txs = [
            "0" * leading_zeros
            + str(hex(int.from_bytes(row["tx_hash"], byteorder="big")))[2:]
            for row in results
        ]
        return [tx for tx in txs if tx.startswith(expression)]

    async def _get_trace_txs(
        self,
        currency: str,
        tx: Dict[str, Any],
        trace_index: Optional[int],
        get_first_trace: bool = False,
    ) -> Optional[Union[TxAccount, TxUtxo]]:
        result = await self.db.fetch_transaction_trace(
            currency, tx, trace_index, get_first_trace=get_first_trace
        )

        if result and result["tx_hash"] == tx["tx_hash"]:
            tokenConfig = self.db.get_token_configuration(currency)
            rates = await self.rates_service.get_rates(currency, tx["block_id"])
            return await _raw_trace_to_std_tx(
                currency,
                result,
                tx["block_timestamp"],
                rates,
                tokenConfig,
                trace_index,
                get_first_trace,
            )
        else:
            return None

    def _conversion_from_external_swap(
        self, network: str, swap: ExternalSwap
    ) -> ExternalConversion:
        token_config = self.db.get_token_configuration(network)

        # The detector reports hex addresses; on trx the API shows the
        # base58 form (T...) as all its other endpoints do. "native" stays.
        def user_format(address: str) -> str:
            return address_to_user_format(network, address)

        return ExternalConversion(
            conversion_type="dex_swap",
            from_address=user_format(swap.fromAddress),
            to_address=user_format(swap.toAddress),
            from_asset=user_format(swap.fromAsset),
            to_asset=user_format(swap.toAsset),
            from_amount=hex(swap.fromAmount),
            to_amount=hex(swap.toAmount),
            from_asset_transfer=swap.fromPayment,
            to_asset_transfer=swap.toPayment,
            from_network=network,
            to_network=network,
            from_is_supported_asset=is_supported_asset(swap.fromAsset, token_config),
            to_is_supported_asset=is_supported_asset(swap.toAsset, token_config),
        )

    def _conversion_from_bridge(self, bridge: Bridge) -> ExternalConversion:
        nnf_marker = "network not found"
        try:
            token_config_from = self.db.get_token_configuration(bridge.fromNetwork)
        except NetworkNotFoundException:
            token_config_from = nnf_marker
        try:
            token_config_to = self.db.get_token_configuration(bridge.toNetwork)
        except NetworkNotFoundException:
            token_config_to = nnf_marker

        # If a network has no token config, mark assets on that side as unsupported.
        from_is_supported_asset = (
            token_config_from != nnf_marker
            and is_supported_asset(bridge.fromAsset, token_config_from)
        )
        to_is_supported_asset = token_config_to != nnf_marker and is_supported_asset(
            bridge.toAsset, token_config_to
        )

        return ExternalConversion(
            conversion_type="bridge",
            from_address=bridge.fromAddress,
            to_address=bridge.toAddress,
            from_asset=bridge.fromAsset,
            to_asset=bridge.toAsset,
            from_amount=hex(bridge.fromAmount),
            to_amount=hex(bridge.toAmount),
            from_asset_transfer=bridge.fromPayment,
            to_asset_transfer=bridge.toPayment,
            from_network=bridge.fromNetwork,
            to_network=bridge.toNetwork,
            from_is_supported_asset=from_is_supported_asset,
            to_is_supported_asset=to_is_supported_asset,
            protocol=bridge.protocol,
            protocol_app=bridge.protocolApp,
            transfer_id=bridge.transferId,
        )

    async def get_conversions(
        self,
        currency: str,
        identifier: str,
        included_bridges: Tuple[str, ...] = (),
        cow_protocol_swaps: bool = True,
    ) -> TxConversions:
        """Extract swap/bridge information from a single transaction hash.

        Both the conversions and the half bridges are filtered to the
        identifier's sub-tx suffix."""
        # UTXO networks are supported for THORChain bridging (via OP_RETURN memo)
        supports_conversion_extraction = is_eth_like(currency) or (
            currency.lower() in UTXO_NETWORKS and "thorchain" in included_bridges
        )
        if not supports_conversion_extraction:
            # currently we only support swap/bridge extraction for EVM-like networks and UTXO
            # networks with thorchain bridging, so if it's not that, return empty list (instead of raising)
            # since this is an optional endpoint and we don't want to break anything by raising errors for unsupported networks
            return TxConversions()
            # raise BadUserInputException(
            #     f"Swap extraction is only supported for EVM-like networks, not {currency}"
            # )

        tx_obj = SubTransactionIdentifier.from_string(identifier)
        tx_hash = tx_obj.tx_hash

        # Get tx to get block_id
        # Note: get_tx_by_hash expects bytes for ETH-like, string for UTXO
        try:
            if is_eth_like(currency):
                tx_hash_param = hex_to_bytes(tx_hash)
            else:
                tx_hash_param = tx_hash  # UTXO expects string
            tx = await self.db.get_tx_by_hash(currency, tx_hash_param)
        except ValueError:
            raise BadUserInputException(
                f"{tx_hash} does not look like a valid transaction hash"
            )

        if not tx:
            raise TransactionNotFoundException(currency, tx_hash)

        detected = await get_conversions_from_db(
            currency,
            self.db,
            tx,
            included_bridges=included_bridges,
            cow_protocol_swaps=cow_protocol_swaps,
        )
        conversions_gslib = detected.conversions

        # A sub-tx identifier pointing to the root trace of the tx (trace_address == "")
        # is semantically equivalent to the whole tx, so treat it as such. On
        # trx every trace is an internal tx: the tx has no trace of its own
        # (and its trace rows no trace_address).
        is_root_trace = False
        if (
            tx_obj.tx_type is SubTransactionType.InternalTx
            and currency.lower() == "eth"
        ):
            raw_traces = await self.db.fetch_transaction_traces(currency, tx)
            for t in raw_traces:
                if t.get("trace_index") == tx_obj.sub_index:
                    trace_address = t.get("trace_address")
                    if trace_address is None or trace_address == "":
                        is_root_trace = True
                    break

        # if it is a raw tx hash without a subtx, dont filter, otherwise
        # filter the conversions to the ones that have either fromPayment or toPayment as identifier
        whole_tx = tx_obj.tx_type is SubTransactionType.ExternalTx or is_root_trace
        sub_tx = strip_0x(tx_obj.to_string()).lower()

        def wanted(c: Union[ExternalSwap, Bridge]) -> bool:
            return (
                whole_tx
                or strip_0x(c.fromPayment.lower()) == sub_tx
                or strip_0x(c.toPayment.lower()) == sub_tx
            )

        conversions = []

        for conversion in filter(wanted, conversions_gslib):
            if isinstance(conversion, ExternalSwap):
                conversions.append(
                    self._conversion_from_external_swap(currency, conversion)
                )
            elif isinstance(conversion, Bridge):
                conversions.append(self._conversion_from_bridge(conversion))
            else:
                raise ValueError(f"Unknown conversion type: {type(conversion)}")

        half_bridges = tuple(
            self._conversion_from_bridge(bridge)
            for bridge in filter(wanted, detected.half_bridges)
        )
        return TxConversions(
            tuple(conversions),
            half_bridges,
            whole_tx=whole_tx,
            possible_fills=detected.possible_fills,
            swap_transfers=frozenset(
                strip_0x(payment).lower()
                for swap in conversions_gslib
                if isinstance(swap, ExternalSwap)
                for payment in (swap.fromPayment, swap.toPayment)
            ),
        )
