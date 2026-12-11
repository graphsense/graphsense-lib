import logging
from collections import Counter
from typing import Awaitable, Callable, Optional, Sequence

from graphsenselib.db.asynchronous.services.models import (
    ExternalConversion as ServiceExternalConversion,
)
from graphsenselib.defi.bridging.delegated import (
    PENDING,
    UNKNOWN,
    PairingUnanswered,
)
from graphsenselib.utils.transactions import (
    SubTransactionIdentifier,
    SubTransactionType,
)
from graphsenselib.web.middleware.external_backends import (
    log_safely,
    logfmt,
    logfmt_value,
)
from graphsenselib.web.models import ExternalConversion
from graphsenselib.web.service import parse_page_int_optional
from graphsenselib.web.translators import (
    bridge_names,
    pydantic_to_openapi,
    to_api_external_conversion,
    to_api_tx,
    to_api_tx_account,
    to_api_tx_ref,
    to_api_tx_value,
)

# what a half or partial bridge names in place of a transfer (delegated.py)
_PLACEHOLDERS = frozenset({PENDING, UNKNOWN})

# The bridge merge is the gs-rest half of the external backends middleware's
# rule 6, and its line is read next to that middleware's bridge_pairing line
# (same request, same Loki query), so it goes through that module's logger:
# the one web/app.py:setup_logging gives the configured level, the request
# id filter and the Slack handler. A logger of this module's own name would
# keep the root's WARNING and drop the line.
_merge_logger = logging.getLogger("graphsenselib.web.middleware.external_backends")


async def get_tx(
    ctx,
    currency,
    tx_hash,
    token_tx_id=None,
    include_io=False,
    include_nonstandard_io=False,
    include_io_index=False,
    include_heuristics=[],
):
    result = await ctx.services.txs_service.get_tx(
        currency,
        tx_hash,
        token_tx_id,
        include_io,
        include_nonstandard_io,
        include_io_index,
        include_heuristics,
        tagstore_groups=ctx.tagstore_groups,
    )
    return to_api_tx(result)


async def get_tx_io(
    ctx, currency, tx_hash, io, include_nonstandard_io, include_io_index
):
    result = await ctx.services.txs_service.get_tx_io(
        currency, tx_hash, io, include_nonstandard_io, include_io_index
    )
    return [to_api_tx_value(tx_value) for tx_value in result or []]


async def list_token_txs(ctx, currency, tx_hash, token_tx_id=None):
    results = await ctx.services.txs_service.list_token_txs(
        currency, tx_hash, token_tx_id
    )
    return [to_api_tx_account(tx) for tx in results]


async def get_spent_in_txs(ctx, currency: str, tx_hash: str, io_index: Optional[int]):
    results = await ctx.services.txs_service.get_spent_in_txs(
        currency, tx_hash, io_index
    )
    return [to_api_tx_ref(tx_ref) for tx_ref in results]


async def get_spending_txs(ctx, currency: str, tx_hash: str, io_index: Optional[int]):
    results = await ctx.services.txs_service.get_spending_txs(
        currency, tx_hash, io_index
    )
    return [to_api_tx_ref(tx_ref) for tx_ref in results]


async def list_matching_txs(ctx, currency, expression):
    return await ctx.services.txs_service.list_matching_txs(currency, expression)


async def get_tx_conversions(
    ctx,
    currency,
    tx_hash,
    pair_bridges: Optional[
        Callable[..., Awaitable[Sequence[ServiceExternalConversion]]]
    ] = None,
):
    """The tx's conversions as API rows. The bridges graphsense-lib finds only
    half of (defi/bridging/delegated.py) are half rows, unless pair_bridges
    (the external backends middleware's rule 6) pairs them. A paired row
    replaces the one half row whose known leg it names (same transfer and
    network on that side, or a bare tx with matching asset and amount);
    a half no row names stays, a row naming no half
    was not asked for and is dropped, and an ambiguous match keeps the half.
    A paired row also drops a local row naming one of its legs in the same
    role (it is that bridge); a swap whose payout the bridge carries on, or
    that spends the bridge's payout, stays.
    A half of the backend leaves our half in place; ours takes its
    partial_reason (it could not pair the leg for now), where ours has
    none its transfer id, and the other chain's name where ours is unknown.
    A backend that did not answer at all (PairingUnanswered) leaves every
    half in place with the reason it failed for.
    So with several bridges in a tx, one bridge's pairing never hides
    another's half. A root-trace request (<hash>_I<n> that is the whole tx)
    asks the backend for the bare hash.

    A tx that may be a fill no log tells (result.possible_fills, a Relay
    fill) has no half: the backend is asked as well, and its row of that
    bridge paying on this network in this tx is the answer's row as it is, a
    pair or the backend's own half. No such row (a refund, any other payment
    of that shape) or no answer: no bridge row."""
    result = await ctx.services.txs_service.get_conversions(
        currency,
        tx_hash,
        included_bridges=ctx.config.included_bridges,
        cow_protocol_swaps=ctx.config.cow_protocol_swaps,
    )
    rows = [to_api_external_conversion(conv) for conv in result.conversions]
    halves = [to_api_external_conversion(conv) for conv in result.half_bridges]
    candidates = []
    unanswered = None  # why the backend's pairing gave no answer, if it gave none
    identifier = SubTransactionIdentifier.from_string(tx_hash)
    if (halves or result.possible_fills) and pair_bridges is not None:
        try:
            if result.whole_tx and identifier.tx_type is SubTransactionType.InternalTx:
                bridges = await pair_bridges(tx_identifier=identifier.tx_hash)
            else:
                bridges = await pair_bridges()
        except PairingUnanswered as exc:
            bridges, unanswered = [], exc.reason
        # the backend's names as the API can state them (bridge_names)
        candidates = [
            ExternalConversion(
                **{
                    **r.model_dump(),
                    **bridge_names(r.protocol, r.protocol_app, r.transfer_id),
                }
            )
            for r in bridges
        ]
    answered = candidates
    # the backend's own halves complete nothing: they say why ours is not final,
    # or name a transfer id ours cannot know
    unpaired = [row for row in candidates if _is_half(row)]
    candidates = [row for row in candidates if not _is_half(row)]

    matches = [
        [i for i, half in enumerate(halves) if _matches_half(row, half)]
        for row in candidates
    ]
    counts = Counter(i for indices in matches for i in indices)
    accepted = [
        (row, indices[0])
        for row, indices in zip(candidates, matches)
        if len(indices) == 1 and counts[indices[0]] == 1
    ]
    paired = [row for row, _ in accepted]
    replaced = {i for _, i in accepted}
    # Only accepted pairs may remove local conversions, and only those naming
    # a pair's leg in the same role: a row paying what the bridge pays, or
    # receiving what it pays out, is that bridge. A swap whose payout the
    # bridge carries on, or that spends the bridge's payout, is one of its own.
    paid = {_named_transfer(row.from_asset_transfer) for row in paired} - {None}
    received = {_named_transfer(row.to_asset_transfer) for row in paired} - {None}
    local = [
        row
        for row in rows
        if _named_transfer(row.from_asset_transfer) not in paid
        and _named_transfer(row.to_asset_transfer) not in received
    ]
    kept = [
        _with_reason(half, unpaired)
        for i, half in enumerate(halves)
        if i not in replaced
    ]
    if unanswered:
        kept = [half.model_copy(update={"partial_reason": unanswered}) for half in kept]
    if halves:
        _log_merge(
            tx_hash,
            halves=len(halves),
            paired_rows=len(candidates),
            accepted=len(accepted),
            no_match=sum(1 for indices in matches if not indices),
            local_dropped=len(rows) - len(local),
            kept_halves=len(kept),
        )
    fills = [
        row
        for row in answered
        if not any(row is pair for pair in paired)
        and _is_fill_here(row, result, currency, identifier)
    ]
    return _routes_beside_swaps(local + kept + paired + fills, result.swap_transfers)


def _routes_beside_swaps(
    rows: list[ExternalConversion], named: frozenset[str]
) -> list[ExternalConversion]:
    """`rows` with each bridge row's routes cut where a swap of the tx names
    one of their transfers, as the backend cuts its own (D-41): `from_route`
    keeps what comes after the last such transfer, `to_route` what comes
    before the first. The swaps are ours and the routes the backend's, so the
    backend could not cut them against each other. `named` holds every swap
    of the tx, so a request for one leg gets the route the tx gets."""
    if not named:
        return rows
    return [
        _cut_routes(row, named) if row.conversion_type == "bridge_tx" else row
        for row in rows
    ]


def _cut_routes(row: ExternalConversion, named: frozenset[str]) -> ExternalConversion:
    source = row.from_route or []
    after = max(
        (i + 1 for i, hop in enumerate(source) if hop.lower() in named), default=0
    )
    onward = row.to_route or []
    before = next(
        (i for i, hop in enumerate(onward) if hop.lower() in named), len(onward)
    )
    return row.model_copy(
        update={
            "from_route": source[after:] or None,
            "to_route": onward[:before] or None,
        }
    )


def _is_fill_here(row: ExternalConversion, result, currency: str, identifier) -> bool:
    """`row` is the fill the tx may be (result.possible_fills): that bridge's
    row paying on this network in this tx, and for a sub-tx request with the
    leg asked for."""
    paid = row.to_asset_transfer.lower().removeprefix("0x")
    tx = identifier.tx_hash.lower().removeprefix("0x")
    return (
        row.protocol in result.possible_fills
        and row.to_network == currency
        and paid.partition("_")[0] == tx
        and (
            result.whole_tx or paid == identifier.to_string().lower().removeprefix("0x")
        )
    )


def _log_merge(
    tx_hash: str,
    *,
    halves: int,
    paired_rows: int,
    accepted: int,
    no_match: int,
    local_dropped: int,
    kept_halves: int,
) -> None:
    """One INFO ``event=bridge_merge`` line per conversions request with
    half bridges, logfmt tail (LogQL ``| logfmt``): how many halves there
    were, how many rows the pairing answered, how many replaced a half, how
    many named no half or an ambiguous one (several rows for one half, or
    one row for several), how many local rows an accepted pair removed, and
    how many halves stayed. A diagnostic: a failure in it is contained
    (log_safely) and never changes the answer; the tx is written escaped
    (logfmt_value), since the local lookup ignores whitespace in a hash and
    a control character in the path can get this far."""

    def emit() -> None:
        ambiguous = paired_rows - accepted - no_match
        _merge_logger.info(
            "bridge merge of %s: %d of %d paired rows accepted, %d of %d halves kept"
            " | %s",
            logfmt_value(tx_hash),
            accepted,
            paired_rows,
            kept_halves,
            halves,
            logfmt(
                {
                    "event": "bridge_merge",
                    "tx": tx_hash,
                    "halves": halves,
                    "paired_rows": paired_rows,
                    "accepted": accepted,
                    "ambiguous": ambiguous,
                    "no_match": no_match,
                    "local_dropped": local_dropped,
                    "kept_halves": kept_halves,
                }
            ),
        )

    log_safely("bridge_merge", emit)


def _is_half(row: ExternalConversion) -> bool:
    return any(
        transfer.lower() in _PLACEHOLDERS
        for transfer in (row.from_asset_transfer, row.to_asset_transfer)
    )


def _with_reason(
    half: ExternalConversion, unpaired: Sequence[ExternalConversion]
) -> ExternalConversion:
    """`half`, with what the backend's half of the same leg adds to it: its
    partial_reason, its transfer id where ours has none (Circle assigns a
    CCTP V2 burn's nonce off chain, so only the backend can name it), its
    from_route/to_route (ours never has them: we never compute them), and the
    other chain's name where ours says "unknown" (the backend names chains
    neither of us serves: solana, linea)."""
    for row in unpaired:
        if _names_leg(row, half):
            return half.model_copy(
                update={
                    "partial_reason": row.partial_reason,
                    "transfer_id": half.transfer_id or row.transfer_id,
                    "from_route": row.from_route,
                    "to_route": row.to_route,
                    **{
                        f"{side}_network": getattr(row, f"{side}_network")
                        for side in ("from", "to")
                        if getattr(half, f"{side}_network") == "unknown"
                    },
                }
            )
    return half


def _matches_half(row: ExternalConversion, half: ExternalConversion) -> bool:
    # a half row completes no half
    return not _is_half(row) and _names_leg(row, half)


def _names_leg(row: ExternalConversion, half: ExternalConversion) -> bool:
    """`row` has the known leg of `half` on the same side. Two rows that both
    name a transfer id are of one transfer only when the ids agree."""
    if half.transfer_id and row.transfer_id and half.transfer_id != row.transfer_id:
        return False
    for side in ("from", "to"):
        transfer = getattr(half, f"{side}_asset_transfer").lower().removeprefix("0x")
        if transfer in _PLACEHOLDERS or getattr(half, f"{side}_network") != getattr(
            row, f"{side}_network"
        ):
            continue
        paired_transfer = (
            getattr(row, f"{side}_asset_transfer").lower().removeprefix("0x")
        )
        if "_" in transfer:
            if transfer == paired_transfer:
                return True
        # A bare leg has no unique Transfer (a relayer tx can fill four native
        # deposits): its asset and amount must agree as well.
        elif (
            transfer == paired_transfer.partition("_")[0]
            and getattr(half, f"{side}_asset") == getattr(row, f"{side}_asset")
            and getattr(half, f"{side}_amount") == getattr(row, f"{side}_amount")
        ):
            return True
    return False


def _named_transfer(transfer: str) -> Optional[str]:
    """The asset transfer a row names (its from_ or to_asset_transfer), in
    lower case and without 0x; None for the placeholders of a half or partial
    bridge ("pending", "unknown"), which name no transfer."""
    transfer = transfer.lower().removeprefix("0x")
    return None if transfer in _PLACEHOLDERS else transfer


async def list_tx_flows(
    ctx,
    currency: str,
    tx_hash: str,
    strip_zero_value_txs: bool,
    only_token_txs: bool,
    token_currency: Optional[str],
    page: Optional[int],
    pagesize: Optional[int],
):
    page = parse_page_int_optional(page)

    if page is None and pagesize is not None:
        page = 1

    include_token_txs = True
    include_internal_txs = True
    include_base_tx = True

    if only_token_txs:
        include_internal_txs = False
        include_base_tx = False

    result = await ctx.services.txs_service.get_asset_flows_within_tx(
        currency,
        tx_hash,
        include_zero_value=not strip_zero_value_txs,
        include_token_txs=include_token_txs,
        include_internal_txs=include_internal_txs,
        include_base_transaction=include_base_tx,
        asset=token_currency,
        page=page,
        page_size=pagesize,
    )

    return pydantic_to_openapi(result)
