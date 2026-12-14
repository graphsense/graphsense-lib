from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from graphsenselib.db.asynchronous.services.heuristics import (
    AddressOutput,
    CoinJoinHeuristics,
    DirectChangeHeuristic,
    JoinMarketHeuristic,
    MultiInputChangeDetails,
    MultiInputChangeHeuristic,
    OneTimeChangeDetails,
    OneTimeChangeHeuristic,
    WasabiHeuristic,
    WhirlpoolCoinJoinHeuristic,
)
from graphsenselib.db.asynchronous.services.heuristics_service import (
    _build_change_consensus_map,
    _build_coinjoin_consensus,
    _direct_change_heuristic,
    _multi_input_change_heuristic,
    _one_time_change_heuristic,
    calculate_heuristics,
)
from graphsenselib.db.asynchronous.services.models import (
    ExternalConversion,
    TxAccount,
    Values,
)
from graphsenselib.db.asynchronous.services.txs_service import (
    TxConversions,
    TxsService,
)
from graphsenselib.defi import ExternalSwap
from graphsenselib.defi.conversions import DetectedConversions
from tests.defi.test_delegated_bridges import FIXTURE, db_rows, without_cctp_events


def summary_get(summary: dict, address: str) -> bool:
    """Look up summary value by address string."""
    for k, v in summary.items():
        if k.address == address:
            return v
    raise KeyError(address)


def addr_in(lst: list, address: str) -> bool:
    """Check if address string appears in a list of AddressOutput."""
    return any(item.address == address for item in lst)


CURRENCY = "btc"
TX_HASH = b"\xab\x12"
BLOCK_ID = 100


def make_input(value, address_type="p2pkh", address=None):
    inp = MagicMock()
    inp.value = value
    inp.address_type = address_type
    inp.address = [address] if address is not None else []
    return inp


def make_output(address, value, address_type="p2pkh"):
    out = MagicMock()
    out.address = [address] if address is not None else []
    out.value = value
    out.address_type = address_type
    out.script_hex = None
    return out


def make_address_record(no_incoming=1, no_outgoing=0, first_tx_height=BLOCK_ID):
    first_tx = MagicMock()
    first_tx.height = first_tx_height
    return {
        "no_incoming_txs": no_incoming,
        "no_outgoing_txs": no_outgoing,
        "first_tx": first_tx,
    }


def make_addr_cache(address_data: dict) -> dict:
    """Build an addr_cache dict from address records.

    address_data: {address: {"no_incoming_txs": int, "no_outgoing_txs": int, "first_tx": obj}}
    Use make_address_record() to build entries.
    """
    return dict(address_data)


def make_addr_cache_with_cluster(cluster_map: dict) -> dict:
    """Build an addr_cache dict with cluster_id entries.

    cluster_map: {address: cluster_id} — missing keys won't be in the cache.
    """
    return {addr: {"cluster_id": cid} for addr, cid in cluster_map.items()}


def make_mock_db(address_data: dict):
    """Returns a mock db with get_addresses_light that returns address_data as-is."""
    db = MagicMock()
    db.get_addresses_light = AsyncMock(return_value=dict(address_data))
    return db


def make_tx(inputs, outputs, coinbase=False, block_id=BLOCK_ID):
    return {
        "coinbase": coinbase,
        "tx_hash": TX_HASH,
        "block_id": block_id,
        "inputs": inputs,
        "outputs": outputs,
    }


# patch cannonicalize_address to identity so tests don't need valid BTC addresses
patcher = patch(
    "graphsenselib.db.asynchronous.services.heuristics_service.cannonicalize_address",
    side_effect=lambda currency, addr: addr,
)


@pytest.fixture(autouse=True)
def patch_canonicalize():
    with patcher:
        yield


class TestOneTimeChangeHeuristic:
    async def test_coinbase_returns_all_false(self):
        """Coinbase transactions have no real inputs, heuristic does not apply."""
        tx = make_tx(inputs=[], outputs=[make_output("addr_A", 5000000)], coinbase=True)
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache({}))
        assert result.summary == []
        assert all(
            v == []
            for v in [
                result.details.same_script_type,
                result.details.not_nicely_divisible,
                result.details.output_less_than_input,
                result.details.not_reused,
            ]
        )

    async def test_too_few_outputs_returns_all_false(self):
        tx = make_tx(
            inputs=[make_input(50000)],
            outputs=[make_output("addr_A", 49000)],
        )
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache({}))
        assert result.summary == []
        assert all(
            v == []
            for v in [
                result.details.same_script_type,
                result.details.not_nicely_divisible,
                result.details.output_less_than_input,
                result.details.not_reused,
            ]
        )

    async def test_too_many_outputs_returns_all_false(self):
        tx = make_tx(
            inputs=[make_input(50000)],
            outputs=[make_output(f"addr_{i}", 1000) for i in range(11)],
        )
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache({}))
        assert result.summary == []
        assert all(
            v == []
            for v in [
                result.details.same_script_type,
                result.details.not_nicely_divisible,
                result.details.output_less_than_input,
                result.details.not_reused,
            ]
        )

    async def test_exactly_two_outputs_runs_heuristic(self):
        tx = make_tx(
            inputs=[make_input(50000)],
            outputs=[make_output("addr_A", 49000), make_output("addr_B", 999)],
        )
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache({}))
        assert result.summary is not None

    async def test_exactly_ten_outputs_runs_heuristic(self):
        tx = make_tx(
            inputs=[make_input(50000)],
            outputs=[make_output(f"addr_{i}", 1000) for i in range(10)],
        )
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache({}))
        assert result.summary is not None

    async def test_clear_change_address(self):
        """addr_change meets all 3 conditions and has not been reused — True.
        addr_payment fails all 3 conditions — never a candidate — False."""
        tx = make_tx(
            inputs=[make_input(50000, address_type="p2pkh")],
            outputs=[
                make_output("addr_payment", 49000, address_type="p2sh"),
                make_output("addr_change", 999, address_type="p2pkh"),
            ],
        )
        address_data = {
            "addr_change": make_address_record(
                no_incoming=1, no_outgoing=0, first_tx_height=BLOCK_ID
            )
        }
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache(address_data))
        assert addr_in(result.summary, "addr_change")
        assert not addr_in(result.summary, "addr_payment")

    async def test_meets_only_some_conditions_not_candidate(self):
        """addr_partial meets same_script and out_less_than_in but value is divisible by 1000
        → not in intersection → False, get_address is never called."""
        tx = make_tx(
            inputs=[make_input(50000, address_type="p2pkh")],
            outputs=[
                make_output("addr_partial", 49000, address_type="p2pkh"),
                make_output("addr_other", 49001, address_type="p2sh"),
            ],
        )
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache({}))
        assert not addr_in(result.summary, "addr_partial")

    async def test_past_use_disqualified(self):
        """Address that meets all 3 conditions but first_tx is before the current block."""
        tx = make_tx(
            inputs=[make_input(50000, address_type="p2pkh")],
            outputs=[
                make_output("addr_payment", 49000, address_type="p2pkh"),
                make_output("addr_change", 999, address_type="p2pkh"),
            ],
        )
        address_data = {
            "addr_change": make_address_record(first_tx_height=BLOCK_ID - 1)
        }
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache(address_data))
        assert not addr_in(result.details.not_reused, "addr_change")
        assert not addr_in(result.summary, "addr_change")

    async def test_one_future_outgoing_still_valid(self):
        """One outgoing tx is allowed — the change being spent once after receiving."""
        tx = make_tx(
            inputs=[make_input(50000, address_type="p2pkh")],
            outputs=[
                make_output("addr_payment", 49000, address_type="p2sh"),
                make_output("addr_change", 999, address_type="p2pkh"),
            ],
        )
        address_data = {
            "addr_change": make_address_record(
                no_incoming=1, no_outgoing=1, first_tx_height=BLOCK_ID
            )
        }
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache(address_data))
        assert addr_in(result.summary, "addr_change")

    async def test_two_outgoing_disqualified(self):
        """Two outgoing txs disqualify — change was spent more than once."""
        tx = make_tx(
            inputs=[make_input(50000, address_type="p2pkh")],
            outputs=[
                make_output("addr_payment", 49000, address_type="p2sh"),
                make_output("addr_change", 999, address_type="p2pkh"),
            ],
        )
        address_data = {
            "addr_change": make_address_record(
                no_incoming=1, no_outgoing=2, first_tx_height=BLOCK_ID
            )
        }
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache(address_data))
        assert not addr_in(result.details.not_reused, "addr_change")
        assert not addr_in(result.summary, "addr_change")

    async def test_two_incoming_disqualified(self):
        """Two incoming txs disqualify — address received funds more than once."""
        tx = make_tx(
            inputs=[make_input(50000, address_type="p2pkh")],
            outputs=[
                make_output("addr_payment", 49000, address_type="p2sh"),
                make_output("addr_change", 999, address_type="p2pkh"),
            ],
        )
        address_data = {
            "addr_change": make_address_record(
                no_incoming=2, no_outgoing=0, first_tx_height=BLOCK_ID
            )
        }
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache(address_data))
        assert not addr_in(result.details.not_reused, "addr_change")
        assert not addr_in(result.summary, "addr_change")

    async def test_mixed_input_script_types_no_candidates(self):
        """Mixed input script types → same_script condition is empty → summary all False."""
        tx = make_tx(
            inputs=[
                make_input(30000, address_type="p2pkh"),
                make_input(20000, address_type="p2wpkh"),
            ],
            outputs=[
                make_output("addr_A", 49000, address_type="p2pkh"),
                make_output("addr_B", 999, address_type="p2wpkh"),
            ],
        )
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache({}))
        assert result.details.same_script_type == []
        assert result.summary == []

    async def test_duplicate_output_address_excluded(self):
        """An address appearing multiple times in outputs is never flagged as change."""
        tx = make_tx(
            inputs=[make_input(50000, address_type="p2pkh")],
            outputs=[
                make_output("addr_dup", 999, address_type="p2pkh"),
                make_output("addr_dup", 999, address_type="p2pkh"),
                make_output("addr_payment", 48000, address_type="p2pkh"),
            ],
        )
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache({}))
        assert not addr_in(result.summary, "addr_dup")

    async def test_nonstandard_output_no_address_skipped(self):
        """OP_RETURN outputs (empty address list) must not crash and are excluded from summary."""
        tx = make_tx(
            inputs=[make_input(50000)],
            outputs=[
                make_output(None, 0),
                make_output("addr_A", 49000),
                make_output("addr_B", 999),
            ],
        )
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache({}))
        assert result.summary is not None
        assert all(k.address is not None for k in result.summary)

    async def test_all_outputs_divisible_no_candidates(self):
        """When all output values are multiples of 1000, not_nicely_divisible is empty."""
        tx = make_tx(
            inputs=[make_input(50000)],
            outputs=[
                make_output("addr_A", 49000),
                make_output("addr_B", 1000),
            ],
        )
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache({}))
        assert result.details.not_nicely_divisible == []
        assert result.summary == []

    async def test_two_candidates_both_false(self):
        """Two outputs both meeting all 3 conditions → uniqueness check fires → both False."""
        tx = make_tx(
            inputs=[make_input(50000, address_type="p2pkh")],
            outputs=[
                make_output("addr_A", 999, address_type="p2pkh"),
                make_output("addr_B", 997, address_type="p2pkh"),
            ],
        )
        address_data = {
            "addr_A": make_address_record(),
            "addr_B": make_address_record(),
        }
        result = _one_time_change_heuristic(tx, CURRENCY, make_addr_cache(address_data))
        assert result.summary == []


class TestDirectChangeHeuristic:
    async def test_coinbase_returns_empty(self):
        tx = make_tx(inputs=[], outputs=[make_output("addr_A", 5000)], coinbase=True)
        result = _direct_change_heuristic(tx)
        assert result.summary == []

    async def test_no_overlap_returns_empty(self):
        tx = make_tx(
            inputs=[make_input(50000, address="addr_in")],
            outputs=[make_output("addr_out", 49000)],
        )
        result = _direct_change_heuristic(tx)
        assert result.summary == []

    async def test_address_in_both_input_and_output_flagged(self):
        """addr_A appears in both inputs and outputs → marked as change."""
        tx = make_tx(
            inputs=[make_input(50000, address="addr_A")],
            outputs=[
                make_output("addr_A", 1000),
                make_output("addr_B", 49000),
            ],
        )
        result = _direct_change_heuristic(tx)
        assert addr_in(result.summary, "addr_A")
        assert not addr_in(result.summary, "addr_B")

    async def test_multiple_overlapping_addresses_all_flagged(self):
        tx = make_tx(
            inputs=[
                make_input(30000, address="addr_A"),
                make_input(20000, address="addr_B"),
            ],
            outputs=[
                make_output("addr_A", 1000),
                make_output("addr_B", 1000),
                make_output("addr_C", 48000),
            ],
        )
        result = _direct_change_heuristic(tx)
        assert addr_in(result.summary, "addr_A")
        assert addr_in(result.summary, "addr_B")
        assert not addr_in(result.summary, "addr_C")

    async def test_correct_output_index_recorded(self):
        """addr_A is at output index 1 — the AddressOutput must reflect that."""
        tx = make_tx(
            inputs=[make_input(50000, address="addr_A")],
            outputs=[
                make_output("addr_B", 49000),
                make_output("addr_A", 1000),
            ],
        )
        result = _direct_change_heuristic(tx)
        matching = [k for k in result.summary if k.address == "addr_A"]
        assert len(matching) == 1
        assert matching[0].index == 1


class TestMultiInputChangeHeuristic:
    async def test_coinbase_returns_empty(self):
        tx = make_tx(inputs=[], outputs=[make_output("addr_A", 5000)], coinbase=True)
        result = _multi_input_change_heuristic(
            tx, CURRENCY, make_addr_cache_with_cluster({})
        )
        assert result.summary == []

    async def test_output_without_cluster_not_change(self):
        """Output address has no cluster → not in summary."""
        tx = make_tx(
            inputs=[make_input(50000, address="addr_in")],
            outputs=[make_output("addr_out", 49000)],
        )
        result = _multi_input_change_heuristic(
            tx,
            CURRENCY,
            make_addr_cache_with_cluster({"addr_in": 42}),
        )
        assert not addr_in(result.summary, "addr_out")

    async def test_output_matching_input_cluster_flagged(self):
        """Output and an input share cluster_id=42 → output is change."""
        tx = make_tx(
            inputs=[make_input(50000, address="addr_in")],
            outputs=[make_output("addr_out", 49000)],
        )
        result = _multi_input_change_heuristic(
            tx,
            CURRENCY,
            make_addr_cache_with_cluster({"addr_in": 42, "addr_out": 42}),
        )
        assert addr_in(result.summary, "addr_out")

    async def test_output_different_cluster_not_flagged(self):
        """Output cluster does not match any input cluster → not in summary."""
        tx = make_tx(
            inputs=[make_input(50000, address="addr_in")],
            outputs=[make_output("addr_out", 49000)],
        )
        result = _multi_input_change_heuristic(
            tx,
            CURRENCY,
            make_addr_cache_with_cluster({"addr_in": 42, "addr_out": 99}),
        )
        assert not addr_in(result.summary, "addr_out")

    async def test_evidence_recorded_in_details(self):
        """Matching cluster → details contains evidence with correct input address."""
        tx = make_tx(
            inputs=[make_input(50000, address="addr_in")],
            outputs=[make_output("addr_out", 49000)],
        )
        result = _multi_input_change_heuristic(
            tx,
            CURRENCY,
            make_addr_cache_with_cluster({"addr_in": 42, "addr_out": 42}),
        )
        assert 42 in result.details.cluster
        evidence_list = result.details.cluster[42]
        assert any(e.matching_input_address == "addr_in" for e in evidence_list)


class TestBuildConsensusMap:
    def test_empty_map_returns_empty(self):
        assert _build_change_consensus_map({}) == {}

    def test_same_address_merges_sources_and_max_confidence(self):
        addr_low_conf = AddressOutput(address="addr_A", index=1)
        addr_high_conf = AddressOutput(address="addr_A", index=3)
        one_time_details = OneTimeChangeDetails(
            same_script_type=[],
            not_nicely_divisible=[],
            output_less_than_input=[],
            not_reused=[],
        )
        heuristic_map = {
            "one_time_change": OneTimeChangeHeuristic(
                summary=[addr_low_conf],
                details=one_time_details,
                confidence=50,
            ),
            "direct_change": DirectChangeHeuristic(
                summary=[addr_high_conf],
                confidence=100,
            ),
        }

        consensus_map = _build_change_consensus_map(heuristic_map)

        assert set(consensus_map.keys()) == {"addr_A"}
        entry = consensus_map["addr_A"]
        assert entry.output.index == 3
        assert entry.confidence == 100
        assert entry.sources == ["direct_change", "one_time_change"]

    def test_distinct_addresses_create_independent_entries(self):
        heuristic_map = {
            "direct_change": DirectChangeHeuristic(
                summary=[AddressOutput(address="addr_A", index=0)],
                confidence=100,
            ),
            "multi_input_change": MultiInputChangeHeuristic(
                summary=[AddressOutput(address="addr_B", index=2)],
                details=MultiInputChangeDetails(cluster={}),
                confidence=50,
            ),
        }

        consensus_map = _build_change_consensus_map(heuristic_map)

        assert set(consensus_map.keys()) == {"addr_A", "addr_B"}
        assert consensus_map["addr_A"].sources == ["direct_change"]
        assert consensus_map["addr_B"].sources == ["multi_input_change"]


class TestBuildCoinJoinConsensus:
    def test_sources_sorted_by_confidence_descending(self):
        coinjoin = CoinJoinHeuristics(
            joinmarket=JoinMarketHeuristic(
                detected=True,
                confidence=49,
                n_participants=5,
                pool_denomination=100_000,
            ),
            wasabi=WasabiHeuristic(
                detected=True,
                confidence=80,
                version="2.0",
                n_participants=5,
                denominations=[100_000],
            ),
            whirlpool_coinjoin=WhirlpoolCoinJoinHeuristic(
                detected=True,
                confidence=70,
                pool_denomination_sat=100_000,
                n_remixers=3,
                n_new_entrants=2,
            ),
        )

        consensus = _build_coinjoin_consensus(coinjoin)

        assert consensus is not None
        assert consensus.sources == [
            "wasabi_coinjoin",
            "whirlpool_coinjoin",
            "joinmarket_coinjoin",
        ]
        assert consensus.confidence == 80

    def test_tie_breaker_is_stable_and_deterministic(self):
        coinjoin = CoinJoinHeuristics(
            joinmarket=JoinMarketHeuristic(
                detected=True,
                confidence=70,
                n_participants=5,
                pool_denomination=100_000,
            ),
            wasabi=WasabiHeuristic(
                detected=True,
                confidence=70,
                version="2.0",
                n_participants=5,
                denominations=[100_000],
            ),
        )

        consensus = _build_coinjoin_consensus(coinjoin)

        assert consensus is not None
        assert consensus.sources == ["joinmarket_coinjoin", "wasabi_coinjoin"]


class TestCalculateHeuristics:
    async def test_direct_change_in_consensus(self):
        """Address in both inputs and outputs is flagged as change in consensus."""
        tx = make_tx(
            inputs=[make_input(50000, address="addr_A")],
            outputs=[
                make_output("addr_A", 1000),
                make_output("addr_B", 49000),
            ],
        )
        result = await calculate_heuristics(
            tx, CURRENCY, make_mock_db({}), ["direct_change"]
        )
        consensus = result.change_heuristics.consensus
        assert any(e.output.address == "addr_A" for e in consensus)

    async def test_consensus_sources_tracked(self):
        tx = make_tx(
            inputs=[make_input(50000, address="addr_A")],
            outputs=[
                make_output("addr_A", 1000),
                make_output("addr_B", 49000),
            ],
        )
        result = await calculate_heuristics(
            tx, CURRENCY, make_mock_db({}), ["direct_change"]
        )
        entry = next(
            e
            for e in result.change_heuristics.consensus
            if e.output.address == "addr_A"
        )
        assert "direct_change" in entry.sources

    async def test_consensus_any_wins(self):
        """direct_change flags addr_A; one_time_change does not — still in consensus."""
        tx = make_tx(
            inputs=[make_input(50000, address="addr_A")],
            outputs=[
                make_output("addr_A", 49000),
                make_output("addr_B", 1000),
            ],
        )
        result = await calculate_heuristics(
            tx, CURRENCY, make_mock_db({}), ["direct_change", "one_time_change"]
        )
        assert any(
            e.output.address == "addr_A" for e in result.change_heuristics.consensus
        )

    async def test_consensus_not_change_when_none_flag(self):
        """Address not flagged by any heuristic is absent from consensus."""
        tx = make_tx(
            inputs=[make_input(50000, address="addr_in")],
            outputs=[make_output("addr_out", 49000)],
        )
        result = await calculate_heuristics(
            tx, CURRENCY, make_mock_db({}), ["direct_change"]
        )
        assert not any(
            e.output.address == "addr_out" for e in result.change_heuristics.consensus
        )

    async def test_consensus_confidence_is_max_of_sources(self):
        """When multiple heuristics flag the same address, confidence = max of their confidences."""
        tx = make_tx(
            inputs=[make_input(50000, address="addr_A")],
            outputs=[
                make_output("addr_A", 1000),
                make_output("addr_B", 49000),
            ],
        )
        result = await calculate_heuristics(
            tx, CURRENCY, make_mock_db({}), ["direct_change"]
        )
        entry = next(
            e
            for e in result.change_heuristics.consensus
            if e.output.address == "addr_A"
        )
        # direct_change has confidence=100
        assert entry.confidence == 100

    async def test_all_heuristics_populated_when_requested(self):
        tx = make_tx(
            inputs=[make_input(50000, address="addr_in")],
            outputs=[make_output("addr_out", 49000)],
        )
        result = await calculate_heuristics(
            tx, CURRENCY, make_mock_db({}), ["direct_change", "one_time_change"]
        )
        ch = result.change_heuristics
        assert ch.direct_change is not None
        assert ch.one_time_change is not None
        assert ch.multi_input_change is None


def make_raw_utxo_tx(block_id=BLOCK_ID):
    inp = MagicMock()
    inp.value = 50000
    inp.address_type = "p2pkh"
    inp.address = []
    out_change = MagicMock()
    out_change.address = ["addr_change"]
    out_change.value = 999
    out_change.address_type = "p2pkh"
    out_payment = MagicMock()
    out_payment.address = ["addr_payment"]
    out_payment.value = 49000
    out_payment.address_type = "p2sh"
    return {
        "coinbase": False,
        "tx_hash": TX_HASH,
        "block_id": block_id,
        "timestamp": 123456789,
        "total_input": 50000,
        "total_output": 49999,
        "inputs": [inp],
        "outputs": [out_change, out_payment],
        "type": "external",
    }


def make_rates_service(block_id=BLOCK_ID):
    rates = MagicMock()
    rates.rates = [{"code": "eur", "value": 0.0}, {"code": "usd", "value": 0.0}]
    rs = MagicMock()
    rs.get_rates = AsyncMock(return_value=rates)
    return rs


class TestTxsServiceHeuristicsRouting:
    """Tests that heuristics are computed for UTXO currencies and skipped for ETH-like ones."""

    def make_service(self, currency, raw_tx):
        db = MagicMock()
        db.get_tx = AsyncMock(return_value=raw_tx)
        db.get_token_configuration = MagicMock(return_value=None)
        db.get_address = AsyncMock(return_value=None)
        db.get_addresses_light = AsyncMock(return_value={})
        if currency == "eth":
            trace = dict(raw_tx)
            trace["tx_hash"] = TX_HASH
            trace["block_timestamp"] = 123456789
            trace["from_address"] = b"\x00" * 20
            trace["to_address"] = b"\x00" * 20
            trace["value"] = 0
            trace["trace_type"] = "call"
            trace["trace_address"] = ""
            trace["trace_index"] = None
            db.fetch_transaction_trace = AsyncMock(return_value=trace)
        raw_tx["block_timestamp"] = 123456789
        return TxsService(db=db, rates_service=make_rates_service(), logger=MagicMock())

    @patch(
        "graphsenselib.db.asynchronous.services.heuristics_service.cannonicalize_address",
        side_effect=lambda currency, addr: addr,
    )
    async def test_utxo_heuristics_present_when_requested(self, _patch):
        raw_tx = make_raw_utxo_tx()
        svc = self.make_service("btc", raw_tx)
        result = await svc.get_tx(
            "btc",
            TX_HASH.hex(),
            include_io=True,
            include_heuristics=["one_time_change"],
        )
        assert result.heuristics is not None
        assert result.heuristics.change_heuristics.one_time_change is not None

    @patch(
        "graphsenselib.db.asynchronous.services.heuristics_service.cannonicalize_address",
        side_effect=lambda currency, addr: addr,
    )
    async def test_utxo_heuristics_absent_when_not_requested(self, _patch):
        raw_tx = make_raw_utxo_tx()
        svc = self.make_service("btc", raw_tx)
        result = await svc.get_tx(
            "btc", TX_HASH.hex(), include_io=True, include_heuristics=[]
        )
        assert result.heuristics is None

    async def test_eth_heuristics_never_computed(self):
        """ETH returns early via the trace path — _calculate_heuristics must never be called."""
        raw_tx = make_raw_utxo_tx()
        svc = self.make_service("eth", raw_tx)
        with patch(
            "graphsenselib.db.asynchronous.services.txs_service.calculate_heuristics",
            new=AsyncMock(),
        ) as mock_heuristics:
            result = await svc.get_tx(
                "eth", TX_HASH.hex(), include_heuristics=["one_time_change"]
            )
            mock_heuristics.assert_not_called()
        assert not hasattr(result, "heuristics")


def make_raw_trx_tx(block_id=BLOCK_ID, value=302_000_000, fee=1_406_000):
    return {
        "tx_hash": TX_HASH,
        "block_id": block_id,
        "block_timestamp": 123456789,
        "from_address": b"\x41" + b"\x00" * 19,
        "to_address": b"\x41" + b"\x01" * 19,
        "value": value,
        "fee": fee,
    }


class TestGetAssetFlowsWithinTxAccount:
    """get_asset_flows_within_tx must not require a trace row for the base leg.

    Regression: compare_txs orchestrates per-tx via
    get_asset_flows_within_tx(include_internal_txs=False, include_token_txs=True,
    include_base_transaction=True). The old path fetched trace[0] as the base,
    which 404s on TRX plain transfers (their trace table is empty); the base
    must come from the transaction row instead.
    """

    def make_service(self, raw_tx):
        db = MagicMock()
        db.get_tx = AsyncMock(return_value=raw_tx)
        db.get_token_configuration = MagicMock(return_value={})
        db.list_token_txs = AsyncMock(return_value=[])
        db.fetch_transaction_trace = AsyncMock(
            side_effect=AssertionError("trace path must not be hit for TRX base lookup")
        )
        return TxsService(db=db, rates_service=make_rates_service(), logger=MagicMock())

    async def test_trx_plain_transfer_uses_tx_row_for_base(self):
        raw_tx = make_raw_trx_tx()
        svc = self.make_service(raw_tx)
        result = await svc.get_asset_flows_within_tx(
            "trx",
            TX_HASH.hex(),
            include_internal_txs=False,
            include_token_txs=True,
            include_base_transaction=True,
        )
        assert len(result.txs) == 1
        leg = result.txs[0]
        assert leg.value.value == 302_000_000
        assert leg.is_external is True


def make_raw_eth_tx(block_id=BLOCK_ID):
    return {
        "tx_hash": TX_HASH,
        "block_id": block_id,
        "block_timestamp": 123456789,
    }


def make_tx_account(identifier, marker, is_external):
    """A real TxAccount (not a stand-in) so it survives Txs' pydantic
    validation; `identifier` doubles as an order/origin marker for assertions.
    """
    return TxAccount(
        currency="eth",
        network="eth",
        identifier=identifier,
        tx_hash=TX_HASH.hex(),
        timestamp=123456789,
        height=BLOCK_ID,
        from_address="0x" + "00" * 20,
        to_address="0x" + "00" * 20,
        value=Values(value=marker),
        is_external=is_external,
    )


class TestGetAssetFlowsWithinTxEth:
    """get_asset_flows_within_tx (eth-like) must reuse the already-fetched tx
    instead of re-resolving it for the token-log scan, and must preserve
    result ORDER: traces first, then token txs — the gather-based rewrite
    must not shuffle that.
    """

    def make_service(self, raw_tx, traces, tokens):
        db = MagicMock()
        db.get_tx = AsyncMock(return_value=raw_tx)
        db.get_token_configuration = MagicMock(return_value={})
        db.fetch_transaction_traces = AsyncMock(return_value=traces)
        db.list_token_txs = AsyncMock(return_value=tokens)
        svc = TxsService(db=db, rates_service=make_rates_service(), logger=MagicMock())
        return svc, db

    def patch_converters(self):
        async def fake_trace_to_std(
            currency,
            result,
            tx_timestamp,
            rates,
            token_config,
            trace_index,
            is_first_trace,
        ):
            return make_tx_account(
                f"trace-{result['marker']}",
                result["marker"],
                is_external=(is_first_trace or trace_index is None),
            )

        async def fake_std_tx_from_row(
            currency, result, rates, token_config, *args, **kwargs
        ):
            return make_tx_account(
                f"token-{result['marker']}", result["marker"], is_external=False
            )

        return patch.multiple(
            "graphsenselib.db.asynchronous.services.txs_service",
            _raw_trace_to_std_tx=AsyncMock(side_effect=fake_trace_to_std),
            std_tx_from_row=AsyncMock(side_effect=fake_std_tx_from_row),
        )

    async def test_both_flags_on_preserves_trace_then_token_order(self):
        raw_tx = make_raw_eth_tx()
        traces = [
            {"trace_index": 0, "marker": 10},
            {"trace_index": 1, "marker": 11},
        ]
        tokens = [
            {"marker": 20, "block_id": BLOCK_ID, "currency": "USDT"},
            {"marker": 21, "block_id": BLOCK_ID, "currency": "USDT"},
        ]
        svc, db = self.make_service(raw_tx, traces, tokens)

        with self.patch_converters():
            result = await svc.get_asset_flows_within_tx(
                "eth",
                TX_HASH.hex(),
                include_token_txs=True,
                include_internal_txs=True,
            )

        identifiers = [t.identifier for t in result.txs]
        assert identifiers == ["trace-10", "trace-11", "token-20", "token-21"]

        # tx must be fetched exactly once and reused for the token-log scan
        db.get_tx.assert_awaited_once()
        db.list_token_txs.assert_awaited_once_with("eth", TX_HASH.hex(), tx=raw_tx)

    async def test_include_internal_txs_false_skips_traces(self):
        raw_tx = make_raw_eth_tx()
        tokens = [{"marker": 30, "block_id": BLOCK_ID, "currency": "USDT"}]
        svc, db = self.make_service(raw_tx, traces=[], tokens=tokens)
        db.fetch_transaction_traces = AsyncMock(
            side_effect=AssertionError("traces scan must not run when disabled")
        )
        # stand in for the trace_account_chains=True base leg
        base_leg = make_tx_account("base", 1, is_external=True)
        svc.get_tx = AsyncMock(return_value=base_leg)

        with self.patch_converters():
            result = await svc.get_asset_flows_within_tx(
                "eth",
                TX_HASH.hex(),
                include_token_txs=True,
                include_internal_txs=False,
            )

        identifiers = [t.identifier for t in result.txs]
        assert identifiers == ["base", "token-30"]
        db.fetch_transaction_traces.assert_not_called()
        db.list_token_txs.assert_awaited_once_with("eth", TX_HASH.hex(), tx=raw_tx)

    async def test_include_token_txs_false_skips_token_scan(self):
        raw_tx = make_raw_eth_tx()
        traces = [{"trace_index": 0, "marker": 40}]
        svc, db = self.make_service(raw_tx, traces=traces, tokens=[])
        db.list_token_txs = AsyncMock(
            side_effect=AssertionError("token-log scan must not run when disabled")
        )

        with self.patch_converters():
            result = await svc.get_asset_flows_within_tx(
                "eth",
                TX_HASH.hex(),
                include_token_txs=False,
                include_internal_txs=True,
            )

        identifiers = [t.identifier for t in result.txs]
        assert identifiers == ["trace-40"]
        db.list_token_txs.assert_not_called()

    async def test_both_flags_off_yields_only_base_leg(self):
        raw_tx = make_raw_eth_tx()
        svc, db = self.make_service(raw_tx, traces=[], tokens=[])
        db.fetch_transaction_traces = AsyncMock(
            side_effect=AssertionError("traces scan must not run when disabled")
        )
        db.list_token_txs = AsyncMock(
            side_effect=AssertionError("token-log scan must not run when disabled")
        )
        base_leg = make_tx_account("base", 1, is_external=True)
        svc.get_tx = AsyncMock(return_value=base_leg)

        with self.patch_converters():
            result = await svc.get_asset_flows_within_tx(
                "eth",
                TX_HASH.hex(),
                include_token_txs=False,
                include_internal_txs=False,
            )

        identifiers = [t.identifier for t in result.txs]
        assert identifiers == ["base"]
        db.get_tx.assert_awaited_once()


def make_raw_trx_trace(index, block_id=BLOCK_ID):
    return {
        "tx_hash": TX_HASH,
        "block_id": block_id,
        "trace_index": index,
        "caller_address": b"\x41" + bytes([index % 255]) * 19,
        "transferto_address": b"\x41" + b"\x02" * 19,
        "call_value": 1000 + index,
        "note": "transfer",
    }


class TestGetAssetFlowsWithinTxPagination:
    """Paging must actually reach the tail of a fan-out tx.

    The MCP now forces a pagesize on list_tx_flows (see mcp/pagesize.py), so
    every call takes the paginated branch. That is only safe if the cursor
    walks: without pagination this returned the whole list in one response.
    """

    def make_service(self, n_traces):
        db = MagicMock()
        db.get_tx = AsyncMock(return_value=make_raw_trx_tx())
        db.get_token_configuration = MagicMock(return_value={})
        db.list_token_txs = AsyncMock(return_value=[])
        db.fetch_transaction_traces = AsyncMock(
            return_value=[make_raw_trx_trace(i) for i in range(n_traces)]
        )
        return TxsService(db=db, rates_service=make_rates_service(), logger=MagicMock())

    async def test_cursor_walks_to_the_last_page(self):
        svc = self.make_service(60)

        async def page(cursor):
            return await svc.get_asset_flows_within_tx(
                "trx", TX_HASH.hex(), page=cursor, page_size=25
            )

        first = await page(1)
        assert len(first.txs) == 25
        assert first.next_page == 2

        second = await page(first.next_page)
        assert len(second.txs) == 25
        assert second.next_page == 3
        # Distinct slice, not the same page handed back.
        assert second.txs[0].value.value != first.txs[0].value.value

        third = await page(second.next_page)
        assert len(third.txs) == 10
        assert third.next_page is None

        values = [t.value.value for t in first.txs + second.txs + third.txs]
        assert len(set(values)) == 60  # every flow reachable, none duplicated


# an eth V2 CCTP burn to arb; its DepositForBurn is log 698, its eth leg the
# Transfer at log 694
CCTP_BURN = FIXTURE["v2_burn"]["tx_hash"]
CCTP = ("cctp",)


class TestConversionsWithHalfBridges:
    """get_conversions of an eth tx reports, next to its conversions, the
    bridges graphsense-lib finds only half of (CCTP) as rows, for an external
    backend to complete. Both are filtered by the sub-tx suffix."""

    @staticmethod
    def make_service(log_rows):
        tx = {
            "tx_hash": bytes.fromhex(CCTP_BURN[2:]),
            "block_id": FIXTURE["v2_burn"]["block_id"],
            "input": None,
            # the sender of the root call below
            "from_address": b"\x0a" * 20,
        }
        db = MagicMock()
        db.get_tx_by_hash = AsyncMock(return_value=tx)
        db.fetch_transaction_logs = AsyncMock(return_value=log_rows)
        # the tx's root call, the one trace an _I0 names
        root = {
            "trace_index": 0,
            "trace_address": "",
            "call_type": "call",
            "from_address": b"\x0a" * 20,
            "to_address": b"\x0b" * 20,
            "value": 0,
        }
        db.fetch_transaction_traces = AsyncMock(return_value=[root])
        db.get_token_configuration = MagicMock(return_value={})
        svc = TxsService(db=db, rates_service=make_rates_service(), logger=MagicMock())
        return svc, db

    async def test_the_half_bridge_is_a_row(self):
        svc, _ = self.make_service(db_rows("v2_burn"))
        result = await svc.get_conversions("eth", CCTP_BURN, included_bridges=CCTP)
        assert result.half_bridges == (
            ExternalConversion(
                conversion_type="bridge",
                from_address="0x9e9852ba17ab249fd668cdc8f5f11cbcdff306d4",
                to_address="0x7ae6b9a6d79627099b0c46bf3363b8ac400277cc",
                from_asset="0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
                to_asset="unknown",
                from_amount=hex(86_114_739),
                to_amount="0x0",
                from_asset_transfer=f"{CCTP_BURN[2:]}_T694",
                to_asset_transfer="pending",
                from_network="eth",
                to_network="arb",
                from_is_supported_asset=False,
                to_is_supported_asset=False,
                protocol="cctp",
            ),
        )

    @pytest.mark.parametrize(
        "suffix, reported", [("", 1), ("_T694", 1), ("_I0", 1), ("_T5", 0), ("_I3", 0)]
    )
    async def test_the_half_bridge_is_filtered_by_the_suffix(self, suffix, reported):
        """_I0 is the tx's root call, which stands for the whole tx."""
        svc, _ = self.make_service(db_rows("v2_burn"))
        result = await svc.get_conversions(
            "eth", CCTP_BURN + suffix, included_bridges=CCTP
        )
        assert len(result.half_bridges) == reported

    @pytest.mark.parametrize("suffix, kept", [("", 1), ("_T690", 1), ("_T5", 0)])
    async def test_the_local_rows_are_filtered_by_the_suffix(self, suffix, kept):
        swap = ExternalSwap(
            fromAddress="0x" + "11" * 20,
            toAddress="0x" + "11" * 20,
            fromAsset="native",
            toAsset="0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
            fromAmount=10**18,
            toAmount=2_000_000_000,
            fromPayment=f"{CCTP_BURN}_I0",
            toPayment=f"{CCTP_BURN}_T690",
        )
        svc, _ = self.make_service(db_rows("v2_burn"))
        with patch(
            "graphsenselib.defi.swaps.get_swap_from_decoded_logs", return_value=[swap]
        ):
            result = await svc.get_conversions(
                "eth", CCTP_BURN + suffix, included_bridges=CCTP
            )
        assert len(result.conversions) == kept

    async def test_not_unless_cctp_is_an_included_bridge(self):
        svc, _ = self.make_service(db_rows("v2_burn"))
        result = await svc.get_conversions("eth", CCTP_BURN)
        assert result.half_bridges == ()

    async def test_any_other_tx_reports_none(self):
        svc, _ = self.make_service(db_rows("v2_burn", without_cctp_events("v2_burn")))
        result = await svc.get_conversions("eth", CCTP_BURN, included_bridges=CCTP)
        assert result.half_bridges == ()

    async def test_a_network_without_conversions_reports_nothing(self):
        svc, db = self.make_service(db_rows("v2_burn"))
        assert await svc.get_conversions("btc", "ab" * 32) == TxConversions()
        db.get_tx_by_hash.assert_not_awaited()


class TestTrxConversionsBySubTx:
    """On trx, an _I<n> sub-tx is an internal tx of the tx, never the whole
    tx: the tx has no trace of its own, and its trace rows have no
    trace_address. Before, every _I<n> of a trace of the tx was taken for the
    root trace and got all conversions of the tx."""

    TX = "0x" + "cd" * 32

    def make_service(self):
        tx = {"tx_hash": bytes.fromhex(self.TX[2:]), "block_id": 10, "input": None}
        trace = {
            "trace_index": 3,
            "caller_address": b"\x0b" * 20,
            "transferto_address": b"\x0c" * 20,
            "call_value": 5,
            "call_token_id": None,
            "note": "call",
            "rejected": False,
        }
        db = MagicMock()
        db.get_tx_by_hash = AsyncMock(return_value=tx)
        db.fetch_transaction_traces = AsyncMock(return_value=[trace])
        db.get_token_configuration = MagicMock(return_value={})
        return TxsService(db=db, rates_service=make_rates_service(), logger=MagicMock())

    @pytest.mark.parametrize("suffix, kept", [("", 1), ("_T7", 1), ("_I3", 0)])
    async def test_a_swap_is_kept_for_its_own_transfers(self, suffix, kept):
        """The swap pays TRX by the tx and buys a token (log 7); the trace
        _I3 is a third transfer of the tx."""
        swap = ExternalSwap(
            fromAddress="0x" + "0a" * 20,
            toAddress="0x" + "0a" * 20,
            fromAsset="native",
            toAsset="0xa614f803b6fd780986a42c78ec9c7f77e6ded13c",
            fromAmount=10**6,
            toAmount=300_000,
            fromPayment=self.TX,
            toPayment=f"{self.TX}_T7",
        )
        svc = self.make_service()
        with patch(
            "graphsenselib.db.asynchronous.services.txs_service.get_conversions_from_db",
            new=AsyncMock(return_value=DetectedConversions((swap,))),
        ):
            result = await svc.get_conversions("trx", self.TX + suffix)
        assert len(result.conversions) == kept

    async def test_a_swap_shows_tron_addresses(self):
        """The detector reports hex addresses; on trx the conversion rows
        show the base58 form (T...) of the other endpoints, and "native"
        stays. Whether an asset is supported is still found from its hex
        address (tx
        0x920610dd0784549a1032919b7affb7ec168f81da3ad43ac28a939f8d22132438)."""
        usdt = "0xa614f803b6fd780986a42c78ec9c7f77e6ded13c"
        swap = ExternalSwap(
            fromAddress="0x00f061315b175da0c583a3220642cdc310b76d2a",
            toAddress="0x00f061315b175da0c583a3220642cdc310b76d2a",
            fromAsset="native",
            toAsset=usdt,
            fromAmount=999999996,
            toAmount=24835732,
            fromPayment=self.TX,
            toPayment=f"{self.TX}_T28",
        )
        svc = self.make_service()
        svc.db.get_token_configuration = MagicMock(
            return_value={"USDT": {"token_address": bytes.fromhex(usdt[2:])}}
        )
        with patch(
            "graphsenselib.db.asynchronous.services.txs_service.get_conversions_from_db",
            new=AsyncMock(return_value=DetectedConversions((swap,))),
        ):
            result = await svc.get_conversions("trx", self.TX)
        [row] = result.conversions
        assert (row.from_address, row.to_address) == (
            "TA4AxvvaFL52MsSdY3Cs1hQwtUQpErxYcR",
            "TA4AxvvaFL52MsSdY3Cs1hQwtUQpErxYcR",
        )
        assert (row.from_asset, row.to_asset) == (
            "native",
            "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",
        )
        assert row.from_is_supported_asset and row.to_is_supported_asset
