from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

import graphsenselib.defi.conversions as conversions_mod
from graphsenselib.defi.models import Trace
from graphsenselib.defi.swapping.models import ExternalSwap

from .test_delegated_bridges import (
    FIXTURE,
    HALF_BRIDGES,
    ODD_LOGS,
    db_rows,
    without_cctp_events,
)


class TestGetConversionsFromDbGather:
    """get_conversions_from_db fetches the tx's logs and traces via two
    independent block-partition scans. They used to run one after another;
    the perf fix runs them concurrently with asyncio.gather. This must not
    swap which result feeds the log decoder vs. the trace normalizer - a
    classic bug in gather-based rewrites.
    """

    async def test_logs_and_traces_are_fetched_and_routed_without_swapping(self):
        tx = {"tx_hash": b"\x01\x02", "block_id": 5, "from_address": bytes(20)}
        logs_sentinel = [{"marker": "logs", "topics": []}]
        traces_raw_sentinel = [{"marker": "traces-raw"}]
        normalized_traces_sentinel = ["NORMALIZED_TRACES"]

        db = MagicMock()
        db.fetch_transaction_logs = AsyncMock(return_value=logs_sentinel)
        db.fetch_transaction_traces = AsyncMock(return_value=traces_raw_sentinel)

        received = {}

        def fake_normalize(network, trace_dicts, tx_):
            received["normalize_input"] = trace_dicts
            return normalized_traces_sentinel

        def fake_decode(logs):
            received["decode_input"] = logs
            return [({"name": "Transfer"}, {"marker": "logs", "log_index": 0})]

        async def fake_bridges(
            network,
            db_,
            tx_,
            decoded_log_data,
            logs_raw_filtered,
            traces,
            included_bridges,
        ):
            received["bridge_traces"] = traces
            return []

        def fake_swaps(
            network, decoded_log_data, logs_raw_filtered, traces, visualize, **kwargs
        ):
            received["swap_network"] = network
            received["swap_traces"] = traces
            received["swap_kwargs"] = kwargs
            return []

        with (
            patch.object(conversions_mod, "decode_logs_dict", side_effect=fake_decode),
            patch.object(Trace, "dicts_to_normalized", side_effect=fake_normalize),
            patch.object(
                conversions_mod,
                "get_bridges_from_decoded_logs",
                new=AsyncMock(side_effect=fake_bridges),
            ),
            patch(
                "graphsenselib.defi.swaps.get_swap_from_decoded_logs",
                side_effect=fake_swaps,
            ),
        ):
            result = await conversions_mod.get_conversions_from_db("eth", db, tx)

        db.fetch_transaction_logs.assert_awaited_once_with("eth", tx)
        db.fetch_transaction_traces.assert_awaited_once_with("eth", tx)

        # the raw traces scan result must feed the trace normalizer ...
        assert received["normalize_input"] is traces_raw_sentinel
        # ... and the raw logs scan result must feed the log decoder - not swapped
        assert received["decode_input"] is logs_sentinel

        # downstream bridge/swap extraction must see the *normalized* traces
        assert received["bridge_traces"] == normalized_traces_sentinel
        assert received["swap_traces"] == normalized_traces_sentinel
        assert received["swap_network"] == "eth"
        # CoW Protocol settlements are detected unless turned off
        assert received["swap_kwargs"]["cow_protocol"] is True
        # no swap event outside log_signatures among the raw logs
        assert received["swap_kwargs"]["unlisted_swap_venues"] == frozenset()
        # nor a venue event
        assert received["swap_kwargs"]["other_venues"] == frozenset()

        assert result == conversions_mod.DetectedConversions()

    async def test_no_logs_short_circuits_without_decoding(self):
        tx = {"tx_hash": b"\x01\x02", "block_id": 5, "from_address": bytes(20)}
        db = MagicMock()
        db.fetch_transaction_logs = AsyncMock(return_value=[])
        db.fetch_transaction_traces = AsyncMock(return_value=[])

        with patch.object(conversions_mod, "decode_logs_dict") as mock_decode:
            result = await conversions_mod.get_conversions_from_db("eth", db, tx)

        db.fetch_transaction_logs.assert_awaited_once_with("eth", tx)
        db.fetch_transaction_traces.assert_awaited_once_with("eth", tx)
        mock_decode.assert_not_called()
        assert result == conversions_mod.DetectedConversions()


class TestHalfBridges:
    """A tx's bridges graphsense-lib finds only half of (CCTP) come back with
    its conversions when included_bridges names them. They are found in the
    logs already loaded, so finding them adds no read."""

    @staticmethod
    def fake_db(rows):
        db = MagicMock()
        db.fetch_transaction_logs = AsyncMock(return_value=rows)
        db.fetch_transaction_traces = AsyncMock(return_value=[])
        return db

    @staticmethod
    def tx_of(part):
        return {
            "tx_hash": bytes.fromhex(FIXTURE[part]["tx_hash"][2:]),
            "block_id": FIXTURE[part]["block_id"],
            "from_address": bytes.fromhex("11" * 20),  # every tx row names its sender
            "input": None,
        }

    async def test_a_cctp_tx_reports_its_half_bridge(self):
        db = self.fake_db(db_rows("v2_burn"))
        result = await conversions_mod.get_conversions_from_db(
            "eth", db, self.tx_of("v2_burn"), included_bridges=("cctp",)
        )
        assert result.half_bridges == (HALF_BRIDGES["v2_burn"],)

    @pytest.mark.parametrize("included_bridges", [(), ("thorchain",)])
    async def test_not_unless_cctp_is_an_included_bridge(self, included_bridges):
        db = self.fake_db(db_rows("v2_burn"))
        result = await conversions_mod.get_conversions_from_db(
            "eth", db, self.tx_of("v2_burn"), included_bridges=included_bridges
        )
        assert result.half_bridges == ()

    @pytest.mark.parametrize(
        "rows",
        [db_rows("v2_burn"), db_rows("v2_burn", without_cctp_events("v2_burn"))],
        ids=["cctp", "other"],
    )
    async def test_detection_reads_nothing_beyond_the_logs_and_traces(self, rows):
        db = self.fake_db(rows)
        tx = self.tx_of("v2_burn")
        await conversions_mod.get_conversions_from_db(
            "eth", db, tx, included_bridges=("cctp",)
        )
        assert db.mock_calls == [
            call.fetch_transaction_logs("eth", tx),
            call.fetch_transaction_traces("eth", tx),
        ]

    async def test_any_other_tx_reports_none(self):
        rows = db_rows("v2_burn", without_cctp_events("v2_burn"))
        result = await conversions_mod.get_conversions_from_db(
            "eth", self.fake_db(rows), self.tx_of("v2_burn"), included_bridges=("cctp",)
        )
        assert result.half_bridges == ()

    async def test_a_log_a_reader_cannot_read_keeps_the_swaps(self):
        """A stranger's OFTSent with one topic trips the LayerZero reader
        (test_delegated_bridges.ODD_LOGS): the tx keeps its swap and its
        CCTP half."""
        swap = ExternalSwap(
            fromAddress="0x" + "11" * 20,
            toAddress="0x" + "11" * 20,
            fromAsset="native",
            toAsset="0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
            fromAmount=10**18,
            toAmount=2_000_000_000,
            fromPayment="0xab_I0",
            toPayment="0xab_T690",
        )
        stranger = {**ODD_LOGS["lz_oft_sent_one_topic"][1][0], "log_index": 10_000}
        db = self.fake_db(db_rows("v2_burn") + [stranger])
        with patch(
            "graphsenselib.defi.swaps.get_swap_from_decoded_logs", return_value=[swap]
        ):
            result = await conversions_mod.get_conversions_from_db(
                "eth",
                db,
                self.tx_of("v2_burn"),
                included_bridges=("cctp", "layerzero"),
            )
        assert result == conversions_mod.DetectedConversions(
            conversions=(swap,), half_bridges=(HALF_BRIDGES["v2_burn"],)
        )

    async def test_logs_that_decode_to_nothing_still_report_it(self):
        with patch.object(conversions_mod, "decode_logs_dict", return_value=[]):
            result = await conversions_mod.get_conversions_from_db(
                "eth",
                self.fake_db(db_rows("v2_burn")),
                self.tx_of("v2_burn"),
                included_bridges=("cctp",),
            )
        assert result == conversions_mod.DetectedConversions(
            conversions=(), half_bridges=(HALF_BRIDGES["v2_burn"],)
        )


async def test_a_failed_contract_creation_has_no_conversions():
    """The root trace of a tx whose contract creation failed has no receiver
    (the rows of tx 0x8850c48bf934b8626ddd834181c4665d00cca50d77371256804b4424faee42a9).
    Normalizing it raised, so /conversions answered HTTP 500."""
    tx_hash = bytes.fromhex(
        "8850c48bf934b8626ddd834181c4665d00cca50d77371256804b4424faee42a9"
    )
    creator = bytes.fromhex("d5d730a0cff08294473e54d0567f132005517050")
    tx = {
        "tx_hash": tx_hash,
        "block_id": 12662382,
        "from_address": creator,
        "to_address": bytes.fromhex("5fcc1b29dd2a8f93881931efb33521d3ec74d05d"),
        "value": 0,
        "receipt_status": 0,
    }
    root_trace = {
        "block_id": 12662382,
        "trace_index": 834,
        "tx_hash": tx_hash,
        "trace_address": "",
        "call_type": None,
        "trace_type": "create",
        "from_address": creator,
        "to_address": None,
        "value": 0,
        "status": 0,
        "error": "invalid opcode: opcode 0xa9 not defined",
    }
    db = MagicMock()
    db.fetch_transaction_logs = AsyncMock(return_value=[])
    db.fetch_transaction_traces = AsyncMock(return_value=[root_trace])

    result = await conversions_mod.get_conversions_from_db("eth", db, tx)

    assert result == conversions_mod.DetectedConversions()


def eth_trace(trace_type, call_type, to_address, value=10**18):
    return {
        "trace_index": 1,
        "trace_address": "0",
        "trace_type": trace_type,
        "call_type": call_type,
        "from_address": bytes.fromhex("11" * 20),
        "to_address": None if to_address is None else bytes.fromhex(to_address),
        "value": value,
    }


@pytest.mark.parametrize(
    "trace_type, call_type, to_address, moves_value",
    [
        ("call", "call", "22" * 20, True),
        ("call", "delegatecall", "22" * 20, False),
        # the value of a creation goes to the new contract
        ("create", None, "22" * 20, True),
        # a self-destruct sends the contract's balance to to_address
        ("suicide", None, "22" * 20, True),
        # a creation that failed has no new contract, its value did not move
        ("create", None, None, False),
    ],
)
def test_the_eth_traces_that_move_value(trace_type, call_type, to_address, moves_value):
    """Swap detection takes the value of these traces as ether flows (as in
    tx 0xba6dfc96ad213e5a2492948fb2ffaecb44b60cb1b5fbc25e43c309010ce5b91e,
    whose creation sends the ether its new contract trades with)."""
    [trace] = Trace.dicts_to_normalized(
        "eth", [eth_trace(trace_type, call_type, to_address)], {}
    )
    assert trace.moves_value is moves_value
    assert trace.is_call is (call_type == "call")


# tx 0xf592da5390d10db1c456b51b378557aeb4305c4e9642cabd101f5162478ad76f: a
# JustSwap exchange pays the TRX it bought for a token to the user
JUSTSWAP_EXCHANGE = "b0ce0bbf95323b5dad05ce82accc41d206268f02"
TRX_USER = "f69b9e59d15a07dd89c6daa56569ea88bac091a5"
TRX_TX = {
    "from_address": bytes.fromhex(TRX_USER),
    "to_address": bytes.fromhex(JUSTSWAP_EXCHANGE),
    "value": 0,
}


def trx_trace(call_token_id=None, rejected=False):
    return {
        "trace_index": 24,
        "caller_address": bytes.fromhex(JUSTSWAP_EXCHANGE),
        "transferto_address": bytes.fromhex(TRX_USER),
        "call_value": 3082790,
        "call_token_id": call_token_id,
        "note": "call",
        "rejected": rejected,
    }


@pytest.mark.parametrize("rejected, moves_value", [(False, True), (True, False)])
def test_the_trx_traces_that_move_value(rejected, moves_value):
    """A trace without a token id moves TRX, unless its call was rejected:
    the TRX the Spark pipeline counts (onlySuccessfulTrxCallTraces). Before,
    only the traces with a token id were kept, as TRX."""
    root, trace = Trace.dicts_to_normalized("trx", [trx_trace(None, rejected)], TRX_TX)

    assert (root.from_address, root.trace_index) == ("0x" + TRX_USER, None)
    assert (trace.from_address, trace.to_address) == (
        "0x" + JUSTSWAP_EXCHANGE,
        "0x" + TRX_USER,
    )
    assert (trace.value, trace.moves_value) == (3082790, moves_value)


def test_a_trx_trace_with_a_token_id_moves_no_trx():
    """It moves a TRC10 token, which is no asset of a swap."""
    traces = Trace.dicts_to_normalized("trx", [trx_trace(1002000)], TRX_TX)

    assert len(traces) == 1  # the root trace only


def test_the_value_of_a_trx_contract_creation_moves_to_no_address():
    """A tx that creates a contract has no to_address; the Spark pipeline
    does not count its value (removeUnknownRecipientTxs). Before, its root
    trace raised AttributeError (HTTP 500)."""
    [root] = Trace.dicts_to_normalized(
        "trx", [], {**TRX_TX, "to_address": None, "value": 10**6}
    )

    assert (root.to_address, root.moves_value) == (None, False)
