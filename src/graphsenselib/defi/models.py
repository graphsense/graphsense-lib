from pydantic import BaseModel
from typing import List, Dict, Any, Optional
from graphsenselib.utils.accountmodel import ensure_0x_prefix


class Trace(BaseModel):
    from_address: str
    # None for a trace without a receiver, e.g. a contract creation that failed
    to_address: Optional[str]
    value: int
    is_call: bool
    # the trace moves value to to_address: a call, and on eth also a contract
    # creation (its value goes to the new contract) or a self-destruct (the
    # contract's balance goes to to_address); a delegatecall moves none
    moves_value: bool
    trace_index: Optional[int]
    trace_address: Optional[str]

    def dicts_to_normalized(
        network: str, trace_dicts: List[Dict[str, Any]], tx: Dict[str, Any]
    ) -> List[Optional["Trace"]]:
        traces = []
        for trace in trace_dicts:
            if network == "eth":
                is_call = trace["call_type"] == "call"
                moves_value = is_call or (
                    trace["trace_type"] in ("create", "suicide")
                    and trace["to_address"] is not None  # no failed creation
                )
                trace_index = trace["trace_index"]
                from_address = ensure_0x_prefix(trace["from_address"].hex()).lower()
                to_address = (
                    None
                    if trace["to_address"] is None
                    else ensure_0x_prefix(trace["to_address"].hex()).lower()
                )
                value = trace["value"]
                if trace["trace_address"] is None:  # Legacy version of ""
                    trace_address = ""
                else:
                    trace_address = trace["trace_address"]

            if network == "trx":
                # A trace with a token id moves a TRC10 token, not TRX. The
                # TRX of a call that was rejected did not move. Same rule as
                # the Spark pipeline (trx/Transformation.scala,
                # onlySuccessfulTrxCallTraces).
                if trace["call_token_id"] is not None:
                    continue
                is_call = trace["note"] == "call"
                moves_value = is_call and trace["rejected"] is False
                trace_index = trace["trace_index"]
                from_address = ensure_0x_prefix(trace["caller_address"].hex()).lower()
                to_address = ensure_0x_prefix(trace["transferto_address"].hex()).lower()
                value = trace["call_value"]
                trace_address = None

            traces.append(
                Trace(
                    is_call=is_call,
                    moves_value=moves_value,
                    trace_index=trace_index,
                    from_address=from_address,
                    to_address=to_address,
                    value=value,
                    trace_address=trace_address,
                )
            )

        if network == "trx":
            # for trx the first trace is the tx itself. The value of a tx that
            # creates a contract (no to_address) is not counted, as in the
            # Spark pipeline (removeUnknownRecipientTxs).
            is_call = True
            moves_value = tx["to_address"] is not None
            trace_index = None
            from_address = ensure_0x_prefix(tx["from_address"].hex()).lower()
            to_address = (
                ensure_0x_prefix(tx["to_address"].hex()).lower()
                if moves_value
                else None
            )
            value = tx["value"]
            trace_address = ""
            traces = [
                Trace(
                    is_call=is_call,
                    moves_value=moves_value,
                    trace_index=trace_index,
                    from_address=from_address,
                    to_address=to_address,
                    value=value,
                    trace_address=trace_address,
                )
            ] + traces

        return traces
