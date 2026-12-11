"""Every Unix timestamp in a tool result has a readable UTC date next to it.

Tool results give times as Unix epoch seconds. Models turn those into
calendar dates themselves and get some of them wrong, in our tests always by
one day. With the date written next to the number they quote the date. The
integer stays, so nothing that reads it breaks."""

from __future__ import annotations

import json
import re
import time
from contextlib import AsyncExitStack
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, Response
from fastmcp import Client, FastMCP
from fastmcp.server.middleware import MiddlewareContext
from fastmcp.tools.base import ToolResult
from mcp.types import TextContent

from graphsenselib.mcp.declined import (
    DeclinedBackendsNoteMiddleware,
    declined_note,
    record_declined,
)
from graphsenselib.mcp.timestamps import (
    TIMESTAMP_KEYS,
    UtcTimestampsMiddleware,
    add_utc_siblings,
)
from graphsenselib.web.middleware.external_backends import DECLINED_HEADER
from graphsenselib.web.models.blocks import Block

LITE_URL = "http://external-backend-adapter:9876"
T = 1791482279
T_UTC = "2026-10-08T17:57:59Z"


# --- the walker ------------------------------------------------------------


# The Unix-seconds fields of the REST models (web/models/), written out here
# and not read from the module, so dropping one there fails these tests.
KNOWN_TIMESTAMP_KEYS = [
    "timestamp",
    "before_timestamp",
    "after_timestamp",
    "timestamp_min",
    "timestamp_max",
    "first_usage",
    "last_usage",
    "lastmod",
]


@pytest.mark.parametrize("key", KNOWN_TIMESTAMP_KEYS)
def test_every_allowlisted_key_gets_a_sibling(key):
    """Each of these is a point in time in some REST model; a model reading
    any of them would otherwise convert it itself."""
    assert add_utc_siblings({key: T}) == {key: T, f"{key}_utc": T_UTC}


@pytest.mark.parametrize(
    "seconds, expected",
    [
        (T, T_UTC),
        # the reported bug was a one-day shift: the two sides of a UTC
        # midnight must land on different calendar days
        (1704067199, "2023-12-31T23:59:59Z"),
        (1704067200, "2024-01-01T00:00:00Z"),
        (1709208000, "2024-02-29T12:00:00Z"),  # leap day
        (1231006505, "2009-01-03T18:15:05Z"),  # bitcoin genesis block
        (0, "1970-01-01T00:00:00Z"),
    ],
)
def test_the_date_is_utc_to_the_second(seconds, expected):
    """UTC with a Z, never the server's local zone: the date a model quotes
    must be the same date the chain records, wherever the server runs."""
    assert add_utc_siblings({"timestamp": seconds})["timestamp_utc"] == expected


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="needs time.tzset")
def test_the_date_does_not_depend_on_the_servers_time_zone(monkeypatch):
    """CI runs in UTC, where a conversion through local time gives the same
    string. On a server fourteen hours ahead it would move this instant to
    the next calendar day, which is the very bug this field removes."""
    monkeypatch.setenv("TZ", "Pacific/Kiritimati")
    time.tzset()
    try:
        assert add_utc_siblings({"timestamp": T}) == {
            "timestamp": T,
            "timestamp_utc": T_UTC,
        }
    finally:
        monkeypatch.undo()
        time.tzset()


def test_the_sibling_sits_right_after_its_source_key():
    """A model reading the JSON sees the number and its date together."""
    out = add_utc_siblings({"height": 1, "timestamp": T, "no_txs": 2})
    assert list(out) == ["height", "timestamp", "timestamp_utc", "no_txs"]


def test_nested_dicts_lists_and_the_result_wrapper():
    """Timestamps sit at any depth: address.first_tx.timestamp, txs[],
    address_tags[].lastmod, and a JSON array arrives as {"result": [...]}."""
    obj = {
        "address": {"first_tx": {"height": 5, "timestamp": T}},
        "txs": {"overall": {"timestamp_min": 0, "timestamp_max": T}},
        "result": [{"lastmod": T}, [{"timestamp": 1704067200}]],
    }
    assert add_utc_siblings(obj) == {
        "address": {"first_tx": {"height": 5, "timestamp": T, "timestamp_utc": T_UTC}},
        "txs": {
            "overall": {
                "timestamp_min": 0,
                "timestamp_min_utc": "1970-01-01T00:00:00Z",
                "timestamp_max": T,
                "timestamp_max_utc": T_UTC,
            }
        },
        "result": [
            {"lastmod": T, "lastmod_utc": T_UTC},
            [{"timestamp": 1704067200, "timestamp_utc": "2024-01-01T00:00:00Z"}],
        ],
    }


def test_look_alikes_stay_untouched():
    """Only points in time get a date. A height, a locktime or a count would
    turn into a plausible-looking but meaningless date, and a value that is
    not an integer is not Unix seconds."""
    obj = {
        "request_timestamp": "2026-07-28T12:00:00",
        "locktime": 1704067200,
        "height": 1704067200,
        "before_block": 100,
        "after_block": 101,
        "block_min": 1,
        "block_max": 2,
        "no_txs": 1704067200,
        "timestamp": True,
        "lastmod": None,
        "first_usage": 1704067200.5,
        "last_usage": "1704067200",
    }
    assert add_utc_siblings(obj) == obj


def test_an_existing_utc_key_is_not_overwritten():
    """If the REST answer ever carries its own `_utc`, it is the source of
    truth; the walker never replaces it."""
    obj = {"timestamp": T, "timestamp_utc": "from upstream"}
    assert add_utc_siblings(obj) == obj


@pytest.mark.parametrize("seconds", [-1, 253402300800, 10**20])
def test_a_value_that_cannot_be_a_date_gets_no_sibling_and_does_not_raise(seconds):
    """A broken value in one row must not fail the whole tool call."""
    assert add_utc_siblings({"timestamp": seconds}) == {"timestamp": seconds}


def test_the_input_is_not_mutated():
    obj = {"txs": [{"timestamp": T}]}
    add_utc_siblings(obj)
    assert obj == {"txs": [{"timestamp": T}]}


# --- the middleware, end to end -------------------------------------------


def _block_app(declined: bool = False) -> FastAPI:
    app = FastAPI()

    @app.get("/blocks/{height}", operation_id="get_block", response_model=Block)
    async def _block(height: int, response: Response):
        if declined:
            response.headers[DECLINED_HEADER] = LITE_URL
        return {
            "block_hash": "00",
            "currency": "btc",
            "height": height,
            "no_txs": 1,
            "timestamp": T,
        }

    @app.get("/blocks", operation_id="list_blocks", response_model=list[Block])
    async def _blocks():
        return [
            {
                "block_hash": "00",
                "currency": "btc",
                "height": 1,
                "no_txs": 1,
                "timestamp": 1704067199,
            }
        ]

    return app


def _assert_text_and_structured_agree(result, expected: dict) -> None:
    """Clients read one or the other; both must carry the date."""
    assert json.loads(result.content[-1].text) == expected
    assert result.structured_content == expected


async def test_a_generated_tool_with_an_output_schema_gets_the_sibling():
    """get_block publishes Block as its output schema; the client validates
    structuredContent against it and must accept the extra key."""
    mcp = FastMCP.from_fastapi(app=_block_app())
    mcp.add_middleware(UtcTimestampsMiddleware())
    async with Client(mcp) as client:
        tool = next(t for t in await client.list_tools() if t.name == "get_block")
        assert "timestamp" in tool.output_schema["properties"]
        result = await client.call_tool("get_block", {"height": 7})
    assert not result.is_error
    _assert_text_and_structured_agree(
        result,
        {
            "block_hash": "00",
            "currency": "btc",
            "height": 7,
            "no_txs": 1,
            "timestamp": T,
            "timestamp_utc": T_UTC,
        },
    )


async def test_a_generated_tool_returning_an_array_gets_the_sibling():
    """An array arrives wrapped as {"result": [...]}; the rows inside get
    their dates and the client still unwraps the list."""
    mcp = FastMCP.from_fastapi(app=_block_app())
    mcp.add_middleware(UtcTimestampsMiddleware())
    async with Client(mcp) as client:
        result = await client.call_tool("list_blocks", {})
    row = {
        "block_hash": "00",
        "currency": "btc",
        "height": 1,
        "no_txs": 1,
        "timestamp": 1704067199,
        "timestamp_utc": "2023-12-31T23:59:59Z",
    }
    _assert_text_and_structured_agree(result, {"result": [row]})
    # the client validated the rows against the output schema and parsed them
    assert result.data[0].timestamp == 1704067199


async def test_a_consolidated_tool_gets_the_sibling():
    """lookup_address builds its dict by hand; the same middleware covers it,
    down to address.first_tx.timestamp."""
    from graphsenselib.mcp.tools.consolidated import register_lookup_address

    app = FastAPI()

    @app.get("/{currency}/addresses/{address}")
    async def _addr(currency: str, address: str):
        return {
            "currency": currency,
            "address": address,
            "first_tx": {"height": 1, "timestamp": 1704067200},
            "last_tx": {"height": 2, "timestamp": T},
        }

    mcp = FastMCP(name="test")
    register_lookup_address(mcp, app, AsyncExitStack())
    mcp.add_middleware(UtcTimestampsMiddleware())
    async with Client(mcp) as client:
        result = await client.call_tool(
            "lookup_address",
            {
                "currency": "btc",
                "address": "1abc",
                "include_cluster": False,
                "include_tag_summary": False,
            },
        )
    assert not result.is_error
    address = {
        "currency": "btc",
        "address": "1abc",
        "first_tx": {
            "height": 1,
            "timestamp": 1704067200,
            "timestamp_utc": "2024-01-01T00:00:00Z",
        },
        "last_tx": {"height": 2, "timestamp": T, "timestamp_utc": T_UTC},
    }
    _assert_text_and_structured_agree(result, {"address": address})


async def test_with_a_declined_note_the_note_stays_first_and_the_dates_are_there():
    """build_mcp adds the timestamp middleware after the declined-note one, so
    it runs inside it: it sees the plain result, and the note is put in front
    of the result that already has its dates."""
    mcp = FastMCP.from_fastapi(
        app=_block_app(declined=True),
        httpx_client_kwargs={"event_hooks": {"response": [record_declined]}},
    )
    mcp.add_middleware(DeclinedBackendsNoteMiddleware({LITE_URL: ["bnb"]}))
    mcp.add_middleware(UtcTimestampsMiddleware())
    async with Client(mcp) as client:
        result = await client.call_tool("get_block", {"height": 7})
    assert result.content[0].text == declined_note({LITE_URL}, {LITE_URL: ["bnb"]})
    assert len(result.content) == 2
    assert result.structured_content["timestamp_utc"] == T_UTC
    assert json.loads(result.content[1].text)["timestamp_utc"] == T_UTC


async def _through_middleware(result: ToolResult) -> ToolResult:
    async def call_next(context):
        return result

    context = MiddlewareContext(message=SimpleNamespace(name="t"), method="tools/call")
    return await UtcTimestampsMiddleware().on_call_tool(context, call_next)


async def test_an_error_result_is_returned_unchanged():
    """An error is reported as the tool produced it."""
    result = ToolResult(structured_content={"timestamp": T}, is_error=True)
    assert await _through_middleware(result) is result


@pytest.mark.parametrize(
    "content",
    [
        # build_pathfinder_file: prose next to an embedded file
        [TextContent(type="text", text="Saved."), TextContent(type="text", text="{}")],
        # one text block that is not the JSON of structured_content
        [TextContent(type="text", text="A summary written for the model.")],
    ],
)
async def test_a_result_whose_text_is_not_its_plain_json_is_returned_unchanged(
    content,
):
    """Rebuilding the result regenerates its text from structured_content.
    That is only safe when the text was exactly that JSON; anything else
    (a file plus prose) would be thrown away."""
    result = ToolResult(content=content, structured_content={"timestamp": T})
    assert await _through_middleware(result) is result


async def test_the_rebuilt_result_keeps_its_meta():
    """An array from a route without a response schema is wrapped as
    {"result": [...]}, and meta is what tells the client to unwrap it.
    Dropping it would hand the caller the wrapper instead of the list."""
    meta = {"fastmcp": {"wrap_result": True}}
    result = ToolResult(structured_content={"result": [{"timestamp": T}]}, meta=meta)
    rebuilt = await _through_middleware(result)
    assert rebuilt.meta == meta
    assert rebuilt.structured_content == {
        "result": [{"timestamp": T, "timestamp_utc": T_UTC}]
    }


async def test_a_result_without_a_timestamp_keeps_its_exact_text():
    """Most tools return no time at all. Their result must reach the client
    as the tool wrote it: same text, same structure."""
    body = {"label": "Zürich ❄", "share": 1.0, "tiny": 1e-7, "big": 2**70}
    result = ToolResult(structured_content=body)
    rebuilt = await _through_middleware(result)
    before, after = result.content[0], rebuilt.content[0]
    assert isinstance(before, TextContent) and isinstance(after, TextContent)
    assert after.text == before.text
    assert rebuilt.structured_content == body


# --- wiring and the guard against a missed field ---------------------------


async def test_build_mcp_registers_the_middleware_inside_the_declined_note(
    monkeypatch,
):
    from graphsenselib.mcp import GSMCPConfig, build_mcp
    from graphsenselib.web.app import create_spec_app

    monkeypatch.delenv("GS_MCP_SEARCH_NEIGHBORS__BASE_URL", raising=False)
    mcp, stack = build_mcp(create_spec_app(), GSMCPConfig())
    async with stack:
        kinds = [type(m) for m in mcp.middleware]
    assert UtcTimestampsMiddleware in kinds
    # added later = runs inside: it must see the result before the note
    assert kinds.index(UtcTimestampsMiddleware) > kinds.index(
        DeclinedBackendsNoteMiddleware
    )


# Integer properties of the REST spec that look like a time but are not a
# point in time in Unix seconds.
NOT_A_POINT_IN_TIME = {
    # nLockTime: a block height below 500,000,000, Unix seconds above; the
    # tx does not say which without that rule, so no date is shown
    "locktime",
}


def _is_integer(schema: dict) -> bool:
    return schema.get("type") == "integer" or any(
        s.get("type") == "integer" for s in schema.get("anyOf", [])
    )


def _integer_properties(node, found: dict[str, str]) -> None:
    if isinstance(node, dict):
        for name, schema in (node.get("properties") or {}).items():
            if isinstance(schema, dict) and _is_integer(schema):
                found[name] = found.get(name, "") + (schema.get("description") or "")
        for value in node.values():
            _integer_properties(value, found)
    elif isinstance(node, list):
        for value in node:
            _integer_properties(value, found)


def test_every_time_like_integer_in_the_rest_spec_is_classified(monkeypatch):
    """A new Unix-seconds field in a REST model would otherwise reach the
    model as a bare number, and the date bug comes back silently. Every
    integer property whose name says time or date, or whose description says
    Unix or epoch, must be in the allowlist or explicitly marked as not a
    point in time."""
    from graphsenselib.web.app import create_spec_app

    monkeypatch.delenv("GS_MCP_SEARCH_NEIGHBORS__BASE_URL", raising=False)
    found: dict[str, str] = {}
    _integer_properties(create_spec_app().openapi(), found)

    time_like = {
        name
        for name, description in found.items()
        if re.search(r"time|date", name)
        or name in KNOWN_TIMESTAMP_KEYS
        or re.search(r"unix|epoch", description, re.IGNORECASE)
    }
    unclassified = time_like - TIMESTAMP_KEYS - NOT_A_POINT_IN_TIME
    assert not unclassified, (
        f"{sorted(unclassified)}: add each to TIMESTAMP_KEYS in "
        "graphsenselib/mcp/timestamps.py if it is Unix seconds, or to "
        "NOT_A_POINT_IN_TIME in this file if it is not"
    )
    # and no allowlisted name is stale
    assert TIMESTAMP_KEYS <= time_like
    assert TIMESTAMP_KEYS == set(KNOWN_TIMESTAMP_KEYS)
