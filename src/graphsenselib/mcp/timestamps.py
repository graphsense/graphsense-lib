"""Write a readable UTC date next to every Unix timestamp in a tool result.

The REST models give points in time as Unix epoch seconds
(``"timestamp": 1791482279``). A model reading a tool result turns those into
calendar dates itself and gets some of them wrong, in our tests always by one
day. With the date written next to the number it quotes the date.

``add_utc_siblings`` puts ``<key>_utc`` (ISO 8601, UTC, ``Z``) directly after
each allowlisted key; the integer stays, so nothing that reads it breaks.
``UtcTimestampsMiddleware`` applies it to the result of every tool, generated
(``FastMCP.from_fastapi``) or consolidated. It rebuilds a result only when its
single text block is the JSON of its structured content, so the two stay in
sync. Every other result passes unchanged: an error, ``build_pathfinder_file``
(a file plus prose), and a function tool that returns a bare list, whose text
is the list while its structured content is ``{"result": [...]}``. No tool
returns a bare list today; one that does must return a dict to get the dates.
The MCP output schemas are open, so the extra keys validate without changing
them.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import ToolResult
from mcp.types import TextContent

# Keys whose integer value is a point in time in Unix seconds, wherever they
# occur in a REST model (web/models/). An explicit list, not a pattern:
# `locktime`, heights and counts are integers too. tests/mcp/test_timestamps.py
# checks the REST spec for time-like integers missing here.
TIMESTAMP_KEYS = frozenset(
    {
        "timestamp",
        "before_timestamp",
        "after_timestamp",
        "timestamp_min",
        "timestamp_max",
        "first_usage",
        "last_usage",
        "lastmod",
    }
)

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _utc(seconds: int) -> Optional[str]:
    """`seconds` as e.g. 2026-10-08T17:57:59Z; None when it cannot be a date
    (negative, or past what datetime represents)."""
    if seconds < 0:
        return None
    try:
        return (_EPOCH + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")
    except OverflowError:
        return None


def add_utc_siblings(obj: Any) -> Any:
    """A copy of `obj` with `<key>_utc` after each allowlisted integer key, at
    any depth. An existing `<key>_utc` is kept as it is."""
    if isinstance(obj, list):
        return [add_utc_siblings(item) for item in obj]
    if not isinstance(obj, dict):
        return obj
    out: dict[str, Any] = {}
    for key, value in obj.items():
        out[key] = add_utc_siblings(value)
        sibling = f"{key}_utc"
        if (
            key in TIMESTAMP_KEYS
            and isinstance(value, int)
            and not isinstance(value, bool)
            and sibling not in obj
        ):
            date = _utc(value)
            if date is not None:
                out[sibling] = date
    return out


class UtcTimestampsMiddleware(Middleware):
    """Add `_utc` siblings to a tool result whose text is its plain JSON."""

    async def on_call_tool(
        self, context: MiddlewareContext, call_next: CallNext
    ) -> Any:
        result = await call_next(context)
        if (
            result.is_error
            or result.structured_content is None
            or len(result.content) != 1
            or not isinstance(result.content[0], TextContent)
        ):
            return result
        try:
            plain = json.loads(result.content[0].text) == result.structured_content
        except ValueError:
            return result
        if not plain:
            return result
        return ToolResult(
            structured_content=add_utc_siblings(result.structured_content),
            meta=result.meta,
        )
