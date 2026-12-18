"""Base utilities for FastAPI routes"""

import functools
import logging
import re
from datetime import datetime
from typing import Annotated, Any, Dict, Optional

from fastapi import Depends, Header, Request
from fastapi.routing import APIRoute
from starlette.responses import Response

from graphsenselib.errors import BadUserInputException
from graphsenselib.web.config import GSRestConfig
from graphsenselib.web.dependencies import ServiceContainer
from graphsenselib.web.middleware.currency_roles import parse_roles
from graphsenselib.web.service import ServiceContext

logger = logging.getLogger(__name__)

ROLES_HEADER = "X-Consumer-Groups"


class PluginRoute(APIRoute):
    """Custom route class that automatically applies plugin before_response hooks.

    Routes return raw result objects; this class applies hooks and serializes.
    StreamingResponse (bulk routes) passes through untouched.
    """

    def __init__(self, path: str, endpoint, **kwargs):
        original_endpoint = endpoint

        @functools.wraps(original_endpoint)
        async def plugin_endpoint(**deps):
            result = await original_endpoint(**deps)
            if isinstance(result, Response):
                return result
            request = deps.get("request")
            if request:
                apply_plugin_hooks(request, result)
            return to_json_response(result)

        super().__init__(path, plugin_endpoint, **kwargs)


def make_ctx(
    request: Request,
    services: ServiceContainer,
    tagstore_groups: list[str],
    **kwargs,
) -> ServiceContext:
    return ServiceContext(
        services=services,
        tagstore_groups=tagstore_groups,
        config=request.app.state.config,
        **kwargs,
    )


def apply_plugin_hooks(request: Request, result):
    """Apply plugin response hooks to a result.

    This function iterates through registered plugins and calls their
    before_response hooks, allowing plugins to modify the response.
    """
    plugins = getattr(request.app.state, "plugins", [])
    plugin_contexts = getattr(request.app.state, "plugin_contexts", {})
    for plugin in plugins:
        if hasattr(plugin, "before_response"):
            ctx = plugin_contexts.get(plugin.__module__, {})
            plugin.before_response(ctx, request, result)


def get_config(request: Request) -> GSRestConfig:
    """Get application config"""
    return request.app.state.config


def get_services(request: Request) -> ServiceContainer:
    """Get service container"""
    return request.app.state.services


def get_username(
    x_consumer_username: Annotated[
        Optional[str], Header(include_in_schema=False)
    ] = None,
) -> Optional[str]:
    """Extract username from header"""
    return x_consumer_username


def _headers_match(request: Request, conf: Optional[Dict[str, Any]]) -> bool:
    """True if every header in conf["on_header"] is present and matches its
    regex (plugin-set header modifications first, then the request's)."""
    if not conf:
        return False
    # Get header modifications from plugin middleware (if any)
    header_mods = getattr(request.state, "plugin_state", {})
    matched = True
    for k, v in conf.get("on_header", {}).items():
        hval = header_mods.get(k) or request.headers.get(k, None)
        if not hval:
            return False
        matched = matched and bool(re.match(re.compile(v), hval))
    return matched


def get_show_private_tags(
    request: Request,
) -> bool:
    """Determine if private tags should be shown based on config and headers"""
    config = request.app.state.config
    show_private_tags = _headers_match(request, config.show_private_tags or None)

    # Store in request state for other dependencies
    request.state.show_private_tags = show_private_tags
    return show_private_tags


def get_tag_list_max_items(request: Request) -> Optional[int]:
    """How many tags the listings by actor and by label page through for this
    caller: tag_list_max_items, or None (no limit) for callers matching
    tag_list_unrestricted or when no limit is configured."""
    config = request.app.state.config
    limit = getattr(config, "tag_list_max_items", None)
    if limit is None:
        return None
    if _headers_match(request, getattr(config, "tag_list_unrestricted", None)):
        return None
    return limit


def _groups_from_roles(request: Request) -> list[str]:
    """Access groups named by the caller's roles (tagstore_group_role_prefix).
    "private" is left out: only show_private_tags opens it."""
    prefix = getattr(request.app.state.config, "tagstore_group_role_prefix", None)
    if not prefix:
        return []
    # The obfuscation plugin replaces the header: such a caller has no roles.
    header_mods = getattr(request.state, "plugin_state", {})
    header = header_mods.get(ROLES_HEADER) or request.headers.get(ROLES_HEADER)
    groups = {r[len(prefix) :] for r in parse_roles(header) if r.startswith(prefix)}
    return sorted(groups - {"", "private"})


def get_tagstore_access_groups(
    request: Request,
    show_private: bool = Depends(get_show_private_tags),
) -> list[str]:
    """Get tagstore access groups based on request"""
    config = request.app.state.config
    groups = ["public"]
    if show_private:
        groups.append("private")
    groups.append(config.user_tag_reporting_acl_group)
    groups.extend(g for g in _groups_from_roles(request) if g not in groups)
    return groups


async def get_ctx(
    request: Request,
    services: ServiceContainer = Depends(get_services),
    tagstore_groups: list[str] = Depends(get_tagstore_access_groups),
) -> ServiceContext:
    return make_ctx(request, services, tagstore_groups)


async def get_ctx_no_tags(
    request: Request,
    services: ServiceContainer = Depends(get_services),
) -> ServiceContext:
    return make_ctx(request, services, [])


def should_obfuscate_private_tags(request: Request) -> bool:
    """Check if private tags should be obfuscated"""
    from graphsenselib.web.builtin.plugins.obfuscate_tags.obfuscate_tags import (
        GROUPS_HEADER_NAME,
        OBFUSCATION_MARKER_GROUP,
    )

    # Check header modifications from middleware
    header_mods = getattr(request.state, "plugin_state", {})
    if header_mods.get(GROUPS_HEADER_NAME) == OBFUSCATION_MARKER_GROUP:
        return True

    return request.headers.get(GROUPS_HEADER_NAME, "") == OBFUSCATION_MARKER_GROUP


def parse_datetime(dt_str: Optional[str]) -> Optional[datetime]:
    """Parse datetime string to datetime object"""
    if dt_str is None:
        return None
    from dateutil import parser

    try:
        return parser.parse(dt_str)
    except (parser.ParserError, ValueError, OverflowError) as exc:
        raise BadUserInputException(
            "Invalid datetime format. Expected an ISO 8601 date/time like "
            "2024-01-31 or 2024-01-31T12:34:56Z."
        ) from exc


def to_json_response(result: Any) -> dict:
    """Convert API model result to JSON-serializable dict.

    Handles both old OpenAPI models (with to_dict()) and new Pydantic models
    (with model_dump()).
    """
    if result is None:
        return {}
    elif isinstance(result, list):
        return [_model_to_dict(d) for d in result]
    else:
        return _model_to_dict(result)


def _model_to_dict(obj: Any) -> Any:
    """Convert a single model to dict."""
    # Prefer to_dict() for compatibility with both old and new models
    if hasattr(obj, "to_dict"):
        return obj.to_dict()
    # Fallback for other Pydantic models
    elif hasattr(obj, "model_dump"):
        return obj.model_dump(exclude_none=True)
    return obj


def parse_comma_separated_ints(value: Optional[str]) -> Optional[list[int]]:
    """Parse comma-separated string of integers into a list of integers.

    Used for query params like only_ids that accept CSV format.
    """
    if value is None:
        return None
    if value.strip() == "":
        return None
    try:
        return [int(x.strip()) for x in value.split(",") if x.strip()]
    except ValueError as exc:
        raise BadUserInputException(
            "Invalid format for only_ids. Expected comma separated integers"
        ) from exc


def parse_comma_separated_strings(value: Optional[str]) -> Optional[list[str]]:
    """Parse comma-separated string into a list of strings.

    Used for query params like only_ids that accept CSV format.
    """
    if value is None:
        return None
    if value.strip() == "":
        return None
    return [x.strip() for x in value.split(",") if x.strip()]


def normalize_page(page: Optional[str]) -> Optional[str]:
    """Convert empty string to None for pagination parameter.

    FastAPI doesn't distinguish between missing params and empty strings,
    so this normalizes empty strings to None for consistent pagination handling.
    """
    if page is not None and page.strip() == "":
        return None
    return page
