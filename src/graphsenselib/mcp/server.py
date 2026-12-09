from __future__ import annotations

import logging
from contextlib import AsyncExitStack, asynccontextmanager

from fastmcp import FastMCP
from fastmcp.skills.provider import SkillsDirectoryProvider
from fastmcp.server.transforms import ToolTransform
from fastmcp.tools.tool_transform import ArgTransformConfig, ToolTransformConfig
from mcp.types import Icon
from starlette.requests import Request as StarletteRequest
from starlette.responses import RedirectResponse
from starlette.routing import Route

from graphsenselib import __version__ as gs_version
from graphsenselib.mcp import curation as curation_mod
from graphsenselib.mcp.config import GSMCPConfig
from graphsenselib.mcp.declined import (
    DeclinedBackendsNoteMiddleware,
    networks_by_backend,
    record_declined,
)
from graphsenselib.mcp.disconnect import RespondAfterDisconnect
from graphsenselib.mcp.error_logging import ErrorLoggingMiddleware
from graphsenselib.mcp.pagesize import DEFAULT_PAGESIZE, PagesizeDefaultMiddleware
from graphsenselib.mcp.routes import make_component_fn, make_route_map_fn
from graphsenselib.mcp.timestamps import UtcTimestampsMiddleware
from graphsenselib.mcp.tools import register_custom_tools

logger = logging.getLogger(__name__)


class MCPBootstrapError(Exception):
    pass


def build_mcp(app, config: GSMCPConfig) -> tuple[FastMCP, AsyncExitStack]:
    """Build a FastMCP server from the given FastAPI app.

    Returns (mcp, stack). The stack owns async resources (notably the httpx
    client used by external tools) and must be entered before serving and
    exited on shutdown. When used via `attach_to_fastapi`, lifespan handles
    that automatically.
    """
    curation = curation_mod.load(config.resolved_curation_path())
    if config.strict_validation:
        curation_mod.validate_against_app(
            curation, curation_mod.collect_operation_ids(app)
        )

    route_map_fn = make_route_map_fn(curation)
    # Filled in by component_fn while from_fastapi walks the routes below.
    paged_tools: set[str] = set()
    component_fn = make_component_fn(curation, paged_tools)

    # serverInfo extras advertised in the initialize handshake, forwarded
    # through from_fastapi's **settings to the FastMCP constructor. Both
    # default to the bundled Iknaio branding (icon = the docs favicon) and can
    # be overridden or suppressed via config. Note: not all hosts read `icons`
    # (e.g. Mistral derives the connector icon from the origin favicon instead).
    icon_src = config.resolved_icon_url()
    icons = None
    if icon_src:
        sizes: list[str] | None = [str(s) for s in (config.icon_sizes or "").split()]
        sizes = sizes or None
        icons = [
            Icon(
                src=icon_src,
                mime_type=config.icon_mime_type,
                sizes=sizes,
            )
        ]

    mcp = FastMCP.from_fastapi(
        app=app,
        name="graphsense-mcp",
        version=gs_version,
        instructions=config.resolved_instructions(),
        route_map_fn=route_map_fn,
        mcp_component_fn=component_fn,
        website_url=config.website_url or None,
        icons=icons,
        # collects the backends a REST answer names as missing, for the
        # DeclinedBackendsNoteMiddleware below
        httpx_client_kwargs={"event_hooks": {"response": [record_declined]}},
    )

    # Publish the default in each generated tool's input schema and apply it
    # when the caller omits pagesize. component_fn populated paged_tools while
    # from_fastapi built the tools above.
    mcp.add_transform(
        ToolTransform(
            {
                name: ToolTransformConfig(
                    arguments={"pagesize": ArgTransformConfig(default=DEFAULT_PAGESIZE)}
                )
                for name in paged_tools
            }
        )
    )

    # Surface unhandled tool/resource/prompt exceptions to the graphsenselib.mcp
    # logger so the same handlers the REST app uses for incident notifications
    # (Slack/SMTP, set up in web/app.py:setup_logging) fire for MCP failures too.
    mcp.add_middleware(ErrorLoggingMiddleware())

    # An explicit null bypasses a schema default because the argument is
    # present. Default that case too, and reject JSON containers before HTTPX
    # can serialize an empty one as an omitted query parameter.
    mcp.add_middleware(PagesizeDefaultMiddleware(paged_tools))

    # A merged REST answer whose external backend did not answer is a 200
    # without that backend's networks; the model is told so in the result.
    mcp.add_middleware(DeclinedBackendsNoteMiddleware(networks_by_backend(app)))

    # Unix timestamps get a readable UTC date next to them. Added last, so it
    # runs innermost and sees the plain result before a declined note.
    mcp.add_middleware(UtcTimestampsMiddleware())

    # Consolidated tools receive (mcp, app, stack) but not the MCP config;
    # tools that build Pathfinder deep links (build_pathfinder_file's
    # `open_url`) read the base URL off app.state instead. None means the
    # open-url feature is off: the tool then neither mints the link nor
    # advertises it in its description. In auto mode the REST URL is set
    # too, and the tool mints the link only for downloads on that host.
    mode = config.pathfinder_open_url_mode
    app.state._graphsense_mcp_pathfinder_base_url = (
        config.pathfinder_base_url.rstrip("/") if mode != "off" else None
    )
    app.state._graphsense_mcp_pathfinder_rest_url = (
        config.pathfinder_rest_url.rstrip("/") if mode == "auto" else None
    )

    # The skills directory doubles as the Claude Code plugin root
    # (.claude-plugin/plugin.json); the provider only picks up subdirectories
    # holding a SKILL.md, so the manifest is not served.
    if config.skills_enabled:
        mcp.add_provider(SkillsDirectoryProvider(roots=config.resolved_skills_dir()))

    stack = AsyncExitStack()
    register_custom_tools(mcp, app, curation, config, stack)
    return mcp, stack


def attach_to_fastapi(app, config: GSMCPConfig) -> None:
    """Mount the MCP endpoint into the given FastAPI app at `config.path`.

    This is the supported way to deploy the MCP: one uvicorn process serves
    both REST and MCP. The MCP's own session-manager lifespan is composed
    with the app's existing lifespan, and the AsyncExitStack holding the
    external-tool httpx client is entered on startup / exited on shutdown.

    Calling this twice on the same app raises MCPBootstrapError.
    """
    if getattr(app.state, "_graphsense_mcp_attached", False):
        raise MCPBootstrapError("MCP is already attached to this FastAPI app")

    # The wrappers in tools/consolidated.py read this off `app.state` to
    # decide whether to dispatch in-process via ASGITransport (the default)
    # or to issue real HTTP requests against this base URL.
    app.state._graphsense_mcp_internal_base_url = config.internal_base_url

    mcp, stack = build_mcp(app, config)

    # FastMCP validates the request Host against an allowlist (DNS-rebinding
    # protection) and returns 421 for anything but localhost. Behind a reverse
    # proxy the Host is the public domain, so pass the configured allowed hosts
    # through.
    if config.allowed_hosts:
        mcp_asgi = mcp.http_app(
            path="/",
            stateless_http=config.stateless_http,
            allowed_hosts=config.allowed_hosts,
        )
    else:
        mcp_asgi = mcp.http_app(path="/", stateless_http=config.stateless_http)

    existing_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def composed_lifespan(app_):
        async with stack:
            async with mcp_asgi.lifespan(mcp_asgi):
                async with existing_lifespan(app_):
                    yield

    app.router.lifespan_context = composed_lifespan

    # Register an explicit trailing-slash redirect for the mount path with a
    # relative Location. Starlette's Mount default builds an absolute URL from
    # the incoming Host header, which leaks the upstream hostname when sat
    # behind a reverse proxy that sets Host to the internal upstream (e.g.,
    # APISIX with pass_host: node -> Location: http://gs-rest:9000/mcp/).
    # A relative Location keeps the client on the same origin.
    mount_path = config.path.rstrip("/")
    if mount_path:
        redirect_target = mount_path + "/"

        async def _trailing_slash_redirect(request: StarletteRequest):
            return RedirectResponse(url=redirect_target, status_code=307)

        app.router.routes.append(
            Route(
                mount_path,
                endpoint=_trailing_slash_redirect,
                methods=["GET", "POST", "DELETE", "HEAD", "OPTIONS"],
                include_in_schema=False,
            )
        )

    # Without the wrapper, a client hanging up mid tool call surfaces as
    # "RuntimeError: No response returned." in the REST middlewares above
    # (see mcp/disconnect.py). The lifespan above still uses mcp_asgi itself.
    app.mount(config.path, RespondAfterDisconnect(mcp_asgi))
    app.state._graphsense_mcp_attached = True
    logger.info("graphsense MCP mounted at %s", config.path)


def validate_curation(app, config: GSMCPConfig) -> list[str]:
    """Check the curation YAML against the given FastAPI app. Returns the
    list of problems (empty if valid). Does not raise — the CLI layer decides
    how to surface issues.
    """
    try:
        curation = curation_mod.load(config.resolved_curation_path())
    except curation_mod.CurationError as exc:
        return [str(exc)]

    try:
        curation_mod.validate_against_app(
            curation, curation_mod.collect_operation_ids(app)
        )
    except curation_mod.CurationError as exc:
        return [str(exc)]

    return []
