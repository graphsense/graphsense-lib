import re
from typing import Any, Dict, List, Optional, Tuple, Union

from graphsenselib.config.cassandra_async_config import CassandraConfig
from graphsenselib.config.config import SlackTopic
from graphsenselib.config.tagstore_config import TagStoreReaderConfig
from graphsenselib.defi.bridging.delegated import DELEGATED_BRIDGES
from pydantic import (
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings


# The bridges the readers look up by exact name in included_bridges. The
# local ones are read in defi/conversions.py (the thorchain and symbiosis
# literals there); the delegated ones come from their reader registry. Keep
# this the only list of them: startup validates included_bridges against it.
LOCAL_BRIDGES: Tuple[str, ...] = ("thorchain", "symbiosis")
KNOWN_BRIDGES: Tuple[str, ...] = tuple(sorted({*LOCAL_BRIDGES, *DELEGATED_BRIDGES}))


class SMTPConfig(BaseSettings):
    model_config = ConfigDict(populate_by_name=True)

    host: str = Field(..., description="SMTP server host")
    port: Optional[int] = Field(default=None, description="SMTP server port")
    username: Optional[str] = Field(default=None, description="SMTP username")
    password: Optional[str] = Field(default=None, description="SMTP password")
    from_addr: str = Field(..., alias="from", description="From email address")
    to: List[str] = Field(..., description="List of recipient email addresses")
    subject: str = Field(..., description="Email subject")
    secure: Optional[bool] = Field(default=None, description="Use secure connection")
    timeout: Optional[float] = Field(default=None, description="Connection timeout")
    level: str = Field(default="CRITICAL", description="Log level for SMTP handler")


class SlackNotificationConfig(BaseSettings):
    """How ERROR log lines reach the Slack "exceptions" topic.

    Sent from a background thread per worker (never from the request), and
    collapsed: the first line of an error is posted at once, repeats within
    the same clock-aligned window are posted as one count at its end.
    """

    window_s: int = Field(
        default=300,
        description="Window in seconds within which repeats of the same "
        "error are counted and posted as one summary; 0 posts every error "
        "line (still without blocking the request).",
    )
    traceback_lines: int = Field(
        default=30,
        description="Traceback lines kept in the posted message (the last "
        "ones; the full traceback stays in the log).",
    )
    queue_size: int = Field(
        default=1000,
        description="Error lines waiting to be sent per worker; beyond it "
        "they are counted and reported, not queued.",
    )
    coordinate_workers: bool = Field(
        default=True,
        description="Share first messages and counts between the workers "
        "through Redis (redis_url, else the file store's or the tag access "
        "logger's Redis when enabled). Without Redis each worker posts its "
        "own.",
    )
    redis_url: Optional[str] = Field(
        default=None, description="Redis for coordinate_workers."
    )


class LoggingConfig(BaseSettings):
    level: str = Field(default="INFO", description="Logging level")
    smtp: Optional[SMTPConfig] = Field(
        default=None, description="SMTP configuration for email logging"
    )
    slack: SlackNotificationConfig = Field(
        default_factory=SlackNotificationConfig,
        description="Slack notifications of ERROR log lines",
    )


class TagAccessLoggerConfig(BaseSettings):
    enabled: bool = Field(default=False, description="Enable tag access logging")
    prefix: str = Field(
        default="tag_access",
        description="Prefix for Redis keys used in tag access logging",
    )
    redis_url: Optional[str] = Field(
        default=None, description="Redis URL for tag access logging"
    )


class FileStoreConfig(BaseSettings):
    """Redis-backed download file store + the /download route.

    A general web feature: any handler can stash a file in the store and hand
    the user a short-lived, unguessable download link instead of streaming the
    payload back inline. Backed by Redis so it works across multiple REST
    workers. When disabled (the default) no route is registered and the
    feature degrades cleanly.
    """

    enabled: bool = Field(
        default=False,
        description="Enable the Redis-backed download file store and the "
        "/download route.",
    )
    redis_url: Optional[str] = Field(
        default=None,
        description="Redis URL backing the file store. Defaults to "
        "redis://localhost when enabled.",
    )
    download_path: str = Field(
        default="/download",
        description="URL path prefix; the route is served at "
        "{download_path}/{token} and is excluded from the OpenAPI spec.",
    )
    ttl_s: int = Field(
        default=1800,
        description="Seconds a stored file stays downloadable before Redis evicts it.",
    )
    max_file_bytes: int = Field(
        default=5 * 1024 * 1024,
        description="Hard upper bound on a single stored file; a larger "
        "payload is rejected.",
    )
    base_url: Optional[str] = Field(
        default=None,
        description="Explicit public base URL override for download links. "
        "When unset, the URL is derived per-request from X-Forwarded-Host/"
        "-Proto, falling back to the Host header.",
    )
    key_prefix: str = Field(
        default="gsrest:file:",
        description="Redis key namespace for stored files, so the store can "
        "share a Redis instance safely.",
    )
    embed_resource: bool = Field(
        default=True,
        description="When a download link is produced, also return the file "
        "as an embedded MCP resource (an inline attachment good clients "
        "render). Set false to deliver only the link — smaller tool "
        "responses. When a link cannot be produced the file is always "
        "embedded as a fallback, so the tool never returns no file at all.",
    )


# external_backends and its backends accept keys they do not know, like the
# top level (GSRestConfig): a config file is shared by the images that run
# side by side during a rollout, and an older image must not refuse a key a
# newer one added. Startup warns about every unknown key (web/app.py), so a
# misspelling is not silent.
_TOLERANT = ConfigDict(extra="allow")


class ExternalBackendConfig(BaseSettings):
    """One external chain-data backend serving one network (see
    middleware/external_backends.py)."""

    model_config = _TOLERANT

    url: str = Field(..., description="Base URL of the external backend")
    api_key: Optional[str] = Field(
        default=None,
        description="Optional Authorization header value sent to the backend",
    )


class ExternalBackendsConfig(BaseSettings):
    """Networks served by GraphSense-API-compatible external backends
    instead of a Cassandra keyspace (see middleware/external_backends.py)."""

    model_config = _TOLERANT

    enabled: bool = Field(
        default=False,
        description="Master toggle; when false every request is served "
        "locally exactly as without this feature",
    )
    networks: Dict[str, ExternalBackendConfig] = Field(
        default_factory=dict,
        description="Externally served networks, keyed by the lowercase "
        "network code (e.g. bnb)",
    )
    timeout_s: float = Field(
        default=60.0, description="HTTP timeout towards the backends"
    )
    merge_timeout_s: float = Field(
        default=5.0,
        description="HTTP timeout of a merge fan-out call (/stats, "
        "/capabilities, /search, related_addresses, delegated_conversions). "
        "A backend that does not answer within it is left out of the merged "
        "answer, so a hung backend cannot hold up the core networks for the "
        "full timeout_s. The adapter answers these in under 1 s cold.",
    )
    failure_skip_s: float = Field(
        default=30.0,
        ge=0.0,
        description="After a backend could not be reached or did not answer "
        "in time, merges leave it out for this long without asking it, so a "
        "hung backend costs the core networks merge_timeout_s once per window "
        "instead of on every request. Any answer of the backend ends the "
        "window early. 0 asks it on every merge.",
    )
    merge_related_addresses: bool = Field(
        default=True,
        description="Rule 5: a locally served network's related_addresses "
        "(pubkey) also lists the address's twins on the externally served "
        "networks, asked from the backends; false keeps the local answer alone",
    )
    delegated_conversions: Dict[str, ExternalBackendConfig] = Field(
        default_factory=dict,
        description="Rule 6: locally served networks, keyed by the lowercase "
        "network code (e.g. eth), whose GET /{network}/txs/{tx}/conversions "
        "has this backend pair the bridges graphsense-lib finds only half of "
        "(each bridge of DELEGATED_BRIDGES in defi/bridging/delegated.py, "
        "once its name is in included_bridges). Only a tx with such a half "
        "bridge asks "
        "the backend, which must answer GET /{network}/txs/{tx}/conversions "
        "for that network within merge_timeout_s. Without its answer the half "
        "bridge is served. Empty: nothing is paired.",
    )
    consumer_header: str = Field(
        default="X-Username",
        description="Incoming header carrying the gateway-asserted user "
        "identity; its value is relayed to the backends as "
        "X-Consumer-Username so they can pace and attribute per user. Empty "
        "disables the relay.",
    )


class NotificationsConfig(BaseSettings):
    """Address notifications: the /notifications/* routes, forwarded to the
    gs-notifications service (web/routes/notifications.py).

    The service owns the data and the rules; this app only adds typed routes
    in front of it, so the dashboard and API clients talk to one API. When
    disabled (the default) no route is registered.
    """

    enabled: bool = Field(
        default=False, description="Register the /notifications/* routes."
    )
    url: Optional[str] = Field(
        default=None,
        description="Base URL of the gs-notifications service on the internal "
        "network, e.g. http://gs-notifications:8000. Required when enabled.",
    )
    timeout_s: float = Field(
        default=30.0,
        description="HTTP timeout towards the service. Subscribing looks the "
        "address up in this API first, so allow for a slow lookup.",
    )
    forward_headers: List[str] = Field(
        default_factory=lambda: ["X-Username", "X-User-Roles"],
        description="Gateway headers passed on to the service: the user "
        "identity and the roles it gates networks with. Nothing else is "
        "forwarded.",
    )
    service_token: Optional[SecretStr] = Field(
        default=None,
        description="Shared secret sent to the service with every forwarded "
        "call (in service_token_header), so it trusts the identity headers "
        "only from this app. Must equal the service's identity.service_token. "
        "Unset or blank: not sent.",
    )
    service_token_header: str = Field(
        default="X-Service-Token",
        description="Header carrying service_token.",
    )
    include_in_schema: bool = Field(
        default=False,
        description="List the routes in the OpenAPI spec (and so in the "
        "generated clients). Off: they are not in openapi.json or the "
        "clients, but still answer any caller the gateway lets through (API "
        "key, or login with the notifications role). Beta, may change.",
    )

    @field_validator("service_token", mode="before")
    @classmethod
    def _blank_token_is_none(cls, v: Any) -> Any:
        # Compose passes an unset token as "": not sent, not an empty secret.
        if isinstance(v, str) and not v.strip():
            return None
        return v

    @model_validator(mode="after")
    def _url_when_enabled(self) -> "NotificationsConfig":
        if self.enabled and not self.url:
            raise ValueError("notifications.url is required when enabled")
        return self


class CurrencyRolesConfig(BaseSettings):
    """Gate externally served currencies on the gateway's roles header (see
    middleware/currency_roles.py). The role names are an IAM contract: a new
    network gets its ``currency-<code>`` role in Keycloak, nothing changes
    here unless ``gated_currencies`` is pinned explicitly."""

    roles_header: str = Field(
        default="X-User-Roles", description="Header name to parse"
    )
    currency_role_prefix: str = Field(
        default="currency-", description="Prefix of the per-currency roles"
    )
    gated_currencies: Optional[List[str]] = Field(
        default=None,
        description="Currencies that require the role; unset = every network "
        "served by an external backend (external_backends.networks). Others "
        "are open",
    )
    enforce_currency_roles: bool = Field(
        default=True,
        description="Kill switch: false disables the gate without a redeploy "
        "(local development has no gateway and therefore no header)",
    )


class GSRestConfig(BaseSettings):
    model_config = ConfigDict(env_prefix="GSREST_", case_sensitive=False, extra="allow")

    environment: Optional[str] = Field(default=None, description="Environment name")
    logging: LoggingConfig = Field(
        default_factory=LoggingConfig, description="Logging configuration"
    )
    database: Optional[CassandraConfig] = Field(
        default_factory=CassandraConfig, description="Database configuration"
    )
    tagstore: Optional[TagStoreReaderConfig] = Field(
        default=None,
        alias="gs-tagstore",
        description="Tagstore configuration (optional)",
    )
    ALLOWED_ORIGINS: Union[str, List[str]] = Field(
        default="*", description="CORS allowed origins"
    )
    hide_private_tags: bool = Field(
        default=False, description="Whether to hide private tags"
    )
    show_private_tags: Optional[Dict[str, Any]] = Field(
        default=None, description="Show private tags configuration"
    )
    tagstore_group_access: Dict[str, Dict[str, Any]] = Field(
        default_factory=dict,
        description=(
            "Additional tagstore access groups and who sees their tags: "
            "{<group>: {on_header: {<header>: <regex>}}}, every header must be "
            "present and match (from its start, like show_private_tags). "
            "Callers without a match do not see these tags at all."
        ),
    )

    @field_validator("tagstore_group_access")
    @classmethod
    def _group_access_names_a_header(
        cls, v: Dict[str, Dict[str, Any]]
    ) -> Dict[str, Dict[str, Any]]:
        # An entry without headers would match every caller.
        for group, access in v.items():
            on_header = access.get("on_header")
            if not isinstance(on_header, dict) or not on_header:
                raise ValueError(f"tagstore_group_access.{group} needs on_header")
            for regex in on_header.values():
                try:
                    re.compile(regex)
                except (re.error, TypeError) as e:
                    raise ValueError(
                        f"tagstore_group_access.{group}: invalid regex {regex!r}"
                    ) from e
        return v

    tag_list_max_items: Optional[int] = Field(
        default=None,
        ge=1,
        description=(
            "How far the tag listings by actor and by label page: the first N "
            "tags, then next_page is empty and deeper pages are refused (400). "
            "Unset: no limit. Callers matching tag_list_unrestricted page on."
        ),
    )
    tag_list_unrestricted: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Callers not bound by tag_list_max_items, matched like "
            "show_private_tags: {on_header: {<header>: <regex>}}, every header "
            "must be present and match."
        ),
    )
    address_links_request_timeout: float = Field(
        default=30, description="Timeout for address links requests endpoint"
    )
    max_bulk_items: int = Field(
        default=10_000,
        description=(
            "Maximum number of items accepted per key list by the bulk endpoints. "
            "Bounds the per-request coroutine fan-out in routes/bulk.py; 0 disables "
            "the check."
        ),
    )
    max_request_body_bytes: int = Field(
        default=8 * 1024 * 1024,
        description=(
            "Maximum accepted request body size in bytes; larger requests are "
            "rejected with 413 before the body is parsed. 0 disables the check."
        ),
    )
    include_pubkey_derived_tags: bool = Field(
        default=True,
        description="Include pubkey derived tags in tag summaries and lists",
    )
    tag_summary_only_propagate_high_confidence_actors: bool = Field(
        default=True,
        description=(
            "Only propagate high confidence actors in tag summaries; also limits "
            "the actors lists of addresses and clusters to actor-type tags"
        ),
    )
    user_tag_reporting_acl_group: str = Field(
        default="develop",
        alias="user-tag-reporting-acl-group",
        description="ACL group for user tag reporting",
    )
    enable_user_tag_reporting: bool = Field(
        default=False,
        alias="enable-user-tag-reporting",
        description="Enable user tag reporting functionality",
    )
    privacy_preserving_tag_notifications: bool = Field(
        default=True,
        description="Enable privacy preserving tag notifications",
    )
    included_bridges: Tuple[str, ...] = Field(
        default_factory=tuple,
        description="Included bridges in tx conversions, by name "
        f"(case-sensitive): {', '.join(KNOWN_BRIDGES)}. An unknown name is "
        "warned about at startup and enables nothing.",
    )
    cow_protocol_swaps: bool = Field(
        default=True,
        description="Report the orders of CoW Protocol settlements as swaps in "
        "tx conversions (false: settlements yield no conversions)",
    )
    block_by_date_use_linear_search: bool = Field(
        default=False,
        description="Use linear search for block by date queries",
    )

    disable_auth: bool = Field(
        default=False,
        description="Disable API key authentication (removes security scheme from OpenAPI spec)",
    )

    ensure_tagstore_schema_on_startup: bool = Field(
        default=False,
        alias="ensure-tagstore-schema-on-startup",
        description=(
            "Initialize TagStore schema during REST startup when required tables/views "
            "are missing"
        ),
    )
    docs_logo_url: Optional[str] = Field(
        default=None, description="Custom logo URL shown in Swagger UI and ReDoc"
    )
    docs_favicon_url: Optional[str] = Field(
        default=None, description="Custom favicon URL shown in Swagger UI and ReDoc"
    )
    docs_swagger_crosslink_url: Optional[str] = Field(
        default="/docs",
        description="URL linked from Swagger UI docs page",
    )
    docs_swagger_crosslink_label: str = Field(
        default="ReDoc",
        description="Label for cross-link shown on Swagger UI docs page",
    )
    docs_redoc_crosslink_url: Optional[str] = Field(
        default="/ui",
        description="URL linked from ReDoc docs page",
    )
    docs_redoc_crosslink_label: str = Field(
        default="Try the API",
        description="Label for cross-link shown on ReDoc docs page",
    )
    docs_external_url: Optional[str] = Field(
        default=None,
        description="External docs URL linked from Swagger UI and ReDoc pages",
    )
    docs_external_label: str = Field(
        default="External Docs",
        description="Label for external docs URL shown on docs pages",
    )
    docs_python_client_url: Optional[str] = Field(
        default="https://github.com/graphsense/graphsense-lib/tree/master/clients/python",
        description="Python client docs URL linked from Swagger UI and ReDoc pages",
    )
    docs_python_client_label: str = Field(
        default="Python Client Docs",
        description="Label for Python client docs URL shown on docs pages",
    )
    docs_contact_name: str = Field(
        default="Iknaio Cryptoasset Analytics GmbH",
        description="Contact name shown in OpenAPI info.contact",
    )
    docs_contact_email: str = Field(
        default="contact@iknaio.com",
        description="Contact email shown in OpenAPI info.contact",
    )
    docs_contact_url: str = Field(
        default="https://www.iknaio.com/",
        description="Contact website shown in OpenAPI info.contact",
    )
    docs_mcp_auth_note: Optional[str] = Field(
        default=(
            "**Authentication:** the MCP endpoint is protected by OAuth. "
            "When adding the connector in your assistant, use the client ID "
            "`iknaio-mcp`."
        ),
        description=(
            "Authentication note appended to the 'AI assistant access (MCP)' "
            "section of the API docs. Tells users the OAuth client ID needed "
            "when adding the connector. Set to an empty string to omit it "
            "(e.g. for deployments without OAuth or with a different client ID)."
        ),
    )

    plugins: List[str] = Field(
        default_factory=list, description="List of plugin modules to load"
    )
    slack_topics: Dict[str, SlackTopic] = Field(
        default_factory=dict,
        description="Slack topics/hooks for REST app (e.g. exceptions, info)",
    )
    slack_info_hook: Dict[str, SlackTopic] = Field(
        default_factory=dict, description="Slack info hook"
    )

    tag_access_logger: Optional[TagAccessLoggerConfig] = Field(
        default=None, description="Tag access logger configuration"
    )

    file_store: Optional[FileStoreConfig] = Field(
        default=None, description="Download file store configuration"
    )

    notifications: Optional[NotificationsConfig] = Field(
        default=None, description="Address notifications (gs-notifications)"
    )

    external_backends: Optional[ExternalBackendsConfig] = Field(
        default=None,
        description="Networks served by external GraphSense-API-compatible "
        "backends (middleware/external_backends.py)",
    )

    auth: Optional[CurrencyRolesConfig] = Field(
        default=None,
        description="Role-based gating of externally served currencies "
        "(middleware/currency_roles.py); unset = defaults, i.e. enforced for "
        "every external-backend network",
    )

    @model_validator(mode="after")
    def load_tagstore_from_env(self) -> "GSRestConfig":
        """Populate tagstore from GRAPHSENSE_TAGSTORE_READ_* env vars when unset."""
        if self.tagstore is not None:
            return self

        try:
            self.tagstore = TagStoreReaderConfig()
        except ValidationError:
            # No valid env-provided tagstore config; keep optional field unset.
            return self

        return self

    def get_plugin_config(self, plugin_name: str) -> Optional[Dict[str, Any]]:
        """Get configuration for a specific plugin"""
        return getattr(self, plugin_name, None)

    def get_max_concurrency_bulk(self, operation_name: str, default: int = 10) -> int:
        """Get max concurrency for bulk operations with fallback to defaults"""
        config_key = f"max_concurrency_bulk_{operation_name}"
        # First check if it's set as a direct attribute (from extra fields)
        if hasattr(self, config_key):
            return getattr(self, config_key)
        # Then check database config if it exists
        if self.database and hasattr(self.database, config_key):
            return getattr(self.database, config_key)
        # Fall back to default
        return default

    def get_slack_hooks_by_topic(self, topic: str) -> Optional[SlackTopic]:
        return self.slack_topics.get(topic)

    @classmethod
    def from_dict(cls, config_dict: Dict[str, Any]) -> "GSRestConfig":
        """Create config from dictionary (for backward compatibility with YAML loading)"""
        # Handle nested logging config
        if "logging" in config_dict and isinstance(config_dict["logging"], dict):
            logging_config = config_dict["logging"].copy()
            # Handle nested SMTP config
            if "smtp" in logging_config and isinstance(logging_config["smtp"], dict):
                logging_config["smtp"] = SMTPConfig(**logging_config["smtp"])
            config_dict["logging"] = LoggingConfig(**logging_config)

        # Handle nested database config
        if "database" in config_dict and isinstance(config_dict["database"], dict):
            config_dict["database"] = CassandraConfig(**config_dict["database"])

        # Handle nested tagstore config (with gs-tagstore key)
        if "gs-tagstore" in config_dict and isinstance(
            config_dict["gs-tagstore"], dict
        ):
            config_dict["gs-tagstore"] = TagStoreReaderConfig(
                **config_dict["gs-tagstore"]
            )

        if "slack_topics" in config_dict and isinstance(
            config_dict["slack_topics"], dict
        ):
            converted_topics = {}
            for topic_name, topic_data in config_dict["slack_topics"].items():
                if isinstance(topic_data, dict):
                    converted_topics[topic_name] = SlackTopic(**topic_data)
                else:
                    converted_topics[topic_name] = topic_data
            config_dict["slack_topics"] = converted_topics

        return cls(**config_dict)
