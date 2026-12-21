"""Find our actor for an entity named by an external tag source.

An external source has its own ids ("entities") for the organisations we call
actors. Without a match the same organisation shows up twice. Order:

1. `<provider>_ids` in the actor's context, set by hand; always wins.
2. The website's host, against the actor's uri and uris.
3. The Twitter account, if the website finds nothing.

A wrong owner is worse than none: whatever is ambiguous matches no actor.
"""

import asyncio
import json
import logging
import re
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    Iterable,
    List,
    NamedTuple,
    Optional,
    Set,
    Tuple,
)
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

RELOAD_INTERVAL_S = 3600
# After a failed load, before the next attempt.
RETRY_INTERVAL_S = 60

MATCHED_BY_ID = "id"
MATCHED_BY_WEBSITE = "website"
MATCHED_BY_TWITTER = "twitter"
CONFLICT = "conflict"
NO_MATCH = "no_match"

_IDS_SUFFIX = "_ids"
_HOST_PREFIXES = ("www.", "app.")
# Paths of a site's own front page: none, a language, "home", "index.html".
_FRONT_PAGE = re.compile(r"(?:[a-z]{2}(?:-[a-z]{2})?|home|index\.\w+)?", re.I)
_TWITTER_HOSTS = ("twitter.com", "x.com", "mobile.twitter.com")
_TWITTER_HANDLE = re.compile(r"\w{1,20}", re.ASCII)


class ActorReference(NamedTuple):
    """The columns of an actor the matching needs."""

    id: str
    uri: Optional[str]
    context: Optional[str]


@dataclass(frozen=True)
class ExternalEntity:
    provider: str
    id: str
    name: Optional[str] = None
    website: Optional[str] = None
    twitter: Optional[str] = None


@dataclass(frozen=True)
class ActorMatch:
    """`actor_id` is None for CONFLICT and NO_MATCH; `candidates` are the
    actors of a conflict."""

    outcome: str
    actor_id: Optional[str] = None
    candidates: Tuple[str, ...] = ()


def _split_url(url: Any) -> Tuple[Optional[str], str]:
    """Host without www./app. and path of a URL, with or without scheme."""
    if not isinstance(url, str) or not url.strip():
        return None, ""
    url = url.strip()
    try:
        parts = urlsplit(url if "://" in url else f"https://{url}")
        host = (parts.hostname or "").rstrip(".")
    except ValueError:
        return None, ""
    for prefix in _HOST_PREFIXES:
        # not down to a bare top-level domain ("app.com")
        if host.startswith(prefix) and "." in host[len(prefix) :]:
            host = host[len(prefix) :]
    return (host, parts.path.strip("/")) if "." in host else (None, "")


def website_host(url: Any) -> Optional[str]:
    """Host of a URL that is somebody's own site, else None.

    A deeper path is mostly a page about the actor on somebody else's site (a
    press release, an article, a wiki), and its host would name the wrong one.
    """
    host, path = _split_url(url)
    return host if _FRONT_PAGE.fullmatch(path) else None


def twitter_account(value: Any) -> Optional[str]:
    """Lower-case account name of a profile URL, "@name" or "name"."""
    if not isinstance(value, str):
        return None
    value = value.strip()
    if "/" in value.strip("/"):
        host, path = _split_url(value)
        if host not in _TWITTER_HOSTS:
            return None
        value = path.split("/")[0]
    value = value.strip("/").removeprefix("@")
    return value.lower() if _TWITTER_HANDLE.fullmatch(value) else None


def _texts(value: Any) -> List[str]:
    return [v for v in value if isinstance(v, str)] if isinstance(value, list) else []


def _only(actors: Set[str]) -> Optional[str]:
    return next(iter(actors)) if len(actors) == 1 else None


@dataclass
class ActorMatchTable:
    """Lookup tables over all actors; see the module docstring."""

    by_external_id: Dict[Tuple[str, str], Set[str]] = field(
        default_factory=lambda: defaultdict(set)
    )
    # Actors with the host as their own site, and with any URL on it. A host
    # that several actors use in any way identifies none of them.
    by_site: Dict[str, Set[str]] = field(default_factory=lambda: defaultdict(set))
    by_any_url: Dict[str, Set[str]] = field(default_factory=lambda: defaultdict(set))
    by_twitter: Dict[str, Set[str]] = field(default_factory=lambda: defaultdict(set))

    @classmethod
    def build(cls, actors: Iterable[ActorReference]) -> "ActorMatchTable":
        table = cls()
        for actor in actors:
            table._add(actor)
        return table

    def _add(self, actor: ActorReference) -> None:
        try:
            context = json.loads(actor.context) if actor.context else {}
        except ValueError:
            context = {}
        if not isinstance(context, dict):
            context = {}

        for key, value in context.items():
            if key.endswith(_IDS_SUFFIX):
                provider = key[: -len(_IDS_SUFFIX)]
                for external_id in _texts(value):
                    self.by_external_id[(provider, external_id.strip().lower())].add(
                        actor.id
                    )

        for url in [actor.uri, *_texts(context.get("uris"))]:
            host, _ = _split_url(url)
            if host:
                self.by_any_url[host].add(actor.id)
            site = website_host(url)
            if site:
                self.by_site[site].add(actor.id)

        # several accounts are comma-separated
        handles = context.get("twitter_handle")
        for handle in handles.split(",") if isinstance(handles, str) else []:
            account = twitter_account(handle)
            if account:
                self.by_twitter[account].add(actor.id)

    def match(self, entity: ExternalEntity) -> ActorMatch:
        by_id = self.by_external_id.get(
            (entity.provider.lower(), entity.id.strip().lower()), set()
        )
        if len(by_id) > 1:
            return ActorMatch(CONFLICT, candidates=tuple(sorted(by_id)))
        if by_id:
            return ActorMatch(MATCHED_BY_ID, _only(by_id))

        host = website_host(entity.website)
        site = None
        if host and len(self.by_any_url.get(host, ())) == 1:
            site = _only(self.by_site.get(host, set()))
        account = twitter_account(entity.twitter)
        twitter = _only(self.by_twitter.get(account, set())) if account else None

        if site and twitter and site != twitter:
            return ActorMatch(CONFLICT, candidates=tuple(sorted((site, twitter))))
        if site:
            return ActorMatch(MATCHED_BY_WEBSITE, site)
        if twitter:
            return ActorMatch(MATCHED_BY_TWITTER, twitter)
        return ActorMatch(NO_MATCH)


class ExternalActorMatcher:
    """Matches against a table of all actors kept in memory.

    `load_actors` reads them (TagstoreDbAsync.get_actor_references). The table
    is reloaded hourly; if that fails the old one stays in use, and before the
    first successful load nothing matches.
    """

    def __init__(
        self,
        load_actors: Callable[[], Awaitable[Iterable[ActorReference]]],
        reload_interval_s: float = RELOAD_INTERVAL_S,
    ):
        self._load_actors = load_actors
        self._reload_interval_s = reload_interval_s
        self._table: Optional[ActorMatchTable] = None
        self._next_load = 0.0
        self._lock = asyncio.Lock()
        self._logged: Set[Tuple[str, str]] = set()
        self._logged_day: Optional[str] = None

    async def _get_table(self) -> Optional[ActorMatchTable]:
        if time.monotonic() < self._next_load:
            return self._table
        if self._table is not None and self._lock.locked():
            return self._table  # another request is reloading it
        async with self._lock:
            if time.monotonic() < self._next_load:
                return self._table
            try:
                self._table = ActorMatchTable.build(await self._load_actors())
                self._next_load = time.monotonic() + self._reload_interval_s
            except Exception:
                logger.exception("Could not load the actors to match external tags")
                self._next_load = time.monotonic() + min(
                    RETRY_INTERVAL_S, self._reload_interval_s
                )
            return self._table

    async def match(self, entity: ExternalEntity) -> Optional[str]:
        """Id of our actor for the entity, or None."""
        table = await self._get_table()
        if table is None:
            return None
        result = table.match(entity)
        if result.outcome != MATCHED_BY_ID:
            self._log_once_a_day(entity, result)
        return result.actor_id

    def _log_once_a_day(self, entity: ExternalEntity, result: ActorMatch) -> None:
        """What to add to our actors. Never the address or the caller: that
        would record what somebody looked at."""
        today = datetime.now(timezone.utc).date().isoformat()
        if today != self._logged_day:
            self._logged_day = today
            self._logged.clear()
        key = (entity.provider, entity.id)
        if key in self._logged:
            return
        self._logged.add(key)
        # JSON: the entity's texts are not ours and may hold line breaks
        logger.info(
            "external actor match: %s",
            json.dumps(
                {
                    "outcome": result.outcome,
                    "provider": entity.provider,
                    "entity_id": entity.id,
                    "name": entity.name,
                    "website": entity.website,
                    "twitter": entity.twitter,
                    "actor": result.actor_id,
                    "candidates": list(result.candidates),
                }
            ),
        )
