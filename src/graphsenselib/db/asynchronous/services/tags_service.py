import asyncio
import base64
import json
import logging
import re
import time
from typing import Any, Dict, List, Optional, Protocol, Set, Tuple, Union, Callable

from graphsenselib.config.config import SlackTopic
from graphsenselib.errors import (
    BadUserInputException,
    FeatureNotAvailableException,
    NotFoundException,
)
from graphsenselib.utils.address import address_to_user_format
from graphsenselib.utils.slack import send_message_to_slack

# TODO : add proper type hints for the tagstore once tagstore is migrated to gslib

from .common import (
    cannonicalize_address,
    try_get_cluster_id,
    try_get_tag_cluster_id,
)
from ....utils.rest_utils import is_eth_like
from .models import (
    Actor,
    ActorContext,
    AddressTag,
    AddressTagResult,
    Concept,
    LabeledItemRef,
    LabelSummary,
    TagCloudEntry,
    TagSummary,
    Taxonomy,
    AddressTagQueryInput,
)
from graphsenselib.tagstore.db import TagPublic
from graphsenselib.tagstore.db.queries import UserReportedAddressTag

logger = logging.getLogger(__name__)

# Warn at this elapsed wall-clock for the batched tag-summary path. Tuned for
# wide BTC txs: cluster_id resolution + 2 Postgres queries + digest compute
# should be a few seconds. Anything past this threshold means a real problem
# (network saturation, pathological IN-list plan, partition-skew on
# Cassandra) and should be visible in logs without needing a profiler attach.
TAG_SUMMARIES_SLOW_WARN_S = 10.0


class TagInsertConfigProtocol(Protocol):
    enable_user_tag_reporting: bool
    slack_info_hook: Dict[str, SlackTopic]
    privacy_preserving_tag_notifications: bool


class TagstoreProtocol(Protocol):
    async def get_actor_by_id(
        self, actor_id: str, include_tag_count: bool = True
    ) -> Optional[Any]: ...
    async def get_tags_by_actorid(
        self, actor_id: str, offset: int, page_size: Optional[int], groups: List[str]
    ) -> List[Any]: ...
    async def get_tags_by_label(
        self, label: str, offset: int, page_size: Optional[int], groups: List[str]
    ) -> List[Any]: ...
    async def get_actor_tag_page(
        self,
        actor: str,
        page_size: int,
        groups: List[str],
        offset: Optional[int] = None,
        after: Optional[Tuple[int, int]] = None,
    ) -> List[Tuple[Any, Tuple[int, int]]]: ...
    async def get_label_tag_page(
        self,
        label: str,
        page_size: int,
        groups: List[str],
        offset: Optional[int] = None,
        after: Optional[Tuple[str, str, int]] = None,
    ) -> List[Tuple[Any, Optional[Tuple[str, str, int]]]]: ...
    async def get_taxonomies(
        self, taxonomies: Optional[Any] = None
    ) -> List[Tuple[Any, Any]]: ...
    async def add_user_reported_tag(self, tag: Any, acl_group: str) -> None: ...
    async def get_actors_by_subjectid(
        self, subject_id: str, groups: List[str]
    ) -> List[LabeledItemRef]: ...
    async def get_actors_by_subjectids(
        self, subject_ids: List[str], groups: List[str], session: Any = None
    ) -> Dict[str, List[Any]]: ...
    async def get_tags_by_subjectid(
        self, address: str, offset: int, limit: Optional[int], groups: List[str]
    ) -> List["TagPublic"]: ...  # noqa: F821
    async def get_tags_by_subjectids(
        self,
        subject_ids: List[str],
        groups: List[str],
        network: Optional[str] = None,
    ) -> Dict[str, List["TagPublic"]]: ...  # noqa: F821
    async def get_nested_in(self) -> Dict[str, List[str]]: ...
    async def get_best_cluster_tag(
        self, cluster_id: int, currency: str, groups: List[str]
    ) -> Optional[Any]: ...
    async def get_best_cluster_tags_for_clusters(
        self, cluster_ids: List[int], network: str, groups: List[str]
    ) -> Dict[int, Any]: ...
    async def get_nr_tags_for_clusters(
        self, cluster_ids: List[int], network: str, groups: List[str]
    ) -> Dict[int, int]: ...
    async def get_actors_for_clusters(
        self, cluster_ids: List[int], network: str, groups: List[str]
    ) -> Dict[int, List[Any]]: ...
    async def get_clusters_with_concept(
        self,
        cluster_ids: List[int],
        network: str,
        groups: List[str],
        concept_id: str,
    ) -> Set[int]: ...


class ConceptProtocol(Protocol):
    def get_is_abuse(self, concept_id: str) -> bool: ...
    def get_taxonomy_concept_label(self, taxonomy: Any, concept_id: str) -> str: ...


class MockConceptProtocol:
    def get_is_abuse(self, concept_id: str) -> bool:
        return False

    def get_taxonomy_concept_label(self, taxonomy: Any, concept_id: str) -> str:
        return concept_id


# Tag listings by actor or by label: without a pagesize they returned every
# matching tag in one response (millions for a big actor or a common label),
# and each page costs a lookup per tag plus an OFFSET scan. Missing pagesize ->
# the default, larger ones are capped; next_page keeps working as before, so a
# client that pages on simply gets more, smaller pages.
TAG_LIST_DEFAULT_PAGESIZE = 100
TAG_LIST_MAX_PAGESIZE = 500


def tag_list_pagesize(pagesize: Optional[int]) -> int:
    """Effective page size of the tag listings by actor and by label."""
    if pagesize is None:
        return TAG_LIST_DEFAULT_PAGESIZE
    return max(1, min(pagesize, TAG_LIST_MAX_PAGESIZE))


# next_page tokens of the actor tag listing: opaque on purpose (base64url of a
# versioned "v1:<confidence level>:<tag id>"), so clients pass them through
# instead of building or parsing them, and the format can change behind "v1".
_KEYSET_TOKEN = re.compile(r"^v1:(-?\d+):(\d+)$")


def tag_keyset_token(position: Tuple[int, int]) -> str:
    """next_page token of the actor tag listing: where the next page
    continues, after the last tag's (confidence level, tag id)."""
    level, tag_id = position
    raw = f"v1:{level}:{tag_id}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def parse_tag_keyset_token(token: str) -> Tuple[int, int]:
    try:
        raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
    except (ValueError, UnicodeDecodeError):
        raise BadUserInputException("Invalid page")
    m = _KEYSET_TOKEN.match(raw)
    if not m:
        raise BadUserInputException("Invalid page")
    return int(m.group(1)), int(m.group(2))


# Shortest label the tag listing by label searches for.
MIN_LABEL_SEARCH_LENGTH = 3


def label_keyset_token(position: Tuple[str, str, int]) -> str:
    """next_page token of the tag listing by label: where the next page
    continues, after the last tag's (label, tagpack id, tag id). Opaque like
    the actor one; "l1" names the format."""
    raw = json.dumps(["l1", *position], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def parse_label_keyset_token(token: str) -> Tuple[str, str, int]:
    try:
        raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
        parsed = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        raise BadUserInputException("Invalid page")
    if not (isinstance(parsed, list) and len(parsed) == 4 and parsed[0] == "l1"):
        raise BadUserInputException("Invalid page")
    _, label, tagpack, tag_id = parsed
    if not (
        isinstance(label, str)
        and isinstance(tagpack, str)
        and isinstance(tag_id, int)
        and not isinstance(tag_id, bool)
        and 0 <= tag_id < 2**63
    ):
        raise BadUserInputException("Invalid page")
    return label, tagpack, tag_id


class TagsService:
    def __init__(
        self,
        db: Any,
        tagstore: TagstoreProtocol,
        concepts_cache_service: ConceptProtocol,
        logger: Any,
    ):
        self.tagstore = tagstore
        self.db = db
        self.concepts_service = concepts_cache_service
        self.logger = logger

    def _address_tag_from_public_tag(
        self,
        pt: "TagPublic",  # noqa: F821
        entity: Optional[int],
    ) -> AddressTag:
        abuse = next(
            (x for x in pt.concepts if self.concepts_service.get_is_abuse(x)), None
        )

        return AddressTag(
            address=pt.identifier,
            entity=entity,
            label=pt.label,
            category=pt.primary_concept,
            concepts=pt.additional_concepts,
            actor=pt.actor,
            tag_type=pt.tag_type,
            abuse=abuse,
            source=pt.source,
            lastmod=pt.lastmod,
            tagpack_is_public=pt.tagpack_is_public,
            tagpack_uri=pt.tagpack_uri,
            tagpack_creator=pt.creator,
            tagpack_title=pt.tagpack_title,
            confidence=pt.confidence,
            confidence_level=pt.confidence_level,
            is_cluster_definer=pt.is_cluster_definer,
            inherited_from=pt.inherited_from.name.lower()
            if pt.inherited_from
            else None,
            currency=pt.network.upper(),
        )

    async def list_tags_by_addresses_raw(
        self,
        addresses: List[AddressTagQueryInput],
        tagstore_groups: List[str],
        page: Optional[int] = None,
        pagesize: Optional[int] = None,
        include_best_cluster_tag: bool = False,
        cache: Optional[Dict[str, Any]] = None,
    ) -> Tuple[List["TagPublic"], bool]:  # noqa: F821
        if pagesize is not None and page == 0:
            # optimize for fetching first page only
            all_tags, is_last_page = await self._list_tags_by_addresses_raw(
                addresses,
                tagstore_groups,
                0,
                pagesize + 1,
                include_best_cluster_tag,
                cache,
            )
            return all_tags[:pagesize], len(all_tags) <= pagesize

        elif pagesize is not None and len(addresses) > 1:
            # TODO optimize for pagination over multiple addresses, current workaround is to load all and then page in memory
            p = page or 0
            ps = pagesize or 0
            all_tags, _ = await self._list_tags_by_addresses_raw(
                addresses,
                tagstore_groups,
                page=page,
                pagesize=None,
                include_best_cluster_tag=include_best_cluster_tag,
                cache=cache,
            )

            slice_from = (p) * (ps)
            slice_to = (p + 1) * (ps)
            is_last_page = len(all_tags) <= slice_to

            return all_tags[slice_from:slice_to], is_last_page
        else:
            return await self._list_tags_by_addresses_raw(
                addresses,
                tagstore_groups,
                page,
                pagesize,
                include_best_cluster_tag,
                cache,
            )

    async def _list_tags_by_addresses_raw(
        self,
        addresses: List[AddressTagQueryInput],
        tagstore_groups: List[str],
        page: Optional[int] = None,
        pagesize: Optional[int] = None,
        include_best_cluster_tag: bool = False,
        cache: Optional[Dict[str, Any]] = None,
    ) -> Tuple[List["TagPublic"], bool]:  # noqa: F821
        try:
            from graphsenselib.tagstore.db.queries import InheritedFrom
        except ImportError as e:
            raise ImportError(
                "tagstore is required for tag digest computation. "
                "Please install it with: uv pip install tagstore"
            ) from e

        assert (
            len(addresses) == 1
            or (pagesize is None)
            or (len(addresses) >= 1 and pagesize is not None and page == 0)
        ), "pagination over multiple addresses not supported"

        tags_total = []
        addresses_seen = set()
        is_last_page = True
        for tqi in addresses:
            address_canonical = cannonicalize_address(tqi.network, tqi.address)
            address_user_format = address_to_user_format(tqi.network, address_canonical)

            if address_user_format in addresses_seen:
                # only process unique addresses (tag query ignores currency anyway)
                continue

            addresses_seen.add(address_user_format)

            tags, is_last_page = await self.list_tags_by_address_raw(
                tqi.network,
                address_canonical,
                tagstore_groups,
                page,
                pagesize,
                include_best_cluster_tag=include_best_cluster_tag,
                cache=cache,
            )

            for tag in tags:
                if tqi.inherited_from_marker is not None:
                    if tag.inherited_from is None:
                        tag.inherited_from = InheritedFrom.from_string(
                            tqi.inherited_from_marker
                        )
                    else:
                        tag.inherited_from = InheritedFrom.from_string(
                            f"{tqi.inherited_from_marker}_and_{tag.inherited_from.name.lower()}"
                        )

            tags_total.extend(tags)

            if pagesize is not None and len(tags_total) >= pagesize:
                tags_total = tags_total[:pagesize]
                break

        return tags_total, is_last_page

    async def list_tags_by_address_raw(
        self,
        currency: str,
        address: Union[str, bytes],
        tagstore_groups: List[str],
        page: Optional[int] = None,
        pagesize: Optional[int] = None,
        include_best_cluster_tag: bool = False,
        cache: Optional[Dict[str, Any]] = None,
    ) -> Tuple[List["TagPublic"], bool]:  # noqa: F821
        address = address_to_user_format(currency, address)

        page = page or 0

        assert page is None or isinstance(page, int)

        tags = list(
            await self.tagstore.get_tags_by_subjectid(
                address,
                page * (pagesize or 0),
                (pagesize + 1) if pagesize is not None else None,
                tagstore_groups,
            )
        )

        is_last_page = pagesize is None or len(tags) <= pagesize

        tags = tags[
            : pagesize or len(tags)
        ]  # Throw away the extra tag if we fetched to eval if last page.
        is_page_full = pagesize is not None and len(tags) == pagesize

        if (
            include_best_cluster_tag
            and not is_eth_like(currency)
            and is_last_page
            and not is_page_full
        ):
            # make sure cluster definer is only added in last page.
            cluster_id = await try_get_tag_cluster_id(self.db, currency, address, cache)
            if cluster_id:
                _, best_cluster_tag = await self._get_best_cluster_tag_raw(
                    currency, address, cluster_id, tagstore_groups, cache or {}
                )
                if best_cluster_tag is not None:
                    is_direct_tag = best_cluster_tag.identifier == address
                    if not is_direct_tag:
                        # Insert sorted by confidence_level descending
                        insert_pos = next(
                            (
                                i
                                for i, t in enumerate(tags)
                                if t.confidence_level
                                < best_cluster_tag.confidence_level
                            ),
                            len(tags),
                        )
                        tags.insert(insert_pos, best_cluster_tag)
        elif (
            include_best_cluster_tag
            and not is_eth_like(currency)
            and is_last_page
            and is_page_full
        ):
            is_last_page = False  # add another page to add the cluster definer.

        return tags, is_last_page

    def _tag_summary_from_tag_digest(self, td: "TagDigest") -> TagSummary:  # noqa: F821
        return TagSummary(
            broad_category=td.broad_concept,
            tag_count=td.nr_tags,
            tag_count_indirect=td.nr_tags_indirect,
            best_actor=td.best_actor,
            best_label=td.best_label,
            concept_tag_cloud={
                k: TagCloudEntry(cnt=v.count, weighted=v.weighted)
                for k, v in td.concept_tag_cloud.items()
            },
            label_summary={
                key: LabelSummary(
                    label=v.label,
                    count=v.count,
                    confidence=v.confidence,
                    relevance=v.relevance,
                    creators=v.creators,
                    sources=v.sources,
                    concepts=v.concepts,
                    lastmod=v.lastmod,
                    inherited_from=v.inherited_from,
                    actors=v.actors,
                    tag_types=v.tag_types,
                )
                for (key, v) in td.label_digest.items()
            },
        )

    async def get_tag_summary_by_address(
        self,
        currency: str,
        address: str,
        tagstore_groups: List[str],
        include_best_cluster_tag: bool = False,
        only_propagate_high_confidence_actors: bool = True,
    ) -> TagSummary:
        return await self.get_tag_summary_by_addresses(
            [AddressTagQueryInput(network=currency, address=address)],
            tagstore_groups,
            only_propagate_high_confidence_actors=only_propagate_high_confidence_actors,
            include_best_cluster_tag=include_best_cluster_tag,
        )

    async def get_tag_summary_by_addresses(
        self,
        addresses: List[AddressTagQueryInput],
        tagstore_groups: List[str],
        include_best_cluster_tag: bool = False,
        only_propagate_high_confidence_actors: bool = True,
        tag_transformer: Callable[["TagPublic"], "TagPublic"] = None,
    ) -> TagSummary:
        try:
            from graphsenselib.tagstore.algorithms.tag_digest import (
                compute_tag_digest,
                TagDigestComputationConfig,
            )
        except ImportError as e:
            raise ImportError(
                "tagstore is required for tag digest computation. "
                "Please install it with: uv pip install tagstore"
            ) from e

        tags_total, is_last_page = await self.list_tags_by_addresses_raw(
            addresses=addresses,
            tagstore_groups=tagstore_groups,
            include_best_cluster_tag=include_best_cluster_tag,
            page=None,
            pagesize=None,
        )

        assert is_last_page, "Should have loaded all tags for digest computation"

        digest = compute_tag_digest(
            tags_total
            if tag_transformer is None
            else [tag_transformer(t) for t in tags_total],
            config=TagDigestComputationConfig().with_only_propagate_high_confidence_actors(
                only_propagate_high_confidence_actors
            ),
            nested_in=await self.tagstore.get_nested_in(),
        )
        return self._tag_summary_from_tag_digest(digest)

    async def get_tag_summaries_by_subject_ids(
        self,
        network: str,
        subject_ids: List[str],
        tagstore_groups: List[str],
        include_best_cluster_tag: bool = False,
        only_propagate_high_confidence_actors: bool = True,
    ) -> Dict[str, TagSummary]:
        # Per-address summaries via batched queries. Unlike
        # get_tag_summary_by_addresses (which aggregates many addresses into
        # one summary), this returns one summary per input subject_id.
        #
        # Tagstore traffic is bounded to at most two Postgres queries
        # regardless of input cardinality: one for direct tags, plus (when
        # include_best_cluster_tag) one for cluster-definer tags. Per-
        # address cluster_id resolution runs unbounded against Cassandra:
        # the driver multiplexes concurrent requests over its own
        # connection-and-stream pool and is not the saturation point for
        # this workload — bounding it here only adds latency.
        try:
            from graphsenselib.tagstore.algorithms.tag_digest import (
                compute_tag_digest,
                TagDigestComputationConfig,
            )
        except ImportError as e:
            raise ImportError(
                "tagstore is required for tag digest computation. "
                "Please install it with: uv pip install tagstore"
            ) from e

        if not subject_ids:
            return {}

        t_total = time.perf_counter()

        canon_by_input: Dict[str, str] = {}
        for sid in subject_ids:
            canonical = cannonicalize_address(network, sid)
            canon_by_input[sid] = address_to_user_format(network, canonical)

        unique_canon = list(dict.fromkeys(canon_by_input.values()))

        t_pg_tags = time.perf_counter()
        tags_by_subject = await self.tagstore.get_tags_by_subjectids(
            unique_canon,
            tagstore_groups,
        )
        d_pg_tags = time.perf_counter() - t_pg_tags

        d_cassandra = 0.0
        d_pg_best = 0.0
        n_clusters = 0
        if include_best_cluster_tag and not is_eth_like(network):
            t_cassandra = time.perf_counter()
            cluster_ids = await asyncio.gather(
                *[
                    try_get_tag_cluster_id(self.db, network, addr)
                    for addr in unique_canon
                ]
            )
            d_cassandra = time.perf_counter() - t_cassandra

            addr_to_cluster: Dict[str, int] = {
                addr: cid
                for addr, cid in zip(unique_canon, cluster_ids)
                if cid is not None
            }
            unique_cluster_ids = list(dict.fromkeys(addr_to_cluster.values()))
            n_clusters = len(unique_cluster_ids)
            if unique_cluster_ids:
                t_pg_best = time.perf_counter()
                best_by_cluster = (
                    await self.tagstore.get_best_cluster_tags_for_clusters(
                        unique_cluster_ids, network.upper(), tagstore_groups
                    )
                )
                d_pg_best = time.perf_counter() - t_pg_best
                for addr, cid in addr_to_cluster.items():
                    bct = best_by_cluster.get(cid)
                    # Skip when the cluster definer is the address itself —
                    # already represented by its direct tag in tags_by_subject.
                    if bct is None or bct.identifier == addr:
                        continue
                    tags_by_subject.setdefault(addr, []).append(bct)

        t_digest = time.perf_counter()
        config = (
            TagDigestComputationConfig().with_only_propagate_high_confidence_actors(
                only_propagate_high_confidence_actors
            )
        )

        nested_in = await self.tagstore.get_nested_in()
        summaries_by_canon: Dict[str, TagSummary] = {}
        for canon in unique_canon:
            tags = tags_by_subject.get(canon, [])
            digest = compute_tag_digest(tags, config=config, nested_in=nested_in)
            summaries_by_canon[canon] = self._tag_summary_from_tag_digest(digest)
        d_digest = time.perf_counter() - t_digest

        d_total = time.perf_counter() - t_total
        timing = (
            f"network={network} n_inputs={len(subject_ids)} "
            f"n_unique={len(unique_canon)} n_clusters={n_clusters} "
            f"total={d_total:.3f}s pg_tags={d_pg_tags:.3f}s "
            f"cassandra_cluster_ids={d_cassandra:.3f}s "
            f"pg_best_cluster={d_pg_best:.3f}s digest={d_digest:.3f}s"
        )
        if d_total >= TAG_SUMMARIES_SLOW_WARN_S:
            self.logger.warning("get_tag_summaries_by_subject_ids slow: %s", timing)
        else:
            self.logger.debug("get_tag_summaries_by_subject_ids %s", timing)

        return {sid: summaries_by_canon[canon] for sid, canon in canon_by_input.items()}

    async def which_clusters_have_concept(
        self,
        network: str,
        cluster_ids: List[int],
        tagstore_groups: List[str],
        concept_id: str,
    ) -> Set[int]:
        """Return the subset of ``cluster_ids`` that have at least one
        cluster-definer tag carrying ``concept_id`` (e.g. ``"exchange"``).

        Cheap existence query: one Postgres round-trip, cost independent of
        per-cluster tag count. Use this when a caller only needs a boolean
        category check; ``get_tag_summaries_by_subject_ids`` is the heavier
        path that also ranks and digests the tags.
        """
        if not cluster_ids:
            return set()
        return await self.tagstore.get_clusters_with_concept(
            cluster_ids, network.upper(), tagstore_groups, concept_id
        )

    async def _get_best_cluster_tag_raw(
        self,
        currency: str,
        address: str,
        cluster_id: int,
        tagstore_groups: List[str],
        cache: Dict[str, Any],
    ) -> Tuple[int, Optional[Any]]:
        key = f"best_cluster_tag_{cluster_id}_{currency.upper()}_" + "_".join(
            tagstore_groups
        )

        if key in cache:
            return cluster_id, cache[key]
        else:
            data = await self.tagstore.get_best_cluster_tag(
                cluster_id, currency.upper(), tagstore_groups
            )
            cache[key] = data
            return cluster_id, data

    def _get_address_tag_result(
        self,
        current_page: int,
        page_size: int,
        tags: List[AddressTag],
        is_last_page: bool,
    ) -> AddressTagResult:
        current_page = int(current_page)
        np = current_page + 1 if not is_last_page else None
        return AddressTagResult(
            next_page=str(np) if np is not None else None, address_tags=tags
        )

    async def _get_entities_dict(
        self,
        db: Any,
        tags: List["TagPublic"],  # noqa: F821
    ) -> Dict[Tuple[str, str], Any]:
        queryItems = list({(t.identifier, t.network) for t in tags})
        entityQueries = [try_get_cluster_id(db, n, i) for i, n in queryItems]
        return {q: d for q, d in zip(queryItems, await asyncio.gather(*entityQueries))}

    def _actor_from_actor_public(self, ap: "ActorPublic") -> Actor:  # noqa: F821
        try:
            from graphsenselib.tagstore.db import Taxonomies
        except ImportError as e:
            raise ImportError(
                "tagstore is required for actor operations. "
                "Please install it with: uv pip install tagstore"
            ) from e

        has_context = (
            ap.additional_uris
            or ap.image_links
            or ap.online_references
            or ap.coingecko_ids
            or ap.defilama_ids
            or ap.twitter_handles
            or ap.github_organisations
            or ap.legal_name
        )
        return Actor(
            id=ap.id,
            uri=ap.primary_uri,
            label=ap.label,
            jurisdictions=[
                LabeledItemRef(
                    id=x,
                    label=self.concepts_service.get_taxonomy_concept_label(
                        Taxonomies.COUNTRY, x
                    ),
                )
                for x in ap.jurisdictions
            ],
            categories=[
                LabeledItemRef(
                    id=x,
                    label=self.concepts_service.get_taxonomy_concept_label(
                        Taxonomies.CONCEPT, x
                    ),
                )
                for x in ap.concepts
            ],
            nr_tags=ap.nr_tags,
            context=ActorContext(
                uris=ap.additional_uris,
                images=ap.image_links,
                refs=ap.online_references,
                coingecko_ids=ap.coingecko_ids,
                defilama_ids=ap.defilama_ids,
                twitter_handle=",".join(ap.twitter_handles),
                github_organisation=",".join(ap.github_organisations),
                legal_name=ap.legal_name,
            )
            if has_context
            else None,
        )

    async def get_actor(self, actor_id: str) -> Actor:
        a = await self.tagstore.get_actor_by_id(actor_id, include_tag_count=True)

        if a is None:
            raise NotFoundException(f"Actor {actor_id} not found.")
        else:
            return self._actor_from_actor_public(a)

    def _tag_list_window(
        self, offset: int, pagesize: int, max_items: Optional[int]
    ) -> int:
        """How many tags this page may hold for a caller bound by max_items."""
        if max_items is None:
            return pagesize
        if offset >= max_items:
            raise BadUserInputException(
                f"Invalid page: only the first {max_items} tags can be paged"
            )
        return min(pagesize, max_items - offset)

    async def get_actor_tags(
        self,
        actor_id: str,
        tagstore_groups: List[str],
        page: Union[int, str, None] = None,
        pagesize: Optional[int] = None,
        max_items: Optional[int] = None,
    ) -> AddressTagResult:
        """A page of an actor's tags.

        Callers bound by max_items page by number (offset) within the first
        max_items tags. Everyone else gets keyset tokens as next_page, so a
        deep page costs the same as the first; a page number from an older
        client still works for them and continues with a token.
        """
        pagesize = tag_list_pagesize(pagesize)
        after, offset = None, 0
        if isinstance(page, str):
            if max_items is not None:
                raise BadUserInputException(
                    f"Invalid page: only the first {max_items} tags can be paged"
                )
            after = parse_tag_keyset_token(page)
        else:
            offset = (page or 0) * pagesize
        fetch = self._tag_list_window(offset, pagesize, max_items)

        rows = await self.tagstore.get_actor_tag_page(
            actor_id,
            fetch + 1,  # one more, to know whether there is a next page
            tagstore_groups,
            offset=offset if after is None else None,
            after=after,
        )
        has_more = len(rows) > fetch
        rows = rows[:fetch]

        if not has_more or not rows:
            next_page = None
        elif max_items is not None:
            next_page = str((page or 0) + 1) if offset + pagesize < max_items else None
        else:
            next_page = tag_keyset_token(rows[-1][1])

        tags = [t for t, _ in rows]
        tag_entities = await self._get_entities_dict(self.db, tags)
        return AddressTagResult(
            next_page=next_page,
            address_tags=[
                self._address_tag_from_public_tag(
                    t, tag_entities[(t.identifier, t.network)]
                )
                for t in tags
            ],
        )

    async def list_address_tags_by_label(
        self,
        label: str,
        tagstore_groups: List[str],
        page: Union[int, str, None] = None,
        pagesize: Optional[int] = None,
        max_items: Optional[int] = None,
    ) -> AddressTagResult:
        """A page of the tags whose label contains `label`, ordered by label,
        tagpack and tag id.

        Paged like the actor tags: callers bound by max_items page by number
        within the first max_items tags, everyone else gets keyset tokens as
        next_page (a page number still works and continues with a token).

        Labels shorter than MIN_LABEL_SEARCH_LENGTH are refused: nothing
        narrows such a search down, it reads every label there is.
        """
        if len(label.strip()) < MIN_LABEL_SEARCH_LENGTH:
            raise BadUserInputException(
                f"label needs at least {MIN_LABEL_SEARCH_LENGTH} characters"
            )
        pagesize = tag_list_pagesize(pagesize)
        after, offset = None, 0
        if isinstance(page, str):
            if max_items is not None:
                raise BadUserInputException(
                    f"Invalid page: only the first {max_items} tags can be paged"
                )
            after = parse_label_keyset_token(page)
        else:
            offset = (page or 0) * pagesize
        fetch = self._tag_list_window(offset, pagesize, max_items)

        try:
            rows = await self.tagstore.get_label_tag_page(
                label,
                fetch + 1,  # one more, to know whether there is a next page
                tagstore_groups,
                offset=offset if after is None else None,
                after=after,
            )
        except ValueError:
            # a token on a tagstore that cannot page by position
            raise BadUserInputException("Invalid page")
        has_more = len(rows) > fetch
        rows = rows[:fetch]

        if not has_more or not rows:
            next_page = None
        elif max_items is not None or rows[-1][1] is None:
            # by number: a limited caller, or a tagstore without positions
            within = max_items is None or offset + pagesize < max_items
            next_page = str((page or 0) + 1) if within else None
        else:
            next_page = label_keyset_token(rows[-1][1])

        tags = [t for t, _ in rows]
        tag_entities = await self._get_entities_dict(self.db, tags)
        return AddressTagResult(
            next_page=next_page,
            address_tags=[
                self._address_tag_from_public_tag(
                    t, tag_entities[(t.identifier, t.network)]
                )
                for t in tags
            ],
        )

    async def get_actors_by_subjectid(
        self,
        subject_id: str,
        tagstore_groups: List[str],
    ) -> List[LabeledItemRef]:
        actors = await self.tagstore.get_actors_by_subjectid(
            subject_id, tagstore_groups
        )
        return (
            [LabeledItemRef(id=a.id, label=a.label) for a in actors] if actors else []
        )

    async def get_actors_by_subjectids(
        self,
        subject_ids: List[str],
        tagstore_groups: List[str],
        session: Any = None,
    ) -> Dict[str, List[LabeledItemRef]]:
        # Batched counterpart of get_actors_by_subjectid: one Postgres query
        # (optionally sharing a caller-provided session) instead of one per
        # subject id.
        actors_by_id = await self.tagstore.get_actors_by_subjectids(
            subject_ids, tagstore_groups, session=session
        )
        return {
            sid: [LabeledItemRef(id=a.id, label=a.label) for a in actors]
            for sid, actors in actors_by_id.items()
        }

    async def list_concepts(self, taxonomy: str) -> List[Concept]:
        try:
            from graphsenselib.tagstore.db import Taxonomies
        except ImportError as e:
            raise ImportError(
                "tagstore is required for taxonomy operations. "
                "Please install it with: uv pip install graphsense-lib[tagpacks]"
            ) from e

        taxonomy = taxonomy.lower().strip()

        # for backwards comp.
        only_abuses = False
        if taxonomy == "entity":
            taxonomy = "concept"

        if taxonomy == "abuse":
            only_abuses = True
            taxonomy = "concept"

        if taxonomy.lower() not in [x.name.lower() for x in Taxonomies]:
            raise NotFoundException(f"Taxonomy {taxonomy} does not exist.")

        taxs = await self.tagstore.get_taxonomies({Taxonomies[taxonomy.upper()]})

        result = []

        for k, v in taxs:
            if v is None:
                continue

            for x in v:
                if only_abuses and not x.is_abuse:
                    continue
                result.append(
                    Concept(
                        id=x.id,
                        label=x.label,
                        description=x.description,
                        taxonomy=x.taxonomy,
                        uri=x.source,
                    )
                )

        return result

    async def list_taxonomies(self) -> List[Taxonomy]:
        taxs = await self.tagstore.get_taxonomies()

        return [
            Taxonomy(
                taxonomy=k,
                uri=(
                    "https://github.com/graphsense/"
                    "graphsense-lib/tree/master/src/graphsenselib/tagpack/db"
                ),
            )
            for k, v in taxs
        ]

    async def report_tag(
        self,
        data: UserReportedAddressTag,
        config: TagInsertConfigProtocol,
        tag_acl_group: str,
    ) -> Optional[str]:
        try:
            from graphsenselib.tagstore.db import (
                TagAlreadyExistsException,
                UnknownConceptsException,
            )
        except ImportError as e:
            raise ImportError(
                "tagstore is required for tag reporting. "
                "Please install it with: uv pip install graphsense-lib[tagpacks]"
            ) from e

        reporting_enabled = config.enable_user_tag_reporting

        # The config field is plural (web/config.py); reading the singular
        # name silently fell back to True, so the setting had no effect.
        privacy_preserving_tag_notification = getattr(
            config, "privacy_preserving_tag_notifications", True
        )

        insert_id = None
        if reporting_enabled:
            nt = data

            try:
                insert_id = await self.tagstore.add_user_reported_tag(
                    nt, acl_group=tag_acl_group
                )
            except TagAlreadyExistsException as e:
                # Reporting a tag twice succeeds with the first report's id;
                # nothing new to review, so no notification either.
                logger.info("Tag already exists, ignoring insert.")
                return e.existing_id
            except UnknownConceptsException as e:
                raise BadUserInputException(
                    f"Unknown concepts: {', '.join(e.unknown)}. Use concept ids "
                    "from /tags/taxonomies/concept/concepts."
                ) from e

            info_hook = config.slack_info_hook

            if info_hook is not None:
                for h in info_hook.hooks:
                    try:
                        if privacy_preserving_tag_notification:
                            send_message_to_slack(
                                f"User Reported new Tag: ID {insert_id} on {nt.address} to ACL Group {tag_acl_group}",
                                h,
                            )
                        else:
                            send_message_to_slack(
                                f"User Reported new Tag: {nt} to ACL Group {tag_acl_group}",
                                h,
                            )
                    except Exception as e:
                        logger.error(f"Failed to send tag reported slack info: {e}")

            return insert_id

        else:
            raise FeatureNotAvailableException(
                "The report tag feature is disabled on this endpoint."
            )
