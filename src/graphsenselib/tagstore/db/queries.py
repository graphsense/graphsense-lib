import json
import logging
import re
import time
import uuid
from datetime import timezone
from enum import IntEnum
from functools import wraps
from json import JSONDecodeError
from typing import Any, Dict, List, Optional, Set, Tuple

from pydantic import BaseModel, computed_field
from sqlalchemy import (
    BigInteger,
    String,
    and_,
    asc,
    bindparam,
    case,
    desc,
    distinct,
    func,
    or_,
    true,
)
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import aliased, joinedload
from sqlmodel import select, text
from sqlmodel.ext.asyncio.session import AsyncSession

from graphsenselib.config.tagstore_config import get_use_label_search_view
from graphsenselib.tagpack.utils import normalize_tag_address
from graphsenselib.utils.accountmodel import normalize_hex_identifier
from graphsenselib.utils.rest_utils import (
    alphanumeric_lower,
    alphanumeric_lower_identifier,
)
from graphsenselib.utils.constants import (
    FRESH_CLUSTER_ID_OFFSET,
    is_fresh_cluster_id,
    is_representable_entity_id,
    to_raw_fresh_cluster_id,
)

from .database import get_db_engine_async
from .errors import TagAlreadyExistsException, UnknownConceptsException
from .models import (
    Actor,
    Address,
    AddressClusterMapping,
    AddressClusterMappingV2,
    BestClusterTagView,
    BestClusterTagViewV2,
    BestClusterTagWinnerView,
    BestClusterTagWinnerViewV2,
    Concept,
    Confidence,
    Country,
    LabelSearchView,
    Tag,
    TagConcept,
    TagCountByClusterView,
    TagCountByClusterViewV2,
    TagPack,
    TagSubject,
    TagType,
)

logger = logging.getLogger("uvicorn.error")


class Taxonomies(IntEnum):
    CONCEPT = 1
    CONFIDENCE = 2
    COUNTRY = 3
    TAG_SUBJECT = 4
    TAG_TYPE = 5


class InheritedFrom(IntEnum):
    CLUSTER = 1
    PUBKEY = 2
    PUBKEY_AND_CLUSTER = 3

    @staticmethod
    def from_string(s: str) -> "InheritedFrom":
        s_lower = s.lower()
        if s_lower == "cluster":
            return InheritedFrom.CLUSTER
        elif s_lower == "pubkey":
            return InheritedFrom.PUBKEY
        elif s_lower == "pubkey_and_cluster":
            return InheritedFrom.PUBKEY_AND_CLUSTER
        elif s_lower.startswith("pubkey_and_cluster"):
            return InheritedFrom.PUBKEY_AND_CLUSTER
        elif s_lower.startswith("pubkey_and_pubkey"):
            return InheritedFrom.PUBKEY_AND_CLUSTER
        else:
            raise ValueError(f"Unknown InheritedFrom string: {s}")


_ALL_TAXONOMIES = {
    Taxonomies.CONFIDENCE,
    Taxonomies.CONCEPT,
    Taxonomies.COUNTRY,
    Taxonomies.TAG_SUBJECT,
    Taxonomies.TAG_TYPE,
}

# Output Classes


class HumanReadableId(BaseModel):
    id: str  # noqa
    label: str


class ItemDescriptionPublic(HumanReadableId):
    description: str
    source: Optional[str]
    taxonomy: str


class LabelSearchResultPublic(BaseModel):
    actor_labels: List[HumanReadableId]
    tag_labels: List[HumanReadableId]


class ConfidencePublic(ItemDescriptionPublic):
    level: int


class ConceptsPublic(ItemDescriptionPublic):
    parent: Optional[str]
    is_abuse: bool


class TaxonomiesPublic(BaseModel):
    confidence: Optional[List[ConfidencePublic]]
    country: Optional[List[ItemDescriptionPublic]]
    tag_subject: Optional[List[ItemDescriptionPublic]]
    tag_type: Optional[List[ItemDescriptionPublic]]
    concept: Optional[List[ConceptsPublic]]


class ActorPublic(BaseModel):
    id: str  # noqa
    label: str
    primary_uri: str
    nr_tags: Optional[int]
    concepts: List[str]
    jurisdictions: List[str]
    additional_uris: List[str]
    image_links: List[str]
    online_references: List[str]
    coingecko_ids: List[str]
    defilama_ids: List[str]
    twitter_handles: List[str]
    github_organisations: List[str]
    legal_name: Optional[str]

    @classmethod
    def fromDB(cls, a: Actor, tag_count: Optional[int] = None) -> "TagPublic":
        additional_uris = []
        image_links = []
        online_references = []
        coingecko_ids = []
        defilama_ids = []
        twitter_handles = []
        gh_handles = []
        legal_name = None

        try:
            data = json.loads(a.context) if a.context is not None else {}

            # muliple twitter handles are string concatendated at the moment
            twitter_handles_t = [
                x.strip()
                for x in data.get("twitter_handle", "").split(",")
                if x.strip()
            ]

            # muliple gh orgas are string concatendated at the moment
            gh_orgas = [
                x.strip()
                for x in data.get("github_organisation", "").split(",")
                if x.strip()
            ]

            additional_uris.extend(data.get("uris", []))
            image_links.extend(data.get("images", []))
            online_references.extend(data.get("refs", []))
            coingecko_ids.extend(data.get("coingecko_ids", []))
            defilama_ids.extend(data.get("defilama_ids", []))
            twitter_handles.extend(twitter_handles_t)
            gh_handles.extend(gh_orgas)
            legal_name = data.get("legal_name", None)

        except JSONDecodeError:
            logger.error(f"Could not decode actor context: {a.context}")

        return cls(
            id=a.id,
            label=a.label,
            primary_uri=a.uri,
            concepts=[c.concept_id for c in a.concepts],
            jurisdictions=[c.country_id for c in a.jurisdictions],
            additional_uris=additional_uris,
            image_links=image_links,
            online_references=online_references,
            coingecko_ids=coingecko_ids,
            defilama_ids=defilama_ids,
            twitter_handles=twitter_handles,
            github_organisations=gh_handles,
            legal_name=legal_name,
            nr_tags=tag_count,
        )


class NetworkStatisticsPublic(BaseModel):
    nr_tags: int
    nr_identifiers_explicit: int
    nr_identifiers_implicit: Optional[int]
    nr_labels: int

    @classmethod
    def zero(Cls) -> "NetworkStatisticsPublic":
        return Cls(
            nr_tags=0, nr_identifiers_explicit=0, nr_identifiers_implicit=0, nr_labels=0
        )


class TagstoreStatisticsPublic(BaseModel):
    by_network: Dict[str, NetworkStatisticsPublic]


class TagPublic(BaseModel):
    identifier: str
    label: str
    source: str
    creator: str
    confidence: str
    confidence_level: int
    tag_subject: str
    tag_type: str
    actor: Optional[str]
    primary_concept: Optional[str]
    additional_concepts: List[str]
    is_cluster_definer: bool
    network: str
    lastmod: int
    group: str
    inherited_from: Optional[InheritedFrom]
    tagpack_title: str
    tagpack_uri: Optional[str]

    @computed_field
    @property
    def concepts(self) -> List[str]:
        return list(
            dict.fromkeys(
                (
                    [self.primary_concept] + self.additional_concepts
                    if (self.primary_concept)
                    else self.additional_concepts
                )
            ).keys()
        )

    @property
    def tagpack_is_public(self) -> bool:
        return self.group == "public"

    @classmethod
    def fromDB(cls, t: Tag, tp: TagPack, inherited_from=None) -> "TagPublic":
        c = t.concepts
        mainc = next(
            (x for x in c if x.concept_relation_annotation_id == "primary"), None
        )
        return cls(
            identifier=t.identifier,
            label=t.label,
            source=t.source or "unknown",
            creator=tp.creator,
            confidence=t.confidence_id,
            confidence_level=t.confidence.level,
            tag_subject=t.tag_subject_id,
            tag_type=t.tag_type_id,
            actor=t.actor_id,
            primary_concept=mainc.concept_id if mainc else None,
            additional_concepts=[x.concept_id for x in c if x != mainc],
            is_cluster_definer=t.is_cluster_definer,
            network=t.network,
            lastmod=int(round(t.lastmod.replace(tzinfo=timezone.utc).timestamp())),
            group=tp.acl_group,
            inherited_from=inherited_from,
            tagpack_title=tp.title,
            tagpack_uri=tp.uri,
        )


class UserReportedAddressTag(BaseModel):
    address: str
    network: str
    actor: Optional[str]
    label: str
    description: str
    user: Optional[str] = None
    # extra concept ids (concept taxonomy), added to the actor's concepts
    concepts: List[str] = []


def _normalize_subject_id(subject_id: str) -> str:
    # Must match what the tagpack insert stores (tagpack.utils.
    # normalize_tag_address), otherwise checksummed 0x ids never match.
    return normalize_hex_identifier(subject_id.strip())


def _normalize_subject_ids(subject_ids: List[str]) -> Dict[str, List[str]]:
    """Map each normalized id to the caller's (stripped) spellings of it.

    Batch results are keyed by the stored identifier; this lets callers keep
    looking them up by the ids they passed in.
    """
    by_norm: Dict[str, List[str]] = {}
    for sid in subject_ids:
        cleaned = sid.strip()
        spellings = by_norm.setdefault(normalize_hex_identifier(cleaned), [])
        if cleaned not in spellings:
            spellings.append(cleaned)
    return by_norm


# Statements


def _get_tags_by_subjectid_stmt(
    identifier: str,
    offset: Optional[int],
    page_size: Optional[int],
    groups: List[str],
    network: Optional[str],
):
    q = (
        select(Tag, TagPack, Confidence)
        .options(joinedload(Tag.confidence))
        .options(joinedload(Tag.concepts))
        .options(joinedload(Tag.tag_type))
        .options(joinedload(Tag.tag_subject))
        .where(Tag.identifier == identifier)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .where(Confidence.id == Tag.confidence_id)
        .offset(offset)
        .limit(page_size)
        .order_by(desc(Confidence.level), Tag.id)
    )

    if network is not None:
        q = q.where(Tag.network == network)
    return q


def _get_tags_by_subjectids_stmt(
    identifiers: List[str],
    groups: List[str],
    network: Optional[str] = None,
):
    q = (
        select(Tag, TagPack, Confidence)
        .options(joinedload(Tag.confidence))
        .options(joinedload(Tag.concepts))
        .options(joinedload(Tag.tag_type))
        .options(joinedload(Tag.tag_subject))
        .where(Tag.identifier.in_(identifiers))
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .where(Confidence.id == Tag.confidence_id)
        .order_by(desc(Confidence.level), Tag.id)
    )

    if network is not None:
        q = q.where(Tag.network == network)
    return q


def _get_tag_by_id_stmt(tag_id: int, groups: List[str]):
    return (
        select(Tag, TagPack)
        .options(joinedload(Tag.confidence))
        .options(joinedload(Tag.concepts))
        .options(joinedload(Tag.tag_type))
        .options(joinedload(Tag.tag_subject))
        .where(Tag.id == tag_id)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .limit(1)
    )


def _cluster_models(fresh: bool):
    """(mapping, best-tag view, count view) trio for one clustering regime."""
    if fresh:
        return (
            AddressClusterMappingV2,
            BestClusterTagViewV2,
            TagCountByClusterViewV2,
        )
    return (AddressClusterMapping, BestClusterTagView, TagCountByClusterView)


def _winner_model(fresh: bool):
    """The per-(cluster, ACL group) winner view of one clustering regime."""
    return BestClusterTagWinnerViewV2 if fresh else BestClusterTagWinnerView


def _cluster_relations_for(cluster_id):
    """Route a public cluster id to its relations: (trio..., raw id).

    Public entity ids are self-describing: fresh-clustering ids are published
    shifted by ``FRESH_CLUSTER_ID_OFFSET`` and their mappings live in the
    parallel ``*_v2`` relations (keyed by the raw fresh id, root == min
    address id); ids below the offset are legacy ids keyed in the legacy
    relations. Routing on the id keeps reader and writer consistent per
    request — a fresh id can never consult the legacy-keyed relations and
    vice versa, which a global switch could not guarantee while networks
    migrate one at a time.
    """
    cluster_id = int(cluster_id)
    if is_fresh_cluster_id(cluster_id):
        return (*_cluster_models(fresh=True), to_raw_fresh_cluster_id(cluster_id))
    return (*_cluster_models(fresh=False), cluster_id)


def _routed_id_batches(cluster_ids):
    """Partition mixed public ids into one batch per relations set.

    Mixed lists are legal (e.g. legacy neighbor clusters of a fresh entity).
    Returns two triples ``(raw_ids, fresh, shift)`` where ``shift`` restores
    the public id on result rows (``raw + shift == public``).
    """
    ids = [int(c) for c in cluster_ids if is_representable_entity_id(int(c))]
    legacy = [c for c in ids if not is_fresh_cluster_id(c)]
    fresh_raw = [to_raw_fresh_cluster_id(c) for c in ids if is_fresh_cluster_id(c)]
    return ((legacy, False, 0), (fresh_raw, True, FRESH_CLUSTER_ID_OFFSET))


def _definer_tie_break():
    """ORDER BY tail after the confidence: equally confident definers go to
    the tagpack whose id sorts first, then to its first tag. Tagpack ids
    derive from the pack's path and a re-insert keeps the order of a pack's
    tags, so the pick is the same on every request and survives re-inserting
    a pack (a bare tag id would not)."""
    return (Tag.tagpack_id.collate("C"), Tag.id)


def _get_best_cluster_tag_stmt(
    cluster_id: int, network: str, groups: List[str], use_winner_view: bool = False
):
    """The best cluster tag the caller's groups may see.

    With ``use_winner_view`` it picks among the precomputed winners of the
    caller's groups (at most one row per group); otherwise among every
    candidate in best_cluster_tag, which for a cluster with millions of
    definer tags means joining and sorting all of them on every request.
    Both give the same tag: the order is total, so the best of the per-group
    winners is the overall winner."""
    fresh = is_fresh_cluster_id(int(cluster_id))
    _, BestClusterTag, _, cluster_id = _cluster_relations_for(cluster_id)
    stmt = (
        select(Tag, TagPack, Confidence)
        .options(joinedload(Tag.confidence))
        .options(joinedload(Tag.concepts))
        .options(joinedload(Tag.tag_type))
        .options(joinedload(Tag.tag_subject))
    )
    if use_winner_view:
        Winner = _winner_model(fresh)
        stmt = (
            stmt.where(Winner.cluster_id == cluster_id)
            .where(Winner.network == network)
            .where(Winner.acl_group.in_(groups))
            .where(Winner.tag_id == Tag.id)
        )
    else:
        stmt = (
            stmt.where(BestClusterTag.cluster_id == cluster_id)
            .where(BestClusterTag.network == network)
            .where(BestClusterTag.tag_id == Tag.id)
        )
    return (
        stmt.where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .where(Confidence.id == Tag.confidence_id)
        .order_by(Confidence.level.desc(), *_definer_tie_break())
        .limit(1)
    )


def _get_best_cluster_tag_winners_stmt(
    cluster_ids: List[int],
    network: str,
    groups: List[str],
    fresh: bool,
    use_winner_view: bool = False,
):
    # Takes RAW ids of one regime (callers split mixed public id lists via
    # _routed_id_batches). Picks (cluster_id, winning_tag_id) per cluster at
    # the DB layer using Postgres DISTINCT ON. The result-set size is at most
    # len(cluster_ids), independent of how many cluster_definer tags any
    # single cluster carries — without this guard a heavily-tagged
    # cluster's tagset would be shipped back through the joinedloaded
    # relationships and Cartesian'd by Tag.concepts, observed at >5min on
    # a single cluster before this rewrite.
    # With use_winner_view, the candidates are the precomputed winners of
    # the caller's groups (see _get_best_cluster_tag_stmt).
    _, BestClusterTag, _ = _cluster_models(fresh)
    if use_winner_view:
        Winner = _winner_model(fresh)
        return (
            select(Winner.cluster_id, Tag.id)
            .distinct(Winner.cluster_id)
            .where(Winner.cluster_id.in_(cluster_ids))
            .where(Winner.network == network)
            .where(Winner.acl_group.in_(groups))
            .where(Winner.tag_id == Tag.id)
            .where(Tag.tagpack_id == TagPack.id)
            .where(Confidence.id == Tag.confidence_id)
            .order_by(Winner.cluster_id, Confidence.level.desc(), *_definer_tie_break())
        )
    return (
        select(BestClusterTag.cluster_id, Tag.id)
        .distinct(BestClusterTag.cluster_id)
        .where(BestClusterTag.cluster_id.in_(cluster_ids))
        .where(BestClusterTag.network == network)
        .where(BestClusterTag.tag_id == Tag.id)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .where(Confidence.id == Tag.confidence_id)
        .order_by(
            BestClusterTag.cluster_id, Confidence.level.desc(), *_definer_tie_break()
        )
    )


def _get_clusters_with_concept_stmt(
    cluster_ids: List[int], network: str, groups: List[str], concept_id: str
):
    # Existence-only check using a correlated EXISTS so Postgres can short-
    # circuit at the first matching tag per cluster. A naive
    # ``SELECT DISTINCT cluster_id ... WHERE concept_id = :concept_id``
    # materializes the full join product (every matching tag in every input
    # cluster) before deduplicating — for an exchange cluster carrying
    # thousands of exchange-tagged cluster-definer tags, that was still
    # ~1.6 s per request. Driving from ``unnest(cluster_ids)`` with EXISTS
    # bounds the work to ``len(cluster_ids)`` per call.
    return text(
        """
        SELECT t.cluster_id
        FROM unnest(:cluster_ids) AS t(cluster_id)
        WHERE EXISTS (
            SELECT 1
            FROM best_cluster_tag bct
            JOIN tag tg ON bct.tag_id = tg.id
            JOIN tag_concept tc ON tc.tag_id = tg.id
            JOIN tagpack tp ON tg.tagpack = tp.id
            WHERE bct.cluster_id = t.cluster_id
              AND bct.network = :network
              AND tc.concept_id = :concept_id
              AND tp.acl_group = ANY(:groups)
        )
        """
    ).bindparams(
        bindparam("cluster_ids", value=cluster_ids, type_=ARRAY(BigInteger)),
        bindparam("network", value=network),
        bindparam("concept_id", value=concept_id),
        bindparam("groups", value=groups, type_=ARRAY(String)),
    )


def _get_tags_with_joinedloads_by_ids_stmt(tag_ids: List[int]):
    return (
        select(Tag, TagPack, Confidence)
        .options(joinedload(Tag.confidence))
        .options(joinedload(Tag.concepts))
        .options(joinedload(Tag.tag_type))
        .options(joinedload(Tag.tag_subject))
        .where(Tag.id.in_(tag_ids))
        .where(Tag.tagpack_id == TagPack.id)
        .where(Confidence.id == Tag.confidence_id)
    )


def _get_private_actor_tag_page_ids_stmt(
    actor: str,
    offset: Optional[int],
    page_size: Optional[int],
    groups: List[str],
    network: Optional[str],
    after: Optional[Tuple[int, int]] = None,
):
    """Ids of a page of an actor's tags, for callers who see nearly all of them.

    Confidence.level lives in another table, so no index yields this order
    directly, and sorting all tags of a big actor costs seconds per page.
    Instead take the first offset + page_size ids of each confidence from
    tag_actor_confidence_id_idx and pick the page from those: the page can only
    hold tags from that head of each confidence's list. The cost then follows
    the page depth, not the actor's tag count.

    With `after` (the (confidence level, tag id) of the previous page's last
    tag) instead of an offset, each head starts behind that position, so every
    page costs the same however deep (keyset paging).
    """
    # Aliased: the outer statement selects Tag and Confidence too, and would
    # otherwise correlate them out of this subquery.
    page_tag = aliased(Tag)
    page_confidence = aliased(Confidence)
    head = (
        select(page_tag.id)
        .where(page_tag.actor_id == actor)
        # BETWEEN, not ==, plus confidence in the ORDER BY: with ==, Postgres
        # drops confidence from the sort, tag_pkey then yields the order too,
        # and under the LIMIT a walk over all tags can look cheap. It takes
        # seconds or more for a confidence with few tags.
        .where(page_tag.confidence_id.between(page_confidence.id, page_confidence.id))
        .where(page_tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .order_by(page_tag.confidence_id, page_tag.id)
    )
    if network is not None:
        head = head.where(page_tag.network == network)
    if after is not None:
        level, tag_id = after
        # in the previous page's level only the tags behind it; lower levels
        # from their start (higher ones are filtered out below). As a lower
        # bound on the id, not an OR with the level: the index scan can then
        # start behind the position instead of reading the level's tags from
        # the first one, which grows with the depth of the page.
        head = head.where(
            page_tag.id > case((page_confidence.level == level, tag_id), else_=0)
        )
        offset = None
    if page_size is not None:
        head = head.limit((offset or 0) + page_size)
    head = head.correlate(page_confidence).lateral("confidence_head")

    stmt = (
        select(head.c.id)
        .select_from(page_confidence)
        .join(head, true())
        .order_by(desc(page_confidence.level), head.c.id)
        .offset(offset)
        .limit(page_size)
    )
    if after is not None:
        stmt = stmt.where(page_confidence.level <= after[0])
    return stmt


def _get_tags_by_actorid_stmt(
    actor: str,
    offset: Optional[int],
    page_size: Optional[int],
    groups: List[str],
    network: Optional[str],
    after: Optional[Tuple[int, int]] = None,
):
    """An actor's tags ordered by confidence level (highest first), then id.

    A page either by `offset` or, cheaper for deep pages, `after`: the
    (confidence level, tag id) of the previous page's last tag."""
    q = (
        select(Tag, TagPack, Confidence)
        .options(joinedload(Tag.confidence))
        .options(joinedload(Tag.concepts))
        .options(joinedload(Tag.tag_type))
        .options(joinedload(Tag.tag_subject))
        .where(Tag.tagpack_id == TagPack.id)
        .where(Confidence.id == Tag.confidence_id)
        .order_by(desc(Confidence.level), Tag.id)
    )
    if "private" in groups:
        return q.where(
            Tag.id.in_(
                _get_private_actor_tag_page_ids_stmt(
                    actor, offset, page_size, groups, network, after=after
                )
            )
        )

    # Few tagpacks are visible without private access, so Postgres starts from
    # those. The ids statement above would read all of the actor's tags to find
    # the visible ones, seconds of work for a big actor with mostly private tags.
    q = q.where(Tag.actor_id == actor).where(TagPack.acl_group.in_(groups))
    if after is not None:
        level, tag_id = after
        q = q.where(
            or_(
                Confidence.level < level,
                and_(Confidence.level == level, Tag.id > tag_id),
            )
        )
        offset = None
    q = q.offset(offset).limit(page_size)
    if network is not None:
        q = q.where(Tag.network == network)
    return q


def _get_tags_by_clusterid_stmt(
    cluster_id: int,
    network: str,
    offset: Optional[int],
    page_size: Optional[int],
    groups: List[str],
    exclude_identifiers: Optional[List[str]],
):
    AddressClusterMap, _, _, cluster_id = _cluster_relations_for(cluster_id)
    q = (
        select(Tag, TagPack, AddressClusterMap, Confidence)
        .options(joinedload(Tag.confidence))
        .options(joinedload(Tag.concepts))
        .options(joinedload(Tag.tag_type))
        .options(joinedload(Tag.tag_subject))
        .where(AddressClusterMap.gs_cluster_id == cluster_id)
        .where(AddressClusterMap.address == Tag.identifier)
        .where(AddressClusterMap.network == Tag.network)
        .where(Tag.network == network)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .where(Confidence.id == Tag.confidence_id)
    )

    if exclude_identifiers is not None:
        q = q.where(Tag.identifier.not_in(exclude_identifiers))

    return q.offset(offset).limit(page_size).order_by(desc(Confidence.level), Tag.id)


def _get_tags_by_label_stmt(
    label: str,
    offset: Optional[int],
    page_size: Optional[int],
    groups: List[str],
    network: Optional[str],
):
    # Escape LIKE wildcards in user input so a bare "%" / "_" cannot turn the
    # search into a full scan / match-everything pattern.
    escaped = label.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    q = (
        select(Tag, TagPack)
        .options(joinedload(Tag.confidence))
        .options(joinedload(Tag.concepts))
        .options(joinedload(Tag.tag_type))
        .options(joinedload(Tag.tag_subject))
        # ILIKE, like the trigram index (tag_label_like_idx), which ignores
        # case: a case-sensitive LIKE makes Postgres fetch every row whose
        # label matches in another case, only to drop it at the recheck.
        .where(Tag.label.ilike(f"%{escaped}%", escape="\\"))
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        # deterministic order so OFFSET/LIMIT pages don't overlap or drop rows
        .order_by(Tag.id)
        .offset(offset)
        .limit(page_size)
    )
    if network is not None:
        q = q.where(Tag.network == network)
    return q


# Position of a tag in the label listing: (label, tagpack id, tag id).
LabelTagPosition = Tuple[str, str, int]

# Behind every tag id: a (label, tagpack) pair without tags counts as read.
_MAX_TAG_ID = 2**63 - 1

_LABEL_TAG_PAGE_IDS = """
{matches}
SELECT v.label, v.tagpack, head.id
FROM (
    SELECT label, tagpack_key, tagpack
    FROM {pairs}
    ORDER BY label, tagpack_key, tagpack
    LIMIT :pair_limit
) AS v LEFT JOIN LATERAL (
    SELECT t.id
    FROM tag AS t
    WHERE t.label = v.label
      AND tagpack_key(t.tagpack) BETWEEN v.tagpack_key AND v.tagpack_key
      AND t.tagpack || '' = v.tagpack
      {tags_after}
      {network}
    ORDER BY tagpack_key(t.tagpack), t.id
    LIMIT :limit
) AS head ON true
{skip_read_pair}
ORDER BY v.label, v.tagpack_key, v.tagpack, head.id
LIMIT :limit
"""

_LABEL_TAG_PAIRS = """label_tagpack
    WHERE label ILIKE :pattern ESCAPE '\\'
      AND acl_group = ANY(:groups)"""

# Three letters or digits in a row: what the trigram index needs to narrow
# a substring search down. ASCII only, whatever the database locale.
_TRIGRAM_SEARCHABLE = re.compile(r"[A-Za-z0-9]{3}")


def _get_label_tag_page_ids_stmt(
    label: str,
    limit: int,
    groups: List[str],
    network: Optional[str],
    after: Optional[LabelTagPosition] = None,
):
    """Label, tagpack and id of the next `limit` tags whose label contains
    `label`, ordered by label, tagpack (by its key, then its id) and tag id.

    Walking the tags in id order and filtering reads every tag in between:
    seconds when the matches are sparse, more when the caller sees few of
    them. Instead the label_tagpack view names the (label, tagpack) pairs
    the caller may see, and tag_label_tagpack_id_idx yields each pair's tags
    in id order. The cost follows the page size, whatever the number of tags
    with the label, of labels that match, or of access groups.

    `after` is the position of the previous page's last tag. A pair without
    tags (removed since the view was refreshed) comes back with a NULL id, so
    the caller can tell it from the end of the list.
    """
    # Escape LIKE wildcards in user input so a bare "%" / "_" cannot turn the
    # search into a match-everything pattern.
    escaped = label.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    params: Dict[str, Any] = {
        "pattern": f"%{escaped}%",
        "limit": limit,
        "pair_limit": limit,
    }
    pairs_after = tags_after = network_filter = skip_read_pair = ""
    if after is not None:
        params["after_label"], params["after_tagpack"], after_id = after
        # behind every tag of the pair: go on with the next pair
        pair_done = after_id >= _MAX_TAG_ID
        pairs_after = (
            f"AND (label, tagpack_key, tagpack) {'>' if pair_done else '>='} "
            "(:after_label, tagpack_key(:after_tagpack), :after_tagpack)"
        )
        if not pair_done:
            params["after_id"] = after_id
            # a lower bound on the id, so that the index scan starts behind it
            tags_after = (
                "AND t.id > CASE WHEN v.label = :after_label "
                "AND v.tagpack = :after_tagpack THEN :after_id ELSE 0 END"
            )
            # The position is often the last tag of its pair (always, where
            # every pair has one tag). That pair then has no row to give and
            # must not pass for a pair without tags, which costs the caller
            # another statement: leave it out, and read one pair more.
            skip_read_pair = (
                "WHERE NOT (head.id IS NULL AND v.label = :after_label "
                "AND v.tagpack = :after_tagpack)"
            )
            params["pair_limit"] = limit + 1
    if network is not None:
        params["network"] = network
        network_filter = "AND t.network = :network"
    # Which pairs match. Left to itself, Postgres often walks the view in
    # label order and filters, which reads most of it when the matches sit
    # far apart. With a label the trigram index can search, fetch all matching
    # pairs through that index first (a materialized CTE is planned on its
    # own) and order them afterwards: the cost follows the number of matching
    # pairs. Shorter labels keep the walk; the trigram index cannot narrow
    # them down.
    if _TRIGRAM_SEARCHABLE.search(label):
        matches = f"WITH m AS MATERIALIZED (SELECT * FROM {_LABEL_TAG_PAIRS})"
        pairs = f"m WHERE true {pairs_after}"
    else:
        matches = ""
        pairs = f"{_LABEL_TAG_PAIRS} {pairs_after}"
    # BETWEEN and the key in the ORDER BY of the tags: see
    # _get_private_actor_tag_page_ids_stmt (keeps Postgres off tag_pkey).
    # The tagpack itself only tells apart tagpacks that share a key. As
    # `tagpack || ''` so that it is a plain filter: compared directly, Postgres
    # combines the index on tag.tagpack with ours in a bitmap and reads every
    # tag of the pair, instead of the first ones in id order.
    sql = _LABEL_TAG_PAGE_IDS.format(
        matches=matches,
        pairs=pairs,
        tags_after=tags_after,
        network=network_filter,
        skip_read_pair=skip_read_pair,
    )
    return text(sql).bindparams(
        bindparam("groups", value=groups, type_=ARRAY(String)), **params
    )


def _get_actor_by_id_stmt(actor: str):
    return select(Actor).where(Actor.id == actor)


def _get_nested_actors_stmt():
    return select(Actor.id, Actor.context).where(Actor.context.contains('"nested_in"'))


def _get_actor_tag_count_stmt(actor: str):
    return select(func.count()).select_from(Tag).where(Tag.actor_id == actor)


def _get_per_network_statistics_stmt():
    return select(
        Tag.network,
        func.count(Tag.identifier),
        func.count(distinct(Tag.identifier)),
        func.count(distinct(Tag.label)),
    ).group_by(Tag.network)


def _get_per_network_statistics_cached_stmt():
    return text(
        "select network, nr_labels, nr_tags, nr_identifiers_explicit, nr_identifiers_implicit from statistics"
    )


def _get_count_by_cluster_stmt(cluster_id: int, network: str, groups: List[str]):
    _, _, TagCountByCluster, cluster_id = _cluster_relations_for(cluster_id)
    return (
        select(TagCountByCluster)
        .where(TagCountByCluster.network == network)
        .where(TagCountByCluster.gs_cluster_id == cluster_id)
        .where(TagCountByCluster.acl_group.in_(groups))
    )


def _get_count_by_clusters_batch_stmt(
    cluster_ids: List[int], network: str, groups: List[str], fresh: bool
):
    # Raw ids of one regime; see _routed_id_batches.
    _, _, TagCountByCluster = _cluster_models(fresh)
    return (
        select(
            TagCountByCluster.gs_cluster_id,
            func.sum(TagCountByCluster.count).label("total"),
        )
        .where(TagCountByCluster.network == network)
        .where(TagCountByCluster.gs_cluster_id.in_(cluster_ids))
        .where(TagCountByCluster.acl_group.in_(groups))
        .group_by(TagCountByCluster.gs_cluster_id)
    )


# Actor search ranks in tiers, not by trigram similarity alone. Whole-string
# similarity rewards look-alikes ("BTFinance" for "binance") over real matches
# with extra words ("Binance Multi Chain Capital"). Each actor is matched by its
# id, its label and the aliases in its context, all normalized like the query
# (lowercase, alphanumerics only). Lower tier wins:
#   0  a term equals the query          "binance us" -> binance (alias binanceus)
#   1  a term starts with the query     "binance" -> binancemultichaincapital
#   2  a label word starts with the query  "group" -> "Lazarus Group"
#   3  a term contains the query (queries of ACTOR_SEARCH_MIN_SUBSTRING+ chars)
#   4  fuzzy: trigram similarity >= ACTOR_SEARCH_FUZZY_MIN, returned only when
#      tiers 0-3 find nothing, as a typo fallback ("binnace" -> binance)
# Within a tier: closest term first, then shorter label, then id.
ACTOR_SEARCH_FUZZY_MIN = 0.3
ACTOR_SEARCH_MIN_SUBSTRING = 4

# Passed as a bind parameter: a literal "[:alnum:]" in text() is too close to
# SQLAlchemy's ":name" bind syntax.
_NON_ALNUM_RE = "[^[:alnum:]]+"
_NON_ALNUM_PY = re.compile(r"[\W_]+", re.UNICODE)  # Python side, same set

_ACTOR_SEARCH_SQL = """
WITH terms AS (
    SELECT a.id, a.label, t.term
    FROM actor a
    CROSS JOIN LATERAL (
        SELECT regexp_replace(lower(a.id), :non_alnum, '', 'g') AS term
        UNION ALL
        SELECT regexp_replace(lower(a.label), :non_alnum, '', 'g')
        UNION ALL
        SELECT regexp_replace(lower(al.alias), :non_alnum, '', 'g')
        FROM jsonb_array_elements_text(
            CASE
                WHEN a.context IS JSON OBJECT
                     AND jsonb_typeof(a.context::jsonb -> 'aliases') = 'array'
                THEN a.context::jsonb -> 'aliases'
                ELSE '[]'::jsonb
            END
        ) AS al(alias)
    ) t
    WHERE t.term <> ''
),
scored AS (
    SELECT
        id,
        label,
        min(
            CASE
                WHEN term = :q THEN 0
                WHEN starts_with(term, :q) THEN 1
                WHEN ' ' || trim(regexp_replace(lower(label), :non_alnum, ' ', 'g'))
                     LIKE '% ' || :q_words || '%' THEN 2
                WHEN :allow_substring AND strpos(term, :q) > 0 THEN 3
                ELSE 4
            END
        ) AS tier,
        max(similarity(term, :q)) AS sim
    FROM terms
    GROUP BY id, label
)
SELECT id, label, tier, sim
FROM scored
WHERE tier < 4
   OR (sim >= :fuzzy_min AND NOT EXISTS (SELECT 1 FROM scored WHERE tier < 4))
ORDER BY tier, sim DESC, length(label), id
LIMIT :limit
"""


def _actor_search_params(query: str) -> Optional[dict]:
    """Bind parameters for _ACTOR_SEARCH_SQL; None when nothing is searchable."""
    q = alphanumeric_lower(query)
    if not q:
        return None
    # The query's words, joined by single spaces, as the label is for tier 2.
    # Only alphanumerics and spaces, so no LIKE wildcard can slip through.
    q_words = " ".join(_NON_ALNUM_PY.sub(" ", query.lower()).split())
    return {
        "q": q,
        "q_words": q_words,
        "allow_substring": len(q) >= ACTOR_SEARCH_MIN_SUBSTRING,
        "fuzzy_min": ACTOR_SEARCH_FUZZY_MIN,
        "non_alnum": _NON_ALNUM_RE,
    }


def _get_similar_actors_stmt(query: str, limit: int):
    params = _actor_search_params(query)
    if params is None:
        return None
    return text(_ACTOR_SEARCH_SQL).bindparams(**params, limit=limit)


def _get_similar_tag_labels_stmt(query: str, limit: int, groups: List[str]):
    return (
        select(Tag.label, func.similarity(Tag.label, query).label("sim_score"))
        .where(Tag.label.op("%")(query))
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .group_by(Tag.label, "sim_score")
        .order_by(desc("sim_score"), Tag.label)
        .limit(limit)
    )


def _get_similar_tag_labels_view_stmt(query: str, limit: int, groups: List[str]):
    # Same result as _get_similar_tag_labels_stmt, scored against the
    # label_search view's distinct (label, acl_group) pairs instead of every
    # matching tag row; .distinct() collapses the duplicates a label can
    # still produce across acl_group.
    return (
        select(
            LabelSearchView.label,
            func.similarity(LabelSearchView.label, query).label("sim_score"),
        )
        .where(LabelSearchView.label.op("%")(query))
        .where(LabelSearchView.acl_group.in_(groups))
        .order_by(desc("sim_score"), LabelSearchView.label)
        .limit(limit)
        .distinct()
    )


# Actors lists count the same tags as the tag summary's actor: with
# `only_actor_tags` (REST: tag_summary_only_propagate_high_confidence_actors,
# on by default) actor-type tags only. A mention or event names whom the label
# refers to, not who controls the address.
ACTOR_TAG_TYPE = "actor"


def _only_actor_tags(stmt, only_actor_tags: bool):
    return stmt.where(Tag.tag_type_id == ACTOR_TAG_TYPE) if only_actor_tags else stmt


def _get_actors_for_subject_stmt(
    subject_id: str, groups: List[str], only_actor_tags: bool = True
):
    stmt = (
        select(Actor.id, Actor.label)
        .where(Tag.identifier == subject_id)
        .where(Actor.id.isnot(None))
        .where(Actor.id == Tag.actor_id)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .order_by(Actor.label)
        .distinct()
    )
    return _only_actor_tags(stmt, only_actor_tags)


def _get_actors_for_clusterid_stmt(
    cluster_id: int, network: int, groups: List[str], only_actor_tags: bool = True
):
    AddressClusterMap, _, _, cluster_id = _cluster_relations_for(cluster_id)
    stmt = (
        select(Actor.id, Actor.label)
        .where(AddressClusterMap.gs_cluster_id == cluster_id)
        .where(AddressClusterMap.address == Tag.identifier)
        .where(AddressClusterMap.network == network)
        .where(Actor.id.isnot(None))
        .where(Actor.id == Tag.actor_id)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .order_by(Actor.label)
        .distinct()
    )
    return _only_actor_tags(stmt, only_actor_tags)


def _get_actors_for_clusterids_batch_stmt(
    cluster_ids: List[int],
    network: str,
    groups: List[str],
    fresh: bool,
    only_actor_tags: bool = True,
):
    # Raw ids of one regime; see _routed_id_batches.
    AddressClusterMap, _, _ = _cluster_models(fresh)
    stmt = (
        select(AddressClusterMap.gs_cluster_id, Actor.id, Actor.label)
        .where(AddressClusterMap.gs_cluster_id.in_(cluster_ids))
        .where(AddressClusterMap.address == Tag.identifier)
        .where(AddressClusterMap.network == network)
        .where(Actor.id.isnot(None))
        .where(Actor.id == Tag.actor_id)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .order_by(AddressClusterMap.gs_cluster_id, Actor.label)
        .distinct()
    )
    return _only_actor_tags(stmt, only_actor_tags)


def _get_actors_for_subjects_batch_stmt(
    identifiers: List[str], groups: List[str], only_actor_tags: bool = True
):
    stmt = (
        select(Tag.identifier, Actor.id, Actor.label)
        .where(Tag.identifier.in_(identifiers))
        .where(Actor.id.isnot(None))
        .where(Actor.id == Tag.actor_id)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .order_by(Tag.identifier, Actor.label)
        .distinct()
    )
    return _only_actor_tags(stmt, only_actor_tags)


def _get_labels_by_subjectid_stmt(subject_id: str, groups: List[str]):
    return (
        select(Tag.label)
        .where(Tag.identifier == subject_id)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .order_by(asc(Tag.label))
        .distinct()
    )


def _get_tag_count_by_subjectid_stmt(
    subject_id: str, network: Optional[str], groups: List[str]
):
    q = (
        select(func.count())
        .where(Tag.identifier == subject_id)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
    )

    if network is not None:
        q = q.where(Tag.network == network)

    return q


def _get_acl_groups_statement():
    return select(TagPack.acl_group).distinct()


def _get_labels_by_clusterid_stmt(cluster_id: str, network: str, groups: List[str]):
    AddressClusterMap, _, _, cluster_id = _cluster_relations_for(cluster_id)
    return (
        select(Tag.label)
        # gs_cluster_id is only unique per network (PK is (address, network),
        # index is (network, gs_cluster_id)), so the cluster->address resolution
        # MUST be scoped to the requested network — otherwise cluster #N on every
        # other chain is matched too and its addresses' labels leak in. Tag
        # matching itself stays network-agnostic by design (a tag on a matching
        # identifier applies regardless of the tag's own network).
        .where(AddressClusterMap.gs_cluster_id == cluster_id)
        .where(AddressClusterMap.network == network)
        .where(AddressClusterMap.address == Tag.identifier)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .order_by(asc(Tag.label))
        .distinct()
    )


def _get_labels_by_subjectids_stmt(subject_ids: List[str], groups: List[str]):
    return (
        select(Tag.identifier, Tag.label)
        .where(Tag.identifier.in_(subject_ids))
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .order_by(Tag.identifier, asc(Tag.label))
        .distinct()
    )


def _get_labels_by_clusterids_batch_stmt(
    cluster_ids: List[int], network: str, groups: List[str], fresh: bool
):
    # Raw ids of one regime; see _routed_id_batches. Network-scoping rationale
    # matches _get_labels_by_clusterid_stmt.
    AddressClusterMap, _, _ = _cluster_models(fresh)
    return (
        select(AddressClusterMap.gs_cluster_id, Tag.label)
        .where(AddressClusterMap.gs_cluster_id.in_(cluster_ids))
        .where(AddressClusterMap.network == network)
        .where(AddressClusterMap.address == Tag.identifier)
        .where(Tag.tagpack_id == TagPack.id)
        .where(TagPack.acl_group.in_(groups))
        .order_by(AddressClusterMap.gs_cluster_id, asc(Tag.label))
        .distinct()
    )


# Facades
# How long a missing best_cluster_tag_winner view is trusted to stay missing.
WINNER_VIEW_RECHECK_S = 300

# How long the actors' nested_in relations are kept before they are read again.
NESTED_IN_TTL_S = 300


def _inject_session(f):
    @wraps(f)
    async def inner_f(self, *args, **kwargs):
        session = kwargs.get("session", None)

        if session is not None:
            return await f(self, *args, **kwargs)
        else:
            async with AsyncSession(self.engine) as session:
                kwargs["session"] = session
                return await f(self, *args, **kwargs)

    return inner_f


class TagstoreDbAsync:
    engine = None

    def __init__(self, engine, only_actor_tags_in_actor_lists: bool = True):
        self.engine = engine
        # Actors lists of addresses and clusters: actor-type tags only, like
        # the tag summary (see _only_actor_tags). REST sets it from
        # tag_summary_only_propagate_high_confidence_actors.
        self.only_actor_tags_in_actor_lists = only_actor_tags_in_actor_lists
        # fresh -> (winner view exists, monotonic time of the check)
        self._winner_view_state: Dict[bool, tuple] = {}
        # (relations, monotonic time they were read), see get_nested_in
        self._nested_in: Optional[Tuple[Dict[str, List[str]], float]] = None
        # (label_tagpack view is readable, monotonic time of the check)
        self._label_view_state: Optional[Tuple[bool, float]] = None

    async def _use_winner_view(self, session, fresh: bool) -> bool:
        """Whether the best_cluster_tag_winner view of the regime exists and
        this connection may read it.

        A tagstore created before the view was added lacks it, and a view
        created by another role is unreadable for a read-only account until
        it is granted; lookups then fall back to the candidate view. Such a
        view is checked again after WINNER_VIEW_RECHECK_S, so creating or
        granting it takes effect without a restart."""
        state = self._winner_view_state.get(fresh)
        now = time.monotonic()
        if state is not None and (state[0] or now - state[1] < WINNER_VIEW_RECHECK_S):
            return state[0]
        name = _winner_model(fresh).__tablename__
        exists = (
            await session.exec(
                # NULL (no such relation) counts as false
                text(
                    "SELECT coalesce(has_table_privilege("
                    "to_regclass(:name)::oid, 'SELECT'), false)"
                ).bindparams(name=name)
            )
        ).one()[0]
        if not exists and state is None:
            logger.warning(
                f"Materialized view {name} is missing or not readable for this "
                "database user: best cluster tags "
                "are picked from all candidates, which is slow for clusters "
                "with many definer tags (create it, see best_cluster_tag_winner "
                "in tagstore/db/init.sql, and GRANT SELECT to the read role)"
            )
        self._winner_view_state[fresh] = (bool(exists), now)
        return bool(exists)

    @staticmethod
    def from_url(db_url):
        return TagstoreDbAsync(get_db_engine_async(db_url))

    # get Tag by id

    # Get Tags by subject id
    @_inject_session
    async def _get_tag_by_id(
        self,
        tag_id: int,
        groups: List[str],
        session=None,
    ) -> Optional[Tag]:
        return await session.exec(_get_tag_by_id_stmt(tag_id, groups)).first()

    @_inject_session
    async def get_tag_by_id(
        self,
        tag_id: int,
        groups: List[str],
        session=None,
    ) -> Optional[TagPublic]:
        result = await self._get_tag_by_id(tag_id, groups, session=session)
        if result is not None:
            t, tp = result
            return TagPublic.fromDB(t, tp)

        return None

    @_inject_session
    async def get_acl_groups(
        self,
        session=None,
    ) -> List[str]:
        return await session.exec(_get_acl_groups_statement())

    # Get Tags by subject id
    @_inject_session
    async def _get_tags_by_subjectid(
        self,
        identifier: str,
        offset: int,
        page_size: int,
        groups: List[str],
        network: Optional[str] = None,
        session=None,
    ) -> List[Tag]:
        return (
            await session.exec(
                _get_tags_by_subjectid_stmt(
                    identifier, offset, page_size, groups, network=network
                )
            )
        ).unique()

    @_inject_session
    async def get_tags_by_subjectid(
        self,
        subject_id: str,
        offset: Optional[int],
        page_size: Optional[int],
        groups: List[str],
        network: Optional[str] = None,
        session=None,
    ) -> List[TagPublic]:
        results = await self._get_tags_by_subjectid(
            _normalize_subject_id(subject_id),
            offset,
            page_size,
            groups,
            network=network,
            session=session,
        )
        return [TagPublic.fromDB(t, tp) for t, tp, _ in results]

    @_inject_session
    async def get_tags_by_subjectids(
        self,
        subject_ids: List[str],
        groups: List[str],
        network: Optional[str] = None,
        session=None,
    ) -> Dict[str, List[TagPublic]]:
        # Single-query batch lookup. Avoids the per-call session checkout
        # pattern that amplified the 2026-05-04 pool-exhaustion incident.
        if not subject_ids:
            return {}
        by_norm = _normalize_subject_ids(subject_ids)
        results = (
            await session.exec(
                _get_tags_by_subjectids_stmt(list(by_norm), groups, network=network)
            )
        ).unique()
        grouped: Dict[str, List[TagPublic]] = {
            sid: [] for spellings in by_norm.values() for sid in spellings
        }
        for t, tp, _ in results:
            tag = TagPublic.fromDB(t, tp)
            for sid in by_norm.get(t.identifier, [t.identifier]):
                grouped.setdefault(sid, []).append(tag)
        return grouped

    @_inject_session
    async def get_actors_by_subjectid(
        self, subject_id: str, groups: List[str], session=None
    ) -> List[HumanReadableId]:
        results = await session.exec(
            _get_actors_for_subject_stmt(
                _normalize_subject_id(subject_id),
                groups,
                self.only_actor_tags_in_actor_lists,
            )
        )
        return [HumanReadableId(id=idt, label=lbl) for idt, lbl in results]

    @_inject_session
    async def get_actors_by_subjectids(
        self, subject_ids: List[str], groups: List[str], session=None
    ) -> Dict[str, List[HumanReadableId]]:
        # Single-query batch lookup, mirrors get_tags_by_subjectids: avoids
        # the per-call session checkout pattern that amplified the
        # 2026-05-04 pool-exhaustion incident.
        if not subject_ids:
            return {}
        by_norm = _normalize_subject_ids(subject_ids)
        results = await session.exec(
            _get_actors_for_subjects_batch_stmt(
                list(by_norm), groups, self.only_actor_tags_in_actor_lists
            )
        )
        out: Dict[str, List[HumanReadableId]] = {}
        for identifier, idt, lbl in results:
            actor = HumanReadableId(id=idt, label=lbl)
            for sid in by_norm.get(identifier, [identifier]):
                out.setdefault(sid, []).append(actor)
        return out

    @_inject_session
    async def get_labels_by_subjectid(
        self, subject_id: str, groups: List[str], session=None
    ) -> List[str]:
        results = await session.exec(
            _get_labels_by_subjectid_stmt(_normalize_subject_id(subject_id), groups)
        )
        return [x for x in results]

    @_inject_session
    async def get_labels_by_subjectids(
        self, subject_ids: List[str], groups: List[str], session=None
    ) -> Dict[str, List[str]]:
        if not subject_ids:
            return {}
        by_norm = _normalize_subject_ids(subject_ids)
        results = await session.exec(
            _get_labels_by_subjectids_stmt(list(by_norm), groups)
        )
        out: Dict[str, List[str]] = {}
        for identifier, lbl in results:
            for sid in by_norm.get(identifier, [identifier]):
                out.setdefault(sid, []).append(lbl)
        return out

    @_inject_session
    async def get_tag_count_by_subjectid(
        self, subject_id: str, network: Optional[str], groups: List[str], session=None
    ) -> int:
        results = await session.exec(
            _get_tag_count_by_subjectid_stmt(
                _normalize_subject_id(subject_id), network, groups
            )
        )

        return sum(x for x in results)

    @_inject_session
    async def get_labels_by_clusterid(
        self, cluster_id: str, network: str, groups: List[str], session=None
    ) -> List[str]:
        if not is_representable_entity_id(int(cluster_id)):
            return []
        results = await session.exec(
            _get_labels_by_clusterid_stmt(cluster_id, network, groups)
        )
        return [x for x in results]

    @_inject_session
    async def get_labels_by_clusterids(
        self,
        cluster_ids: List[int],
        network: str,
        groups: List[str],
        session=None,
    ) -> Dict[int, List[str]]:
        if not cluster_ids:
            return {}
        out: Dict[int, List[str]] = {}
        for raw_ids, fresh, shift in _routed_id_batches(cluster_ids):
            if not raw_ids:
                continue
            results = await session.exec(
                _get_labels_by_clusterids_batch_stmt(raw_ids, network, groups, fresh)
            )
            for cid, lbl in results:
                out.setdefault(cid + shift, []).append(lbl)
        return out

    # Get Tags by Label
    @_inject_session
    async def _get_tags_by_label(
        self,
        label: str,
        offset: Optional[int],
        page_size: Optional[int],
        groups: List[str],
        network: Optional[str] = None,
        session=None,
    ) -> List[Tag]:
        return (
            await session.exec(
                _get_tags_by_label_stmt(
                    label.strip(), offset, page_size, groups, network=network
                )
            )
        ).unique()

    async def _use_label_tagpack_view(self, session) -> bool:
        """Whether the label_tagpack view exists and this connection may read
        it. Without it (a tagstore not yet migrated, or the view not granted
        to a read-only account) the label listing walks the tags in id order
        as before. Checked again after WINNER_VIEW_RECHECK_S."""
        state = self._label_view_state
        now = time.monotonic()
        if state is not None and (state[0] or now - state[1] < WINNER_VIEW_RECHECK_S):
            return state[0]
        usable = bool(
            (
                await session.exec(
                    text(
                        "SELECT coalesce(has_table_privilege("
                        "to_regclass('label_tagpack')::oid, 'SELECT'), false) "
                        "AND to_regclass('tag_label_tagpack_id_idx') IS NOT NULL"
                    )
                )
            ).one()[0]
        )
        if not usable and state is None:
            logger.warning(
                "Materialized view label_tagpack or index "
                "tag_label_tagpack_id_idx is missing, or the view is not "
                "readable for this database user: tags are listed by label in "
                "id order, which is slow on a large tagstore (create them, see "
                "tagstore/db/init.sql, and GRANT SELECT to the read role)"
            )
        self._label_view_state = (usable, now)
        return usable

    async def _label_tag_positions(
        self,
        session,
        label: str,
        count: int,
        groups: List[str],
        network: Optional[str],
        after: Optional[LabelTagPosition],
    ) -> List[LabelTagPosition]:
        """Positions of the next `count` tags behind `after` (fewer at the end
        of the list)."""
        positions: List[LabelTagPosition] = []
        while len(positions) < count:
            limit = count - len(positions)
            rows = (
                await session.exec(
                    _get_label_tag_page_ids_stmt(label, limit, groups, network, after)
                )
            ).all()
            positions += [(lbl, pack, i) for lbl, pack, i in rows if i is not None]
            if len(rows) < limit:
                break
            # a pair without tags took a row: go on behind the last one
            lbl, pack, i = rows[-1]
            after = (lbl, pack, _MAX_TAG_ID if i is None else i)
        return positions

    @_inject_session
    async def get_label_tag_page(
        self,
        label: str,
        page_size: int,
        groups: List[str],
        offset: Optional[int] = None,
        after: Optional[LabelTagPosition] = None,
        network: Optional[str] = None,
        session=None,
    ) -> List[Tuple[TagPublic, Optional[LabelTagPosition]]]:
        """A page of the tags whose label contains `label` (case ignored),
        ordered by label, tagpack and tag id, each with its position for
        keyset paging: pass the last one as `after`.

        On a tagstore without the label_tagpack view the tags come in id
        order, by `offset` only, and their positions are None."""
        label = label.strip()
        if not await self._use_label_tagpack_view(session):
            if after is not None:
                raise ValueError("No keyset paging without the label_tagpack view")
            rows = await self._get_tags_by_label(
                label, offset, page_size, groups, network=network, session=session
            )
            return [(TagPublic.fromDB(t, tp), None) for t, tp in rows]

        skip = (offset or 0) if after is None else 0
        positions = await self._label_tag_positions(
            session, label, skip + page_size, groups, network, after
        )
        positions = positions[skip:]
        if not positions:
            return []
        rows = (
            await session.exec(
                _get_tags_with_joinedloads_by_ids_stmt([i for _, _, i in positions])
                # the view may lag behind a tagpack whose group has changed
                .where(TagPack.acl_group.in_(groups))
            )
        ).unique()
        tag_by_id = {t.id: TagPublic.fromDB(t, tp) for t, tp, _c in rows}
        return [(tag_by_id[p[2]], p) for p in positions if p[2] in tag_by_id]

    @_inject_session
    async def get_tags_by_label(
        self,
        label: str,
        offset: Optional[int],
        page_size: Optional[int],
        groups: List[str],
        network: Optional[str] = None,
        session=None,
    ) -> List[TagPublic]:
        """Tags whose label contains `label`. Without a page size: all of
        them, in id order."""
        if page_size is None:
            results = await self._get_tags_by_label(
                label.strip(), offset, None, groups, network=network, session=session
            )
            return [TagPublic.fromDB(t, tp) for t, tp in results]
        page = await self.get_label_tag_page(
            label, page_size, groups, offset=offset, network=network, session=session
        )
        return [t for t, _ in page]

    # Cluster

    @_inject_session
    async def _get_tags_by_clusterid(
        self,
        cluster_id: int,
        network: str,
        offset: Optional[int],
        page_size: Optional[int],
        groups: List[str],
        exclude_identifiers: Optional[List[str]],
        session=None,
    ) -> List[Tag]:
        return (
            await session.exec(
                _get_tags_by_clusterid_stmt(
                    cluster_id, network, offset, page_size, groups, exclude_identifiers
                )
            )
        ).unique()

    @_inject_session
    async def get_tags_by_clusterid(
        self,
        cluster_id: int,
        network: str,
        offset: Optional[int],
        page_size: Optional[int],
        groups: List[str],
        exclude_identifiers: Optional[List[str]] = None,
        session=None,
    ) -> List[TagPublic]:
        if not is_representable_entity_id(int(cluster_id)):
            return []
        results = await self._get_tags_by_clusterid(
            cluster_id,
            network,
            offset,
            page_size,
            groups,
            exclude_identifiers=exclude_identifiers,
            session=session,
        )
        return [TagPublic.fromDB(t, tp) for t, tp, _, _ in results]

    @_inject_session
    async def get_nr_tags_by_clusterid(
        self, cluster_id: int, network: str, groups: List[str], session=None
    ) -> int:
        if not is_representable_entity_id(int(cluster_id)):
            return 0
        results = await session.exec(
            _get_count_by_cluster_stmt(cluster_id, network, groups)
        )

        return sum(x.count for x in results)

    @_inject_session
    async def get_actors_by_clusterid(
        self, cluster_id: int, network: str, groups: List[str], session=None
    ) -> List[HumanReadableId]:
        if not is_representable_entity_id(int(cluster_id)):
            return []
        results = await session.exec(
            _get_actors_for_clusterid_stmt(
                cluster_id, network, groups, self.only_actor_tags_in_actor_lists
            )
        )
        return [HumanReadableId(id=idt, label=lbl) for idt, lbl in results]

    # Batched variants: collapse N per-cluster lookups into a single
    # session/query each. Used by list_entity_neighbors to avoid the
    # N×3 fan-out that triggered the 2026-05-04 pool exhaustion.
    @_inject_session
    async def get_best_cluster_tags_for_clusters(
        self,
        cluster_ids: List[int],
        network: str,
        groups: List[str],
        session=None,
    ) -> Dict[int, TagPublic]:
        if not cluster_ids:
            return {}
        # Step 1: pick (cluster_id -> winning tag_id) at the DB level. No
        # joinedloads here — the result set scales with len(cluster_ids),
        # not with any single cluster's tag count. Ids route per regime and
        # results are keyed by the public id the caller passed in.
        cid_to_tag_id: Dict[int, int] = {}
        for raw_ids, fresh, shift in _routed_id_batches(cluster_ids):
            if not raw_ids:
                continue
            use_winner = await self._use_winner_view(session, fresh)
            winners = await session.exec(
                _get_best_cluster_tag_winners_stmt(
                    raw_ids, network, groups, fresh, use_winner_view=use_winner
                )
            )
            cid_to_tag_id.update({cid + shift: tid for cid, tid in winners})
        if not cid_to_tag_id:
            return {}

        # Step 2: hydrate Tag (with collection joinedloads) for the
        # winning tag_ids only. `.unique()` is required because the
        # joinedload on Tag.concepts is a collection.
        rows = (
            await session.exec(
                _get_tags_with_joinedloads_by_ids_stmt(list(cid_to_tag_id.values()))
            )
        ).unique()
        tag_by_id = {t.id: (t, tp) for t, tp, _c in rows}

        result: Dict[int, TagPublic] = {}
        for cid, tid in cid_to_tag_id.items():
            pair = tag_by_id.get(tid)
            if pair is None:
                continue
            t, tp = pair
            result[cid] = TagPublic.fromDB(t, tp, inherited_from=InheritedFrom.CLUSTER)
        return result

    @_inject_session
    async def get_clusters_with_concept(
        self,
        cluster_ids: List[int],
        network: str,
        groups: List[str],
        concept_id: str,
        session=None,
    ) -> Set[int]:
        """Return the subset of ``cluster_ids`` that have at least one
        cluster-definer tag with ``concept_id``. Single batched query,
        cliff-free (cost is independent of per-cluster tag count)."""
        if not cluster_ids:
            return set()
        rows = await session.exec(
            _get_clusters_with_concept_stmt(cluster_ids, network, groups, concept_id)
        )
        # Raw text() result rows are Row tuples even for a single column.
        return {cid for (cid,) in rows}

    @_inject_session
    async def get_nr_tags_for_clusters(
        self,
        cluster_ids: List[int],
        network: str,
        groups: List[str],
        session=None,
    ) -> Dict[int, int]:
        if not cluster_ids:
            return {}
        out: Dict[int, int] = {}
        for raw_ids, fresh, shift in _routed_id_batches(cluster_ids):
            if not raw_ids:
                continue
            results = await session.exec(
                _get_count_by_clusters_batch_stmt(raw_ids, network, groups, fresh)
            )
            out.update({cid + shift: int(total or 0) for cid, total in results})
        return out

    @_inject_session
    async def get_actors_for_clusters(
        self,
        cluster_ids: List[int],
        network: str,
        groups: List[str],
        session=None,
    ) -> Dict[int, List[HumanReadableId]]:
        if not cluster_ids:
            return {}
        out: Dict[int, List[HumanReadableId]] = {}
        for raw_ids, fresh, shift in _routed_id_batches(cluster_ids):
            if not raw_ids:
                continue
            results = await session.exec(
                _get_actors_for_clusterids_batch_stmt(
                    raw_ids,
                    network,
                    groups,
                    fresh,
                    self.only_actor_tags_in_actor_lists,
                )
            )
            for cid, idt, lbl in results:
                out.setdefault(cid + shift, []).append(
                    HumanReadableId(id=idt, label=lbl)
                )
        return out

    # Actor

    @_inject_session
    async def get_actor_by_id(
        self, identifier: str, include_tag_count: bool, session=None
    ) -> Optional[ActorPublic]:
        actor = (await session.exec(_get_actor_by_id_stmt(identifier))).first()

        tag_count = None
        if include_tag_count:
            tag_count = (
                await session.exec(_get_actor_tag_count_stmt(identifier.strip()))
            ).first()

        if actor is not None:
            return ActorPublic.fromDB(actor, tag_count=tag_count)

        return None

    @_inject_session
    async def get_nested_in(self, session=None) -> Dict[str, List[str]]:
        """Actor id -> ids of the actors it is nested in (``nested_in`` in the
        actor's context). Every tag summary needs them and they change only
        with an actorpack insert, so they are kept for NESTED_IN_TTL_S."""
        now = time.monotonic()
        if self._nested_in is None or now - self._nested_in[1] >= NESTED_IN_TTL_S:
            rows = await session.exec(_get_nested_actors_stmt())
            relations = {a: json.loads(ctx).get("nested_in") or [] for a, ctx in rows}
            self._nested_in = (relations, now)
        return self._nested_in[0]

    @_inject_session
    async def _get_tags_by_actorid(
        self,
        actor: str,
        offset: Optional[int],
        page_size: Optional[int],
        groups: List[str],
        network: Optional[str] = None,
        after: Optional[Tuple[int, int]] = None,
        session=None,
    ) -> List[Tag]:
        return (
            await session.exec(
                _get_tags_by_actorid_stmt(
                    actor.strip(),
                    offset,
                    page_size,
                    groups,
                    network=network,
                    after=after,
                )
            )
        ).unique()

    @_inject_session
    async def get_tags_by_actorid(
        self,
        actor: str,
        offset: Optional[int],
        page_size: Optional[int],
        groups: List[str],
        network: Optional[str] = None,
        session=None,
    ) -> List[TagPublic]:
        results = await self._get_tags_by_actorid(
            actor.strip(), offset, page_size, groups, network=network, session=session
        )
        return [TagPublic.fromDB(t, tp) for t, tp, _ in results]

    @_inject_session
    async def get_actor_tag_page(
        self,
        actor: str,
        page_size: int,
        groups: List[str],
        offset: Optional[int] = None,
        after: Optional[Tuple[int, int]] = None,
        network: Optional[str] = None,
        session=None,
    ) -> List[Tuple[TagPublic, Tuple[int, int]]]:
        """A page of an actor's tags, each with its position (confidence
        level, tag id) for keyset paging: pass the last one as `after`."""
        results = await self._get_tags_by_actorid(
            actor.strip(),
            offset,
            page_size,
            groups,
            network=network,
            after=after,
            session=session,
        )
        return [(TagPublic.fromDB(t, tp), (c.level, t.id)) for t, tp, c in results]

    # Other tag stuff

    @_inject_session
    async def get_best_cluster_tag(
        self, cluster_id: int, network: str, groups: List[str], session=None
    ) -> Optional[TagPublic]:
        if not is_representable_entity_id(int(cluster_id)):
            return None
        use_winner = await self._use_winner_view(
            session, is_fresh_cluster_id(int(cluster_id))
        )
        result = (
            await session.exec(
                _get_best_cluster_tag_stmt(
                    cluster_id, network, groups, use_winner_view=use_winner
                )
            )
        ).first()
        if result is not None:
            t, tp, _ = result
            return TagPublic.fromDB(t, tp, inherited_from=InheritedFrom.CLUSTER)

        return None

    # Other
    @_inject_session
    async def get_taxonomies(
        self, include: Set[Taxonomies] = _ALL_TAXONOMIES, session=None
    ) -> TaxonomiesPublic:
        return TaxonomiesPublic(
            confidence=(
                None
                if Taxonomies.CONFIDENCE not in include
                else (
                    [
                        ConfidencePublic(**{"source": None, **(x.model_dump())})
                        for x in (await session.exec(select(Confidence)))
                    ]
                )
            ),
            country=(
                None
                if Taxonomies.COUNTRY not in include
                else (
                    [
                        ItemDescriptionPublic(**(x.model_dump()))
                        for x in (await session.exec(select(Country)))
                    ]
                )
            ),
            tag_subject=(
                None
                if Taxonomies.TAG_SUBJECT not in include
                else (
                    [
                        ItemDescriptionPublic(**(x.model_dump()))
                        for x in (await session.exec(select(TagSubject)))
                    ]
                )
            ),
            tag_type=(
                None
                if Taxonomies.TAG_TYPE not in include
                else (
                    [
                        ItemDescriptionPublic(**(x.model_dump()))
                        for x in (await session.exec(select(TagType)))
                    ]
                )
            ),
            concept=(
                None
                if Taxonomies.CONCEPT not in include
                else (
                    [
                        ConceptsPublic(**(x.model_dump()))
                        for x in (await session.exec(select(Concept)))
                    ]
                )
            ),
        )

    @_inject_session
    async def get_network_statistics(self, session=None) -> TagstoreStatisticsPublic:
        results = await session.exec(_get_per_network_statistics_stmt())
        return TagstoreStatisticsPublic(
            by_network={
                net.upper(): NetworkStatisticsPublic(
                    nr_tags=nr_tags,
                    nr_identifiers_explicit=nr_identifiers,
                    nr_labels=nr_labels,
                    nr_identifiers_implicit=None,
                )
                for net, nr_tags, nr_identifiers, nr_labels in results
            }
        )

    @_inject_session
    async def get_network_statistics_cached(
        self, session=None
    ) -> TagstoreStatisticsPublic:
        results = await session.exec(_get_per_network_statistics_cached_stmt())
        return TagstoreStatisticsPublic(
            by_network={
                net.upper(): NetworkStatisticsPublic(
                    nr_tags=nr_tags,
                    nr_identifiers_explicit=nr_i_explicit,
                    nr_identifiers_implicit=nr_i_impicit,
                    nr_labels=nr_labels,
                )
                for net, nr_labels, nr_tags, nr_i_explicit, nr_i_impicit in results
            }
        )

    @_inject_session
    async def search_tag_labels(
        self, label: str, limit: int, groups: List[str], session=None
    ) -> List[str]:
        stmt = (
            _get_similar_tag_labels_view_stmt
            if get_use_label_search_view()
            else _get_similar_tag_labels_stmt
        )
        results = await session.exec(stmt(label.strip(), limit, groups))
        return [a for a, _ in results]

    @_inject_session
    async def search_actor_labels(
        self, label: str, limit: int, session=None
    ) -> List[HumanReadableId]:
        stmt = _get_similar_actors_stmt(label, limit)
        if stmt is None:
            return []
        results = await session.exec(stmt)
        return [HumanReadableId(id=itm, label=lbl) for itm, lbl, _, _ in results]

    @_inject_session
    async def search_labels(
        self,
        label: str,
        limit: int,
        groups: List[str],
        query_actors: bool = True,
        query_labels: bool = True,
        session=None,
    ) -> LabelSearchResultPublic:
        """`label` is the raw user query. Actor search needs its word
        boundaries; tag labels are matched on the alphanumeric form."""
        return LabelSearchResultPublic(
            actor_labels=(
                await self.search_actor_labels(label.strip(), limit, session=session)
            )
            if query_actors
            else [],
            tag_labels=(
                [
                    HumanReadableId(id=x, label=x)
                    for x in (
                        await self.search_tag_labels(
                            alphanumeric_lower_identifier(label.strip()),
                            limit,
                            groups,
                            session=session,
                        )
                    )
                ]
            )
            if query_labels
            else [],
        )

    @_inject_session
    async def add_user_reported_tag(
        self, tag: UserReportedAddressTag, acl_group: str = "public", session=None
    ) -> str:
        IDUserReportedTagpack = f"manual-user-reported-tagpack-{acl_group}"

        # Checked first, so an unknown concept stores nothing (not even the tagpack).
        concept_ids = list(
            dict.fromkeys(c.strip() for c in tag.concepts or [] if c and c.strip())
        )
        if concept_ids:
            known = set(
                (
                    await session.exec(
                        select(Concept.id).where(Concept.id.in_(concept_ids))
                    )
                ).all()
            )
            unknown = [c for c in concept_ids if c not in known]
            if unknown:
                raise UnknownConceptsException(unknown)

        q = select(TagPack).where(TagPack.id == IDUserReportedTagpack)
        tp = (await session.exec(q)).one_or_none()

        if tp is None:
            tpN = TagPack(
                id=IDUserReportedTagpack,
                title="User Reported Tags",
                description="Tagpack of tags reported by end-users via the dashboard UI",
                creator="The Graphsense Community",
                acl_group=acl_group,
            )

            session.add(tpN)
            await session.commit()

        actor = await self.get_actor_by_id(tag.actor, False)

        unique_id = str(uuid.uuid4())

        context = {"user": tag.user, "uuid": unique_id}

        network = tag.network.upper()
        # Same normalization as the tagpack importer (BCH cashaddr -> legacy,
        # hex lowercased): lookups search the stored form, so a cashaddr
        # stored as typed would never be found or cluster-mapped.
        identifier = normalize_tag_address(tag.address.strip(), network, "report")

        tagN = Tag(
            label=tag.label,
            identifier=identifier,
            network=network,
            tag_subject_id="address",
            tag_type_id="actor",
            confidence_id="unknown",
            source=tag.description,
            tagpack_id=IDUserReportedTagpack,
            concepts=[],
            context=json.dumps(context),
        )

        if actor is not None:
            tagN.actor_id = actor.id
        tag_concepts = list(
            dict.fromkeys(
                [*(actor.concepts if actor is not None else []), *concept_ids]
            )
        )
        tagN.concepts = [TagConcept(concept_id=c) for c in tag_concepts]

        # The cluster-mapping job only maps what is in `address` (the tagpack
        # importer writes it alongside every tag); without this row a
        # user-reported address never gets a cluster mapping. Executed before
        # adding the tag so the autoflush cannot raise a duplicate-tag error
        # outside the handler below; both commit (or roll back) together.
        await session.exec(
            pg_insert(Address)
            .values(network=network, address=identifier)
            .on_conflict_do_nothing()
        )
        session.add(tagN)

        try:
            await session.commit()
        except IntegrityError as e:
            if (
                hasattr(e, "orig")
                and hasattr(e.orig, "pgcode")
                and e.orig.pgcode == "23505"
            ):
                # 23505 is UNIQUE KEY VIOLATION
                # https://stackoverflow.com/questions/58740043/how-do-i-catch-a-psycopg2-errors-uniqueviolation-error-in-a-python-flask-app
                await session.rollback()
                raise TagAlreadyExistsException(
                    await self._get_user_reported_tag_id(
                        identifier,
                        network,
                        tag.label,
                        IDUserReportedTagpack,
                        tag.description,
                        session,
                    )
                )
            else:
                raise e

        return unique_id

    async def _get_user_reported_tag_id(
        self, identifier, network, label, tagpack_id, source, session
    ) -> Optional[str]:
        """Report id (context uuid) of the stored tag with these `unique_tag`
        constraint columns; its row id if the context carries no uuid."""
        q = select(Tag.id, Tag.context).where(
            Tag.identifier == identifier,
            Tag.network == network,
            Tag.label == label,
            Tag.tagpack_id == tagpack_id,
            Tag.source == source,
        )
        row = (await session.exec(q)).first()
        if row is None:
            return None
        tag_id, context = row
        try:
            report_id = json.loads(context).get("uuid") if context else None
        except (JSONDecodeError, AttributeError):
            report_id = None
        return report_id or str(tag_id)
