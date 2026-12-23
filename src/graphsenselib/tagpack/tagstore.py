# -*- coding: utf-8 -*-
# flake8: noqa: T201
import json
import math
import textwrap
import time
from datetime import datetime
from functools import wraps
from typing import List, Dict, Optional

import numpy as np
from psycopg2 import connect
from psycopg2.errors import DeadlockDetected
from psycopg2.extensions import AsIs, register_adapter
from psycopg2.extras import execute_batch, execute_values

from graphsenselib.tagpack import ValidationError
from graphsenselib.tagpack.constants import KNOWN_NETWORKS
from graphsenselib.tagpack.tagpack import TagPack
from graphsenselib.tagpack.utils import get_github_repo_url, normalize_tag_address
import logging

register_adapter(np.int64, AsIs)

logger = logging.getLogger(__name__)


def _acm_table(fresh: bool) -> str:
    """address->cluster mapping table of one clustering regime.

    Legacy ids live in ``address_cluster_mapping``, raw fresh-clustering ids
    in the parallel ``address_cluster_mapping_v2``. Both can be live at once
    while networks migrate one at a time (the feeder dual-writes marked
    networks); the REST read path routes between them per public id.
    """
    return "address_cluster_mapping_v2" if fresh else "address_cluster_mapping"


# Cluster MVs of both regimes: (tag_count, best_tag) pairs sitting on top of
# the v1 and v2 mapping tables respectively. Refreshed together — with
# per-network migration there is no single "active" pair.
_CLUSTER_MVS = (
    "tag_count_by_cluster",
    "best_cluster_tag",
    # after best_cluster_tag, which it reads from
    "best_cluster_tag_winner",
    "tag_count_by_cluster_v2",
    "best_cluster_tag_v2",
    "best_cluster_tag_winner_v2",
)


def _normalize_db_value(value):
    if isinstance(value, np.generic):
        value = value.item()

    if isinstance(value, float) and math.isnan(value):
        return None

    return value


class InsertTagpackWorker:
    def __init__(
        self,
        url: str,
        db_schema,
        tp_schema,
        taxonomies,
        public: bool,
        force: bool,
        updateMode: bool,
        validate_tagpack=False,
        tag_type_default="actor",
        no_git: bool = False,
        use_pyyaml: bool = False,
        actor_resolve_mapping=None,
        acl_group: Optional[str] = None,
    ):
        self.url = url
        self.db_schema = db_schema
        self.tp_schema = tp_schema
        self.taxonomies = taxonomies
        self.public = public
        self.tag_type_default = tag_type_default
        self.force = force
        self.updateMode = updateMode
        self.tagstore = None
        self.validate_tagpack = validate_tagpack
        self.no_git = no_git
        self.use_pyyaml = use_pyyaml
        self.actor_resolve_mapping = actor_resolve_mapping
        self.acl_group = acl_group

    def __call__(self, data):
        i, tp = data
        if not self.tagstore:
            self.tagstore = TagStore(self.url, self.db_schema)
        (
            tagpack_file,
            headerfile_dir,
            uri,
            relpath,
            default_prefix,
            lastmod,
            exists_in_db,
        ) = tp
        tagpack = TagPack.load_from_file(
            uri if not self.no_git else relpath,
            tagpack_file,
            self.tp_schema,
            self.taxonomies,
            headerfile_dir,
            self.use_pyyaml,
        )

        try:
            logger.info(f"{i} {tagpack_file}: INSERTING {len(tagpack.tags)} Tags")
            if self.validate_tagpack:
                tagpack.validate()

            self.tagstore.insert_tagpack(
                tagpack,
                self.public,
                self.tag_type_default,
                self.force
                or (
                    self.updateMode and exists_in_db
                ),  # force insert if in update mode and exists
                lastmod,
                default_prefix,
                relpath,
                actor_resolve_mapping=self.actor_resolve_mapping,
                acl_group=self.acl_group,
            )
            logger.info(f"{i} {tagpack_file}: PROCESSED {len(tagpack.tags)} Tags")
            return 1, len(tagpack.tags)
        except Exception as e:
            logger.error(f"{i} {tagpack_file}: FAILED - {e}")
            return 0, 0


def auto_commit(function):
    @wraps(function)
    def wrapper(*args, **kwargs):
        """
        Automatically calls commit at the end of a function or
        rollback if an error occurs. If rollback is not execute
        int leaves the connection in a broken state.
        https://stackoverflow.com/questions/2979369/databaseerror-current-transaction-is-aborted-commands-ignored-until-end-of-tra
        """
        self, *_ = args
        try:
            output = function(*args, **kwargs)
        except Exception as e:
            # self.cursor.execute("rollback")
            self.conn.rollback()
            raise e
        finally:
            self.conn.commit()
        return output

    return wrapper


def retry_on_deadlock(times=1):
    def innerfun(function):
        @wraps(function)
        def wrapper(*args, **kwargs):
            attempt = 0
            while attempt < times:
                try:
                    return function(*args, **kwargs)
                except DeadlockDetected:
                    time.sleep(1)
                    logger.warning(
                        f"Deadlock Detected retrying, n={times - attempt} times"
                    )
                    attempt += 1
            return function(*args, **kwargs)

        return wrapper

    return innerfun


# libpq TCP keepalive and user timeout: a connection whose server side is
# gone (VPN outage, NAT timeout) fails within about two minutes instead of
# hanging forever.
_LIBPQ_KEEPALIVE = {
    "keepalives": 1,
    "keepalives_idle": 60,
    "keepalives_interval": 15,
    "keepalives_count": 4,
    "tcp_user_timeout": 120_000,
}


# Rows per round trip when a long result is read through a server-side cursor.
STREAM_PAGE_ROWS = 10_000


class TagStore(object):
    def __init__(self, url, schema):
        self.conn = connect(
            url,
            options=f"-c search_path={schema}",
            connect_timeout=30,
            **_LIBPQ_KEEPALIVE,
        )
        self.cursor = self.conn.cursor()

        self.schema = schema

        self.existing_packs = None
        self.existing_actorpacks = None

    def tp_exists(self, prefix, rel_path):
        if not self.existing_packs:
            self.existing_packs = self.get_ingested_tagpacks()
        return self.create_id(prefix, rel_path) in self.existing_packs

    def tp_needs_update(self, prefix, rel_path, lastmod):
        if not self.existing_packs:
            self.existing_packs = self.get_ingested_tagpacks()
        tp_id = self.create_id(prefix, rel_path)
        return tp_id not in self.existing_packs or self.existing_packs[tp_id] < lastmod

    def create_id(self, prefix, rel_path):
        return ":".join([prefix, rel_path]) if prefix else rel_path

    @retry_on_deadlock(times=3)
    @auto_commit
    def insert_tagpack(
        self,
        tagpack,
        is_public: bool,
        tag_type_default,
        force_insert: bool,
        lastmod: Optional[datetime],
        prefix,
        rel_path,
        batch=1000,
        actor_resolve_mapping=None,
        acl_group: Optional[str] = None,
    ):
        """Insert a tagpack into access group `acl_group`, by default "public" or
        "private" depending on `is_public`."""
        if acl_group is None:
            acl_group = "public" if is_public else "private"
        tagpack_id = self.create_id(prefix, rel_path)
        h = _get_header(tagpack, tagpack_id)

        if force_insert:
            logger.info(f"evicting and re-inserting tagpack {tagpack_id}")
            q = "DELETE FROM tagpack WHERE id = (%s)"
            self.cursor.execute(q, (tagpack_id,))

        if lastmod is None:
            q = "INSERT INTO tagpack \
                (id, title, description, creator, uri, acl_group) \
                VALUES (%s,%s,%s,%s,%s,%s)"
            v = (
                h.get("id"),
                h.get("title"),
                h.get("description"),
                h.get("creator"),
                tagpack.uri,
                acl_group,
            )
        else:
            q = "INSERT INTO tagpack \
                (id, title, description, creator, uri, acl_group, lastmod) \
                VALUES (%s,%s,%s,%s,%s,%s,%s)"
            v = (
                h.get("id"),
                h.get("title"),
                h.get("description"),
                h.get("creator"),
                tagpack.uri,
                acl_group,
                lastmod,
            )
        self.cursor.execute(q, v)

        addr_sql = "INSERT INTO address (network, address) VALUES %s \
            ON CONFLICT DO NOTHING"
        tag_sql = "INSERT INTO tag (label, source, identifier, \
            asset, network, is_cluster_definer, confidence, lastmod, \
            context, tagpack, actor, tag_type, tag_subject ) VALUES \
            %s RETURNING id"

        tag_concept_sql = "INSERT INTO tag_concept (tag_id, \
            concept_relation_annotation_id, concept_id) VALUES %s \
            ON CONFLICT DO NOTHING"

        def insert_tags_batch(tag_data, tag_concepts, address_data):
            new_ids = execute_values(
                self.cursor,
                tag_sql,
                tag_data,
                template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                fetch=True,
                page_size=batch,
            )
            execute_values(self.cursor, addr_sql, address_data, template="(%s, %s)")

            assert len(tag_concepts) == len(new_ids)
            tcd = []
            for tag_id, concept_ids in zip(new_ids, tag_concepts):
                for tc, t in concept_ids:
                    tcd.append((tag_id, t, tc))
            execute_values(self.cursor, tag_concept_sql, tcd, template="(%s, %s, %s)")

        tag_data = []
        address_data = []
        tag_concepts = []
        seen_tag_keys = set()
        skipped_count = 0
        for tag in tagpack.get_unique_tags():
            tag_tuple = _get_tag(
                tag, tagpack_id, tag_type_default, actor_resolve_mapping
            )
            # Extract unique key from tag_tuple: (identifier, network, label, source)
            # Tuple indices: 0=label, 1=source, 2=identifier, 4=network
            unique_key = (tag_tuple[2], tag_tuple[4], tag_tuple[0], tag_tuple[1])

            if unique_key in seen_tag_keys:
                # Duplicate in incoming payload, skip it
                identifier, network, label, source = unique_key
                context = tag.all_fields.get("context")
                logger.warning(
                    "Duplicate tag in incoming tagpack payload, skipping insertion: "
                    "label=%s, identifier=%s, network=%s, source=%s, context=%s",
                    label,
                    identifier,
                    network,
                    source,
                    context,
                )
                skipped_count += 1
                continue

            seen_tag_keys.add(unique_key)
            tag_data.append(tag_tuple)
            adr_and_net = _get_network_and_address(tag)
            if adr_and_net is not None:
                address_data.append(adr_and_net)
            tag_concepts.append(_get_tag_concepts(tag))

            if len(tag_data) > batch:
                insert_tags_batch(tag_data, tag_concepts, address_data)
                tag_data = []
                address_data = []
                tag_concepts = []

        # insert remaining items
        insert_tags_batch(tag_data, tag_concepts, address_data)

        if skipped_count > 0:
            logger.info(
                f"Skipped {skipped_count} tag(s) for tagpack {tagpack_id} "
                "because they were duplicates in the incoming payload"
            )

    def actorpack_exists(self, prefix, actorpack_name):
        if not self.existing_actorpacks:
            self.existing_actorpacks = self.get_ingested_actorpacks()
        actorpack_id = self.create_actorpack_id(prefix, actorpack_name)
        return actorpack_id in self.existing_actorpacks

    def create_actorpack_id(self, prefix, actorpack_name):
        return ":".join([prefix, actorpack_name]) if prefix else actorpack_name

    def get_ingested_actorpacks(self) -> List:
        self.cursor.execute("SELECT id from actorpack")
        result = [i[0] for i in self.cursor.fetchall()]
        self.conn.rollback()
        return result

    def get_actor_alias_mapping(self) -> Dict[str, str]:
        """Load all actors and build alias -> actor_id mapping from context field."""
        self.cursor.execute("SELECT id, context FROM actor")
        mapping = {}
        for actor_id, context_json in self.cursor.fetchall():
            mapping[actor_id] = actor_id
            if not context_json:
                continue
            context = json.loads(context_json)
            for alias in context.get("aliases", []):
                mapping[alias] = actor_id
        self.conn.rollback()
        return mapping

    @auto_commit
    def insert_actorpack(self, actorpack, force_insert, prefix, rel_path, batch=1000):
        actorpack_id = self.create_actorpack_id(prefix, rel_path)
        h = _get_actor_header(actorpack, actorpack_id)

        if force_insert:
            logger.info(f"Evicting and re-inserting actorpack {actorpack_id}")
            q = "DELETE FROM actorpack WHERE id = (%s)"
            self.cursor.execute(q, (actorpack_id,))

        q = (
            "INSERT INTO actorpack "
            "(id, title, creator, description, uri) "
            "VALUES "
            "(%(id)s,%(title)s,%(creator)s,%(description)s,%(uri)s) "
            "ON CONFLICT (id) DO UPDATE "
            "SET (title, creator, description, uri) = "
            "(%(title)s,%(creator)s,%(description)s,%(uri)s);"
        )
        v = {
            "id": h.get("id"),
            "title": h.get("title"),
            "creator": h.get("creator"),
            "description": h.get("description"),
            "uri": actorpack.uri,
        }
        self.cursor.execute(q, v)
        self.conn.commit()

        actor_sql = (
            "INSERT INTO actor (id, label, context, uri, lastmod, actorpack) "
            "VALUES (%(id)s,%(label)s,%(context)s,%(uri)s,%(lastmod)s,%(actorpack)s) "
            "ON CONFLICT (id) DO UPDATE "
            "SET (label, context, uri, lastmod, actorpack) = "
            "(%(label)s,%(context)s,%(uri)s,%(lastmod)s,%(actorpack)s);"
        )

        act_cat_sql = (
            "INSERT INTO actor_concept (actor_id, concept_id) "
            "VALUES (%(actor_id)s, %(concept_id)s) "
            "ON CONFLICT (actor_id, concept_id) DO NOTHING;"
        )
        act_jur_sql = (
            "INSERT INTO actor_jurisdiction (actor_id, country_id) "
            "VALUES (%(actor_id)s, %(country_id)s) "
            "ON CONFLICT (actor_id, country_id) DO NOTHING;"
        )

        actor_data = []
        cat_data = []
        jur_data = []
        for actor in actorpack.get_unique_actors():
            actor_data.append(_get_actor(actor, actorpack_id))
            cat_data.extend(_get_actor_concepts(actor))
            jur_data.extend(_get_actor_jurisdictions(actor))

            # Handle writes in batches.
            if len(actor_data) > batch:
                execute_batch(self.cursor, actor_sql, actor_data)
                execute_batch(self.cursor, act_cat_sql, cat_data)
                execute_batch(self.cursor, act_jur_sql, jur_data)

                actor_data = []
                cat_data = []
                jur_data = []

        # insert remaining items (needed if written in batch and len(unique actors)
        # is not divisible by batch size)
        execute_batch(self.cursor, actor_sql, actor_data)
        execute_batch(self.cursor, act_cat_sql, cat_data)
        execute_batch(self.cursor, act_jur_sql, jur_data)

    def find_actors_for(
        self,
        label,
        max_results,
        threshold=0.2,
        search_columns=["id", "label", "uri"],
        use_simple_similarity=True,
    ):
        fields = ["id", "label", "uri", "context"]
        fields_output = fields + ["similarity"]
        fields_str = ",".join(fields)
        search_target = f"concat_ws(' ',{','.join(search_columns)})"

        if use_simple_similarity:
            similarity_query = textwrap.dedent(
                f"""SELECT
                    {fields_str},
                    similarity(%(label)s, {search_target}) as similarity
                    FROM actor
                    WHERE similarity(%(label)s, {search_target}) > %(threshold)s
                    ORDER BY similarity DESC
                    LIMIT %(max_results)s"""
            )
        else:
            similarity_query = textwrap.dedent(
                f"""SELECT
                    {fields_str},
                    (simple_similarity + word_similarity + strict_word_similarity)
                     / 3 as similarity
                    FROM (
                        SELECT {fields_str},
                        similarity(%(label)s,{search_target}) as simple_similarity,
                        word_similarity(%(label)s,{search_target})as word_similarity,
                        strict_word_similarity(%(label)s,{search_target})
                        as strict_word_similarity
                        FROM actor
                    ) blub
                    WHERE
                    (simple_similarity + word_similarity + strict_word_similarity) / 3
                    > %(threshold)s
                    ORDER BY similarity DESC
                    LIMIT %(max_results)s"""
            )

        self.cursor.execute(
            similarity_query,
            {"label": label, "threshold": threshold, "max_results": max_results},
        )

        return [
            {k: v for k, v in zip(fields_output, x)}  # noqa: C416
            for x in self.cursor.fetchall()
        ]

    def addresses_with_actor_collisions(self) -> List[dict]:
        fields_output = ["address", "actors"]
        # `tag` has no `address` column; the address is `identifier`.
        query = (
            "SELECT agg.address, agg.actors from "
            "(SELECT "
            "   tag.identifier as address, "
            "   count(distinct tag.actor) as ac, "
            "   string_agg(tag.actor, ', ') as actors "
            " from tag group by tag.identifier) as agg "
            "where agg.ac > 1"
        )

        self.cursor.execute(query)

        def uniq_actor(d):
            d["actors"] = ", ".join(set(d["actors"].split(", ")))
            return d

        return [
            uniq_actor({k: v for k, v in zip(fields_output, x)})  # noqa: C416
            for x in self.cursor.fetchall()
        ]

    def get_actors_with_jurisdictions(
        self, category="", max_results=5, include_not_used=False
    ) -> List[dict]:
        fields = ["actor.id", "actor.label", "actor.uri", "actor.context"]
        fields_str = ",".join(fields)
        fields_output = fields + ["categories", "jurisdictions", "#tags"]
        params = {
            "max_results": max_results,
        }

        cat_clause = ""
        if len(category) > 0:
            params["category"] = category.strip()
            cat_clause = "and actor_concept.concept_id = %(category)s "

        actor_join = "LEFT OUTER JOIN " if include_not_used else "INNER JOIN"

        query = (
            f"SELECT {fields_str} "
            ", string_agg(actor_concept.concept_id, ', ') as categories  "
            ", string_agg(actor_jurisdiction.country_id, ', ') as jurisdictions  "
            ", count(distinct tag.id) as nr_tags  "
            "FROM actor "
            f"{actor_join} tag on actor.id = tag.actor "
            "INNER JOIN actor_concept on actor.id = actor_concept.actor_id "
            "LEFT OUTER JOIN "
            "actor_jurisdiction on actor.id = actor_jurisdiction.actor_id "
            "WHERE "
            "actor_jurisdiction.country_id is NULL "
            f"{cat_clause} "
            "GROUP BY actor.id "
            "ORDER BY nr_tags DESC "
            "LIMIT %(max_results)s"
        )

        self.cursor.execute(query, params)

        def format_value(k, v):
            if k == "categories" or k == "jurisdictions" and v:
                return ", ".join(set(v.split(", ")))
            else:
                return v

        return [
            {k: format_value(k, v) for k, v in zip(fields_output, x)}
            for x in self.cursor.fetchall()
        ]

    def top_labels_without_actor(self, category="", max_results=5) -> List[dict]:
        fields = ["tag.label"]
        fields_str = ",".join(fields)
        fields_output = fields + ["count", "tagpacks"]
        params = {
            "max_results": max_results,
        }

        cat_clause = ""
        if len(category) > 0:
            params["category"] = category.strip()
            # categories live in tag_concept now, not on the tag row
            cat_clause = (
                "and exists (select 1 from tag_concept tc "
                "where tc.tag_id = tag.id and tc.concept_id = %(category)s) "
            )

        query = (
            f"SELECT {fields_str}, "
            "count(tag.id) as count, "
            "string_agg(tagpack.uri,', ') as tagpacks "
            "FROM tag "
            "INNER JOIN tagpack on tagpack.id = tag.tagpack "
            "WHERE actor is NULL "
            f"{cat_clause} "
            "GROUP BY tag.label "
            "ORDER BY count DESC "
            "LIMIT %(max_results)s"
        )

        self.cursor.execute(query, params)

        def format_value(k, v):
            if k == "tagpacks" and v:
                return ", ".join(set(v.split(", ")))
            else:
                return v

        return [
            {k: format_value(k, v) for k, v in zip(fields_output, x)}
            for x in self.cursor.fetchall()
        ]

    def _result(self, query, params=None, page=0, pagesize=None):
        if pagesize:
            query += f" LIMIT {pagesize}"
        query += f" OFFSET {page * pagesize if pagesize else 0}"
        print(query, params)
        self.cursor.execute(query, params)

        return [
            dict(zip([column[0] for column in self.cursor.description], row))
            for row in self.cursor.fetchall()
        ]

    def tagstore_source_repos(self) -> List[dict]:
        fields = ["uri"]
        query = f"SELECT {','.join(fields)} FROM tagpack"

        self.cursor.execute(query)

        def get_repo_part(url):
            rp = get_github_repo_url(url)
            return rp or url

        repos = {get_repo_part(x[0]) for x in self.cursor.fetchall()}

        return [{k: v for k, v in zip(fields, [x])} for x in repos]  # noqa: C416

    def low_quality_address_labels(self, th=0.25, network="", category="") -> dict:
        """
        This function returns a list of addresses having a quality meassure
        equal or lower than a threshold value, along with the corresponding
        tags for each address.
        """
        validate_network(network)
        network = network if network else "%"
        category = category if category else "%"

        msg = "Threshold must be a float number between 0 and 1"
        try:
            th = float(th)
            if th < 0 or th > 1:
                raise ValidationError(msg)
        except ValueError:
            raise ValidationError(msg)

        # `tag`/`address_quality` key on `identifier` (no `address` column) and
        # categories live in `tag_concept`. Join identifier AND network so an
        # address shared across networks doesn't cross-match.
        q = "SELECT j.network, j.address, array_agg(j.label) labels \
            FROM ( \
                SELECT q.network, q.identifier as address, t.label \
                FROM address_quality q, tag t \
                WHERE exists ( \
                        SELECT 1 FROM tag_concept tc \
                        WHERE tc.tag_id = t.id AND tc.concept_id ILIKE %s \
                    ) \
                    AND t.identifier = q.identifier \
                    AND t.network = q.network \
                    AND q.network LIKE %s \
                    AND q.quality <= %s \
            ) as j \
            GROUP BY j.network, j.address"

        self.cursor.execute(
            q,
            (
                category,
                network,
                th,
            ),
        )

        return {(row[0], row[1]): row[2] for row in self.cursor.fetchall()}

    def remove_duplicates(self):
        """Keep the newest of identical tags, per access group: a copy in another
        group stays, or callers without access to that group would lose the tag."""
        self.cursor.execute(
            """
            DELETE
                FROM tag
                WHERE id IN
                (
                    SELECT id FROM
                        (SELECT
                            t.id,
                            t.identifier,
                            t.label,
                            t.source,
                            t.actor,
                            t.is_cluster_definer,
                            t.asset,
                            t.network,
                            t.confidence,
                            t.context,
                            tp.creator,
                            ROW_NUMBER() OVER (PARTITION BY t.identifier,
                                t.label,
                                t.source,
                                t.actor,
                                t.is_cluster_definer,
                                t.asset,
                                t.network,
                                t.confidence,
                                COALESCE(LOWER(TRIM(t.context)), ''),
                                tp.creator,
                                tp.acl_group ORDER BY t.id DESC)
                                    AS duplicate_count
                        FROM
                            tag t,
                            tagpack tp
                        WHERE
                            t.tagpack = tp.id) as x
                    WHERE duplicate_count > 1
                )
            """
        )
        self.conn.commit()
        return self.cursor.rowcount

    @auto_commit
    def refresh_db(self):
        # self.cursor.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY label")
        self.cursor.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY statistics")
        for mv in _CLUSTER_MVS + ("label_search", "label_tagpack"):
            # The *_v2 relations, label_search and label_tagpack only appear once `tagstore
            # init` has run against this store; a not-yet-migrated tagstore
            # simply has nothing to refresh for that regime/view.
            self.cursor.execute("SELECT to_regclass(%s)", (mv,))
            if self.cursor.fetchone()[0] is None:
                logger.warning(
                    f"Materialized view {mv} does not exist, skipping refresh "
                    "(run `graphsense-cli tagstore init` to create it)"
                )
                continue
            self.cursor.execute(f"REFRESH MATERIALIZED VIEW CONCURRENTLY {mv}")

    def _stream(self, query, params=None):
        """The rows of ``query``, read in pages of ``STREAM_PAGE_ROWS``.

        The rows wait on the server in a cursor WITH HOLD: the commit right
        after its declaration (it also commits what the connection had open)
        computes them into a temporary file and ends the transaction, so no
        snapshot stays open while the caller works through them (a cluster
        mapping run takes hours), and the client holds one page at a time.
        """
        with self.conn.cursor(name="tagstore_stream", withhold=True) as cursor:
            cursor.itersize = STREAM_PAGE_ROWS
            cursor.execute(query, params)
            self.conn.commit()
            yield from cursor

    def get_addresses(self, update_existing):
        if update_existing:
            q = "SELECT address, network FROM address"
        else:
            q = "SELECT address, network FROM address WHERE NOT is_mapped"
        yield from self._stream(q)

    def get_addresses_to_map(self, networks, full_networks):
        """Addresses for a run that looks up again only what can change.

        Of ``networks``: every address of ``full_networks`` and, of the
        others, the addresses without a finished legacy mapping. Yields
        ``(address, network, has_legacy_mapping)``.

        Whether an address has a legacy mapping with a cluster size is read
        from the mapping table and not from ``address.is_mapped``: earlier
        versions set that flag also for an address whose mapping was missing
        or had no size, and no run clears it.
        """
        yield from self._stream(
            """
            SELECT a.address, a.network, m.address IS NOT NULL
            FROM address a
            LEFT JOIN address_cluster_mapping m
                ON m.network = a.network
                AND m.address = a.address
                AND m.gs_cluster_no_addr IS NOT NULL
            WHERE a.network = ANY(%s)
                AND (m.address IS NULL OR a.network = ANY(%s))
            """,
            (list(networks), list(full_networks)),
        )

    def cluster_mapping_table_exists(self, fresh=False):
        """Whether the regime's mapping table exists.

        The ``*_v2`` table is created by ``graphsense-cli tagstore init``;
        callers use this to fail fast (writes) or skip a regime (staleness
        sampling) on stores that have not been initialized yet.
        """
        self.cursor.execute("SELECT to_regclass(%s)", (_acm_table(fresh),))
        return self.cursor.fetchone()[0] is not None

    def get_cluster_mapping_sample(self, limit_per_network, networks=None, fresh=False):
        """Sample mapped addresses per network, biased toward large clusters.

        Used by the staleness check to compare stored gs_cluster_id against
        the current cluster assignment in the graph datastore. Each
        eligible network contributes up to `limit_per_network` rows; a
        global LIMIT would be dominated by BTC's heavy-hitter clusters and
        starve smaller chains, masking drift on them.

        Returns rows of (address, network, gs_cluster_id). Within each
        network the ordering is gs_cluster_no_addr DESC then address, so
        repeated runs sample the same heavy-hitter clusters first.
        ``fresh`` selects which regime's mapping table to sample.
        """
        acm = _acm_table(fresh)
        if networks:
            q = (
                "SELECT address, network, gs_cluster_id FROM ("
                "  SELECT address, network, gs_cluster_id, "
                "    ROW_NUMBER() OVER ("
                "      PARTITION BY network "
                "      ORDER BY gs_cluster_no_addr DESC NULLS LAST, address"
                "    ) AS rn "
                f"  FROM {acm} "
                "  WHERE network IN %s"
                ") sub WHERE rn <= %s"
            )
            self.cursor.execute(q, (tuple(networks), limit_per_network))
        else:
            q = (
                "SELECT address, network, gs_cluster_id FROM ("
                "  SELECT address, network, gs_cluster_id, "
                "    ROW_NUMBER() OVER ("
                "      PARTITION BY network "
                "      ORDER BY gs_cluster_no_addr DESC NULLS LAST, address"
                "    ) AS rn "
                f"  FROM {acm}"
                ") sub WHERE rn <= %s"
            )
            self.cursor.execute(q, (limit_per_network,))
        return self.cursor.fetchall()

    def get_cluster_mapping_random_sample(self, network, limit):
        """Up to ``limit`` stored legacy mappings of a network, at random.

        Returns rows of (address, gs_cluster_id, gs_cluster_no_addr). Each
        draw is a random cluster id between the lowest and the highest stored
        one and takes the next stored mapping from there, through the
        (network, gs_cluster_id) index: a few index reads per draw, however
        large the table is. So a cluster gives one address at most, and a
        cluster after a gap in the ids is drawn more often; good enough to
        notice that the ids or sizes of a network have moved. A draw that
        lands on a mapping without a size gives no row: the condition is
        outside the LIMIT, or a draw would read on through every such mapping
        up to the next one with a size.
        """
        self.cursor.execute(
            """
            WITH bounds AS (
                SELECT min(gs_cluster_id)::bigint AS lo,
                    max(gs_cluster_id)::bigint AS hi
                FROM address_cluster_mapping
                WHERE network = %(network)s
            ),
            draws AS (
                SELECT (lo + floor(random() * (hi - lo + 1)))::bigint AS start_id
                FROM bounds, generate_series(1, %(limit)s)
                WHERE lo IS NOT NULL
            )
            SELECT DISTINCT m.address, m.gs_cluster_id, m.gs_cluster_no_addr
            FROM draws d
            CROSS JOIN LATERAL (
                SELECT address, gs_cluster_id, gs_cluster_no_addr
                FROM address_cluster_mapping
                WHERE network = %(network)s
                    AND gs_cluster_id >= d.start_id
                ORDER BY gs_cluster_id
                LIMIT 1
            ) m
            WHERE m.gs_cluster_no_addr IS NOT NULL
            """,
            {"network": network, "limit": limit},
        )
        return self.cursor.fetchall()

    def get_tagstore_composition(self, by_network=False):
        if by_network:
            self.cursor.execute(
                "SELECT creator, "
                "tp.acl_group as group, "
                "t.network as network, "
                "count(distinct t.label) as labels_count, "
                "count(*) as tags_count "
                "FROM tag t, tagpack tp where t.tagpack = tp.id "
                "group by t.network, creator, tp.acl_group;"
            )
        else:
            self.cursor.execute(
                "SELECT creator, "
                "tp.acl_group as group, "
                "count(distinct t.label) as labels_count, "
                "count(*) as tags_count "
                "FROM tag t, tagpack tp where t.tagpack = tp.id "
                "group by creator, tp.acl_group;"
            )

        for record in self.cursor:
            yield record

    @auto_commit
    def insert_cluster_mappings(self, clusters, fresh=False):
        """Store the cluster mapping of a batch of addresses.

        Returns ``(new, changed)``: the rows inserted and the rows whose
        stored mapping differed. A row that is already stored with the same
        values is only read; rewriting it would add a dead row and WAL, and
        on a full rerun that is nearly every row.

        A legacy mapping without a cluster size is not finished: its address
        loses the ``is_mapped`` flag, so runs that map only what is not
        mapped yet look it up again.
        """
        if clusters.empty:
            return (0, 0)
        cols = [
            "address",
            "network",
            "cluster_id",
            "cluster_defining_address",
            "no_addresses",
        ]
        # One statement must not touch an address twice; the last row wins,
        # as it did when every row was its own statement.
        rows = clusters[cols].drop_duplicates(["network", "address"], keep="last")
        data = [
            tuple(_normalize_db_value(v) for v in row)
            for row in rows.itertuples(index=False, name=None)
        ]
        # The join drops the rows that are stored with the same values before
        # they reach the INSERT: ON CONFLICT locks every stored row it meets,
        # also one that its WHERE then leaves alone, and each lock is a WAL
        # record and a dirty page. xmax is 0 for a row this statement
        # inserted and set for one it updated.
        table = _acm_table(fresh)
        q = f"""
            INSERT INTO {table} AS m (address, network,
                gs_cluster_id, gs_cluster_def_addr, gs_cluster_no_addr)
            SELECT v.address, v.network, v.gs_cluster_id, v.gs_cluster_def_addr,
                v.gs_cluster_no_addr
            FROM (
                SELECT address, network, gs_cluster_id::integer,
                    gs_cluster_def_addr, gs_cluster_no_addr::integer
                FROM (VALUES %s) AS given (address, network, gs_cluster_id,
                    gs_cluster_def_addr, gs_cluster_no_addr)
            ) v
            LEFT JOIN {table} stored
                ON stored.network = v.network AND stored.address = v.address
            WHERE stored.address IS NULL
                OR (stored.gs_cluster_id, stored.gs_cluster_def_addr,
                    stored.gs_cluster_no_addr)
                IS DISTINCT FROM (v.gs_cluster_id, v.gs_cluster_def_addr,
                    v.gs_cluster_no_addr)
            ON CONFLICT (network, address) DO UPDATE SET
                gs_cluster_id = EXCLUDED.gs_cluster_id,
                gs_cluster_def_addr = EXCLUDED.gs_cluster_def_addr,
                gs_cluster_no_addr = EXCLUDED.gs_cluster_no_addr
            WHERE (m.gs_cluster_id, m.gs_cluster_def_addr, m.gs_cluster_no_addr)
                IS DISTINCT FROM (EXCLUDED.gs_cluster_id,
                    EXCLUDED.gs_cluster_def_addr, EXCLUDED.gs_cluster_no_addr)
            RETURNING (xmax = 0)
        """
        written = execute_values(self.cursor, q, data, page_size=1000, fetch=True)
        size_unknown = [(row[1], row[0]) for row in data if row[4] is None]
        if size_unknown and not fresh:
            execute_values(
                self.cursor,
                """
                UPDATE address a SET is_mapped = false
                FROM (VALUES %s) AS u (network, address)
                WHERE a.is_mapped
                    AND a.network = u.network
                    AND a.address = u.address
                """,
                size_unknown,
                page_size=1000,
            )
        new = sum(1 for (inserted,) in written if inserted)
        return (new, len(written) - new)

    @auto_commit
    def finish_mappings_update(self, keys):
        # Only flag addresses that actually received a cluster mapping. The old
        # blanket UPDATE marked every not-yet-mapped address in these networks as
        # is_mapped=true even when its mapping was skipped/failed (e.g. the address
        # is not yet present in the graph keyspace), permanently excluding it from
        # future incremental cluster-mapping runs. The join self-heals: such an
        # address stays is_mapped=false and is retried once its mapping exists.
        # A mapping without a cluster size is not finished either: the size
        # lookup found no row, so that address is retried too.
        q = "UPDATE address a SET is_mapped=true \
                FROM address_cluster_mapping m \
                WHERE NOT a.is_mapped \
                    AND a.network = m.network \
                    AND a.address = m.address \
                    AND m.gs_cluster_no_addr IS NOT NULL \
                    AND a.network IN %s"
        self.cursor.execute(q, (tuple(keys),))

    def get_ingested_tagpacks(self) -> Dict[str, datetime]:
        self.cursor.execute("SELECT id, lastmod from tagpack")
        results = self.cursor.fetchall()
        # Close the implicit read transaction so the connection doesn't
        # sit idle-in-transaction for the whole dispatcher run, which
        # pins the xmin horizon and stalls CREATE INDEX CONCURRENTLY.
        self.conn.rollback()
        return {i[0]: i[1] for i in results}

    def get_tags_count(self, network="") -> int:
        validate_network(network)

        if network:
            self.cursor.execute("SELECT count(*) FROM tag where network=%s", (network,))
        else:
            self.cursor.execute("SELECT count(*) FROM tag")

        return self.cursor.fetchall()[0][0]

    def get_tags_with_actors_count(self, network="") -> int:
        validate_network(network)

        if network:
            self.cursor.execute(
                "SELECT count(*) FROM tag where actor is not NULL and network=%s",
                (network,),
            )
        else:
            self.cursor.execute("SELECT count(*) FROM tag where actor is not NULL")

        return self.cursor.fetchall()[0][0]

    def get_used_actors_count(self, network="", category="") -> int:
        validate_network(network)

        params = {"network": network}
        cat_join, cat_filter, network_filter = ("", "", "")

        if network:
            network_filter = "AND network=%(network)s"

        if len(category) > 0:
            cat_join = "INNER JOIN actor_concept on tag.actor = actor_concept.actor_id"
            cat_filter = "AND actor_concept.concept_id = %(category)s"
            params["category"] = category.strip()

        query = (
            "SELECT count(DISTINCT actor) FROM tag "
            f"{cat_join} "
            "WHERE actor is not NULL "
            f"{network_filter} "
            f"{cat_filter} "
        )
        self.cursor.execute(query, params)

        return self.cursor.fetchall()[0][0]

    def get_used_actors_with_jurisdictions(self, network="", category="") -> int:
        validate_network(network)
        params = {"network": network}
        cat_join, cat_filter, network_filter = ("", "", "")

        if network:
            network_filter = "AND network=%(network)s"

        if len(category) > 0:
            cat_join = "INNER JOIN actor_concept on tag.actor = actor_concept.actor_id"
            cat_filter = "AND actor_concept.concept_id = %(category)s"
            params["category"] = category.strip()

        query = (
            "SELECT count(DISTINCT actor) FROM tag "
            "INNER JOIN actor_jurisdiction "
            "on tag.actor = actor_jurisdiction.actor_id "
            f"{cat_join} "
            "WHERE actor is not NULL "
            f"{network_filter} "
            f"{cat_filter} "
        )

        self.cursor.execute(query, params)

        return self.cursor.fetchall()[0][0]

    def get_quality_measures(self, network="") -> dict:
        """
        This function returns a dict with the quality measures (count, avg, and
        stddev) for a specific network, or for all if networks is not
        specified.
        """
        validate_network(network)

        query = "SELECT COUNT(quality), AVG(quality), STDDEV(quality)"
        query += " FROM address_quality"
        if network:
            query += " WHERE network=%s"
            self.cursor.execute(query, (network,))
        else:
            self.cursor.execute(query)

        keys = ["count", "avg", "stddev"]
        ret = {keys[i]: v for row in self.cursor.fetchall() for i, v in enumerate(row)}

        ret["tag_count"] = self.get_tags_count(network=network)
        ret["tag_count_with_actors"] = self.get_tags_with_actors_count(network=network)
        ret["nr_actors_used"] = self.get_used_actors_count(network=network)
        ret["nr_actors_used_with_jurisdictions"] = (
            self.get_used_actors_with_jurisdictions(network=network)
        )

        ret["nr_actors_used_exchange"] = self.get_used_actors_count(
            network=network, category="exchange"
        )
        ret["nr_actors_used_with_jurisdictions_exchange"] = (
            self.get_used_actors_with_jurisdictions(
                network=network, category="exchange"
            )
        )

        return ret

    def calculate_quality_measures(self) -> dict:
        self.cursor.execute("CALL calculate_quality(FALSE)")
        self.cursor.execute("CALL insert_address_quality()")
        self.conn.commit()
        return self.get_quality_measures()

    def list_tags(self, unique=False, category="", network=""):
        validate_network(network)
        network = network if network else "%"

        if category:
            q = (
                f"SELECT {'DISTINCT' if unique else ''} "
                "t.network, tp.title, t.label "
                "FROM tagpack tp, tag t WHERE t.tagpack = tp.id "
                "AND EXISTS (Select tag_concept.concept_id from tag_concept where tag_concept.tag_id = t.id and tag_concept.concept_id ILIKE %s) AND t.network LIKE %s "
                "ORDER BY t.network, tp.title, t.label ASC"
            )
            v = (category, network)
        else:
            q = (
                f"SELECT {'DISTINCT' if unique else ''} "
                "t.network, tp.title, t.label "
                "FROM tagpack tp, tag t WHERE t.tagpack = tp.id "
                "AND t.network LIKE %s "
                "ORDER BY t.network, tp.title, t.label ASC"
            )
            v = network

        self.cursor.execute(q, v)
        return self.cursor.fetchall()

    def dump_tags(self):
        self.cursor.execute(
            "SELECT * FROM tagpack tp, tag t WHERE t.tagpack = tp.id", ()
        )
        return self.cursor.fetchall()

    def list_actors(self, category=""):
        category = category if category else "%"

        q = (
            "SELECT a.actorpack, a.id, a.label, c.label "
            "FROM actor a, actor_concept ac, concept c "
            "WHERE ac.actor_id = a.id AND ac.concept_id = c.id "
            "AND c.label ILIKE %s "
            "ORDER BY a.id ASC"
        )
        v = (category,)
        self.cursor.execute(q, v)
        return self.cursor.fetchall()

    def list_address_actors(self, network=""):
        validate_network(network)
        network = network if network else "%"
        # `tag` has no `address`/`category` column: the address is `identifier`,
        # categories live in `tag_concept`, and the actor FK is `tag.actor`
        # (the old `t.label = a.id` join was wrong).
        q = (
            "SELECT t.id, t.label, t.identifier, "
            "  (SELECT string_agg(tc.concept_id, ', ') "
            "     FROM tag_concept tc WHERE tc.tag_id = t.id) as category, "
            "  a.label "
            "FROM tag t, actor a "
            "WHERE t.actor = a.id "
            "AND t.network LIKE %s"
        )
        v = (network,)
        self.cursor.execute(q, v)
        return self.cursor.fetchall()


def validate_network(network):
    network = network.upper()
    if network not in ([""] + list(KNOWN_NETWORKS.keys())):
        logger.warning(f"WARNING: Unknown network {network}")


def _get_tag_concepts(tag):
    tc = [(c, None) for c in tag.all_fields.get("concepts", [])]
    abuse = tag.all_fields.get("abuse", None)
    category = tag.all_fields.get("category", None)
    if abuse is not None and abuse not in tc:
        x = (abuse, None)
        if x in tc:
            tc.remove(x)
        tc.append((abuse, "abuse"))

    if category is not None and category not in tc:
        x = (category, None)
        if x in tc:
            tc.remove(x)
        tc.append((category, "primary"))
    return tc


def _get_tag(tag, tagpack_id, tag_type_default, actor_resolve_mapping=None):
    label = tag.all_fields.get("label").strip()
    lastmod = tag.all_fields.get("lastmod", datetime.now().isoformat())

    addr_and_net = _get_network_and_address(tag)
    if addr_and_net is not None:
        _, identifier = _get_network_and_address(tag)
        tag_subject = "address"
    else:
        identifier = tag.all_fields.get("tx_hash")
        tag_subject = "tx"

    actor = tag.all_fields.get("actor", None)
    if actor and actor_resolve_mapping:
        actor = actor_resolve_mapping.get(actor, actor)

    return (
        label,
        tag.all_fields.get("source"),
        identifier,
        tag.all_fields.get("currency").upper(),
        tag.all_fields.get("network").upper(),
        tag.all_fields.get("is_cluster_definer") or False,
        tag.all_fields.get("confidence"),
        lastmod,
        tag.all_fields.get("context"),
        tagpack_id,
        actor,
        tag.all_fields.get("tag_type", tag_type_default),
        tag_subject,
    )


def _get_network_and_address(tag):
    if "address" in tag.all_fields:
        net = tag.all_fields.get("network").upper()
        addr = tag.all_fields.get("address")

        addr = normalize_tag_address(addr, net, "insert")

        return net, addr
    else:
        return None


def _get_header(tagpack, tid):
    tc = tagpack.contents
    return {
        "id": tid,
        "title": tc["title"],
        "creator": tc["creator"],
        "description": tc.get("description", "not provided"),
    }


def _get_actor_header(actorpack, id):
    ac = actorpack.contents
    return {
        "id": id,
        "title": ac["title"],
        "creator": ac["creator"],
        "description": ac.get("description", "not provided"),
    }


def _get_actor(actor, actorpack_id):
    uri = actor.all_fields.get("uri", None)
    context = actor.all_fields.get("context", None)
    return {
        "id": actor.all_fields.get("id"),
        "label": actor.all_fields.get("label", "").strip(),
        "context": context.strip() if context is not None else context,
        "uri": uri.strip() if uri is not None else uri,
        "lastmod": actor.all_fields.get("lastmod", datetime.now().isoformat()),
        "actorpack": actorpack_id,
    }


def _get_actor_concepts(actor):
    data = []
    actor_id = actor.all_fields.get("id")
    for category in actor.all_fields.get("categories"):
        data.append({"actor_id": actor_id, "concept_id": category})
    return data


def _get_actor_jurisdictions(actor):
    data = []
    actor_id = actor.all_fields.get("id")
    if "jurisdictions" in actor.all_fields:
        for country in actor.all_fields.get("jurisdictions"):
            data.append({"actor_id": actor_id, "country_id": country})
    return data
