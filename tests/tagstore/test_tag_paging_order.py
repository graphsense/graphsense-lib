"""Paged tag queries need a total order.

They are paged with OFFSET/LIMIT. Ordered by confidence alone, which many
tags share, Postgres may return the tied rows in a different order for each
page, so pages repeat some tags and drop others (a cluster with 842 tags
came back with 20 repeated and 20 missing in pages of 100). The tag id breaks
the ties.
"""

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.dialects import postgresql

from graphsenselib.tagstore.db import queries as q
from graphsenselib.tagstore.db.models import Tag


def _order_by(stmt) -> str:
    sql = str(stmt.compile(dialect=postgresql.dialect()))
    return sql.split("ORDER BY", 1)[1].split("LIMIT", 1)[0].strip()


@pytest.mark.parametrize(
    "stmt",
    [
        q._get_tags_by_subjectid_stmt("1abc", 0, 10, ["public"], None),
        q._get_tags_by_actorid_stmt("binance", 0, 10, ["public"], None),
        q._get_tags_by_clusterid_stmt(7648699, "BTC", 0, 10, ["public"], None),
        q._get_tags_by_label_stmt("binance", 0, 10, ["public"], None),
    ],
)
def test_paged_tag_queries_end_with_the_tag_id(stmt):
    assert _order_by(stmt).endswith("tag.id")


def test_paged_actor_tags_end_with_the_tag_id():
    sql = str(
        q._get_tags_by_actorid_stmt("x", 0, 10, ["public", "private"], None).compile(
            dialect=postgresql.dialect()
        )
    )
    assert sql.rstrip().endswith("tag.id")
    assert ", confidence_head.id" in sql


def test_actor_tags_cannot_be_paged_over_the_primary_key():
    """With `confidence == x`, Postgres can read the per-confidence ids from
    tag_pkey and picks that for a big table: a walk over all tags per page."""
    sql = str(
        q._get_tags_by_actorid_stmt("x", 0, 10, ["public", "private"], None).compile(
            dialect=postgresql.dialect()
        )
    )
    assert "tag_1.confidence BETWEEN" in sql
    assert "ORDER BY tag_1.confidence, tag_1.id" in sql

    index = next(i for i in Tag.__table__.indexes if i.name.startswith("tag_actor_"))
    assert [c.name for c in index.columns] == ["actor", "confidence", "id"]


def test_actor_tags_without_private_access_start_from_the_visible_tagpacks():
    """Reading every tag of the actor to find the few public ones took seconds
    for a big actor. The plain join lets Postgres start from the tagpacks."""
    sql = str(
        q._get_tags_by_actorid_stmt("x", 0, 10, ["public"], None).compile(
            dialect=postgresql.dialect()
        )
    )
    assert "LATERAL" not in sql


# (confidence, tagpack): override/ownership and service_data/forensic share a
# level, so the ids have to break the ties across confidences too.
_ACTOR_TAGS = [
    ("web_crawl", "paging-public"),
    ("service_data", "paging-public"),
    ("ownership", "paging-public"),
    ("forensic", "paging-private"),
    ("override", "paging-public"),
    ("forensic", "paging-public"),
    ("ownership", "paging-private"),
    ("service_data", "paging-public"),
    ("unknown", "paging-public"),
    ("override", "paging-public"),
    ("heuristic", "paging-private"),
]
_LEVELS = {
    "override": 100,
    "ownership": 100,
    "service_data": 50,
    "forensic": 50,
    "web_crawl": 20,
    "heuristic": 10,
    "unknown": 5,
}


@pytest.fixture
def actor_with_tags(db_setup):
    engine = create_engine(db_setup["db_connection_string_psycopg2"])
    packs = {"paging-public": "public", "paging-private": "private"}
    with engine.begin() as c:
        c.execute(
            text(
                "INSERT INTO actor (id, label, lastmod) "
                "VALUES ('paging-actor', 'Paging', now())"
            )
        )
        for pack, group in packs.items():
            c.execute(
                text(
                    "INSERT INTO tagpack "
                    "(id, title, description, creator, acl_group, lastmod) "
                    "VALUES (:p, :p, '', 'test', :g, now())"
                ),
                {"p": pack, "g": group},
            )
        for i, (confidence, pack) in enumerate(_ACTOR_TAGS):
            c.execute(
                text(
                    "INSERT INTO tag (label, source, identifier, asset, network, "
                    "confidence, tag_type, tag_subject, tagpack, actor) VALUES "
                    "(:l, 's', :i, 'BTC', 'BTC', :c, 'actor', 'address', :p, "
                    "'paging-actor')"
                ),
                {"l": f"tag-{i}", "i": f"addr-{i}", "c": confidence, "p": pack},
            )
    try:
        yield
    finally:
        with engine.begin() as c:
            c.execute(text("DELETE FROM tag WHERE actor = 'paging-actor'"))
            c.execute(text("DELETE FROM actor WHERE id = 'paging-actor'"))
            c.execute(text("DELETE FROM tagpack WHERE id LIKE 'paging-%'"))
        engine.dispose()


def _expected_labels(groups):
    pack_groups = {"paging-public": "public", "paging-private": "private"}
    visible = [
        (-_LEVELS[confidence], i)
        for i, (confidence, pack) in enumerate(_ACTOR_TAGS)
        if pack_groups[pack] in groups
    ]
    return [f"tag-{i}" for _, i in sorted(visible)]


@pytest.mark.asyncio
@pytest.mark.parametrize("groups", [["public"], ["public", "private"]])
@pytest.mark.parametrize("page_size", [1, 3, 4, 100])
async def test_actor_tags_page_by_confidence_level_then_id(
    actor_with_tags, async_tagstore_db, groups, page_size
):
    labels = []
    while True:
        page = await async_tagstore_db.get_tags_by_actorid(
            "paging-actor", offset=len(labels), page_size=page_size, groups=groups
        )
        labels += [t.label for t in page]
        if len(page) < page_size:
            break

    assert labels == _expected_labels(groups)


@pytest.mark.asyncio
async def test_actor_tags_without_paging(actor_with_tags, async_tagstore_db):
    tags = await async_tagstore_db.get_tags_by_actorid(
        "paging-actor", offset=None, page_size=None, groups=["public", "private"]
    )
    assert [t.label for t in tags] == _expected_labels(["public", "private"])


@pytest.mark.asyncio
@pytest.mark.parametrize("groups", [["public"], ["public", "private"]])
@pytest.mark.parametrize("page_size", [1, 2, 3, 4, 100])
async def test_actor_tags_keyset_pages_match_the_offset_order(
    actor_with_tags, async_tagstore_db, groups, page_size
):
    """Paging from the last tag's (level, id) yields the same order as OFFSET,
    also across confidences that share a level, and also when a page ends
    inside such a tie."""
    labels, after = [], None
    while True:
        page = await async_tagstore_db.get_actor_tag_page(
            "paging-actor", page_size, groups, after=after
        )
        labels += [t.label for t, _ in page]
        if len(page) < page_size:
            break
        after = page[-1][1]

    assert labels == _expected_labels(groups)


@pytest.mark.asyncio
async def test_actor_tag_page_positions_are_level_and_id(
    actor_with_tags, async_tagstore_db
):
    page = await async_tagstore_db.get_actor_tag_page(
        "paging-actor", 100, ["public", "private"]
    )
    levels = [level for _, (level, _) in page]
    assert levels == sorted(levels, reverse=True)
    assert {t.confidence_level for t, _ in page} == set(levels)
    assert all(t.confidence_level == level for t, (level, _) in page)


# --- tags by label: ordered by label, tagpack (key, then id) and tag id -----

# (label, tagpack): labels that match "lblpaging", in several tagpacks of both
# groups; "lblpaging-b" is in a public and a private tagpack.
_LABEL_TAGS = [
    ("lblpaging-c", "lblpaging-public-1"),
    ("lblpaging-a", "lblpaging-private-1"),
    ("lblpaging-b", "lblpaging-public-2"),
    ("lblpaging-b", "lblpaging-private-1"),
    ("lblpaging-a", "lblpaging-private-1"),
    ("lblpaging-b", "lblpaging-public-2"),
    ("lblpaging-c", "lblpaging-private-2"),
    ("lblpaging-b", "lblpaging-private-1"),
    ("lblpaging-a", "lblpaging-public-1"),
    ("lblpaging-c", "lblpaging-public-1"),
    ("lblpaging-b", "lblpaging-private-2"),
]
_LABEL_PACKS = {
    "lblpaging-public-1": "public",
    "lblpaging-public-2": "public",
    "lblpaging-private-1": "private",
    "lblpaging-private-2": "private",
}


def _tagpack_key(tagpack: str) -> int:
    """tagpack_key() of init.sql."""
    import hashlib

    key = int(hashlib.md5(tagpack.encode()).hexdigest()[:8], 16)
    return key - 2**32 if key >= 2**31 else key


def _refresh_label_view(connection):
    connection.execute(text("REFRESH MATERIALIZED VIEW label_tagpack"))


@pytest.fixture
def labels_with_tags(db_setup):
    engine = create_engine(db_setup["db_connection_string_psycopg2"])
    with engine.begin() as c:
        for pack, group in _LABEL_PACKS.items():
            c.execute(
                text(
                    "INSERT INTO tagpack "
                    "(id, title, description, creator, acl_group, lastmod) "
                    "VALUES (:p, :p, '', 'test', :g, now())"
                ),
                {"p": pack, "g": group},
            )
        for i, (label, pack) in enumerate(_LABEL_TAGS):
            c.execute(
                text(
                    "INSERT INTO tag (label, source, identifier, asset, network, "
                    "confidence, tag_type, tag_subject, tagpack) VALUES "
                    "(:l, 's', :i, 'BTC', 'BTC', 'web_crawl', 'mention', "
                    "'address', :p)"
                ),
                {"l": label, "i": f"lbl-addr-{i}", "p": pack},
            )
        _refresh_label_view(c)
    try:
        yield engine
    finally:
        with engine.begin() as c:
            c.execute(text("DELETE FROM tag WHERE tagpack LIKE 'lblpaging-%'"))
            c.execute(text("DELETE FROM tagpack WHERE id LIKE 'lblpaging-%'"))
            _refresh_label_view(c)
        engine.dispose()


def _expected_label_tags(groups, skip_pack=None):
    visible = [
        (label, _tagpack_key(pack), pack, i)
        for i, (label, pack) in enumerate(_LABEL_TAGS)
        if _LABEL_PACKS[pack] in groups and pack != skip_pack
    ]
    return [f"lbl-addr-{i}" for *_, i in sorted(visible)]


async def _label_pages_by_keyset(db, groups, page_size, label="lblpaging"):
    identifiers, after = [], None
    while True:
        page = await db.get_label_tag_page(label, page_size, groups, after=after)
        identifiers += [t.identifier for t, _ in page]
        if len(page) < page_size:
            return identifiers
        after = page[-1][1]


def test_tagpack_key_matches_the_database(labels_with_tags):
    with labels_with_tags.begin() as c:
        for pack in _LABEL_PACKS:
            key = c.execute(text("SELECT tagpack_key(:p)"), {"p": pack}).scalar()
            assert key == _tagpack_key(pack)


@pytest.mark.asyncio
@pytest.mark.parametrize("groups", [["public"], ["private"], ["public", "private"]])
@pytest.mark.parametrize("page_size", [1, 2, 3, 100])
async def test_label_tags_keyset_pages(
    labels_with_tags, async_tagstore_db, groups, page_size
):
    """Every visible tag once, in the order label, tagpack, tag id, also when
    a page ends inside a (label, tagpack) pair."""
    identifiers = await _label_pages_by_keyset(async_tagstore_db, groups, page_size)
    assert identifiers == _expected_label_tags(groups)


@pytest.mark.asyncio
@pytest.mark.parametrize("groups", [["public"], ["public", "private"]])
@pytest.mark.parametrize("page_size", [1, 4])
async def test_label_tags_offset_pages_match_the_keyset_order(
    labels_with_tags, async_tagstore_db, groups, page_size
):
    identifiers = []
    while True:
        page = await async_tagstore_db.get_tags_by_label(
            "lblpaging", offset=len(identifiers), page_size=page_size, groups=groups
        )
        identifiers += [t.identifier for t in page]
        if len(page) < page_size:
            break
    assert identifiers == _expected_label_tags(groups)


@pytest.mark.asyncio
async def test_label_tag_positions_are_label_tagpack_and_id(
    labels_with_tags, async_tagstore_db
):
    page = await async_tagstore_db.get_label_tag_page("lblpaging", 100, ["public"])
    for tag, (label, tagpack, tag_id) in page:
        assert label == tag.label
        assert _LABEL_PACKS[tagpack] == "public"
        assert isinstance(tag_id, int)


@pytest.mark.asyncio
async def test_label_tags_match_whatever_the_case_and_no_wildcards(
    labels_with_tags, async_tagstore_db
):
    groups = ["public", "private"]
    upper = await async_tagstore_db.get_label_tag_page("LBLPaging-A", 100, groups)
    assert sorted(t.identifier for t, _ in upper) == [
        "lbl-addr-1",
        "lbl-addr-4",
        "lbl-addr-8",
    ]
    assert await async_tagstore_db.get_label_tag_page("lblpaging_a", 100, groups) == []
    assert await async_tagstore_db.get_label_tag_page("lblpaging%a", 100, groups) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("page_size", [1, 2, 100])
async def test_label_tags_skip_pairs_whose_tags_are_gone(
    labels_with_tags, async_tagstore_db, page_size
):
    """Tags removed since the view was refreshed leave (label, tagpack) pairs
    without tags behind: the listing goes on with the next pair."""
    gone = "lblpaging-private-1"
    with labels_with_tags.begin() as c:
        c.execute(text("DELETE FROM tag WHERE tagpack = :p"), {"p": gone})
    groups = ["public", "private"]
    identifiers = await _label_pages_by_keyset(async_tagstore_db, groups, page_size)
    assert identifiers == _expected_label_tags(groups, skip_pack=gone)


@pytest.mark.asyncio
async def test_label_tags_follow_a_tagpack_that_changed_its_group(
    labels_with_tags, async_tagstore_db
):
    """The view still says public: the tags are checked against the tagpack."""
    with labels_with_tags.begin() as c:
        c.execute(
            text(
                "UPDATE tagpack SET acl_group = 'private' "
                "WHERE id = 'lblpaging-public-1'"
            )
        )
    page = await async_tagstore_db.get_label_tag_page("lblpaging", 100, ["public"])
    assert {t.identifier for t, _ in page} == {"lbl-addr-2", "lbl-addr-5"}


@pytest.mark.asyncio
@pytest.mark.parametrize("groups", [["public"], ["public", "private"]])
@pytest.mark.parametrize("page_size", [1, 3, 100])
async def test_short_labels_list_the_same_tags(
    labels_with_tags, async_tagstore_db, groups, page_size
):
    """A label the trigram index cannot search takes the other way to the
    matching pairs; order and pages are the same."""
    identifiers = await _label_pages_by_keyset(
        async_tagstore_db, groups, page_size, label="g-"
    )
    ours = [i for i in identifiers if i.startswith("lbl-addr-")]
    assert ours == _expected_label_tags(groups)


@pytest.mark.asyncio
@pytest.mark.parametrize("label", ["lblpaging", "g-"])
@pytest.mark.parametrize("page_size", [1, 2, 3])
async def test_a_label_page_takes_one_statement(
    labels_with_tags, async_tagstore_db, monkeypatch, label, page_size
):
    """Also when the previous page ended with the last tag of its pair."""
    statements = []
    build = q._get_label_tag_page_ids_stmt

    def counting(*args, **kwargs):
        statements.append(args)
        return build(*args, **kwargs)

    monkeypatch.setattr(q, "_get_label_tag_page_ids_stmt", counting)
    groups, after, pages = ["public", "private"], None, 0
    while True:
        page = await async_tagstore_db.get_label_tag_page(
            label, page_size, groups, after=after
        )
        pages += 1
        if len(page) < page_size:
            break
        after = page[-1][1]
    assert len(statements) == pages


def _label_sql(label, after=None):
    stmt = q._get_label_tag_page_ids_stmt(label, 10, ["public"], None, after=after)
    return str(stmt.compile(dialect=postgresql.dialect()))


def test_matching_pairs_come_through_the_trigram_index_when_it_can_search():
    for label in ["abc", "a b1c2 d", "x_y%abc"]:
        sql = _label_sql(label, after=("a", "p", 7))
        assert "WITH m AS MATERIALIZED" in sql
        # the position is applied to the matches, not inside their search
        matches, rest = sql.split("SELECT v.label", 1)
        assert "after_label" not in matches and "FROM m WHERE" in rest
    for label in ["a", "ab", "a b", "ab-cd", "a_b"]:
        assert "MATERIALIZED" not in _label_sql(label, after=("a", "p", 7))


def test_label_tags_are_read_per_label_and_tagpack():
    sql = str(
        q._get_label_tag_page_ids_stmt(
            "x", 10, ["public"], None, after=("a", "p", 7)
        ).compile(dialect=postgresql.dialect())
    )
    # the pairs the caller may see come first, each one's tags from the index
    assert "FROM label_tagpack" in sql and "LATERAL" in sql
    assert "tagpack_key(t.tagpack) BETWEEN v.tagpack_key AND v.tagpack_key" in sql
    assert "ORDER BY tagpack_key(t.tagpack), t.id" in sql
    # the position is a lower bound the index scans can start from
    assert "(label, tagpack_key, tagpack) >=" in sql
    assert "t.id > CASE WHEN" in sql
