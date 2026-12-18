"""Tagpacks in an access group of their own: only callers with the group's role
(tagstore_group_role_prefix) see their tags, private access is not enough."""

from types import SimpleNamespace

import pytest
from sqlmodel import text

from graphsenselib.tagstore.db.database import get_db_engine, with_session
from graphsenselib.web.routes.base import get_tagstore_access_groups
from tests.web.tagstore.insert import exec_cli_command

ROLES = "X-Consumer-Groups"
GROUP = "partner"
PREFIX = "tags-group-"
LABEL = "partneronlylabel"
PACK = f"""
title: Partner pack
creator: Partner
description: test
currency: BTC
source: https://example.com
confidence: ownership
lastmod: 2024-01-01
tags:
- address: addressA
  label: {LABEL}
  is_cluster_definer: true
"""

PRIVATE = {"Authorization": "x"}
GRANTED = {**PRIVATE, ROLES: "tags-private,tags-group-partner"}
OTHERS = [
    {},
    PRIVATE,
    {**PRIVATE, ROLES: "tags-private"},
    {**PRIVATE, ROLES: "tags-private,tags-group-partners"},
    {**PRIVATE, ROLES: "tags-private,my-tags-group-partner"},
]


def _groups(roles, prefix=PREFIX, plugin_state=None):
    config = SimpleNamespace(
        user_tag_reporting_acl_group="develop", tagstore_group_role_prefix=prefix
    )
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(config=config)),
        state=SimpleNamespace(plugin_state=plugin_state or {}),
        headers={ROLES: roles} if roles is not None else {},
    )
    return get_tagstore_access_groups(request, show_private=False)


@pytest.mark.parametrize(
    "roles, extra",
    [
        (None, []),
        ("", []),
        ("tags-private", []),
        ("tags-group-partner", ["partner"]),
        ("tags-private, tags-group-b,tags-group-a", ["a", "b"]),
        # only whole roles with the prefix count
        ("my-tags-group-partner", []),
        ("tags-groups", []),
        ("tags-group-", []),
        # private tags need their own role, the other two every caller has
        ("tags-group-private", []),
        ("tags-group-public,tags-group-develop", []),
    ],
)
def test_groups_from_roles(roles, extra):
    assert _groups(roles) == ["public", "develop"] + extra


@pytest.mark.parametrize("prefix", [None, ""])
def test_no_prefix_opens_nothing(prefix):
    roles = "partner,private,tags-group-partner"
    assert _groups(roles, prefix=prefix) == ["public", "develop"]


def test_obfuscated_caller_gets_no_group():
    """The obfuscation plugin replaces the roles, like for private tags."""
    state = {ROLES: "obfuscate"}
    assert _groups("tags-group-partner", plugin_state=state) == ["public", "develop"]


@pytest.fixture(scope="module")
def group_client(client, gs_rest_db_setup, tmp_path_factory):
    pack = tmp_path_factory.mktemp("packs") / "partner.yaml"
    pack.write_text(PACK)
    # from_dict turns the shared dict's tagstore entry into a config object.
    tagstore = gs_rest_db_setup["gs-tagstore"]
    url = tagstore["url"] if isinstance(tagstore, dict) else tagstore.url
    url = url.replace("+asyncpg", "")
    exec_cli_command(
        ["tagpack", "insert", str(pack), "-u", url, "--no-strict-check", "--no-git"]
        + ["--acl-group", GROUP]
    )
    exec_cli_command(["tagstore", "refresh-views", "-u", url])
    # The session's app: a second one would run its shared caches in another loop.
    config = client.app_state.config
    config.tagstore_group_role_prefix = PREFIX
    try:
        yield client
    finally:
        config.tagstore_group_role_prefix = None
        with with_session(get_db_engine(url)) as session:
            session.exec(text(f"DELETE FROM tagpack WHERE acl_group = '{GROUP}'"))
            session.commit()
        exec_cli_command(["tagstore", "refresh-views", "-u", url])


def _answers(client, headers):
    """Raw answers of every way to a tag of addressA."""

    def get(path):
        r = client.get(path, headers=headers)
        assert r.status_code == 200, (path, r.text)
        return r.text

    bulk = client.post(
        "/btc/bulk.json/list_tags_by_address?num_pages=1",
        json={"address": ["addressA"]},
        headers=headers,
    )
    assert bulk.status_code == 200, bulk.text
    cluster = client.get("/btc/addresses/addressA", headers=headers).json()["cluster"]
    return {
        "tags": get("/btc/addresses/addressA/tags"),
        "cluster tags": get(f"/btc/clusters/{cluster}/tags"),
        "label": get(f"/tags?label={LABEL}"),
        "search": get(f"/search?q={LABEL}"),
        "summary": get("/btc/addresses/addressA/tag_summary"),
        "bulk": bulk.text,
    }


def test_granted_caller_sees_the_tag_everywhere(group_client):
    missing = [k for k, v in _answers(group_client, GRANTED).items() if LABEL not in v]
    assert missing == []


@pytest.mark.parametrize("headers", OTHERS)
def test_other_callers_never_see_the_tag(group_client, headers):
    leaks = [k for k, v in _answers(group_client, headers).items() if LABEL in v]
    assert leaks == []
