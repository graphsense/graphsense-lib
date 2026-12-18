"""Tagpacks in an access group of their own: only callers granted the group
(tagstore_group_access) see their tags, private access is not enough."""

from types import SimpleNamespace

import pytest
from pydantic import ValidationError
from sqlmodel import text

from graphsenselib.tagstore.db.database import get_db_engine, with_session
from graphsenselib.web.config import GSRestConfig
from graphsenselib.web.routes.base import get_tagstore_access_groups
from tests.web.tagstore.insert import exec_cli_command

ROLES = "X-Consumer-Groups"
GROUP = "partner"
ACCESS = {GROUP: {"on_header": {ROLES: r"(.*,)?tags-partner(,.*)?\Z"}}}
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
GRANTED = {**PRIVATE, ROLES: "tags-private,tags-partner"}
OTHERS = [
    {},
    PRIVATE,
    {**PRIVATE, ROLES: "tags-private"},
    {**PRIVATE, ROLES: "tags-private,tags-partners"},
    {**PRIVATE, ROLES: "tags-private,my-tags-partner"},
]


def _groups(headers, access=ACCESS, plugin_state=None):
    config = SimpleNamespace(
        user_tag_reporting_acl_group="develop", tagstore_group_access=access
    )
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(config=config)),
        state=SimpleNamespace(plugin_state=plugin_state or {}),
        headers=headers,
    )
    return get_tagstore_access_groups(request, show_private=True)


def test_groups_per_caller():
    base = ["public", "private", "develop"]
    assert _groups(GRANTED) == base + [GROUP]
    assert _groups(GRANTED, access={}) == base
    for headers in OTHERS:
        assert _groups(headers) == base


def test_obfuscated_caller_gets_no_group():
    """The obfuscation plugin replaces the roles, like for private tags."""
    assert GROUP not in _groups(GRANTED, plugin_state={ROLES: "obfuscate"})


@pytest.mark.parametrize(
    "access", [{}, {"on_header": {}}, {"on_header": None}, {"on_header": {"X": "("}}]
)
def test_config_rejects_an_entry_that_would_match_everybody(access):
    with pytest.raises(ValidationError):
        GSRestConfig(tagstore_group_access={GROUP: access})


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
    config.tagstore_group_access = ACCESS
    try:
        yield client
    finally:
        config.tagstore_group_access = {}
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
