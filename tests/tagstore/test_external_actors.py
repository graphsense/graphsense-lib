"""Matching the entities of an external tag source to our actors."""

import json
import logging

import pytest

from graphsenselib.tagstore.algorithms import external_actors as ea
from graphsenselib.tagstore.algorithms.external_actors import (
    ActorMatchTable,
    ActorReference,
    ExternalActorMatcher,
    ExternalEntity,
)


def actor(id, uri=None, **context):
    return ActorReference(id, uri, json.dumps(context) if context else None)


ACTORS = [
    actor(
        "alpha", "alpha.com", uris=["www.alpha.us"], twitter_handle="Alpha, alpha_us"
    ),
    actor("beta", "https://www.beta.io/en", twitter_handle="beta"),
    actor("gamma", "gamma.org", prov_ids=["gamma-labs"]),
    actor("wallet1", "explorer.com/wallet/1"),
    actor("wallet2", "explorer.com/wallet/2", twitter_handle="wallet2"),
    actor("sanctioned", "https://home.agency.gov/news/press-releases/1"),
    actor("dup1", "dup1.com", prov_ids=["dup"]),
    actor("dup2", "dup2.com", prov_ids=["dup"]),
    ActorReference("broken", "broken.com", "not json {"),
    ActorReference(
        "odd", None, '{"uris": "x.y", "twitter_handle": 5, "prov_ids": null}'
    ),
]


def match(id="unknown", website=None, twitter=None, provider="prov"):
    entity = ExternalEntity(provider, id, website=website, twitter=twitter)
    result = ActorMatchTable.build(ACTORS).match(entity)
    return result.outcome, result.actor_id


@pytest.mark.parametrize(
    "url, host",
    [
        ("https://www.Example.com/", "example.com"),
        ("example.com", "example.com"),
        ("https://app.example.com?x=1", "example.com"),
        ("https://example.com:8443/en-us/", "example.com"),
        ("https://app.com", "app.com"),
        ("https://en.wikipedia.org/wiki/Somebody", None),
        ("example.com/pool", None),
        ("http://[broken", None),
        ("nodots", None),
        ("", None),
        (None, None),
    ],
)
def test_website_host(url, host):
    assert ea.website_host(url) == host


@pytest.mark.parametrize(
    "value, account",
    [
        ("https://twitter.com/Some_One", "some_one"),
        ("https://x.com/some_one/?lang=en", "some_one"),
        ("www.twitter.com/some_one", "some_one"),
        ("@Some_One", "some_one"),
        ("some_one/", "some_one"),
        ("https://t.me/some_one", None),
        ("Two Words", None),
        ("", None),
        (None, None),
    ],
)
def test_twitter_account(value, account):
    assert ea.twitter_account(value) == account


def test_listed_id_wins_over_website_and_twitter():
    assert match("Gamma-Labs", "https://alpha.com", "https://x.com/beta") == (
        ea.MATCHED_BY_ID,
        "gamma",
    )


def test_listed_id_counts_for_its_provider_only():
    assert match("gamma-labs", provider="other") == (ea.NO_MATCH, None)


def test_id_listed_by_two_actors_is_a_conflict():
    assert match("dup", "https://dup1.com") == (ea.CONFLICT, None)


def test_website_then_twitter():
    assert match(website="https://alpha.us/") == (ea.MATCHED_BY_WEBSITE, "alpha")
    assert match(website="https://beta.io") == (ea.MATCHED_BY_WEBSITE, "beta")
    assert match(website="https://new.com", twitter="https://twitter.com/ALPHA_US") == (
        ea.MATCHED_BY_TWITTER,
        "alpha",
    )


def test_website_and_twitter_disagree():
    assert match(website="alpha.com", twitter="beta") == (ea.CONFLICT, None)
    # an account we don't know is no disagreement
    assert match(website="alpha.com", twitter="new") == (
        ea.MATCHED_BY_WEBSITE,
        "alpha",
    )


def test_shared_host_identifies_nobody():
    assert match(website="https://explorer.com") == (ea.NO_MATCH, None)
    assert match(website="https://explorer.com", twitter="wallet2") == (
        ea.MATCHED_BY_TWITTER,
        "wallet2",
    )


def test_page_about_an_actor_is_not_its_site():
    # the agency itself must not become the actor it wrote about
    assert match(website="https://home.agency.gov") == (ea.NO_MATCH, None)


def test_broken_context_keeps_the_uri():
    assert match(website="broken.com") == (ea.MATCHED_BY_WEBSITE, "broken")


def match_logs(caplog):
    return [
        json.loads(r.message.split(": ", 1)[1])
        for r in caplog.records
        if r.message.startswith("external actor match")
    ]


@pytest.mark.asyncio
async def test_logs_each_unlisted_entity_once_a_day(caplog):
    async def load():
        return ACTORS

    matcher = ExternalActorMatcher(load)
    with caplog.at_level(logging.INFO, logger=ea.__name__):
        for _ in range(2):
            assert await matcher.match(ExternalEntity("prov", "new", "N\nN")) is None
            assert (
                await matcher.match(ExternalEntity("prov", "a", website="alpha.com"))
                == "alpha"
            )
            assert await matcher.match(ExternalEntity("prov", "gamma-labs")) == "gamma"
        logs = match_logs(caplog)
        assert [(x["entity_id"], x["outcome"], x["actor"]) for x in logs] == [
            ("new", ea.NO_MATCH, None),
            ("a", ea.MATCHED_BY_WEBSITE, "alpha"),
        ]
        matcher._logged_day = "2000-01-01"
        await matcher.match(ExternalEntity("prov", "new"))
        assert len(match_logs(caplog)) == 3


@pytest.mark.asyncio
async def test_table_is_cached_reloaded_and_survives_a_failed_reload():
    calls = 0
    fail = True

    async def load():
        nonlocal calls
        calls += 1
        if fail:
            raise ConnectionError
        return ACTORS

    matcher = ExternalActorMatcher(load)
    entity = ExternalEntity("prov", "gamma-labs")

    assert await matcher.match(entity) is None
    assert await matcher.match(entity) is None
    assert calls == 1  # no attempt per request while the tagstore is down

    fail, matcher._next_load = False, 0
    assert await matcher.match(entity) == "gamma"
    assert await matcher.match(entity) == "gamma"
    assert calls == 2

    fail, matcher._next_load = True, 0
    assert await matcher.match(entity) == "gamma"
    assert calls == 3


@pytest.mark.asyncio
async def test_actor_references_from_the_tagstore(async_tagstore_db):
    refs = {r.id: r for r in await async_tagstore_db.get_actor_references()}
    assert "binance" in refs
    assert isinstance(refs["binance"], ActorReference)
    ActorMatchTable.build(refs.values())
