import json

import pytest

pytest.importorskip("yaml_include", reason="PyYAML is required for tagpack tests")

from graphsenselib.tagstore.algorithms.tag_digest import (
    TagDigestComputationConfig,
    compute_tag_digest,
)
from graphsenselib.tagstore.algorithms.obfuscate import obfuscate_tag_if_not_public
from graphsenselib.tagstore.db.queries import InheritedFrom, TagPublic


def loadtestFile(file):
    with open(file) as f:
        data = json.load(f)
    return [TagPublic(**t) for t in data]


@pytest.fixture
def tagsCryptoDogs():
    return loadtestFile(
        "tests/testfiles/TagPublic/0xdeadbeefdeadbeefdeadbeefdeadbeef_tags.json"
    )


@pytest.fixture
def tagsIA():
    return loadtestFile(
        "tests/testfiles/TagPublic/1Archive1n2C579dMsAu3iC6tWzuQJz8dN_tags.json"
    )


@pytest.fixture
def tagsExchange():
    return loadtestFile("tests/testfiles/TagPublic/exchange_tags.json")


def test_tag_digest_cryptoDogs(tagsCryptoDogs):
    digest = compute_tag_digest(tagsCryptoDogs)

    assert digest.best_actor == "CryptoDogs"

    assert digest.best_label == "CDST (CryptoDogs USD) Token"
    assert digest.broad_concept == "entity"
    assert digest.nr_tags == 6

    assert [x.label for x in digest.label_digest.values()] == [
        "CDST (CryptoDogs USD) Token",
        "Optimism Gateway: CryptoDogs USD",
        "CryptoDogs USD",
        "Bad Stuff",
        "CryptoDogsToken",
    ]
    assert list(digest.label_digest.keys()) == [
        "cdst cryptodogs usd token",
        "optimism gateway cryptodogs usd",
        "cryptodogs usd",
        "bad stuff",
        "cryptodogstoken",
    ]
    assert list(digest.label_digest.values())[0].label == digest.best_label

    assert list(digest.concept_tag_cloud.keys())[0] == "payment_processor"
    assert list(digest.concept_tag_cloud.keys()) == [
        "payment_processor",
        "defi_bridge",
        "search_engine",
        "service",
        "unknown",
    ]


def test_tag_digest_cryptoDogs_obfuscated(tagsCryptoDogs):
    digest = compute_tag_digest(
        [obfuscate_tag_if_not_public(t) for t in tagsCryptoDogs]
    )

    assert digest.best_actor == "CryptoDogs"

    assert digest.best_label == "CryptoDogs USD"
    assert digest.broad_concept == "entity"
    assert digest.nr_tags == 6

    assert [x.label for x in digest.label_digest.values()] == [
        "",
        "CryptoDogs USD",
    ]
    assert list(digest.label_digest.keys()) == ["", "cryptodogs usd"]
    assert list(digest.label_digest.values())[1].label == digest.best_label

    # all the concepts are still there
    assert list(digest.concept_tag_cloud.keys())[0] == "payment_processor"
    assert list(digest.concept_tag_cloud.keys()) == [
        "payment_processor",
        "defi_bridge",
        "search_engine",
        "service",
        "unknown",
    ]


def test_tag_digest_IA(tagsIA):
    digest = compute_tag_digest(
        tagsIA,
        config=TagDigestComputationConfig().with_only_propagate_high_confidence_actors(
            True
        ),
    )

    assert digest.best_actor == "internet_archive"

    assert digest.best_label == "Internet Archive"
    assert digest.broad_concept == "entity"
    assert digest.nr_tags == 3

    assert [x.label for x in digest.label_digest.values()] == [
        "OFAC SDN Listed Entity",
        "Internet Archive",
        "Bad Stuff with Low Confidence",
    ]
    assert list(digest.label_digest.keys()) == [
        "OFAC SDN Listed Entity".lower(),
        "internet archive",
        "bad stuff with low confidence",
    ]
    assert list(digest.label_digest.values())[1].label == digest.best_label

    assert list(digest.concept_tag_cloud.keys())[0] == "sanction_list"
    assert list(digest.concept_tag_cloud.keys()) == [
        "sanction_list",
        "organization",
        "filesharing",
    ]


def _mk_tag(label, inherited_from=None):
    return TagPublic(
        identifier="Abc",
        label=label,
        source="src",
        creator="GraphSense Core Team",
        confidence="ownership",
        confidence_level=100,
        tag_subject="address",
        tag_type="actor",
        actor="someactor",
        primary_concept="exchange",
        additional_concepts=[],
        is_cluster_definer=True,
        network="BTC",
        lastmod=1642118400,
        group="private",
        inherited_from=inherited_from,
        tagpack_title="Some Tagpack",
        tagpack_uri="https://example.com/pack.yaml",
        concepts=["exchange"],
    )


def test_tag_digest_inherited_from():
    # "alpha": every contributing tag is inherited from cluster -> "cluster"
    # "beta": at least one direct (non-inherited) tag -> None
    from graphsenselib.tagstore.algorithms.tag_digest import InheritedFrom

    tags = [
        _mk_tag("alpha", inherited_from=InheritedFrom.CLUSTER),
        _mk_tag("alpha", inherited_from=InheritedFrom.CLUSTER),
        _mk_tag("beta", inherited_from=InheritedFrom.CLUSTER),
        _mk_tag("beta", inherited_from=None),
    ]
    digest = compute_tag_digest(tags)

    assert digest.label_digest["alpha"].inherited_from == "cluster"
    assert digest.label_digest["beta"].inherited_from is None


def test_tag_digest_exchange(tagsExchange):
    digest = compute_tag_digest(tagsExchange)

    assert digest.best_actor == "someexchange"

    assert digest.best_label == "SomeExchange.com"
    assert digest.broad_concept == "exchange"
    assert digest.nr_tags == 2

    assert [x.label for x in digest.label_digest.values()] == [
        "SomeExchange.com",
        "SomeExchange",
    ]
    assert list(digest.label_digest.keys()) == ["someexchange com", "someexchange"]
    assert list(digest.label_digest.values())[0].label == digest.best_label

    assert list(digest.concept_tag_cloud.keys())[0] == "exchange"
    assert list(digest.concept_tag_cloud.keys()) == ["exchange"]


def _actor_tag(label, actor, tag_type="actor", confidence_level=100, **kw):
    t = _mk_tag(label, **kw)
    t.actor = actor
    t.tag_type = tag_type
    t.confidence_level = confidence_level
    return t


def test_label_digest_merges_actors_and_tag_types_per_label():
    # "USDC Token" and "usdc token" normalize to one label.
    digest = compute_tag_digest(
        [
            _actor_tag("USDC Token", "circle"),
            _actor_tag("usdc token", None),
            _actor_tag("Some page title", None, tag_type="mention"),
            _actor_tag("Stablecoin", None, tag_type="attribute"),
        ]
    )
    merged = digest.label_digest["usdc token"]
    assert merged.count == 2
    assert merged.actors == ["circle"]
    assert merged.tag_types == ["actor"]
    mention = digest.label_digest["some page title"]
    assert mention.actors == []
    assert mention.tag_types == ["mention"]
    assert digest.label_digest["stablecoin"].tag_types == ["attribute"]


def test_label_digest_lists_are_sorted_and_distinct():
    digest = compute_tag_digest(
        [
            _actor_tag("Shared", "zeta"),
            _actor_tag("Shared", "alpha", tag_type="mention"),
            _actor_tag("Shared", "alpha"),
            _actor_tag("Shared", "   "),  # blank is no actor
        ]
    )
    entry = digest.label_digest["shared"]
    assert entry.actors == ["alpha", "zeta"]
    assert entry.tag_types == ["actor", "mention"]


def test_label_digest_actors_ignore_the_high_confidence_threshold():
    tags = [
        _actor_tag("Strong", "strong"),
        _actor_tag("Weak", "weak", confidence_level=10),
    ]
    digest = compute_tag_digest(
        tags,
        config=TagDigestComputationConfig().with_only_propagate_high_confidence_actors(),
    )
    assert digest.best_actor == "strong"
    assert digest.label_digest["weak"].actors == ["weak"]


def test_label_digest_keeps_cluster_inherited_actors():
    digest = compute_tag_digest(
        [_actor_tag("Definer", "acme", inherited_from=InheritedFrom.CLUSTER)]
    )
    entry = digest.label_digest["definer"]
    assert entry.actors == ["acme"]
    assert entry.inherited_from == "cluster"


def test_label_digest_obfuscated_tag_gives_no_actor():
    tag = _actor_tag("Secret", "secret_actor")
    assert not tag.tagpack_is_public
    digest = compute_tag_digest([obfuscate_tag_if_not_public(tag)])
    for entry in digest.label_digest.values():
        assert entry.actors == []


def test_label_summary_lists_are_sorted(tagsExchange):
    # creators and sources come from sets; their order must not depend on the
    # process (hash randomisation) or on the order of the tags
    base = tagsExchange[0]
    tags = [
        base.model_copy(update={"creator": c, "source": src})
        for c, src in (
            ("zeta", "https://z.example"),
            ("Alpha", "https://a.example"),
            ("mid", "VASP API"),
            ("alpha", "https://b.example"),
        )
    ]
    for order in (tags, list(reversed(tags)), tags[1:] + tags[:1]):
        (ld,) = compute_tag_digest(order).label_digest.values()
        assert ld.creators == ["Alpha", "alpha", "mid", "zeta"]
        assert ld.sources == [
            "VASP API",
            "https://a.example",
            "https://b.example",
            "https://z.example",
        ]


def test_best_label_prefers_an_attribution_over_many_mentions():
    # 30 weak dark web mentions outweigh one confident tag by count, yet a
    # mention only says a page names the address
    mentions = [
        _actor_tag("Dark Web", None, tag_type="mention", confidence_level=20)
        for _ in range(30)
    ]
    market = _actor_tag("A Market", None, confidence_level=90)

    digest = compute_tag_digest(mentions + [market])

    assert digest.best_actor is None
    assert digest.best_label == "A Market"
    # the label summary still ranks by weight
    assert (
        digest.label_digest["dark web"].relevance
        > digest.label_digest["a market"].relevance
    )


def test_best_label_of_mentions_only_is_a_mention():
    digest = compute_tag_digest(
        [_actor_tag("Dark Web", None, tag_type="mention", confidence_level=20)]
    )

    assert digest.best_label == "Dark Web"
