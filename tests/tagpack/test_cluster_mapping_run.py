"""A whole cluster-mapping run: which addresses are loaded, which regime each
one is looked up in, and what the run reports.

DB-free: ``insert_cluster_mapping`` runs against an in-memory tagstore and
graph datastore, and its worker pool runs the batches inline.
"""

import logging
from types import SimpleNamespace

import pandas as pd
import pytest

pytest.importorskip("yaml_include", reason="PyYAML is required for tagpack tests")

from graphsenselib.tagpack import cli as tp_cli


class _Store:
    """The address table and the two mapping tables of a tagstore."""

    def __init__(self, addresses, legacy=None, fresh=None):
        # (network, address) -> is_mapped
        self.addresses = dict(addresses)
        # regime -> (network, address) -> (cluster id, size)
        self.mappings = {False: dict(legacy or {}), True: dict(fresh or {})}
        self.conn = SimpleNamespace(close=lambda: None)

    def cluster_mapping_table_exists(self, fresh=False):
        return True

    def get_addresses(self, update_existing):
        for (network, address), is_mapped in self.addresses.items():
            if update_existing or not is_mapped:
                yield (address, network)

    def get_addresses_to_map(self, networks, full_networks):
        for network, address in self.addresses:
            _, size = self.mappings[False].get((network, address), (None, None))
            mapped = size is not None
            if network in networks and (not mapped or network in full_networks):
                yield (address, network, mapped)

    def get_cluster_mapping_random_sample(self, network, limit):
        rows = [
            (address, cluster_id, size)
            for (net, address), (cluster_id, size) in self.mappings[False].items()
            if net == network and size is not None
        ]
        return rows[:limit]

    def insert_cluster_mappings(self, clusters, fresh=False):
        new = changed = 0
        for row in clusters.itertuples(index=False):
            key = (row.network, row.address)
            value = (row.cluster_id, row.no_addresses)
            stored = self.mappings[fresh].get(key)
            new += stored is None
            changed += stored is not None and stored != value
            self.mappings[fresh][key] = value
        return (new, changed)

    def finish_mappings_update(self, networks):
        for key, (_, size) in self.mappings[False].items():
            if key[0] in networks and key in self.addresses and size is not None:
                self.addresses[key] = True


class _Graph:
    """Current clusters of the graph datastore, per regime and network."""

    def __init__(self, legacy, fresh=None, missing_keyspaces=()):
        # regime -> network -> address -> (cluster id, size)
        self.clusters = {False: legacy, True: fresh or {}}
        self.missing_keyspaces = set(missing_keyspaces)
        self.lookups = []

    def contains_keyspace_mapping(self, network):
        return network in self.clusters[False]

    def keyspace_for_network_exists(self, network):
        return network not in self.missing_keyspaces

    def is_fresh_network(self, network):
        return network in self.clusters[True]

    def get_address_clusters(self, batch, network, fresh=False):
        assert network not in self.missing_keyspaces, f"{network} has no keyspace"
        addresses = list(batch["address"])
        assert addresses, "a lookup needs at least one address"
        self.lookups.append((network, fresh, sorted(addresses)))
        known = self.clusters[fresh][network]
        found = [a for a in addresses if a in known]
        if not found:
            return pd.DataFrame()
        return pd.DataFrame(
            {
                "address": found,
                "address_id": range(len(found)),
                "cluster_id": [known[a][0] for a in found],
                "no_addresses": [known[a][1] for a in found],
                "cluster_defining_address": found,
            }
        )

    def close(self):
        pass


class _InlinePool:
    def __init__(self, *a, **kw):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def apply_async(self, fn, args, callback, error_callback):
        value = fn(*args)
        callback(value)
        return SimpleNamespace(get=lambda: value)

    def close(self):
        pass

    def join(self):
        pass


def _run(monkeypatch, store, graph, **kwargs):
    monkeypatch.setattr(tp_cli, "TagStore", lambda *a, **kw: store)
    monkeypatch.setattr(tp_cli, "GraphSense", lambda *a, **kw: graph)
    monkeypatch.setattr(tp_cli, "Pool", _InlinePool)
    monkeypatch.setattr(
        tp_cli, "load_ks_mapping", lambda args: {n: {} for n in graph.clusters[False]}
    )
    params = dict(
        url="postgresql://x",
        schema="tagstore",
        db_nodes=["x"],
        cassandra_username=None,
        cassandra_password=None,
        ks_file=None,
        use_gs_lib_config_env="prod",
        update=True,
    )
    params.update(kwargs)
    tp_cli.insert_cluster_mapping(**params)


def test_a_run_reports_new_and_changed_mappings_per_network_and_regime(
    monkeypatch, caplog
):
    store = _Store(
        {("BTC", "b1"): True, ("BTC", "b2"): False, ("ETH", "e1"): True},
        legacy={("BTC", "b1"): (7, 3), ("ETH", "e1"): (1, 1)},
        fresh={("BTC", "b1"): (70, 2)},
    )
    graph = _Graph(
        legacy={"BTC": {"b1": (7, 3), "b2": (8, 1)}, "ETH": {"e1": (1, 1)}},
        # b1's fresh cluster merged with another one since the last run
        fresh={"BTC": {"b1": (60, 5), "b2": (8, 1)}},
    )

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        _run(monkeypatch, store, graph)

    assert "BTC cluster mappings: 2 resolved, 1 new, 0 changed" in caplog.text
    assert "BTC fresh cluster mappings: 2 resolved, 1 new, 1 changed" in caplog.text
    assert "ETH cluster mappings: 1 resolved, 0 new, 0 changed" in caplog.text
    assert "fresh" not in next(
        r.getMessage() for r in caplog.records if r.getMessage().startswith("ETH")
    )


def test_a_network_without_a_resolved_address_reports_zeros(monkeypatch, caplog):
    store = _Store({("BTC", "unknown"): False})
    graph = _Graph(legacy={"BTC": {}})

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        _run(monkeypatch, store, graph)

    assert "BTC cluster mappings: 0 resolved, 0 new, 0 changed" in caplog.text
    assert store.addresses[("BTC", "unknown")] is False


def test_a_full_rerun_looks_every_address_up_in_every_regime(monkeypatch):
    store = _Store(
        {("BTC", "b1"): True, ("BTC", "b2"): False, ("ETH", "e1"): True},
        legacy={("BTC", "b1"): (7, 3), ("ETH", "e1"): (1, 1)},
    )
    graph = _Graph(
        legacy={"BTC": {"b1": (7, 3), "b2": (8, 1)}, "ETH": {"e1": (1, 1)}},
        fresh={"BTC": {"b1": (60, 5), "b2": (8, 1)}},
    )

    _run(monkeypatch, store, graph)

    assert graph.lookups == [
        ("BTC", False, ["b1", "b2"]),
        ("BTC", True, ["b1", "b2"]),
        ("ETH", False, ["e1"]),
    ]


# A rerun that looks up again only what can change. Fresh clusters merge as the
# chain grows, so every address is looked up there. A legacy cluster keeps its
# id and size until its keyspace is rebuilt and an account-model address is
# its own cluster, so these mappings are only looked up for addresses that
# have none; a sample of the stored ones is compared with the graph datastore
# first, to catch a rebuilt keyspace.


def _stores_of_a_running_system():
    store = _Store(
        {
            ("BTC", "b1"): True,
            ("BTC", "b2"): False,  # new since the last run
            ("BTC", "b3"): False,  # its cluster size was unknown last time
            ("LTC", "l1"): True,
            ("ETH", "e1"): True,
            ("ETH", "e2"): False,
            ("BSC", "s1"): False,  # a network without a keyspace
        },
        legacy={
            ("BTC", "b1"): (7, 3),
            ("BTC", "b3"): (9, None),
            ("LTC", "l1"): (4, 2),
            ("ETH", "e1"): (1, 1),
        },
        fresh={("BTC", "b1"): (70, 2), ("LTC", "l1"): (40, 2)},
    )
    graph = _Graph(
        legacy={
            "BTC": {"b1": (7, 3), "b2": (8, 1), "b3": (9, 5)},
            "LTC": {"l1": (4, 2)},
            "ETH": {"e1": (1, 1), "e2": (2, 1)},
        },
        # b1's fresh cluster merged with another one since the last run
        fresh={
            "BTC": {"b1": (60, 5), "b2": (8, 1), "b3": (9, 5)},
            "LTC": {"l1": (40, 2)},
        },
    )
    return store, graph


def test_fresh_only_looks_mapped_addresses_up_in_the_fresh_clustering_only(
    monkeypatch,
):
    store, graph = _stores_of_a_running_system()

    _run(monkeypatch, store, graph, fresh_only=True)

    assert graph.lookups == [
        # the sample of stored mappings, per network
        ("BTC", False, ["b1"]),
        ("ETH", False, ["e1"]),
        ("LTC", False, ["l1"]),
        # the run: legacy only for what has no mapping yet, fresh for all
        ("BTC", False, ["b2", "b3"]),
        ("BTC", True, ["b1", "b2", "b3"]),
        ("ETH", False, ["e2"]),
        ("LTC", True, ["l1"]),
    ]


def test_fresh_only_stores_new_mappings_and_fresh_changes(monkeypatch):
    store, graph = _stores_of_a_running_system()

    _run(monkeypatch, store, graph, fresh_only=True)

    assert store.mappings[False] == {
        ("BTC", "b1"): (7, 3),
        ("BTC", "b2"): (8, 1),
        ("BTC", "b3"): (9, 5),
        ("LTC", "l1"): (4, 2),
        ("ETH", "e1"): (1, 1),
        ("ETH", "e2"): (2, 1),
    }
    assert store.mappings[True] == {
        ("BTC", "b1"): (60, 5),
        ("BTC", "b2"): (8, 1),
        ("BTC", "b3"): (9, 5),
        ("LTC", "l1"): (40, 2),
    }
    assert store.addresses == {
        ("BTC", "b1"): True,
        ("BTC", "b2"): True,
        ("BTC", "b3"): True,
        ("LTC", "l1"): True,
        ("ETH", "e1"): True,
        ("ETH", "e2"): True,
        ("BSC", "s1"): False,
    }


@pytest.mark.parametrize(
    "now",
    [(5, 2), (4, 3), (5, None)],
    ids=["another cluster id", "another cluster size", "another id, no size"],
)
def test_fresh_only_maps_a_network_again_in_full_when_its_sample_differs(
    monkeypatch, caplog, now
):
    store, graph = _stores_of_a_running_system()
    # the LTC keyspace was rebuilt: its legacy clusters are new
    graph.clusters[False]["LTC"]["l1"] = now

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        _run(monkeypatch, store, graph, fresh_only=True)

    # LTC: once for the sample, once in the run. BTC: only the sample.
    assert graph.lookups.count(("LTC", False, ["l1"])) == 2
    assert graph.lookups.count(("BTC", False, ["b1"])) == 1
    assert ("BTC", False, ["b2", "b3"]) in graph.lookups
    assert store.mappings[False][("LTC", "l1")] == now
    assert "LTC: 1 of 1 sampled cluster mappings differ" in caplog.text
    assert "BTC: 0 of 1 sampled cluster mappings differ" in caplog.text
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "LTC" in warnings[0]


def test_fresh_only_does_not_take_an_unreadable_cluster_size_for_a_change(
    monkeypatch, caplog
):
    store, graph = _stores_of_a_running_system()
    # the size of l1's cluster cannot be read at the moment; its id is the same
    graph.clusters[False]["LTC"]["l1"] = (4, None)

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        _run(monkeypatch, store, graph, fresh_only=True)

    # LTC is looked up for the sample only, and its stored mapping stays
    assert graph.lookups.count(("LTC", False, ["l1"])) == 1
    assert store.mappings[False][("LTC", "l1")] == (4, 2)
    assert "LTC: 0 of 1 sampled cluster mappings differ" in caplog.text
    assert [r for r in caplog.records if r.levelno == logging.WARNING] == []


def test_fresh_only_reports_sampled_mappings_that_the_graph_datastore_lacks(
    monkeypatch, caplog
):
    store = _Store(
        {("BTC", "b1"): True, ("BTC", "b2"): True},
        legacy={("BTC", "b1"): (7, 3), ("BTC", "b2"): (8, 2)},
    )
    graph = _Graph(legacy={"BTC": {"b1": (7, 3)}})

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        _run(monkeypatch, store, graph, fresh_only=True)

    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings == [
        "BTC: 1 of 2 sampled cluster mappings were not found in the graph datastore"
    ]
    assert "BTC: 0 of 1 sampled cluster mappings differ" in caplog.text
    assert store.mappings[False] == {("BTC", "b1"): (7, 3), ("BTC", "b2"): (8, 2)}


def test_fresh_only_says_when_the_sample_of_a_network_is_empty(monkeypatch, caplog):
    # the only stored mapping of BTC has no size, so there is none to compare
    store = _Store({("BTC", "b1"): True}, legacy={("BTC", "b1"): (7, None)})
    graph = _Graph(legacy={"BTC": {"b1": (7, 3)}})

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        _run(monkeypatch, store, graph, fresh_only=True)

    assert (
        "BTC: no stored cluster mapping in the sample, none compared with the "
        "graph datastore" in caplog.text
    )
    assert store.mappings[False] == {("BTC", "b1"): (7, 3)}


def test_fresh_only_samples_at_most_the_given_number_of_mappings(monkeypatch):
    store = _Store(
        {("BTC", "b1"): True, ("BTC", "b2"): True, ("BTC", "b3"): True},
        legacy={
            ("BTC", "b1"): (7, 3),
            ("BTC", "b2"): (7, 3),
            ("BTC", "b3"): (7, 3),
        },
    )
    graph = _Graph(legacy={"BTC": {"b1": (7, 3), "b2": (7, 3), "b3": (7, 3)}})

    _run(monkeypatch, store, graph, fresh_only=True, sample_size=2)

    assert graph.lookups == [("BTC", False, ["b1", "b2"])]


def test_fresh_only_on_a_new_tagstore_maps_everything(monkeypatch):
    store = _Store({("BTC", "b1"): False, ("ETH", "e1"): False})
    graph = _Graph(
        legacy={"BTC": {"b1": (7, 3)}, "ETH": {"e1": (1, 1)}},
        fresh={"BTC": {"b1": (60, 5)}},
    )

    _run(monkeypatch, store, graph, fresh_only=True)

    assert graph.lookups == [
        ("BTC", False, ["b1"]),
        ("BTC", True, ["b1"]),
        ("ETH", False, ["e1"]),
    ]
    assert store.addresses == {("BTC", "b1"): True, ("ETH", "e1"): True}


def test_fresh_only_skips_the_sample_of_a_network_without_a_keyspace(monkeypatch):
    store = _Store(
        {("BTC", "b1"): True, ("ZEC", "z1"): True},
        legacy={("BTC", "b1"): (7, 3), ("ZEC", "z1"): (5, 1)},
    )
    graph = _Graph(
        legacy={"BTC": {"b1": (7, 3)}, "ZEC": {"z1": (5, 1)}},
        missing_keyspaces=["ZEC"],
    )

    _run(monkeypatch, store, graph, fresh_only=True)

    assert graph.lookups == [("BTC", False, ["b1"])]


def test_fresh_only_applies_to_a_full_rerun_only(monkeypatch):
    store, graph = _stores_of_a_running_system()

    # without `update` the run maps what is not mapped yet, in every regime
    _run(monkeypatch, store, graph, update=False, fresh_only=True)

    assert graph.lookups == [
        ("BTC", False, ["b2", "b3"]),
        ("BTC", True, ["b2", "b3"]),
        ("ETH", False, ["e2"]),
    ]


def test_fresh_only_keeps_the_mappings_when_no_sampled_address_is_found(
    monkeypatch, caplog
):
    store = _Store({("BTC", "b1"): True}, legacy={("BTC", "b1"): (7, 3)})
    # e.g. a keyspace that is being filled again from the first block
    graph = _Graph(legacy={"BTC": {}})

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        _run(monkeypatch, store, graph, fresh_only=True)

    assert graph.lookups == [("BTC", False, ["b1"])]
    assert store.mappings[False] == {("BTC", "b1"): (7, 3)}
    assert "BTC: none of 1 sampled cluster mappings was found" in caplog.text


@pytest.mark.parametrize(
    "fresh_only, loader",
    [(False, "get_addresses"), (True, "get_addresses_to_map")],
    ids=["full rerun", "narrowed rerun"],
)
def test_a_run_maps_a_batch_as_soon_as_it_is_full(monkeypatch, fresh_only, loader):
    # a run after a big load must not hold every address before it maps one
    store = _Store({("ETH", f"e{i}"): False for i in range(10)})
    graph = _Graph(legacy={"ETH": {f"e{i}": (i, 1) for i in range(10)}})
    read, read_at_lookup = [], []
    rows_of, look_up = getattr(store, loader), graph.get_address_clusters

    def reading(*args):
        for row in rows_of(*args):
            read.append(row)
            yield row

    def looking_up(batch, network, fresh=False):
        read_at_lookup.append(len(read))
        return look_up(batch, network, fresh=fresh)

    monkeypatch.setattr(store, loader, reading)
    monkeypatch.setattr(graph, "get_address_clusters", looking_up)

    _run(monkeypatch, store, graph, batch_size=2, fresh_only=fresh_only)

    assert read_at_lookup == [2, 4, 6, 8, 10]
    assert [len(addresses) for _, _, addresses in graph.lookups] == [2] * 5
    assert store.mappings[False] == {
        (n, a): c for (n, a), c in ((("ETH", f"e{i}"), (i, 1)) for i in range(10))
    }
