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
        for key in self.mappings[False]:
            if key[0] in networks:
                self.addresses[key] = True


class _Graph:
    """Current clusters of the graph datastore, per regime and network."""

    def __init__(self, legacy, fresh=None):
        # regime -> network -> address -> (cluster id, size)
        self.clusters = {False: legacy, True: fresh or {}}
        self.lookups = []

    def contains_keyspace_mapping(self, network):
        return network in self.clusters[False]

    def keyspace_for_network_exists(self, network):
        return True

    def is_fresh_network(self, network):
        return network in self.clusters[True]

    def get_address_clusters(self, batch, network, fresh=False):
        addresses = list(batch["address"])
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

    def starmap(self, fn, items):
        return [fn(*item) for item in items]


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
