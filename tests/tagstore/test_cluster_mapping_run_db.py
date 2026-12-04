"""Whole cluster-mapping runs of the tagpack feeder, against a real Postgres.

The graph datastore is a fake that holds the current clusters, and the worker
pool runs the batches inline. The tagstore, its statements and the run are
the real ones: a test looks at what a run leaves in the address table and in
the two mapping tables.

Runs in its own database inside the shared Postgres container.
"""

from types import SimpleNamespace
import logging

import pandas as pd
import psycopg2
import pytest

pytest.importorskip("yaml_include", reason="PyYAML is required for tagpack tests")

from graphsenselib.tagpack import cli as tp_cli
from graphsenselib.tagstore.db.database import get_db_engine, init_database

DB_NAME = "cluster_mapping_runs"
MAPPING_TABLES = {False: "address_cluster_mapping", True: "address_cluster_mapping_v2"}


def _with_db(url: str, name: str) -> str:
    base, _ = url.rsplit("/", 1)
    return f"{base}/{name}"


@pytest.fixture(scope="module")
def store_url(db_setup):
    admin = psycopg2.connect(db_setup["db_connection_string"])
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {DB_NAME}")
        cur.execute(f"CREATE DATABASE {DB_NAME}")
    admin.close()
    engine = get_db_engine(_with_db(db_setup["db_connection_string_psycopg2"], DB_NAME))
    init_database(engine)
    engine.dispose()
    return _with_db(db_setup["db_connection_string"], DB_NAME)


class _Graph:
    """Current clusters of the graph datastore, per regime and network."""

    def __init__(self, legacy, fresh=None):
        # regime -> network -> address -> (cluster id, size)
        self.clusters = {False: legacy, True: fresh or {}}
        # (network, regime): each entry makes one lookup fail
        self.failing = []

    def contains_keyspace_mapping(self, network):
        return network in self.clusters[False]

    def keyspace_for_network_exists(self, network):
        return True

    def is_fresh_network(self, network):
        return network in self.clusters[True]

    def get_address_clusters(self, batch, network, fresh=False):
        if (network, fresh) in self.failing:
            self.failing.remove((network, fresh))
            raise RuntimeError("the lookup timed out")
        known = self.clusters[fresh][network]
        found = [a for a in batch["address"] if a in known]
        if not found:
            return pd.DataFrame()
        return pd.DataFrame(
            {
                "address": found,
                "address_id": range(len(found)),
                "cluster_id": [known[a][0] for a in found],
                "no_addresses": pd.Series([known[a][1] for a in found], dtype=object),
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


def _load(url, addresses, legacy=None, fresh=None):
    """Replace the content of the address table and the two mapping tables.

    addresses: (network, address) -> is_mapped; legacy and fresh:
    (network, address) -> (cluster id, size).
    """
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute("SET lock_timeout = '10s'")
        cur.execute(
            "TRUNCATE address, address_cluster_mapping, address_cluster_mapping_v2"
        )
        for (network, address), is_mapped in addresses.items():
            cur.execute(
                "INSERT INTO address (network, address, is_mapped) VALUES (%s, %s, %s)",
                (network, address, is_mapped),
            )
        for is_fresh, mappings in ((False, legacy or {}), (True, fresh or {})):
            for (network, address), (cluster_id, size) in mappings.items():
                cur.execute(
                    f"INSERT INTO {MAPPING_TABLES[is_fresh]} (address, network, "
                    "gs_cluster_id, gs_cluster_def_addr, gs_cluster_no_addr) "
                    "VALUES (%s, %s, %s, %s, %s)",
                    (address, network, cluster_id, address, size),
                )


def _stored(url):
    """What the store holds: the flags, the legacy and the fresh mappings."""
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute("SELECT network, address, is_mapped FROM address")
        state = {"flags": {(n, a): flag for n, a, flag in cur.fetchall()}}
        for name, table in (("legacy", False), ("fresh", True)):
            cur.execute(
                "SELECT network, address, gs_cluster_id, gs_cluster_no_addr "
                f"FROM {MAPPING_TABLES[table]}"
            )
            state[name] = {(n, a): (cid, size) for n, a, cid, size in cur.fetchall()}
    return state


def _run(monkeypatch, url, graph, **kwargs):
    monkeypatch.setattr(tp_cli, "GraphSense", lambda *a, **kw: graph)
    monkeypatch.setattr(tp_cli, "Pool", _InlinePool)
    monkeypatch.setattr(
        tp_cli, "load_ks_mapping", lambda args: {n: {} for n in graph.clusters[False]}
    )
    monkeypatch.setattr(tp_cli, "CLUSTER_MAPPING_RETRY_DELAY_S", 0)
    params = dict(
        url=url,
        schema="public",
        db_nodes=["x"],
        cassandra_username=None,
        cassandra_password=None,
        ks_file=None,
        use_gs_lib_config_env="prod",
        update=True,
    )
    params.update(kwargs)
    tp_cli.insert_cluster_mapping(**params)


# A rerun of the fresh clustering only must leave the store as a full rerun
# does. BTC stands for a network with both clusterings, ETH for an
# account-model network.


def _a_running_system(url):
    """A store after some nights, and the graph datastore of today."""
    _load(
        url,
        addresses={
            ("BTC", "b1"): True,
            ("BTC", "b2"): True,
            ("BTC", "b_new"): False,
            ("BTC", "b_not_on_chain"): False,
            ("ETH", "e1"): True,
            ("ETH", "e_new"): False,
        },
        legacy={("BTC", "b1"): (7, 3), ("BTC", "b2"): (8, 2), ("ETH", "e1"): (1, 1)},
        fresh={("BTC", "b1"): (70, 2), ("BTC", "b2"): (80, 2)},
    )
    return _Graph(
        legacy={
            "BTC": {"b1": (7, 3), "b2": (8, 2), "b_new": (9, 1)},
            "ETH": {"e1": (1, 1), "e_new": (2, 1)},
        },
        # the fresh clusters of b1 and b2 merged since the last run
        fresh={"BTC": {"b1": (70, 4), "b2": (70, 4), "b_new": (90, 1)}},
    )


def test_fresh_only_leaves_a_running_system_as_a_full_rerun_does(
    monkeypatch, store_url
):
    _run(monkeypatch, store_url, _a_running_system(store_url))
    after_a_full_rerun = _stored(store_url)

    _run(monkeypatch, store_url, _a_running_system(store_url), fresh_only=True)

    assert after_a_full_rerun == {
        "flags": {
            ("BTC", "b1"): True,
            ("BTC", "b2"): True,
            ("BTC", "b_new"): True,
            ("BTC", "b_not_on_chain"): False,
            ("ETH", "e1"): True,
            ("ETH", "e_new"): True,
        },
        "legacy": {
            ("BTC", "b1"): (7, 3),
            ("BTC", "b2"): (8, 2),
            ("BTC", "b_new"): (9, 1),
            ("ETH", "e1"): (1, 1),
            ("ETH", "e_new"): (2, 1),
        },
        "fresh": {
            ("BTC", "b1"): (70, 4),
            ("BTC", "b2"): (70, 4),
            ("BTC", "b_new"): (90, 1),
        },
    }
    assert _stored(store_url) == after_a_full_rerun


def _a_store_of_an_older_version(url):
    """Versions that set the flag of every address of a mapped network, also
    of one whose mapping was missing or had no cluster size, left such flags
    behind, and no run clears a flag."""
    _load(
        url,
        addresses={
            ("BTC", "b1"): True,
            ("BTC", "b_flagged"): True,  # no mapping in either regime
            ("BTC", "b_no_size"): True,
            ("ETH", "e1"): True,
            ("ETH", "e_flagged"): True,  # no mapping
            ("ETH", "e_no_size"): True,
        },
        legacy={
            ("BTC", "b1"): (7, 3),
            ("BTC", "b_no_size"): (25, None),
            ("ETH", "e1"): (1, 1),
            ("ETH", "e_no_size"): (5, None),
        },
        fresh={("BTC", "b1"): (70, 2), ("BTC", "b_no_size"): (65, 1)},
    )
    return _Graph(
        legacy={
            "BTC": {"b1": (7, 3), "b_flagged": (26, 1), "b_no_size": (25, 7)},
            "ETH": {"e1": (1, 1), "e_flagged": (2, 1), "e_no_size": (5, 1)},
        },
        fresh={"BTC": {"b1": (70, 2), "b_flagged": (66, 1), "b_no_size": (65, 1)}},
    )


def test_fresh_only_maps_what_an_older_version_flagged_without_a_mapping(
    monkeypatch, store_url
):
    _run(monkeypatch, store_url, _a_store_of_an_older_version(store_url))
    after_a_full_rerun = _stored(store_url)

    _run(
        monkeypatch, store_url, _a_store_of_an_older_version(store_url), fresh_only=True
    )

    assert after_a_full_rerun["legacy"] == {
        ("BTC", "b1"): (7, 3),
        ("BTC", "b_flagged"): (26, 1),
        ("BTC", "b_no_size"): (25, 7),
        ("ETH", "e1"): (1, 1),
        ("ETH", "e_flagged"): (2, 1),
        ("ETH", "e_no_size"): (5, 1),
    }
    assert after_a_full_rerun["fresh"] == {
        ("BTC", "b1"): (70, 2),
        ("BTC", "b_flagged"): (66, 1),
        ("BTC", "b_no_size"): (65, 1),
    }
    assert _stored(store_url) == after_a_full_rerun


def test_fresh_only_maps_a_flagged_address_once_the_graph_datastore_knows_it(
    monkeypatch, store_url
):
    # flagged by an older version, and not on the chain yet
    _load(
        store_url,
        addresses={("ETH", "e1"): True, ("ETH", "e_later"): True},
        legacy={("ETH", "e1"): (1, 1)},
    )
    graph = _Graph(legacy={"ETH": {"e1": (1, 1)}})
    _run(monkeypatch, store_url, graph, fresh_only=True)
    assert _stored(store_url)["legacy"] == {("ETH", "e1"): (1, 1)}

    graph.clusters[False]["ETH"]["e_later"] = (2, 1)
    _run(monkeypatch, store_url, graph, fresh_only=True)

    assert _stored(store_url)["legacy"] == {
        ("ETH", "e1"): (1, 1),
        ("ETH", "e_later"): (2, 1),
    }


def test_a_retried_batch_reports_what_its_failed_attempt_stored(
    monkeypatch, caplog, store_url
):
    graph = _a_running_system(store_url)
    # the legacy mappings of the batch are stored when its fresh lookup fails
    graph.failing.append(("BTC", True))

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        _run(monkeypatch, store_url, graph)

    assert "BTC cluster mappings: 3 resolved, 1 new, 0 changed" in caplog.text
    assert "BTC fresh cluster mappings: 3 resolved, 1 new, 2 changed" in caplog.text
    assert _stored(store_url)["legacy"][("BTC", "b_new")] == (9, 1)
