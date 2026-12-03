"""Cluster mapping writes of the tagpack feeder, against a real Postgres.

The feeder looks every address up again on a full rerun, but most mappings
never change: an account-model address is its own cluster and a legacy cluster
keeps its id and size until the next full transform. A row that is already
stored with the same values must not be written again (each rewrite is a dead
row and WAL), and the caller must learn how many rows were new and how many
changed, so a run can say whether a regime moved at all.

Runs in its own database inside the shared Postgres container.
"""

import numpy as np
import pandas as pd
import psycopg2
import pytest

from graphsenselib.tagpack.tagstore import TagStore
from graphsenselib.tagstore.db.database import get_db_engine, init_database

DB_NAME = "cluster_mapping_writes"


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


@pytest.fixture
def store(store_url):
    with psycopg2.connect(store_url) as conn, conn.cursor() as cur:
        cur.execute(
            "TRUNCATE address, address_cluster_mapping, address_cluster_mapping_v2"
        )
    tagstore = TagStore(store_url, "public")
    yield tagstore
    tagstore.conn.close()


def _clusters(rows, network="BTC"):
    """A frame shaped like GraphSense.get_address_clusters plus the network."""
    return pd.DataFrame(
        {
            "address": [r[0] for r in rows],
            "address_id": np.arange(len(rows), dtype=np.int64),
            "cluster_id": np.array([r[1] for r in rows], dtype=np.int64),
            "no_addresses": pd.Series([r[2] for r in rows], dtype=object),
            "cluster_defining_address": [r[3] for r in rows],
            "network": network,
        }
    )


def _stored(store, table="address_cluster_mapping"):
    """address -> (cluster id, size, defining address, row version)."""
    store.cursor.execute(
        "SELECT address, gs_cluster_id, gs_cluster_no_addr, gs_cluster_def_addr, "
        f"xmin::text FROM {table} ORDER BY address"
    )
    rows = {r[0]: r[1:] for r in store.cursor.fetchall()}
    store.conn.commit()
    return rows


ROWS = [("a1", 7, 3, "a1"), ("a2", 7, 3, "a1"), ("a3", 9, None, "a3")]


def test_first_write_reports_every_row_as_new(store):
    assert store.insert_cluster_mappings(_clusters(ROWS)) == (3, 0)
    assert {a: v[:3] for a, v in _stored(store).items()} == {
        "a1": (7, 3, "a1"),
        "a2": (7, 3, "a1"),
        "a3": (9, None, "a3"),
    }


def test_unchanged_rows_are_not_written_again(store):
    store.insert_cluster_mappings(_clusters(ROWS))
    before = _stored(store)

    assert store.insert_cluster_mappings(_clusters(ROWS)) == (0, 0)

    # same row versions: Postgres did not write a new tuple for any of them
    assert _stored(store) == before


def test_changed_rows_are_counted_and_stored(store):
    store.insert_cluster_mappings(_clusters(ROWS))
    before = _stored(store)

    changed = [
        ("a1", 8, 3, "a1"),  # cluster id moved
        ("a2", 7, 3, "a1"),  # the same
        ("a3", 9, 4, "a3"),  # size was unknown
        ("a4", 5, 1, "a4"),  # new address
    ]
    assert store.insert_cluster_mappings(_clusters(changed)) == (1, 2)

    after = _stored(store)
    assert {a: v[:3] for a, v in after.items()} == {
        "a1": (8, 3, "a1"),
        "a2": (7, 3, "a1"),
        "a3": (9, 4, "a3"),
        "a4": (5, 1, "a4"),
    }
    assert after["a2"] == before["a2"]


def test_a_size_that_became_unknown_and_a_new_definer_count_as_changes(store):
    store.insert_cluster_mappings(_clusters(ROWS))

    changed = [("a1", 7, None, "a1"), ("a2", 7, 3, "a2"), ("a3", 9, None, "a3")]
    assert store.insert_cluster_mappings(_clusters(changed)) == (0, 2)

    assert {a: v[:3] for a, v in _stored(store).items()} == {
        "a1": (7, None, "a1"),
        "a2": (7, 3, "a2"),
        "a3": (9, None, "a3"),
    }


def test_the_same_address_under_another_network_is_another_row(store):
    store.insert_cluster_mappings(_clusters(ROWS, network="BTC"))
    assert store.insert_cluster_mappings(_clusters(ROWS, network="LTC")) == (3, 0)


def test_fresh_regime_writes_only_the_v2_table(store):
    assert store.insert_cluster_mappings(_clusters(ROWS), fresh=True) == (3, 0)
    assert _stored(store) == {}
    assert len(_stored(store, "address_cluster_mapping_v2")) == 3

    assert store.insert_cluster_mappings(_clusters(ROWS), fresh=True) == (0, 0)


def test_an_address_twice_in_one_batch_keeps_the_last_row(store):
    rows = [("a1", 7, 3, "a1"), ("a1", 8, 2, "a1")]
    assert store.insert_cluster_mappings(_clusters(rows)) == (1, 0)
    assert _stored(store)["a1"][:3] == (8, 2, "a1")


def test_an_empty_batch_writes_nothing(store):
    # get_address_clusters returns a frame without columns when nothing resolved
    assert store.insert_cluster_mappings(pd.DataFrame()) == (0, 0)
    assert _stored(store) == {}


def test_a_batch_larger_than_one_statement_is_counted_in_full(store):
    rows = [(f"b{i:05d}", i, 1, f"b{i:05d}") for i in range(2500)]
    assert store.insert_cluster_mappings(_clusters(rows)) == (2500, 0)
    rows[0] = ("b00000", 99999, 1, "b00000")
    rows[2499] = ("b02499", 99998, 1, "b02499")
    assert store.insert_cluster_mappings(_clusters(rows)) == (0, 2)


# The address table's is_mapped flag: an address with it set is skipped by
# runs that map only what is new. A mapping without a cluster size is not
# finished (the size read found no row, usually only for a moment), so its
# address must stay unflagged and be looked up again.


def _add_addresses(store, rows):
    for address, is_mapped in rows:
        store.cursor.execute(
            "INSERT INTO address (network, address, is_mapped) VALUES ('BTC', %s, %s)",
            (address, is_mapped),
        )
    store.conn.commit()


def _flags(store):
    store.cursor.execute("SELECT address, is_mapped FROM address ORDER BY address")
    flags = dict(store.cursor.fetchall())
    store.conn.commit()
    return flags


def test_finish_flags_only_addresses_with_a_known_cluster_size(store):
    _add_addresses(store, [("a1", False), ("a2", False), ("a3", False)])
    store.insert_cluster_mappings(
        _clusters([("a1", 7, 3, "a1"), ("a3", 9, None, "a3")])
    )

    store.finish_mappings_update(["BTC"])

    # a2 has no mapping at all, a3 one without a size
    assert _flags(store) == {"a1": True, "a2": False, "a3": False}


def test_a_size_that_became_unknown_clears_the_flag_until_it_is_known_again(store):
    _add_addresses(store, [("a1", True), ("a2", True)])
    store.insert_cluster_mappings(_clusters([("a1", 7, 3, "a1"), ("a2", 7, 3, "a1")]))

    store.insert_cluster_mappings(_clusters([("a1", 7, None, "a1")]))
    assert _flags(store) == {"a1": False, "a2": True}

    store.insert_cluster_mappings(_clusters([("a1", 7, 3, "a1")]))
    store.finish_mappings_update(["BTC"])
    assert _flags(store) == {"a1": True, "a2": True}


def test_a_stored_unknown_size_clears_the_flag_of_its_address(store):
    # a mapping stored without a size by an earlier version, flagged as done
    _add_addresses(store, [("a1", True)])
    store.cursor.execute(
        "INSERT INTO address_cluster_mapping (address, network, gs_cluster_id, "
        "gs_cluster_def_addr, gs_cluster_no_addr) VALUES ('a1', 'BTC', 7, 'a1', NULL)"
    )
    store.conn.commit()

    # the lookup still finds no size: nothing to write, but not done either
    assert store.insert_cluster_mappings(_clusters([("a1", 7, None, "a1")])) == (0, 0)
    assert _flags(store) == {"a1": False}


def test_an_unknown_fresh_size_leaves_the_flag_alone(store):
    # the flag belongs to the legacy mapping; fresh mappings are looked up
    # again on every full run anyway
    _add_addresses(store, [("a1", True)])
    store.insert_cluster_mappings(_clusters([("a1", 7, None, "a1")]), fresh=True)
    assert _flags(store) == {"a1": True}
