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


def _row_locks(store, table):
    """address -> xmax: 0 unless a transaction updated or locked the row."""
    store.cursor.execute(f"SELECT address, xmax::text FROM {table} ORDER BY address")
    locks = dict(store.cursor.fetchall())
    store.conn.commit()
    return locks


@pytest.mark.parametrize("fresh", [False, True])
def test_unchanged_rows_are_not_locked(store, fresh):
    # An upsert locks every stored row it conflicts with, also when its
    # condition then leaves the row alone: a WAL record and a dirty page per
    # row. A row that is stored with the same values must not reach it.
    table = "address_cluster_mapping_v2" if fresh else "address_cluster_mapping"
    store.insert_cluster_mappings(_clusters(ROWS), fresh=fresh)

    assert store.insert_cluster_mappings(_clusters(ROWS), fresh=fresh) == (0, 0)

    assert _row_locks(store, table) == {"a1": "0", "a2": "0", "a3": "0"}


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


# What a run reads when it looks up again only what can change (the fresh
# clustering): the addresses to load, and a sample of stored legacy mappings
# to compare with the graph datastore.


def _add(store, network, address, is_mapped):
    store.cursor.execute(
        "INSERT INTO address (network, address, is_mapped) VALUES (%s, %s, %s)",
        (network, address, is_mapped),
    )
    store.conn.commit()


def _map(store, network, rows):
    store.insert_cluster_mappings(
        _clusters([(a, cid, size, a) for a, cid, size in rows], network=network)
    )


def test_addresses_to_map_are_the_unmapped_ones_and_whole_networks_on_request(store):
    _add(store, "BTC", "b1", True)
    _add(store, "BTC", "b2", False)
    _add(store, "ETH", "e1", True)
    _add(store, "ETH", "e2", False)
    _add(store, "BSC", "s1", False)  # not among the networks of the run
    _map(store, "BTC", [("b1", 7, 3)])
    _map(store, "ETH", [("e1", 1, 1)])

    rows = set(store.get_addresses_to_map(["BTC", "ETH"], ["BTC"]))

    assert rows == {("b1", "BTC", True), ("b2", "BTC", False), ("e2", "ETH", False)}


def test_addresses_to_map_without_a_whole_network(store):
    _add(store, "BTC", "b1", True)
    _add(store, "BTC", "b2", False)
    _map(store, "BTC", [("b1", 7, 3)])

    assert list(store.get_addresses_to_map(["BTC"], [])) == [("b2", "BTC", False)]


def test_addresses_to_map_go_by_the_stored_mapping_and_not_by_the_flag(store):
    # Versions that set the flag of every address of a mapped network left
    # flags without a finished mapping behind, and no run clears a flag.
    _add(store, "ETH", "e_flagged", True)  # no mapping
    _add(store, "ETH", "e_no_size", False)
    _add(store, "ETH", "e_not_flagged", False)  # mapped by a run that did not end
    _add(store, "BTC", "b_flagged", True)  # no mapping, in a whole network
    _map(store, "ETH", [("e_no_size", 5, None), ("e_not_flagged", 6, 1)])
    store.cursor.execute(
        "UPDATE address SET is_mapped = true WHERE address = 'e_no_size'"
    )
    store.conn.commit()

    rows = set(store.get_addresses_to_map(["BTC", "ETH"], ["BTC"]))

    assert rows == {
        ("e_flagged", "ETH", False),
        ("e_no_size", "ETH", False),
        ("b_flagged", "BTC", False),
    }


def test_a_random_sample_spreads_over_the_stored_mappings_of_one_network(store):
    btc = [(f"b{i:02d}", 10 * i, 2) for i in range(1, 31)]
    _map(store, "BTC", btc)
    _map(store, "BTC", [("b_no_size", 155, None)])
    _map(store, "LTC", [(f"l{i}", 10 * i + 5, 2) for i in range(1, 6)])

    sample = set(store.get_cluster_mapping_random_sample("BTC", 2000))

    # Every draw starts at a random cluster id and takes the next stored one,
    # so 2000 draws reach each id that has a gap of ten ids before it. The
    # lowest id has none: only a draw of exactly that id takes it. Mappings
    # without a size are left out: they are looked up again anyway.
    assert set(btc[1:]) <= sample <= set(btc)


def test_a_draw_that_lands_on_a_mapping_without_a_size_gives_no_row(store):
    # A draw reads the one mapping it lands on. If it went on to the next
    # mapping with a size, each draw would read through every unfinished
    # mapping in between.
    _map(store, "BTC", [(f"b{i:04d}", i, None) for i in range(1, 1001)])
    _map(store, "BTC", [("b_sized", 1001, 2)])

    samples = [store.get_cluster_mapping_random_sample("BTC", 1) for _ in range(20)]

    assert [] in samples
    assert all(sample in ([], [("b_sized", 1001, 2)]) for sample in samples)


def test_a_random_sample_has_at_most_the_asked_number_of_rows(store):
    _map(store, "BTC", [(f"b{i:02d}", 10 * i, 2) for i in range(1, 31)])

    sample = store.get_cluster_mapping_random_sample("BTC", 5)

    assert 1 <= len(sample) <= 5
    assert len(set(sample)) == len(sample)


def test_a_random_sample_takes_one_address_of_a_cluster(store):
    _map(store, "BTC", [(f"b{i:02d}", 7, 30) for i in range(30)])

    assert len(store.get_cluster_mapping_random_sample("BTC", 100)) == 1


def test_a_random_sample_of_a_network_without_mappings_is_empty(store):
    _map(store, "BTC", [("b1", 7, 3)])

    assert store.get_cluster_mapping_random_sample("LTC", 100) == []


# A run after a big load reads hundreds of millions of address rows. The client
# must hold one page of them at a time, and the server must not keep a snapshot
# open while the run maps them, which takes hours.


@pytest.mark.parametrize(
    "load",
    [
        lambda store: store.get_addresses(update_existing=True),
        lambda store: store.get_addresses_to_map(["BTC"], ["BTC"]),
    ],
    ids=["all addresses", "addresses to map"],
)
def test_the_addresses_of_a_run_wait_on_the_server_without_a_snapshot(
    store, store_url, load
):
    for i in range(5):
        _add(store, "BTC", f"b{i}", False)

    rows = load(store)
    first = next(rows)
    with psycopg2.connect(store_url) as other, other.cursor() as cur:
        cur.execute(
            "SELECT backend_xmin FROM pg_stat_activity WHERE pid = %s",
            (store.conn.get_backend_pid(),),
        )
        (snapshot_horizon,) = cur.fetchone()
    other.close()
    store.cursor.execute("SELECT count(*) FROM pg_cursors WHERE is_holdable")
    (held_while_reading,) = store.cursor.fetchone()
    rest = list(rows)
    store.cursor.execute("SELECT count(*) FROM pg_cursors")
    (open_after_reading,) = store.cursor.fetchone()

    assert snapshot_horizon is None
    assert held_while_reading == 1
    assert open_after_reading == 0
    assert {first[0], *(row[0] for row in rest)} == {f"b{i}" for i in range(5)}
