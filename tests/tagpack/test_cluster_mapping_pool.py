"""The worker pool of a cluster-mapping run: it gets the batches as its workers
need them, not all at once, and like ``Pool.starmap`` it maps every batch
before it raises the first error.

A pool that stops finishing batches says so, is replaced, and its unfinished
batches run again; after too many replacements the run fails.

The pool runs on threads (``multiprocessing.pool.ThreadPool``), without fork.
"""

import threading
import time
from multiprocessing.pool import ThreadPool

import pytest

pytest.importorskip("yaml_include", reason="PyYAML is required for tagpack tests")

from graphsenselib.tagpack import cli as tp_cli


@pytest.fixture(autouse=True)
def thread_pool(monkeypatch):
    monkeypatch.setattr(
        tp_cli, "Pool", lambda processes, maxtasksperchild: ThreadPool(processes)
    )


def test_the_pool_gets_only_a_few_batches_ahead_of_its_workers():
    finished, ahead = [], []

    def work(i):
        time.sleep(0.002)
        finished.append(i)
        return i * 10

    def workpackages():
        for i in range(100):
            # handed to the pool and not finished, before this one is made
            ahead.append(i - len(finished))
            yield (i,)

    results = tp_cli._map_in_pool(work, workpackages(), processes=2, in_flight=4)

    assert results == [i * 10 for i in range(100)]
    assert max(ahead) <= 4


def test_the_pool_maps_every_batch_before_it_raises_the_first_error():
    mapped = []

    def work(i):
        if i in (3, 7):
            raise ValueError(f"batch {i} failed")
        mapped.append(i)
        return i

    with pytest.raises(ValueError, match="batch 3 failed"):
        tp_cli._map_in_pool(work, ((i,) for i in range(10)), processes=2, in_flight=4)

    assert sorted(mapped) == [0, 1, 2, 4, 5, 6, 8, 9]


@pytest.mark.parametrize(("interval", "lines"), [(0, 10), (3600, 0)])
def test_the_pool_logs_its_progress_at_intervals(monkeypatch, caplog, interval, lines):
    monkeypatch.setattr(tp_cli, "POOL_PROGRESS_INTERVAL_S", interval)

    with caplog.at_level("INFO", logger=tp_cli.logger.name):
        tp_cli._map_in_pool(
            lambda i: i, ((i,) for i in range(10)), processes=2, in_flight=4
        )

    progress = [m for m in caplog.messages if "batches finished after" in m]
    assert len(progress) == lines
    if lines:
        assert progress[-1].startswith("10 batches finished after ")


@pytest.fixture
def quick_stall(monkeypatch):
    """A pool counts as stalled after 0.2s without a finished batch."""
    monkeypatch.setattr(tp_cli, "POOL_POLL_INTERVAL_S", 0.02)
    monkeypatch.setattr(tp_cli, "POOL_PROGRESS_INTERVAL_S", 0.05)
    monkeypatch.setattr(tp_cli, "POOL_STALL_TIMEOUT_S", 0.2)
    monkeypatch.setattr(tp_cli, "POOL_TERMINATE_GRACE_S", 0.2)
    release = threading.Event()
    yield release
    release.set()  # let the hanging pool threads end


def test_a_stalled_pool_is_replaced_and_its_batches_run_again(quick_stall, caplog):
    calls = []

    def work(i):
        calls.append(i)
        if i == 3 and calls.count(3) == 1:
            quick_stall.wait()  # hangs in its first pool only
        return i * 10

    with caplog.at_level("INFO", logger=tp_cli.logger.name):
        results = tp_cli._map_in_pool(
            work,
            ((i,) for i in range(8)),
            processes=2,
            in_flight=4,
            describe=lambda wp: f"batch {wp[0]}",
        )

    assert results == [i * 10 for i in range(8)]
    assert calls.count(3) == 2
    waiting = [m for m in caplog.messages if m.startswith("No batch finished for")]
    assert any("1 running, the longest for" in m and "(batch 3)" in m for m in waiting)
    assert any("restart 1 of 2" in m for m in waiting)


def test_a_pool_that_stalls_again_and_again_fails_the_run(quick_stall, monkeypatch):
    monkeypatch.setattr(tp_cli, "POOL_STALL_RESTARTS", 1)
    calls = []

    def work(i):
        calls.append(i)
        if i == 1:
            quick_stall.wait()
        return i

    with pytest.raises(tp_cli.PoolStalledError, match="already replaced 1 times"):
        tp_cli._map_in_pool(work, ((i,) for i in range(3)), processes=2, in_flight=2)

    assert calls.count(1) == 2


def test_a_slow_start_of_the_workpackages_is_no_stall(quick_stall):
    def workpackages():
        time.sleep(0.4)  # longer than the stall timeout, before any batch runs
        yield from ((i,) for i in range(3))

    assert tp_cli._map_in_pool(
        lambda i: i, workpackages(), processes=2, in_flight=2
    ) == [0, 1, 2]


def test_a_batch_arms_and_cancels_the_stack_dump(monkeypatch):
    armed, cancelled = [], []
    monkeypatch.setattr(
        tp_cli.faulthandler,
        "dump_traceback_later",
        lambda seconds, repeat: armed.append((seconds, repeat)),
    )
    monkeypatch.setattr(
        tp_cli.faulthandler,
        "cancel_dump_traceback_later",
        lambda: cancelled.append(True),
    )
    monkeypatch.setattr(
        tp_cli, "_insert_cluster_mapping_attempts", lambda *args: ("BTC", {})
    )

    assert tp_cli.insert_cluster_mapping_wp("BTC", {}, None, [], False) == ("BTC", {})
    assert armed == [(tp_cli.CLUSTER_MAPPING_BATCH_STACK_DUMP_AFTER_S, True)]
    assert cancelled == [True]
