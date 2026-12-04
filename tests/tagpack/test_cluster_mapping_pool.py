"""The worker pool of a cluster-mapping run: it gets the batches as its workers
need them, not all at once, and like ``Pool.starmap`` it maps every batch
before it raises the first error.

The pool runs on threads (``multiprocessing.pool.ThreadPool``), without fork.
"""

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
