"""Options of the cluster mapping on the command line: `tagstore
insert-cluster-mappings` and the mapping step of `sync`.

DB-free: the mapping run and the sync steps are recorded, not executed.
"""

import inspect
import logging

import click
import pytest
from click.testing import CliRunner

pytest.importorskip("yaml_include", reason="PyYAML is required for tagpack tests")

from graphsenselib.tagpack import cli as tp_cli

_RUN_SIGNATURE = inspect.signature(tp_cli.insert_cluster_mapping)


@pytest.fixture
def runs(monkeypatch):
    """The arguments of every mapping run the command starts, by name."""
    calls = []

    def record(*args, **kwargs):
        bound = _RUN_SIGNATURE.bind(*args, **kwargs)
        bound.apply_defaults()
        calls.append(bound.arguments)

    monkeypatch.setattr(tp_cli, "insert_cluster_mapping", record)
    return calls


def _check_finds(monkeypatch, diverged):
    """The staleness check finds this many differing mappings among 100
    sampled ones, per entry: ``BTC`` is the legacy clustering of BTC and
    ``BTC[fresh]`` its fresh clustering."""
    per_network = {
        key: {"diverged": n, "checked": 100, "rate": n / 100}
        for key, n in diverged.items()
    }
    overall = sum(diverged.values()) / (100 * len(diverged))
    monkeypatch.setattr(
        tp_cli, "check_cluster_mapping_staleness", lambda **k: (overall, per_network)
    )


def _stale(monkeypatch, rate, regime="BTC[fresh]"):
    """The staleness check finds this divergence rate in the fresh clustering
    of BTC, or with ``regime="BTC"`` in its legacy clustering."""
    _check_finds(monkeypatch, {regime: round(rate * 100)})


def _insert_cluster_mappings(*options):
    return CliRunner().invoke(
        tp_cli.cli,
        ["tagstore", "insert-cluster-mappings", "-u", "postgresql://x", *options],
    )


def test_update_is_narrowed_by_default(runs):
    result = _insert_cluster_mappings("--update", "--staleness-sample-size", "50")

    assert result.exit_code == 0, result.output
    assert runs[0]["update"] is True
    assert runs[0]["fresh_only"] is True
    assert runs[0]["sample_size"] == 50


def test_recheck_stored_looks_everything_up_again(runs):
    result = _insert_cluster_mappings("--update", "--recheck-stored-cluster-mappings")

    assert result.exit_code == 0, result.output
    assert runs[0]["update"] is True
    assert runs[0]["fresh_only"] is False


def test_recheck_stored_alone_is_a_usage_error(runs):
    result = _insert_cluster_mappings("--recheck-stored-cluster-mappings")

    assert result.exit_code == 2
    assert "needs --update or --auto-rerun-if-stale" in result.output
    assert runs == []


@pytest.mark.parametrize("size", ["0", "-5"])
def test_a_sample_size_below_one_is_a_usage_error(runs, size):
    # no draw would mean no sample, and the rerun would trust every mapping
    result = _insert_cluster_mappings("--update", "--staleness-sample-size", size)

    assert result.exit_code == 2
    assert "--staleness-sample-size" in result.output
    assert runs == []


@pytest.mark.parametrize("rate, updates", [(0.5, True), (0.0, False)])
def test_the_update_a_stale_sample_starts_is_narrowed(runs, monkeypatch, rate, updates):
    _stale(monkeypatch, rate)

    result = _insert_cluster_mappings("--auto-rerun-if-stale")

    assert result.exit_code == 0, result.output
    assert runs[0]["update"] is updates
    assert runs[0]["fresh_only"] is updates


def test_recheck_stored_keeps_the_update_a_stale_sample_starts_full(runs, monkeypatch):
    _stale(monkeypatch, 0.5)

    result = _insert_cluster_mappings(
        "--auto-rerun-if-stale", "--recheck-stored-cluster-mappings"
    )

    assert result.exit_code == 0, result.output
    assert runs[0]["update"] is True
    assert runs[0]["fresh_only"] is False


def test_an_update_for_stale_legacy_mappings_is_not_narrowed(runs, monkeypatch, caplog):
    # the staleness check found what the narrowed update would only sample for
    _stale(monkeypatch, 0.5, regime="BTC")

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        result = _insert_cluster_mappings("--auto-rerun-if-stale")

    assert result.exit_code == 0, result.output
    assert runs[0]["update"] is True
    assert runs[0]["fresh_only"] is False
    assert "running full update" in caplog.text


def test_one_differing_legacy_mapping_below_the_threshold_keeps_the_update_full(
    runs, monkeypatch
):
    # the fresh clustering starts the update; the narrowed update would map a
    # network again in full for one differing mapping in its own sample
    _check_finds(monkeypatch, {"BTC": 3, "BTC[fresh]": 50})

    result = _insert_cluster_mappings("--auto-rerun-if-stale")

    assert result.exit_code == 0, result.output
    assert runs[0]["update"] is True
    assert runs[0]["fresh_only"] is False


def test_a_threshold_of_zero_narrows_the_update_when_no_legacy_mapping_differs(
    runs, monkeypatch
):
    _check_finds(monkeypatch, {"BTC": 0, "BTC[fresh]": 0})

    result = _insert_cluster_mappings(
        "--auto-rerun-if-stale", "--staleness-threshold", "0"
    )

    assert result.exit_code == 0, result.output
    assert runs[0]["update"] is True
    assert runs[0]["fresh_only"] is True


def test_a_narrowed_update_is_not_announced_as_a_full_one(runs, monkeypatch, caplog):
    _stale(monkeypatch, 0.5)

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        _insert_cluster_mappings("--auto-rerun-if-stale")

    assert "updating the fresh clustering only" in caplog.text
    assert "full update" not in caplog.text


# --- sync --------------------------------------------------------------------


@pytest.fixture
def mapping_step(monkeypatch):
    """The options `sync` gives its cluster mapping step."""
    steps = []

    def invoke(self, callback, *args, **kwargs):
        if callback is tp_cli.insert_cluster_mappings:
            steps.append(kwargs)

    monkeypatch.setattr(click.Context, "invoke", invoke)
    monkeypatch.setattr(tp_cli, "calc_quality_measures", lambda *a, **k: None)
    return steps


def _sync_impl(tmp_path, **options):
    repos = tmp_path / "repos.txt"
    repos.write_text("")
    kwargs = dict(
        run_cluster_mapping_with_env=None,
        rerun_cluster_mapping_with_env=None,
        auto_rerun_cluster_mapping_with_env=None,
        cluster_staleness_threshold=0.05,
    )
    kwargs.update(options)
    tp_cli._sync_impl(
        repos=str(repos),
        force=False,
        url="postgresql://unused",
        cluster_staleness_sample_size=10,
        n_workers=1,
        no_validation=True,
        dont_update_quality_metrics=False,
        repo_cache_dir=str(tmp_path / "cache"),
        **kwargs,
    )


def test_sync_narrows_a_rerun_by_default(tmp_path, mapping_step):
    _sync_impl(tmp_path, rerun_cluster_mapping_with_env="prod")

    assert mapping_step[0]["update"] is True
    assert mapping_step[0]["recheck_stored_cluster_mappings"] is False
    assert mapping_step[0]["staleness_sample_size"] == 10


def test_sync_rechecks_the_stored_mappings_on_request(tmp_path, mapping_step):
    _sync_impl(
        tmp_path,
        rerun_cluster_mapping_with_env="prod",
        recheck_stored_cluster_mappings=True,
    )

    assert mapping_step[0]["update"] is True
    assert mapping_step[0]["recheck_stored_cluster_mappings"] is True


def test_sync_maps_new_addresses_only_without_a_rerun(tmp_path, mapping_step):
    _sync_impl(tmp_path, run_cluster_mapping_with_env="prod")

    assert mapping_step[0]["update"] is False
    assert mapping_step[0]["recheck_stored_cluster_mappings"] is False


@pytest.mark.parametrize("rate, reruns", [(0.5, True), (0.0, False)])
def test_sync_narrows_the_rerun_the_staleness_check_starts(
    tmp_path, mapping_step, monkeypatch, rate, reruns
):
    _stale(monkeypatch, rate)

    _sync_impl(tmp_path, auto_rerun_cluster_mapping_with_env="prod")

    assert mapping_step[0]["update"] is reruns
    assert mapping_step[0]["recheck_stored_cluster_mappings"] is False


def test_sync_does_not_narrow_a_rerun_for_stale_legacy_mappings(
    tmp_path, mapping_step, monkeypatch, caplog
):
    _stale(monkeypatch, 0.5, regime="BTC")

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        _sync_impl(tmp_path, auto_rerun_cluster_mapping_with_env="prod")

    assert mapping_step[0]["update"] is True
    assert mapping_step[0]["recheck_stored_cluster_mappings"] is True
    assert "rerunning full cluster mapping" in caplog.text


def test_sync_keeps_the_rerun_full_for_one_differing_legacy_mapping(
    tmp_path, mapping_step, monkeypatch
):
    _check_finds(monkeypatch, {"BTC": 3, "BTC[fresh]": 50})

    _sync_impl(tmp_path, auto_rerun_cluster_mapping_with_env="prod")

    assert mapping_step[0]["update"] is True
    assert mapping_step[0]["recheck_stored_cluster_mappings"] is True


def test_sync_narrows_the_rerun_at_a_threshold_of_zero_when_no_legacy_mapping_differs(
    tmp_path, mapping_step, monkeypatch
):
    _check_finds(monkeypatch, {"BTC": 0, "BTC[fresh]": 0})

    _sync_impl(
        tmp_path,
        auto_rerun_cluster_mapping_with_env="prod",
        cluster_staleness_threshold=0.0,
    )

    assert mapping_step[0]["update"] is True
    assert mapping_step[0]["recheck_stored_cluster_mappings"] is False


def test_sync_does_not_announce_a_narrowed_rerun_as_a_full_one(
    tmp_path, mapping_step, monkeypatch, caplog
):
    _stale(monkeypatch, 0.5)

    with caplog.at_level(logging.INFO, logger="graphsenselib.tagpack.cli"):
        _sync_impl(tmp_path, auto_rerun_cluster_mapping_with_env="prod")

    assert "rerunning the cluster mapping of the fresh clustering only" in caplog.text
    assert "full cluster mapping" not in caplog.text


@pytest.fixture
def syncs(monkeypatch):
    """The arguments `sync` hands to its implementation."""
    calls = []
    monkeypatch.setattr(tp_cli, "_sync_impl", lambda **kwargs: calls.append(kwargs))
    return calls


def _sync(*options):
    return CliRunner().invoke(
        tp_cli.cli, ["sync", "-u", "postgresql://x", "--no-lock", *options]
    )


def test_sync_takes_the_recheck_flag_with_a_rerun(syncs):
    result = _sync(
        "--rerun-cluster-mapping-with-env",
        "prod",
        "--recheck-stored-cluster-mappings",
    )

    assert result.exit_code == 0, result.output
    assert syncs[0]["recheck_stored_cluster_mappings"] is True


def test_sync_does_not_recheck_the_stored_mappings_without_the_flag(syncs):
    result = _sync("--rerun-cluster-mapping-with-env", "prod")

    assert result.exit_code == 0, result.output
    assert syncs[0]["recheck_stored_cluster_mappings"] is False


@pytest.mark.parametrize("size", ["0", "-5"])
def test_sync_sample_size_below_one_is_a_usage_error(syncs, size):
    result = _sync(
        "--rerun-cluster-mapping-with-env",
        "prod",
        "--cluster-staleness-sample-size",
        size,
    )

    assert result.exit_code == 2
    assert "--cluster-staleness-sample-size" in result.output
    assert syncs == []


@pytest.mark.parametrize("options", [[], ["--run-cluster-mapping-with-env", "prod"]])
def test_sync_recheck_without_a_rerun_is_a_usage_error(syncs, options):
    result = _sync("--recheck-stored-cluster-mappings", *options)

    assert result.exit_code == 2
    assert "needs --rerun-cluster-mapping-with-env or" in result.output
    assert syncs == []
