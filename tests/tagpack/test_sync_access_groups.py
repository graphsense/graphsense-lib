"""The access field of the sync config (public, private, group:<name>)."""

from __future__ import annotations

import click
import pytest
from click.testing import CliRunner

from graphsenselib.tagpack import cli

URL = "git@example.com:org/packs.git"


@pytest.mark.parametrize(
    "line, expected",
    [
        (URL, (URL, None, "private", None)),
        (f"{URL} main", (URL, "main", "private", None)),
        (f"{URL} main public", (URL, "main", "public", None)),
        (f"{URL} main private mention", (URL, "main", "private", "mention")),
        (f"{URL} main group:partner", (URL, "main", "partner", None)),
        (f"{URL}  main\tgroup:a_b-1 mention", (URL, "main", "a_b-1", "mention")),
    ],
)
def test_parse_repo_line(line, expected):
    assert tuple(cli._parse_repo_line(line)) == expected


@pytest.mark.parametrize(
    "access",
    ["pubilc", "Public", "partner", "group:", "group:a,b", "Group:a", "a b c"],
)
def test_bad_line_names_file_and_line(tmp_path, access):
    repos = tmp_path / "repos.config"
    repos.write_text(f"# comment\n\n{URL} main public\n{URL} main {access}\n")
    with pytest.raises(click.ClickException, match=r"repos\.config, line 4: "):
        cli._read_repos_file(str(repos))


@pytest.mark.parametrize("group", ["public", "develop"])
def test_groups_every_caller_sees_are_refused(group):
    with pytest.raises(ValueError, match="every caller sees group"):
        cli._parse_repo_line(f"{URL} main group:{group}")


def test_refused_groups_include_the_default_of_user_reports():
    config = pytest.importorskip("graphsenselib.web.config")
    field = config.GSRestConfig.model_fields["user_tag_reporting_acl_group"]
    assert field.default in cli._GROUPS_OPEN_TO_ALL


def _sync(tmp_path, monkeypatch, config):
    calls = []

    def invoke(self, callback, *args, **kwargs):
        calls.append((getattr(callback, "name", None), kwargs))

    monkeypatch.setattr(click.Context, "invoke", invoke)
    monkeypatch.setattr(cli, "_sync_repo", lambda *a, **k: None)
    repos = tmp_path / "repos.config"
    repos.write_text(config)
    try:
        cli._sync_impl(
            repos=str(repos),
            force=False,
            url="postgresql://unused",
            run_cluster_mapping_with_env=None,
            rerun_cluster_mapping_with_env=None,
            auto_rerun_cluster_mapping_with_env=None,
            cluster_staleness_sample_size=10,
            cluster_staleness_threshold=0.05,
            n_workers=1,
            no_validation=True,
            dont_update_quality_metrics=True,
            repo_cache_dir=str(tmp_path / "cache"),
        )
    except click.ClickException as e:
        return calls, e
    return calls, None


def test_sync_passes_the_group_to_the_insert(tmp_path, monkeypatch):
    calls, error = _sync(
        tmp_path,
        monkeypatch,
        f"{URL} main public\n{URL} main private mention\n{URL} main group:partner\n",
    )
    assert error is None
    inserts = [kw for _, kw in calls if "acl_group" in kw]
    assert [(kw["acl_group"], kw["public"]) for kw in inserts] == [
        ("public", True),
        ("private", False),
        ("partner", False),
    ]
    assert [kw.get("tag_type_default") for kw in inserts] == [None, "mention", None]


def test_sync_stops_before_importing_anything(tmp_path, monkeypatch):
    calls, error = _sync(
        tmp_path, monkeypatch, f"{URL} main public\n{URL} main pubilc\n"
    )
    assert "unknown access 'pubilc'" in str(error)
    assert calls == []


@pytest.mark.parametrize(
    "args, message",
    [
        (["--public", "--acl-group", "partner"], "either --public or --acl-group"),
        (["--acl-group", "a b"], "invalid access group"),
    ],
)
def test_insert_rejects_bad_group_options(tmp_path, args, message):
    result = CliRunner().invoke(
        cli.cli, ["tagpack", "insert", str(tmp_path), "-u", "postgresql://x", *args]
    )
    assert result.exit_code == 2
    assert message in result.output
