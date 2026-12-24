# ruff: noqa: T201
import faulthandler
import hashlib
import json
import os
import pathlib
import queue
import re
import shutil
import sys
import tempfile
import threading
import time
import traceback
from collections import Counter, defaultdict, deque
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import Pool, cpu_count

import click
import giturlparse as gup
import pandas as pd
import yaml
from git import GitCommandError, Repo
from tabulate import tabulate
from yaml.parser import ParserError, ScannerError

from graphsenselib.tagpack import UniqueKeyLoader, get_version
from graphsenselib.tagpack.address_check import REPORT_HEADER
from graphsenselib.tagpack.actorpack import Actor, ActorPack
from graphsenselib.tagpack.actorpack_schema import ActorPackSchema
from graphsenselib.tagpack.graphsense import GraphSense
from graphsenselib.tagpack.tagpack import (
    TagPack,
    TagPackFileError,
    collect_tagpack_files,
    get_last_commit_times,
    get_repository,
    exit_if_repo_modified,
    get_uri_for_tagpack,
)
from graphsenselib.tagpack.tagpack_schema import TagPackSchema, ValidationError
from graphsenselib.tagpack.tagstore import InsertTagpackWorker, TagStore
from graphsenselib.tagpack.utils import strip_empty, normalize_id
from graphsenselib.tagpack.constants import (
    CONFIG_FILE,
    DEFAULT_CONFIG,
    DEFAULT_SCHEMA,
)
from graphsenselib.tagstore.cli import tagstore
from graphsenselib.tagpack.taxonomy import _load_taxonomies, _load_taxonomy
from graphsenselib.monitoring.notifications import send_msg_to_topic
from graphsenselib.utils.locking import create_lock, LockAcquisitionError
from graphsenselib.utils.rest_utils import is_eth_like
import logging
from contextlib import contextmanager
from typing import NamedTuple, Optional, Tuple
from urllib.parse import urlparse

logger = logging.getLogger(__name__)


ACL_GROUP_PREFIX = "group:"
# Groups every REST caller sees: "public" and, by default, the group of
# user-reported tags (`user_tag_reporting_acl_group` of the REST config).
_GROUPS_OPEN_TO_ALL = ("public", "develop")
_ACL_GROUP_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")


def _check_acl_group(name: str) -> str:
    if not _ACL_GROUP_NAME.fullmatch(name):
        raise ValueError(
            f"invalid access group '{name}' (letters, digits, '-' and '_' only)"
        )
    return name


class RepoToSync(NamedTuple):
    url: str
    branch: Optional[str]
    acl_group: str
    tag_type_default: Optional[str]


def _parse_repo_line(line: str) -> RepoToSync:
    """`<url> [<branch> [public|private|group:<name> [<tag type default>]]]`

    An unknown access keyword is an error: importing the repo as private
    instead would show its tags to every caller with private access."""
    url, *rest = line.split()
    if len(rest) > 3:
        raise ValueError("too many fields")
    branch, access, tag_type_default = rest + [None] * (3 - len(rest))
    if access is None:
        acl_group = "private"
    elif access in ("public", "private"):
        acl_group = access
    elif access.startswith(ACL_GROUP_PREFIX):
        acl_group = _check_acl_group(access.removeprefix(ACL_GROUP_PREFIX))
        if acl_group in _GROUPS_OPEN_TO_ALL:
            raise ValueError(f"every caller sees group '{acl_group}', use another name")
    else:
        raise ValueError(
            f"unknown access '{access}', use public, private or group:<name>"
        )
    return RepoToSync(url, branch, acl_group, tag_type_default)


def _read_repos_file(path: str) -> list[RepoToSync]:
    """The repos of a sync config; comments and empty lines are skipped. A bad
    line fails the whole file, before anything is imported."""
    repos = []
    with open(path, "r") as f:
        for number, line in enumerate(f, start=1):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            try:
                repos.append(_parse_repo_line(line))
            except ValueError as e:
                raise click.ClickException(f"{path}, line {number}: {e}") from e
    return repos


@contextmanager
def _timed_phase(name: str):
    """Bracket a sync sub-step with INFO start/done lines + wall-clock.

    Used by `tagpack-tool sync` so an operator can read the log and see
    where time actually went on a multi-repo / multi-step run, without
    having to attach a profiler or time things by hand.
    """
    logger.info("%s ...", name)
    t0 = time.perf_counter()
    try:
        yield
    finally:
        logger.info("%s done in %.2fs", name, time.perf_counter() - t0)


DEFAULT_ACTORPACK_URL = "https://raw.githubusercontent.com/graphsense/graphsense-tagpacks/master/actors/graphsense.actorpack.yaml"


def override_postgres_url(url):
    def_url, url_msg = read_url_from_env()
    if not url:
        url = def_url
    if not url:
        logger.warning(url_msg)
        click.echo("No postgresql URL connection was provided. Exiting.")
        sys.exit(1)
    return url


def _load_config(cfile):
    if cfile is None or not os.path.isfile(cfile):
        return DEFAULT_CONFIG
    return yaml.safe_load(open(cfile, "r"))


def read_url_from_env():
    """
    Read environment variables from the OS, and build a postgresql connection
    URL. If the URL cannot be built, return None and an error message.
    """
    ev = dict(os.environ)
    try:
        url = f"postgresql://{ev['POSTGRES_USER']}:{ev['POSTGRES_PASSWORD']}"
        port = ev.get("POSTGRES_PORT") or "5432"
        url += f"@{ev['POSTGRES_HOST']}:{port}/{ev['POSTGRES_DB']}"
        msg = ""
    except KeyError:
        fields = ["USER", "PASSWORD", "HOST", "DB"]
        miss = {f"POSTGRES_{a}" for a in fields}
        miss -= set(ev.keys())
        msg = (
            "Unable to build postgresql URL: required environment variables "
            "(POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_HOST, POSTGRES_DB) not found: "
            + ", ".join(miss)
        )
        url = None
    return url, msg


def show_version():
    return f"GraphSense TagPack management tool {get_version()}"


def remove_generic(name: str) -> str:
    """Remove common domain extensions and generic words from actor names"""
    extensions = [
        "com",
        "net",
        "io",
        "org",
        "finance",
        "protocol",
        "exchange",
        "swap",
        "dex",
        "fi",
    ]
    for ext in extensions:
        if name.endswith(ext):
            name = name[: -len(ext)]
    return name


def find_similar_actors(
    actor_id: str, existing_actors: list, threshold: int = 80, limit: int = 5
):
    """Find similar actors using fuzzy matching on normalized IDs"""
    from rapidfuzz import process, fuzz

    actor_normalized = remove_generic(normalize_id(actor_id))

    # Normalize existing actor IDs, try to match on existing actors or versions without generic words
    candidates = [remove_generic(normalize_id(a)) for a in existing_actors] + [
        normalize_id(actor_id) for a in existing_actors
    ]

    normalized_without_generic = [
        remove_generic(normalize_id(a)) for a in existing_actors
    ]
    normalized_with_generic = [normalize_id(a) for a in existing_actors]

    # make them unique and map them to the original actor ids
    candidates_with_original = [
        (a, b)
        for a, b in zip(
            normalized_without_generic + normalized_with_generic,
            existing_actors + existing_actors,
        )
    ]
    # dedupe in the first argument

    # should be deduped here:
    candidate_to_original = {c[0]: c[1] for c in candidates_with_original}
    candidates = list(candidate_to_original.keys())
    originals = list(candidate_to_original.values())

    # Find best matches
    matches = process.extract(
        actor_normalized, candidates, scorer=fuzz.ratio, limit=limit
    )
    # Filter by threshold and return original IDs
    similar = []
    for _, score, idx in matches:
        if score >= threshold:
            similar.append((originals[idx], score))

    return similar


def load_actorpack_for_validation(actorpack_path, config):
    """Load and validate actorpack for actor checking"""
    import requests

    def _is_http_url(path):
        return isinstance(path, str) and path.startswith(("http://", "https://"))

    def _load_actorpack_from_text(uri, text, schema, taxonomies):
        contents = yaml.load(text, UniqueKeyLoader)
        if "header" in contents:
            for k, v in contents["header"].items():
                contents[k] = v
            contents.pop("header")
        return ActorPack(uri, contents, schema, taxonomies)

    schema = ActorPackSchema()
    taxonomies = _load_taxonomies(config)

    # Default behavior: fetch actorpack from remote URL in-memory.
    if actorpack_path is None:
        actorpack_path = DEFAULT_ACTORPACK_URL

    try:
        if _is_http_url(actorpack_path):
            logger.info(f"Downloading actorpack from {actorpack_path}...")
            response = requests.get(actorpack_path, timeout=30)
            response.raise_for_status()
            ap = _load_actorpack_from_text(
                actorpack_path,
                response.text,
                schema,
                taxonomies,
            )
        elif os.path.isfile(actorpack_path):
            ap = ActorPack.load_from_file("", actorpack_path, schema, taxonomies, None)
        else:
            logger.error(f"Actorpack path does not exist: {actorpack_path}")
            return None
    except Exception as e:
        logger.error(f"Failed to load actorpack from {actorpack_path}: {e}")
        return None

    ap.validate()
    logger.info(f"Loaded actorpack from {actorpack_path}")
    return ap


@click.group()
def tagpacktool_cli():
    """tagpack management tool commands"""
    pass


@tagpacktool_cli.group("tagpack-tool")
@click.option(
    "--config",
    default=os.path.join(os.getcwd(), CONFIG_FILE),
    help="path to config.yaml",
)
@click.version_option(version=get_version(), prog_name="tagpack-tool")
@click.pass_context
def cli(ctx, config):
    """GraphSense TagPack management tool"""
    ctx.ensure_object(dict)
    ctx.obj["config"] = config


@cli.command()
@click.option("-v", "--verbose", is_flag=True, help="verbose configuration")
@click.pass_context
def config(ctx, verbose):
    """show repository config"""
    config_file = ctx.obj["config"]
    if os.path.exists(config_file):
        logger.info("Using Config File:", config_file)
    else:
        logger.info(
            f"No override config file found at {config_file}. Using default values."
        )
    if verbose:
        config_data = _load_config(config_file)
        logger.info("Show configured taxonomies")
        count = 0
        if "taxonomies" not in config_data:
            logger.error("No configured taxonomies")
        else:
            for key, value in config_data["taxonomies"].items():
                logger.info(value)
                count += 1
            click.secho(f"{count} configured taxonomies", fg="green")


@cli.command()
@click.option(
    "-r",
    "--repos",
    default=os.path.join(os.getcwd(), "tagpack-repos.config"),
    help="File with list of repos to sync to the database.",
)
@click.option(
    "--force",
    is_flag=True,
    help="By default, tagpack/actorpack insertion stops when an already inserted tagpack/actorpack exists in the database. Use this switch to force re-insertion.",
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option(
    "--run-cluster-mapping-with-env",
    help="Environment in graphsense-lib config to use for the mapping process. Only inserts non existing mappings.",
)
@click.option(
    "--rerun-cluster-mapping-with-env",
    help=(
        "Environment in graphsense-lib config to use for the mapping process. "
        "Looks every address up again in the fresh clustering. In the legacy "
        "clustering and on account-model networks a stored mapping with a "
        "cluster size does not change while its keyspace lives, so only "
        "addresses without one are looked up there, unless "
        "--recheck-stored-cluster-mappings is given."
    ),
)
@click.option(
    "--auto-rerun-cluster-mapping-with-env",
    help=(
        "Environment in graphsense-lib config to use for an automatic "
        "staleness check: a sample of mapped addresses is compared against "
        "the current clustering, and a full rerun is triggered only if the "
        "divergence rate is at or above --cluster-staleness-threshold. "
        "Otherwise only newly-inserted addresses are mapped."
    ),
)
@click.option(
    "--recheck-stored-cluster-mappings",
    is_flag=True,
    help=(
        "With a rerun (--rerun- or --auto-rerun-cluster-mapping-with-env): "
        "also look up again the stored legacy and account-model mappings "
        "that have a cluster size. Without it these are only compared in a "
        "random sample per network (--cluster-staleness-sample-size), and a "
        "network whose sample differs is mapped again in full. Use it once "
        "after a rebuild of a keyspace."
    ),
)
@click.option(
    "--cluster-staleness-sample-size",
    type=click.IntRange(min=1),
    default=2000,
    show_default=True,
    help=(
        "Sample size *per network* for --auto-rerun-cluster-mapping-with-env. "
        "Each eligible (non-eth-like) network is sampled independently; a "
        "global limit would be dominated by BTC's heavy-hitter clusters. "
        "Also the sample size per network of the comparison of the stored "
        "mappings in a rerun, which samples the account-model networks too."
    ),
)
@click.option(
    "--cluster-staleness-threshold",
    type=float,
    default=0.05,
    show_default=True,
    help=(
        "Divergence rate (0.0-1.0) at or above which "
        "--auto-rerun-cluster-mapping-with-env triggers a full rerun. "
        "Compared against the maximum per-network rate, so drift on any "
        "one chain is enough to trigger."
    ),
)
@click.option(
    "--n-workers",
    type=int,
    default=1,
    help="number of workers to use for the tagpack insert. Default is 1. Zero or negative values are used as offset of the machines cpu_count.",
)
@click.option(
    "--no-validation",
    is_flag=True,
    help="Do not validate tagpacks before insert. (better insert speed)",
)
@click.option(
    "--dont-update-quality-metrics",
    is_flag=True,
    help="Do update quality metrinc. (better insert speed)",
)
@click.option(
    "--no-lock",
    is_flag=True,
    help="Do not acquire a lock to avoid conflicting sync processes.",
)
@click.option(
    "--no-file-lock",
    is_flag=True,
    hidden=True,
    help="Deprecated alias for --no-lock.",
)
@click.option(
    "--repo-cache-dir",
    default=None,
    help=(
        "Directory in which to keep synced git repositories between runs. "
        "An existing checkout is refreshed with a git fetch instead of a "
        "full re-clone. Defaults to a 'graphsense_tagstore_sync_repos' "
        "folder inside the system temp directory."
    ),
)
@click.option(
    "--clone-filter",
    default=None,
    metavar="FILTER",
    help=(
        "git partial-clone filter for new clones, e.g. 'blob:none': old "
        "file versions are not downloaded, only the checked-out ones "
        "(lastmod stays exact). Later fetches keep the filter. An existing "
        "full clone in the repo cache is kept; delete it once to shrink it."
    ),
)
def sync(
    repos,
    force,
    url,
    run_cluster_mapping_with_env,
    rerun_cluster_mapping_with_env,
    auto_rerun_cluster_mapping_with_env,
    recheck_stored_cluster_mappings,
    cluster_staleness_sample_size,
    cluster_staleness_threshold,
    n_workers,
    no_validation,
    dont_update_quality_metrics,
    no_lock,
    no_file_lock,
    repo_cache_dir,
    clone_filter,
):
    """syncs the tagstore with a list of git repos."""
    if recheck_stored_cluster_mappings and not (
        rerun_cluster_mapping_with_env or auto_rerun_cluster_mapping_with_env
    ):
        raise click.UsageError(
            "--recheck-stored-cluster-mappings needs "
            "--rerun-cluster-mapping-with-env or "
            "--auto-rerun-cluster-mapping-with-env"
        )
    url = override_postgres_url(url)

    lock_disabled = no_lock or no_file_lock

    # Ensure AppConfig is populated (lock backend selection reads
    # use_redis_locks / redis_url). The main `graphsense-cli` callback
    # already calls load_partial; this is a defensive no-op for that path
    # but makes the command safe if invoked via a different entry point.
    if not lock_disabled:
        from graphsenselib.config import get_config

        cfg = get_config()
        if not cfg.is_loaded():
            cfg.load_partial()

    db_name = urlparse(url).path.lstrip("/") or "default"
    lock_name = f"tagpack_sync_{db_name}"

    try:
        with create_lock(lock_name, disabled=lock_disabled):
            _sync_impl(
                repos=repos,
                force=force,
                url=url,
                run_cluster_mapping_with_env=run_cluster_mapping_with_env,
                rerun_cluster_mapping_with_env=rerun_cluster_mapping_with_env,
                auto_rerun_cluster_mapping_with_env=auto_rerun_cluster_mapping_with_env,
                recheck_stored_cluster_mappings=recheck_stored_cluster_mappings,
                cluster_staleness_sample_size=cluster_staleness_sample_size,
                cluster_staleness_threshold=cluster_staleness_threshold,
                n_workers=n_workers,
                no_validation=no_validation,
                dont_update_quality_metrics=dont_update_quality_metrics,
                repo_cache_dir=repo_cache_dir,
                clone_filter=clone_filter,
            )
    except LockAcquisitionError as e:
        logger.warning(str(e))
        sys.exit(911)


def _repo_cache_dir(base):
    """Resolve the directory used to keep synced git repositories between
    runs. Defaults to a stable folder inside the system temp directory."""
    if base:
        d = pathlib.Path(base).expanduser()
    else:
        d = pathlib.Path(tempfile.gettempdir()) / "graphsense_tagstore_sync_repos"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _repo_workdir(cache_dir, repo_url):
    """Stable per-repo subdirectory derived from the clone URL. The hash
    keeps URL variants (credentials, .git suffix, scheme) from colliding
    while the slug keeps the path human-readable."""
    digest = hashlib.sha256(repo_url.encode("utf-8")).hexdigest()[:12]
    try:
        slug = gup.parse(repo_url).name or "repo"
    except Exception:
        slug = "repo"
    return cache_dir / f"{slug}-{digest}"


def _partial_clone_filter(repo):
    """The partial-clone filter git recorded for origin, or None."""
    try:
        return repo.git.config("--get", "remote.origin.partialclonefilter") or None
    except GitCommandError:  # not set: a full clone
        return None


def _sync_repo(repo_url, branch, workdir, clone_filter=None):
    """Clone `repo_url` into `workdir`, or fetch and hard-reset an existing
    checkout. The returned repo's working tree matches the remote exactly,
    so the result is equivalent to a fresh clone.

    Any unusable cache (missing, corrupt, wrong remote, failed fetch) is
    discarded and re-cloned, so a stale cache can never change the result.

    `clone_filter` (e.g. ``blob:none``) makes a new clone partial: git skips
    the contents of old file versions and records the filter in the repo
    config, so later fetches stay partial and checkout/reset download only
    what they write. A cached clone with another (or no) filter is kept, not
    re-cloned: re-cloning a large repo costs far more than it saves.
    """
    repo = None
    if workdir.exists():
        try:
            cached = Repo(workdir)
            if repo_url in list(cached.remotes.origin.urls):
                cached_filter = _partial_clone_filter(cached)
                if (clone_filter or None) != cached_filter:
                    logger.info(
                        f"Repo cache at {workdir} has clone filter "
                        f"{cached_filter or 'none'}, not {clone_filter or 'none'}; "
                        "keeping it (delete it to re-clone with the new filter)."
                    )
                with _timed_phase("Fetching"):
                    cached.remotes.origin.fetch(prune=True, tags=True)
                repo = cached
            else:
                logger.info(f"Repo cache at {workdir} has a different remote.")
        except Exception as e:
            logger.warning(f"Repo cache at {workdir} is unusable ({e}).")

    if repo is None:
        if workdir.exists():
            logger.info(f"Discarding repo cache at {workdir} and re-cloning.")
            shutil.rmtree(workdir, ignore_errors=True)
        options = [f"--filter={clone_filter}"] if clone_filter else []
        with _timed_phase("Cloning"):
            repo = Repo.clone_from(repo_url, workdir, multi_options=options)

    # Make the working tree authoritative for the requested ref, so a reused
    # checkout is indistinguishable from a fresh clone.
    if branch:
        logger.info(f"Using branch {branch}")
        repo.git.checkout(branch)
        target = branch
    else:
        target = repo.active_branch.name
    if f"origin/{target}" in {r.name for r in repo.remotes.origin.refs}:
        repo.git.reset("--hard", f"origin/{target}")
    repo.git.clean("-fdx")
    # Refresh the index's stat data. A checkout written in the same second
    # as its index (a fresh clone) has "racily clean" entries that git must
    # re-read on every `git diff`; read-only commands never fix them, so a
    # reused cache stayed slow for good (1-2 s per diff on a large repo).
    try:
        repo.git.update_index("-q", "--refresh")
    except GitCommandError as e:
        logger.warning(f"Refreshing the git index of {workdir} failed ({e}).")
    return repo


def _sync_impl(
    repos,
    force,
    url,
    run_cluster_mapping_with_env,
    rerun_cluster_mapping_with_env,
    auto_rerun_cluster_mapping_with_env,
    cluster_staleness_sample_size,
    cluster_staleness_threshold,
    n_workers,
    no_validation,
    dont_update_quality_metrics,
    repo_cache_dir,
    clone_filter=None,
    recheck_stored_cluster_mappings=False,
):
    if os.path.isfile(repos):
        sync_t0 = time.perf_counter()
        repos_list = _read_repos_file(repos)

        from graphsenselib.tagstore.cli import (
            tagstore as tagstore_tool,
            init as init_tagstore_tool,
        )

        click_ctx_tagstore = click.Context(tagstore_tool)

        click_ctx_actorpack = click.Context(actorpack)
        click_ctx_actorpack.ensure_object(dict)

        click_ctx_tagpack = click.Context(tagpack)
        click_ctx_tagpack.ensure_object(dict)

        click_ctx_tagpacktool_tagstore = click.Context(tagstore)
        click_ctx_tagpacktool_tagstore.ensure_object(dict)

        click_ctx_tagpacktool_quality = click.Context(quality)
        click_ctx_tagpacktool_quality.ensure_object(dict)

        with _timed_phase("Init db and add taxonomies"):
            click_ctx_tagstore.invoke(init_tagstore_tool, db_url=url)

        extra_option = "--force" if force else None
        extra_option = "--add-new" if extra_option is None else extra_option

        repo_cache = _repo_cache_dir(repo_cache_dir)
        logger.info(f"Using repo cache directory: {repo_cache}")

        for repo_url, branch, acl_group, tag_type_default in repos_list:
            workdir = _repo_workdir(repo_cache, repo_url)
            path = str(workdir)
            logger.info(f"Syncing {repo_url}. Repo files in: {path}")
            with _timed_phase(f"Repo {repo_url}"):
                _sync_repo(repo_url, branch, workdir, clone_filter)

                with _timed_phase("Inserting actorpacks"):
                    click_ctx_actorpack.invoke(insert_actorpack_cli, path=path, url=url)

                if acl_group == "public":
                    logger.info("Caution: This repo is imported as public.")
                else:
                    logger.info(f"Importing into access group '{acl_group}'.")

                args = {
                    "path": path,
                    "url": url,
                    "public": acl_group == "public",
                    "acl_group": acl_group,
                    "force": force,
                    "n_workers": n_workers,
                    "no_validation": no_validation,
                    "add_new": False,
                    "update": not force,
                    "tag_type_default": tag_type_default,
                }

                if tag_type_default is None:
                    args.pop("tag_type_default")

                with _timed_phase("Inserting tagpacks"):
                    click_ctx_tagpack.invoke(insert_tagpack_cli, **args)

        with _timed_phase("Removing duplicates"):
            click_ctx_tagstore.invoke(remove_duplicates, url=url)

        if not dont_update_quality_metrics:
            with _timed_phase("Calc Quality metrics"):
                calc_quality_measures(url, DEFAULT_SCHEMA)
                # click_ctx_tagpacktool_quality.invoke(calculate_quality, url=url)

        effective_rerun_env = rerun_cluster_mapping_with_env
        effective_run_env = run_cluster_mapping_with_env
        rerun_fresh_only = not recheck_stored_cluster_mappings

        if auto_rerun_cluster_mapping_with_env and not rerun_cluster_mapping_with_env:
            if run_cluster_mapping_with_env:
                logger.warning(
                    "Both --run-cluster-mapping-with-env and "
                    "--auto-rerun-cluster-mapping-with-env passed; "
                    "--auto-rerun- takes precedence."
                )
            with _timed_phase(
                f"Checking cluster mapping staleness against env "
                f"'{auto_rerun_cluster_mapping_with_env}' "
                f"(sample={cluster_staleness_sample_size}, "
                f"threshold={cluster_staleness_threshold:.2%})"
            ):
                overall, per_network = check_cluster_mapping_staleness(
                    url=url,
                    schema=DEFAULT_SCHEMA,
                    db_nodes=["localhost"],
                    cassandra_username=None,
                    cassandra_password=None,
                    ks_file=None,
                    use_gs_lib_config_env=auto_rerun_cluster_mapping_with_env,
                    sample_size=cluster_staleness_sample_size,
                )
            for net, stats in per_network.items():
                logger.info(
                    f"  {net}: {stats['diverged']}/{stats['checked']} "
                    f"diverged ({stats['rate']:.2%})"
                )
            if per_network:
                max_net, max_stats = max(
                    per_network.items(), key=lambda kv: kv[1]["rate"]
                )
                max_rate = float(max_stats["rate"])
            else:
                max_net, max_rate = None, 0.0
            if max_rate >= cluster_staleness_threshold:
                # A differing legacy mapping is what a narrowed rerun only
                # samples for: the check found one, so everything is rerun.
                rerun_fresh_only = (
                    not recheck_stored_cluster_mappings
                    and not _legacy_mappings_are_stale(per_network)
                )
                logger.info(
                    f"Max per-network divergence {max_rate:.2%} on '{max_net}' "
                    f">= threshold {cluster_staleness_threshold:.2%} "
                    f"(overall {overall:.2%}); rerunning "
                    + (
                        "the cluster mapping of the fresh clustering only."
                        if rerun_fresh_only
                        else "full cluster mapping."
                    )
                )
                effective_rerun_env = auto_rerun_cluster_mapping_with_env
            else:
                logger.info(
                    f"Max per-network divergence {max_rate:.2%} < threshold "
                    f"{cluster_staleness_threshold:.2%} (overall {overall:.2%}); "
                    "mapping new addresses only."
                )
                effective_run_env = auto_rerun_cluster_mapping_with_env

        # The views are refreshed once, after the last step that changes what
        # they read. Neither the quality metrics, the staleness check nor the
        # cluster mapping reads them (the mapping reads the `address` table),
        # so a refresh before the mapping would only be redone after it; on a
        # large tagstore each refresh takes about half an hour.
        if effective_run_env or effective_rerun_env:
            with _timed_phase("Import cluster mappings"):
                click_ctx_tagpacktool_tagstore.invoke(
                    insert_cluster_mappings,
                    url=url,
                    use_gs_lib_config_env=(effective_run_env or effective_rerun_env),
                    update=effective_rerun_env is not None,
                    recheck_stored_cluster_mappings=(
                        effective_rerun_env is not None and not rerun_fresh_only
                    ),
                    staleness_sample_size=cluster_staleness_sample_size,
                )

            with _timed_phase("Refreshing db views (post-cluster-mapping)"):
                click_ctx_tagstore.invoke(refresh_views, url=url)
        else:
            with _timed_phase("Refreshing db views"):
                click_ctx_tagstore.invoke(refresh_views, url=url)

        logger.info(
            "Your tagstore is now up-to-date again. Total sync time: %.2fs",
            time.perf_counter() - sync_t0,
        )

    else:
        logger.error(f"Repos to sync file {repos} does not exist.")


ADDRESS_VALIDATION_MODES = ("off", "warn", "error")
NETWORK_NAMES_MODES = ("off", "warn", "error")


def _validate_tagpack_file(
    tagpack_file,
    headerfile_dir,
    schema,
    taxonomies,
    address_validation,
    use_pyyaml,
    with_hints=False,
    network_names="warn",
) -> tuple:
    """Load and validate one tagpack file; returns the actors it references
    and its invalid addresses (``AddressFinding``s, hinted if ``with_hints``).
    Raises ValidationError / TagPackFileError if the pack is invalid; invalid
    addresses are left to the caller."""
    tagpack = TagPack.load_from_file(
        tagpack_file, tagpack_file, schema, taxonomies, headerfile_dir, use_pyyaml
    )
    logger.info(f"Validating {tagpack_file}")
    tagpack.validate(network_names=network_names)
    findings = []
    if address_validation != "off":
        findings = tagpack.verify_addresses(with_hints=with_hints)
    actors = set()
    header_actor = tagpack.all_header_fields.get("actor")
    if header_actor:
        actors.add(header_actor)
    for tag in tagpack.tags:
        tag_actor = tag.all_fields.get("actor")
        if tag_actor:
            actors.add(tag_actor)
    return actors, findings


# Per-process state of the parallel validation (set once per worker).
_validation_worker_args: tuple = ()


def _init_validation_worker(*args):
    global _validation_worker_args
    _validation_worker_args = args


def _validate_tagpack_file_in_worker(item):
    """(actors, findings, None) or (set(), [], error message); errors are
    returned, not raised, so one invalid pack does not stop the others."""
    tagpack_file, headerfile_dir = item
    try:
        actors, findings = _validate_tagpack_file(
            tagpack_file, headerfile_dir, *_validation_worker_args
        )
        return actors, findings, None
    except (ValidationError, TagPackFileError) as e:
        return set(), [], str(e)


def validate_tagpack(
    config,
    path,
    address_validation="warn",
    check_actor_references=False,
    strict_actor_references=True,
    actorpack_path=None,
    use_pyyaml=False,
    jobs=1,
    invalid_addresses_report=None,
    network_names="warn",
):
    """``address_validation``: off, warn (log invalid addresses) or error
    (a pack with invalid addresses fails). ``invalid_addresses_report``: path
    of a TSV file listing every invalid address with a hint. ``network_names``:
    off, warn or error (the pack fails) for chain names used as network
    ("Bitcoin" instead of "BTC")."""
    t0 = time.time()
    if jobs < 1:
        jobs = os.cpu_count() or 1
    logger.info("TagPack validation starts")
    logger.info(f"Path: {path}")

    taxonomies = _load_taxonomies(config)
    taxonomy_keys = taxonomies.keys()
    logger.info(f"Loaded taxonomies: {taxonomy_keys}")

    schema = TagPackSchema()
    logger.info(f"Loaded schema: {schema.definition}")

    tagpack_files = collect_tagpack_files(path)
    n_tagpacks = len([f for fs in tagpack_files.values() for f in fs])
    logger.info(f"Collected {n_tagpacks} TagPack files")

    # Load actorpack if actor checking is enabled
    actorpack = None
    existing_actor_ids = []
    similarity_threshold = 80  # Default threshold for fuzzy matching

    if strict_actor_references:
        check_actor_references = True

    if check_actor_references:
        # Check if rapidfuzz is installed
        try:
            import rapidfuzz  # noqa: F401
        except ImportError:
            logger.error("rapidfuzz is required for actor name recommendations.")
            logger.error(
                "Make sure you installed graphsense-lib with the 'tagpacks' extra."
            )
            sys.exit(1)

        actorpack = load_actorpack_for_validation(actorpack_path, config)
        if actorpack is None:
            logger.error("Failed to load actorpack. Actor validation will be skipped.")
            check_actor_references = False
        else:
            existing_actor_ids = list(actorpack.get_resolve_mapping().keys())
            logger.info(f"Loaded {len(existing_actor_ids)} actors for validation")

    # Track actor validation results
    unique_known_actors = set()
    unique_unknown_actors = {}  # {actor: [(similar_id, score), ...]}

    def check_actors(tagpack_file, actors_to_check) -> bool:
        """Resolve a pack's actors; False if strict mode rejects the pack."""
        file_ok = True
        for actor in actors_to_check:
            if actorpack.resolve_actor(actor) is not None:
                unique_known_actors.add(actor)
                continue
            if actor not in unique_unknown_actors:
                similar = find_similar_actors(
                    actor, existing_actor_ids, similarity_threshold
                )
                unique_unknown_actors[actor] = similar
                msg = f"  Actor '{actor}' NOT FOUND in actorpack"
                if similar:
                    suggestions = ", ".join(
                        [f"{sid} ({score}%)" for sid, score in similar[:3]]
                    )
                    msg += f" (existing actors with similar names: {suggestions})"
                else:
                    msg += " (no existing actors with similar names found)"
                if strict_actor_references:
                    logger.error(msg)
                else:
                    logger.warning(msg)
            if strict_actor_references:
                file_ok = False
        if not file_ok:
            logger.error(
                f"FAILED: {tagpack_file} - Actor validation failed in strict mode"
            )
        return file_ok

    work = [
        (tagpack_file, headerfile_dir)
        for headerfile_dir, files in tagpack_files.items()
        for tagpack_file in files
    ]
    check = check_actor_references and actorpack is not None
    with_hints = invalid_addresses_report is not None
    all_findings = []

    def addresses_ok(tagpack_file, findings) -> bool:
        """Collect a pack's invalid addresses; False if they fail it."""
        all_findings.extend(findings)
        if findings and address_validation == "error":
            logger.error(
                f"FAILED: {tagpack_file} - {len(findings)} invalid address(es)"
            )
            return False
        return True

    no_passed = 0
    if jobs == 1:
        # Sequential: stops at the first pack that fails validation (invalid
        # addresses fail a pack, but do not stop the run).
        try:
            for tagpack_file, headerfile_dir in work:
                actors, findings = _validate_tagpack_file(
                    tagpack_file,
                    headerfile_dir,
                    schema,
                    taxonomies,
                    address_validation,
                    use_pyyaml,
                    with_hints,
                    network_names,
                )
                addr_ok = addresses_ok(tagpack_file, findings)
                if (not check or check_actors(tagpack_file, actors)) and addr_ok:
                    logger.info(f"PASSED: {tagpack_file}")
                    no_passed += 1
        except (ValidationError, TagPackFileError) as e:
            logger.error(f"FAILED: {e}")
    else:
        # Parallel: every pack is validated, every failure reported. Results
        # are consumed in input order, so the log reads like a sequential run.
        logger.info(f"Validating with {jobs} worker processes")
        with ProcessPoolExecutor(
            max_workers=jobs,
            initializer=_init_validation_worker,
            initargs=(
                schema,
                taxonomies,
                address_validation,
                use_pyyaml,
                with_hints,
                network_names,
            ),
        ) as pool:
            results = pool.map(_validate_tagpack_file_in_worker, work, chunksize=1)
            for (tagpack_file, _), (actors, findings, error) in zip(work, results):
                if error is not None:
                    logger.error(f"FAILED: {error}")
                    continue
                addr_ok = addresses_ok(tagpack_file, findings)
                if (not check or check_actors(tagpack_file, actors)) and addr_ok:
                    logger.info(f"PASSED: {tagpack_file}")
                    no_passed += 1

    if invalid_addresses_report is not None:
        with open(invalid_addresses_report, "w", encoding="utf-8") as f:
            f.write(REPORT_HEADER + "\n")
            for finding in all_findings:
                f.write(finding.as_row() + "\n")
        logger.info(
            f"Wrote {len(all_findings)} invalid address(es) to "
            f"{invalid_addresses_report}"
        )

    failed = no_passed < n_tagpacks

    duration = round(time.time() - t0, 2)
    if failed:
        logger.error(f"{no_passed}/{n_tagpacks} TagPacks passed in {duration}s")
    else:
        click.secho(
            f"{no_passed}/{n_tagpacks} TagPacks passed in {duration}s", fg="green"
        )

    # Print actor validation summary if enabled
    if check_actor_references and actorpack and not strict_actor_references:
        click.secho("\n" + "=" * 80, fg="cyan")
        click.secho("ACTOR VALIDATION SUMMARY", fg="cyan")
        click.secho("=" * 80, fg="cyan")
        click.secho(
            f"Unique actors found in actorpack: {len(unique_known_actors)}", fg="green"
        )
        click.secho(
            f"Unique actors NOT in actorpack: {len(unique_unknown_actors)}",
            fg="yellow" if unique_unknown_actors else "green",
        )

        if unique_known_actors:
            click.secho(
                f"\nKnown actors: {', '.join(sorted(unique_known_actors))}", fg="green"
            )

        if unique_unknown_actors:
            click.secho("\nUnknown actors:", fg="yellow")
            for actor, similar in sorted(unique_unknown_actors.items()):
                if similar:
                    suggestions = ", ".join(
                        [f"{sid} ({score}%)" for sid, score in similar[:3]]
                    )
                    click.secho(
                        f"  - {actor} (suggestions: {suggestions})", fg="yellow"
                    )
                else:
                    click.secho(f"  - {actor} (no suggestions)", fg="yellow")

    if failed:
        sys.exit(1)


def list_tags(url, schema, unique, category, network, csv):
    t0 = time.time()
    if not csv:
        logger.info("List tags starts")

    tagstore = TagStore(url, schema)

    try:
        uniq, cat, net = unique, category, network
        qm = tagstore.list_tags(unique=uniq, category=cat, network=net)
        if not csv:
            logger.info(f"{len(qm)} Tags found")
        else:
            logger.info("network,tp_title,tag_label")
        for row in qm:
            logger.info(("," if csv else ", ").join(map(str, row)))

        duration = round(time.time() - t0, 2)
        if not csv:
            click.secho(f"Done in {duration}s", fg="green")
    except Exception as e:
        logger.error(f"Operation failed: {e}")


def _suggest_actors(url, schema, label, max_results):
    logger.info(f"Searching suitable actors for {label} in TagStore")
    tagstore = TagStore(url, schema)
    candidates = tagstore.find_actors_for(
        label, max_results, use_simple_similarity=False, threshold=0.1
    )
    print(f"Found {len(candidates)} candidates")
    df = pd.DataFrame(candidates)
    print(
        tabulate(
            df,
            headers=df.columns,
            tablefmt="psql",
            maxcolwidths=[None, None, None, None, 60],
        )
    )


def add_actors_to_tagpack(url, schema, path, max_results, categories, inplace):
    logger.info("Starting interactive tagpack actor enrichment process.")

    tagstore = TagStore(url, schema)
    tagpack_files = collect_tagpack_files(path)

    schema_obj = TagPackSchema()
    user_choice_cache = {}

    for headerfile_dir, files in tagpack_files.items():
        for tagpack_file in files:
            tagpack = TagPack.load_from_file(
                "", tagpack_file, schema_obj, None, headerfile_dir
            )
            logger.info(f"Loading {tagpack_file}: ")

            def find_actor_candidates(search_term):
                res = tagstore.find_actors_for(
                    search_term,
                    max_results,
                    use_simple_similarity=False,
                    threshold=0.1,
                )

                def get_label(actor_row):
                    a = Actor.from_contents(actor_row, None)
                    return f"{actor_row['label']} ({', '.join(a.uris)})"

                return [(x["id"], get_label(x)) for x in res]

            category_filter = strip_empty(categories.split(","))
            updated = tagpack.add_actors(
                find_actor_candidates,
                only_categories=category_filter if len(category_filter) > 0 else None,
                user_choice_cache=user_choice_cache,
            )

            if updated:
                updated_file = (
                    tagpack_file.replace(".yaml", "_with_actors.yaml")
                    if not inplace
                    else tagpack_file
                )
                click.secho(f"Writing updated Tagpack {updated_file}", fg="green")
                tagpack.update_lastmod()
                updated_yaml = tagpack.dump_actor_updates(tagpack_file)
                with open(updated_file, "w", encoding="utf-8") as outfile:
                    outfile.write(updated_yaml)
            else:
                click.secho("No actors added, moving on.", fg="green")


def insert_tagpack(
    url,
    schema,
    path,
    batch_size,
    public,
    force,
    add_new,
    no_strict_check,
    no_git,
    n_workers,
    no_validation,
    tag_type_default,
    config,
    update_flag,
    use_pyyaml=False,
    acl_group: Optional[str] = None,
) -> Tuple[int, int]:
    t0 = time.time()
    logger.info("TagPack insert starts")
    logger.info(f"Path: {path}")

    assert not (update_flag and add_new), "Can't use update and add_new together."

    if no_git:
        base_url = path
        logger.info("No repository detection done.")
    else:
        base_url = get_repository(path)
        logger.info(f"Detected repository root in {base_url}")

    tagstore = TagStore(url, schema)

    schema_obj = TagPackSchema()
    logger.info(f"Loaded TagPack schema definition: {schema_obj.definition}")

    config_data = _load_config(config)
    taxonomies = _load_taxonomies(config_data)
    taxonomy_keys = taxonomies.keys()
    logger.info(f"Loaded taxonomies: {taxonomy_keys}")

    actor_resolve_mapping = None
    try:
        actor_resolve_mapping = tagstore.get_actor_alias_mapping()
        logger.info(f"Loaded {len(actor_resolve_mapping)} actor mappings from tagstore")
    except Exception as e:
        msg = f"Failed to load actor alias mapping from tagstore: {e}"
        logger.error(msg)
        try:
            send_msg_to_topic("info", msg)
        except Exception as slack_err:
            logger.warning(f"Failed to send Slack notification: {slack_err}")

    tagpack_files = collect_tagpack_files(path)

    # resolve backlinks to remote repository and relative paths
    scheck, nogit = not no_strict_check, no_git
    # One modification check for the whole repo, not one per file: each is a
    # full `git diff` (see exit_if_repo_modified).
    if scheck and not nogit:
        exit_if_repo_modified(base_url)
    # Resolve every file's last-commit time in a single history walk rather
    # than one `git log` per file (see get_last_commit_times).
    commit_times = (
        None
        if nogit
        else get_last_commit_times(
            base_url, [a for fs in tagpack_files.values() for a in fs]
        )
    )
    prepared_packs = [
        (m, h, n[0], n[1], n[2], n[3], False)
        for m, h, n in [
            (a, h, get_uri_for_tagpack(base_url, a, False, nogit, commit_times))
            for h, fs in tagpack_files.items()
            for a in fs
        ]
    ]

    prefix = None  # config.get("prefix", None)

    if update_flag:  # update existing tagpacks if modified, skip unmodified ones
        logger.info("Checking which files are new or modified in the tagstore:")
        prepared_packs = [
            (
                t,
                h,
                u,
                r,
                default_prefix,
                lastmod,
                tagstore.tp_exists(prefix if prefix else default_prefix, r),
            )
            for (t, h, u, r, default_prefix, lastmod, _) in prepared_packs
            if tagstore.tp_needs_update(
                prefix if prefix else default_prefix, r, lastmod
            )
        ]

    if add_new:  # don't re-insert existing tagpacks
        logger.info("Checking which files are new to the tagstore:")
        prepared_packs = [
            (t, h, u, r, default_prefix, lastmod, False)
            for (t, h, u, r, default_prefix, lastmod, _) in prepared_packs
            if not tagstore.tp_exists(prefix if prefix else default_prefix, r)
        ]

    n_ppacks = len(prepared_packs)

    logger.info(f"Collected {n_ppacks} TagPack files")

    packs = enumerate(sorted(prepared_packs), start=1)

    n_processes = n_workers if n_workers > 0 else cpu_count() + n_workers

    if n_processes < 1:
        logger.error(f"Can't use {n_processes} adjust your n_workers setting.")
        sys.exit(100)

    if n_processes > 1:
        logger.info(f"Running parallel insert on {n_processes} workers.")

    worker = InsertTagpackWorker(
        url,
        schema,
        schema_obj,
        taxonomies,
        public,
        force,
        updateMode=update_flag,
        validate_tagpack=not no_validation,
        tag_type_default=tag_type_default,
        no_git=no_git,
        use_pyyaml=use_pyyaml,
        actor_resolve_mapping=actor_resolve_mapping,
        acl_group=acl_group,
    )

    if n_processes != 1:
        with Pool(processes=n_processes) as pool:
            results = list(pool.imap_unordered(worker, packs, chunksize=10))
    else:
        # process data in the main process, makes debugging easier
        results = [worker(p) for p in packs]

    if results is not None and len(results) > 0:
        no_passed, no_tags = [sum(x) for x in zip(*results)]
    else:
        no_passed, no_tags = (0, 0)

    status = "fail" if no_passed < n_ppacks else "success"

    duration = round(time.time() - t0, 2)
    try:
        repo_name = pathlib.Path(str(base_url)).name or str(base_url) or "unknown"
    except Exception:
        repo_name = "unknown"
    msg = "Processed {}/{} TagPacks with {} Tags in {}s from {}. "
    if status == "fail":
        logger.error(msg.format(no_passed, n_ppacks, no_tags, duration, repo_name))
        failed_count = n_ppacks - no_passed
        try:
            send_msg_to_topic(
                "info",
                f"TagPack insert failed: {failed_count}/{n_ppacks} TagPacks failed in {repo_name}",
            )
        except Exception as e:
            logger.warning(f"Failed to send Slack notification: {e}")
    else:
        click.secho(
            msg.format(no_passed, n_ppacks, no_tags, duration, repo_name), fg="green"
        )
    msg = "Don't forget to run 'graphsense-cli tagpack-tool refresh-views' soon to keep the database"
    msg += " consistent!"
    print(msg)

    return (no_passed, n_ppacks)


@cli.group("tagpack")
def tagpack():
    """commands regarding tags and tagpacks"""
    pass


@tagpack.command("validate")
@click.argument("path", default=os.getcwd())
@click.option(
    "--address-validation",
    type=click.Choice(ADDRESS_VALIDATION_MODES),
    default="warn",
    show_default=True,
    help="Invalid addresses (checksum, version byte, length; tags with "
    "'address_validation: skip' excepted): off, warn, or error (the pack "
    "fails). Unsupported networks are only counted.",
)
@click.option(
    "--network-names",
    type=click.Choice(NETWORK_NAMES_MODES),
    default="warn",
    show_default=True,
    help="Tags whose network is a chain name ('Bitcoin', 'Ethereum') instead "
    "of a network code ('BTC', 'ETH'); such tags never reach their cluster: "
    "off, warn, or error (the pack fails).",
)
@click.option(
    "--no-address-validation",
    is_flag=True,
    help="Same as --address-validation off (deprecated).",
)
@click.option(
    "--invalid-addresses-report",
    type=click.Path(dir_okay=False, writable=True),
    default=None,
    help="Write every invalid address (file, line, network, address, hint) "
    "to this TSV file.",
)
@click.option(
    "--check-actor-references",
    is_flag=True,
    help="Validates that actors referenced in tagpacks exist in actorpack",
)
@click.option(
    "--strict-actor-references/--no-strict-actor-references",
    default=True,
    show_default=True,
    help="Fails validation when actor references cannot be validated and suppresses actor summary output",
)
@click.option(
    "--actorpack-path",
    default=None,
    help="Path to actorpack file or HTTP(S) URL (downloads GraphSense actorpack in-memory if not provided)",
)
@click.option(
    "--use-pyyaml",
    is_flag=True,
    help="Use PyYAML instead of rapidyaml for YAML parsing",
)
@click.option(
    "--jobs",
    "-j",
    type=int,
    default=1,
    show_default=True,
    help="Validate this many packs in parallel (0 = one per CPU). With 1 the "
    "run stops at the first invalid pack; with more, every pack is validated "
    "and every failure reported. Each process holds one pack in memory, up to "
    "1-2 GB for packs of several 100k tags, so prefer a small number locally.",
)
@click.pass_context
def validate_tagpack_cli(
    ctx,
    path,
    address_validation,
    no_address_validation,
    invalid_addresses_report,
    check_actor_references,
    strict_actor_references,
    actorpack_path,
    use_pyyaml,
    jobs,
    network_names,
):
    """validate TagPacks"""
    config = _load_config(ctx.obj.get("config"))
    if no_address_validation:
        address_validation = "off"
    validate_tagpack(
        config,
        path,
        address_validation,
        check_actor_references,
        strict_actor_references,
        actorpack_path,
        use_pyyaml,
        jobs,
        invalid_addresses_report,
        network_names,
    )


@tagpack.command("list")
@click.option(
    "--schema", default=DEFAULT_SCHEMA, help="PostgreSQL schema for tagpack tables"
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option("--unique", is_flag=True, help="List Tags removing duplicates")
@click.option("--category", default="", help="List Tags of a specific category")
@click.option(
    "--network", default="", help="List Tags of a specific crypto-currency network"
)
@click.option("--csv", is_flag=True, help="Show csv output.")
def list_tagpack_cli(schema, url, unique, category, network, csv):
    """list Tags"""
    url = override_postgres_url(url)
    list_tags(url, schema, unique, category, network, csv)


@tagpack.command("insert")
@click.argument("path", default=os.getcwd())
@click.option(
    "--schema", default=DEFAULT_SCHEMA, help="PostgreSQL schema for tagpack tables"
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option(
    "-b", "--batch-size", type=int, default=1000, help="batch size for insert"
)
@click.option(
    "--public",
    is_flag=True,
    help="By default, tagpacks are declared private in the database. Use this switch to declare them public.",
)
@click.option(
    "--acl-group",
    default=None,
    help="Access group of the tagpacks instead of public or private. Only callers with access to the group see the tags.",
)
@click.option(
    "--force",
    is_flag=True,
    help="By default, tagpack insertion stops when an already inserted tagpack exists in the database. Use this switch to force re-insertion.",
)
@click.option(
    "--add-new",
    is_flag=True,
    help="By default, tagpack insertion stops when an already inserted tagpack exists in the database. Use this switch to insert new tagpacks while skipping over existing ones.",
)
@click.option(
    "--no-strict-check",
    is_flag=True,
    help="Disables check for local modifications in git repository",
)
@click.option("--no-git", is_flag=True, help="Disables check for local git repository")
@click.option(
    "--n-workers",
    type=int,
    default=1,
    help="number of workers to use for the tagpack insert. Default is 1. Zero or negative values are used as offset of the machines cpu_count.",
)
@click.option(
    "--no-validation",
    is_flag=True,
    help="Do not validate tagpacks before insert. (better insert speed)",
)
@click.option(
    "--tag-type-default",
    type=str,
    default="actor",
    help="Default value for tag-type if missing in the tagpack. Default is legacy value actor.",
)
@click.option(
    "--update",
    is_flag=True,
    help="By default, tagpack insertion stops when an already inserted tagpack exists in the database. Use this switch to update existing tagpacks if modified, but skip unmodified ones.",
)
@click.option(
    "--use-pyyaml",
    is_flag=True,
    help="Use PyYAML instead of rapidyaml for YAML parsing",
)
@click.pass_context
def insert_tagpack_cli(
    ctx,
    path,
    schema,
    url,
    batch_size,
    public,
    force,
    add_new,
    no_strict_check,
    no_git,
    n_workers,
    no_validation,
    tag_type_default,
    update,
    use_pyyaml,
    acl_group,
):
    """insert TagPacks"""
    if acl_group is not None:
        if public and acl_group != "public":
            raise click.UsageError("Use either --public or --acl-group.")
        try:
            _check_acl_group(acl_group)
        except ValueError as e:
            raise click.BadParameter(str(e), param_hint="--acl-group") from e
    url = override_postgres_url(url)

    insert_tagpack(
        url,
        schema,
        path,
        batch_size,
        public,
        force,
        add_new,
        no_strict_check,
        no_git,
        n_workers,
        no_validation,
        tag_type_default,
        ctx.obj.get("config"),
        update,
        use_pyyaml,
        acl_group,
    )


@tagpack.command()
@click.argument("label")
@click.option(
    "--schema", default=DEFAULT_SCHEMA, help="PostgreSQL schema for tagpack tables"
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option("--max", type=int, default=5, help="Limits the number of results")
def suggest_actors(schema, url, label, max):
    """suggest an actor based on input"""
    url = override_postgres_url(url)
    _suggest_actors(url, schema, label, max)


@tagpack.command()
@click.argument("path", default=os.getcwd())
@click.option(
    "--schema", default=DEFAULT_SCHEMA, help="PostgreSQL schema for tagpack tables"
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option("--max", type=int, default=5, help="Limits the number of results")
@click.option(
    "--categories",
    default="",
    help="Only edit tags of a certain category (multiple possible with semi-colon)",
)
@click.option(
    "--inplace",
    is_flag=True,
    help="If set the source tagpack file is overwritten, otherwise a new file is generated called [original_file]_with_actors.yaml.",
)
def add_actors(path, schema, url, max, categories, inplace):
    """interactively add actors to tagpack"""
    url = override_postgres_url(url)
    add_actors_to_tagpack(url, schema, path, max, categories, inplace)


def validate_actorpack(config, path):
    t0 = time.time()
    logger.info("ActorPack validation starts")
    logger.info(f"Path: {path}")

    taxonomies = _load_taxonomies(config)
    taxonomy_keys = taxonomies.keys()
    logger.info(f"Loaded taxonomies: {taxonomy_keys}")

    schema = ActorPackSchema()
    logger.info(f"Loaded schema: {schema.definition}")

    actorpack_files = collect_tagpack_files(path, search_actorpacks=True)
    n_actorpacks = len([f for fs in actorpack_files.values() for f in fs])
    logger.info(f"Collected {n_actorpacks} ActorPack files")

    no_passed = 0
    try:
        for headerfile_dir, files in actorpack_files.items():
            for actorpack_file in files:
                actorpack = ActorPack.load_from_file(
                    "", actorpack_file, schema, taxonomies, headerfile_dir
                )

                logger.info(f"{actorpack_file}:\n")

                actorpack.validate()
                logger.info("PASSED")

                no_passed += 1
    except (ValidationError, TagPackFileError, ParserError, ScannerError) as e:
        logger.error(f"FAILED: {e}")

    failed = no_passed < n_actorpacks

    status = "fail" if failed else "success"

    duration = round(time.time() - t0, 2)
    msg = f"{no_passed}/{n_actorpacks} ActorPacks passed in {duration}s"
    if status == "fail":
        logger.error(msg)
    else:
        logger.info(msg)

    if failed:
        sys.exit(1)


def insert_actorpacks(
    url, schema, path, batch_size, force, add_new, no_strict_check, no_git, config
):
    t0 = time.time()
    logger.info("ActorPack insert starts")
    logger.info(f"Path: {path}")

    if no_git:
        base_url = path
        logger.info("No repository detection done.")
    else:
        base_url = get_repository(path)
        logger.info(f"Detected repository root in {base_url}")

    tagstore = TagStore(url, schema)

    schema_obj = ActorPackSchema()
    logger.info(f"Loaded ActorPack schema definition: {schema_obj.definition}")

    config_data = _load_config(config)
    taxonomies = _load_taxonomies(config_data)
    taxonomy_keys = taxonomies.keys()
    logger.info(f"Loaded taxonomies: {taxonomy_keys}")

    actorpack_files = collect_tagpack_files(path, search_actorpacks=True)

    # resolve backlinks to remote repository and relative paths
    # For the URI we use the same logic for ActorPacks than for TagPacks
    scheck, nogit = not no_strict_check, no_git
    # One modification check for the whole repo, not one per file: each is a
    # full `git diff` (see exit_if_repo_modified).
    if scheck and not nogit:
        exit_if_repo_modified(base_url)
    # Resolve every file's last-commit time in a single history walk rather
    # than one `git log` per file (see get_last_commit_times).
    commit_times = (
        None
        if nogit
        else get_last_commit_times(
            base_url, [a for fs in actorpack_files.values() for a in fs]
        )
    )
    prepared_packs = [
        (m, h, n[0], n[1], n[2])
        for m, h, n in [
            (a, h, get_uri_for_tagpack(base_url, a, False, nogit, commit_times))
            for h, fs in actorpack_files.items()
            for a in fs
        ]
    ]

    prefix = None  # config.get("prefix", None)
    if add_new:  # don't re-insert existing tagpacks
        logger.info("Checking which ActorPacks are new to the tagstore:")
        prepared_packs = [
            (t, h, u, r, default_prefix)
            for (t, h, u, r, default_prefix) in prepared_packs
            if not tagstore.actorpack_exists(prefix if prefix else default_prefix, r)
        ]

    n_ppacks = len(prepared_packs)
    logger.info(f"Collected {n_ppacks} ActorPack files")

    no_passed = 0
    no_actors = 0

    for i, pack in enumerate(sorted(prepared_packs), start=1):
        actorpack_file, headerfile_dir, uri, relpath, default_prefix = pack

        actorpack = ActorPack.load_from_file(
            uri, actorpack_file, schema_obj, taxonomies, headerfile_dir
        )
        logger.info(f"{i} {actorpack_file}: ")
        try:
            tagstore.insert_actorpack(
                actorpack, force, prefix if prefix else default_prefix, relpath
            )
            logger.info(f"PROCESSED {len(actorpack.actors)} Actors")
            no_passed += 1
            no_actors += len(actorpack.actors)
        except Exception as e:
            logger.error(f"FAILED: {e}")

    status = "fail" if no_passed < n_ppacks else "success"

    duration = round(time.time() - t0, 2)
    msg = "Processed {}/{} ActorPacks with {} Actors in {}s."
    if status == "fail":
        logger.error(msg.format(no_passed, n_ppacks, no_actors, duration))
    else:
        logger.info(msg.format(no_passed, n_ppacks, no_actors, duration))


def list_actors(url, schema, category, csv):
    t0 = time.time()
    if not csv:
        logger.info("List actors starts")

    tagstore = TagStore(url, schema)

    try:
        qm = tagstore.list_actors(category=category)
        if not csv:
            print(f"{len(qm)} Actors found")
        else:
            print("actorpack,actor_id,actor_label,concept_label")

        for row in qm:
            print(("," if csv else ", ").join(map(str, row)))

        duration = round(time.time() - t0, 2)
        if not csv:
            click.secho(f"Done in {duration}s", fg="green")
    except Exception as e:
        logger.error(f"Operation failed: {e}")


def list_address_actors(url, schema, network, csv):
    t0 = time.time()
    if not csv:
        logger.info("List addresses with actor tags starts")

    tagstore = TagStore(url, schema)

    try:
        qm = tagstore.list_address_actors(network=network)
        if not csv:
            print(f"{len(qm)} addresses found")
        else:
            print("tag_id,tag_label,tag_address,tag_category,actor_label")

        for row in qm:
            print((", " if not csv else ",").join(map(str, row)))

        duration = round(time.time() - t0, 2)
        if not csv:
            click.secho(f"Done in {duration}s", fg="green")
    except Exception as e:
        logger.error(f"Operation failed: {e}")


# Move this to the top level of the module
class ClusterMappingArgs:
    def __init__(
        self,
        url,
        schema,
        db_nodes,
        cassandra_username,
        cassandra_password,
        ks_file,
        use_gs_lib_config_env,
        update,
    ):
        self.url = url
        self.schema = schema
        self.db_nodes = db_nodes
        self.cassandra_username = cassandra_username
        self.cassandra_password = cassandra_password
        self.ks_file = ks_file
        self.use_gs_lib_config_env = use_gs_lib_config_env
        self.update = update


@cli.group("actorpack")
def actorpack():
    """commands regarding actor information"""
    pass


@actorpack.command("validate")
@click.argument("path", default=os.getcwd())
@click.pass_context
def validate_actorpack_cli(ctx, path):  # noqa: F811
    """validate ActorPacks"""
    config = _load_config(ctx.obj.get("config"))
    validate_actorpack(config, path)


@actorpack.command("insert")
@click.argument("path", default=os.getcwd())
@click.option(
    "--schema", default=DEFAULT_SCHEMA, help="PostgreSQL schema for actorpack tables"
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option(
    "-b", "--batch-size", type=int, default=1000, help="batch size for insert"
)
@click.option(
    "--force",
    is_flag=True,
    help="By default, actorpack insertion stops when an already inserted actorpack exists in the database. Use this switch to force re-insertion.",
)
@click.option(
    "--add-new",
    is_flag=True,
    help="By default, actorpack insertion stops when an already inserted actorpack exists in the database. Use this switch to insert new actorpacks while skipping over existing ones.",
)
@click.option(
    "--no-strict-check",
    is_flag=True,
    help="Disables check for local modifications in git repository",
)
@click.option("--no-git", is_flag=True, help="Disables check for local git repository")
@click.pass_context
def insert_actorpack_cli(
    ctx, path, schema, url, batch_size, force, add_new, no_strict_check, no_git
):  # noqa: F811
    """insert ActorPacks"""
    url = override_postgres_url(url)
    insert_actorpacks(
        url,
        schema,
        path,
        batch_size,
        force,
        add_new,
        no_strict_check,
        no_git,
        ctx.obj.get("config"),
    )


@actorpack.command("list")
@click.option(
    "--schema", default=DEFAULT_SCHEMA, help="PostgreSQL schema for tagpack tables"
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option("--category", default="", help="List Actors of a specific category")
@click.option("--csv", is_flag=True, help="Show csv output.")
def list_actorpack_cli(schema, url, category, csv):  # noqa: F811
    """list Actors"""
    url = override_postgres_url(url)
    list_actors(url, schema, category, csv)


@actorpack.command()
@click.option(
    "--schema", default=DEFAULT_SCHEMA, help="PostgreSQL schema for tagpack tables"
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option(
    "--network", default="", help="List addresses of a specific crypto-currency network"
)
@click.option("--csv", is_flag=True, help="Show csv output.")
def list_address_actor(schema, url, network, csv):
    """list addresses-actors"""
    url = override_postgres_url(url)
    list_address_actors(url, schema, network, csv)


def list_taxonomies(config):
    logger.info("Show configured taxonomies")
    count = 0
    if "taxonomies" not in config:
        logger.error("No configured taxonomies")
    else:
        for key, value in config["taxonomies"].items():
            logger.info(value)
            count += 1
        click.secho(f"{count} configured taxonomies", fg="green")


def show_taxonomy_concepts(config, taxonomy, tree, verbose):
    from anytree import RenderTree

    if "taxonomies" not in config:
        logger.error("No taxonomies configured")
        return

    print(f"Showing concepts of taxonomy {taxonomy}")
    uri = config["taxonomies"][taxonomy]
    print(f"URI: {uri}\n")
    taxonomy_obj = _load_taxonomy(config, taxonomy)
    if tree:
        for pre, fill, node in RenderTree(taxonomy_obj.get_concept_tree()):
            print("%s%s" % (pre, node.name))
    else:
        if verbose:
            headers = ["Id", "Label", "Level", "Uri", "Description"]
            table = [
                [c.id, c.label, c.level, c.uri, c.description]
                for c in taxonomy_obj.concepts
            ]
        elif taxonomy == "confidence":
            headers = ["Level", "Label"]
            table = [[c.level, c.label] for c in taxonomy_obj.concepts]
        else:
            headers = ["Id", "Label"]
            table = [[c.id, c.label] for c in taxonomy_obj.concepts]

        print(tabulate(table, headers=headers))
        print(f"{len(taxonomy_obj.concepts)} taxonomy concepts")


def insert_taxonomy():
    logger.error(
        "tagpack-tool taxonomy insert was"
        " retired in favor of tagstore init, please use this command"
    )
    sys.exit(1)


@cli.group("taxonomy")
@click.pass_context
def taxonomy(ctx):
    """taxonomy commands"""
    # Default behavior when no subcommand is provided
    if ctx.invoked_subcommand is None:
        config = _load_config(ctx.obj.get("config"))
        list_taxonomies(config)


@taxonomy.command("list")
@click.pass_context
def list_taxonomies_cli(ctx):  # noqa: F811
    """list taxonomy concepts"""
    config = _load_config(ctx.obj.get("config"))
    list_taxonomies(config)


@taxonomy.command()
@click.argument(
    "taxonomy_key",
    type=click.Choice(["abuse", "entity", "confidence", "country", "concept"]),
)
@click.option("-v", "--verbose", is_flag=True, help="verbose concepts")
@click.option("--tree", is_flag=True, help="Show as tree")
@click.pass_context
def show(ctx, taxonomy_key, verbose, tree):
    """show taxonomy concepts"""
    config = _load_config(ctx.obj.get("config"))
    show_taxonomy_concepts(config, taxonomy_key, tree, verbose)


@taxonomy.command("insert")
@click.argument(
    "taxonomy_key",
    type=click.Choice(["abuse", "entity", "confidence", "country", "concept"]),
    required=False,
)
@click.option(
    "--schema", default=DEFAULT_SCHEMA, help="PostgreSQL schema for taxonomy tables"
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
def insert_taxonomy_cli(taxonomy_key, schema, url):  # noqa: F811
    """insert taxonomy into GraphSense"""
    insert_taxonomy()


def check_cluster_mapping_staleness(
    url,
    schema,
    db_nodes,
    cassandra_username,
    cassandra_password,
    ks_file,
    use_gs_lib_config_env,
    sample_size,
):
    """Sample mapped addresses per network, compare stored vs. current cluster_id.

    Each regime's mapping table is compared against its own clustering: v1
    rows against the legacy cluster ids and — for networks whose keyspace
    carries the fresh-clustering marker — *_v2 rows against the fresh
    membership (where delta-updater merges make drift a matter of course).

    Each eligible network contributes up to `sample_size` rows per regime,
    biased toward heavy-hitter clusters. A global limit would be dominated by
    BTC and hide drift on smaller chains.

    Returns (overall_divergence_rate, per_network_stats); fresh-regime
    entries are keyed ``<network>[fresh]``. Skips eth-like networks
    (ETH/TRX) — they have no real clustering, so cluster_id == address_id
    and drift is not possible.
    """
    args = ClusterMappingArgs(
        url,
        schema,
        db_nodes,
        cassandra_username,
        cassandra_password,
        ks_file,
        use_gs_lib_config_env,
        update=False,
    )
    ks_mapping = load_ks_mapping(args)
    eligible_networks = [n for n in ks_mapping.keys() if not is_eth_like(n)]
    if not eligible_networks:
        return 0.0, {}

    tagstore = TagStore(url, schema)
    gs = GraphSense(
        args.db_nodes,
        ks_mapping,
        username=args.cassandra_username,
        password=args.cassandra_password,
    )

    legs = [(eligible_networks, False)]
    fresh_networks = [n for n in eligible_networks if gs.is_fresh_network(n)]
    if fresh_networks:
        if tagstore.cluster_mapping_table_exists(fresh=True):
            legs.append((fresh_networks, True))
        else:
            logger.warning(
                "Skipping fresh-mapping staleness check: tagstore lacks the "
                "*_v2 relations (run `graphsense-cli tagstore init`)."
            )

    per_network = {}
    total_checked = 0
    total_diverged = 0
    for leg_networks, fresh in legs:
        rows = tagstore.get_cluster_mapping_sample(
            sample_size, networks=leg_networks, fresh=fresh
        )
        if not rows:
            continue
        sample = pd.DataFrame(rows, columns=["address", "network", "stored_cluster_id"])
        for network_key, batch in sample.groupby("network"):
            network = str(network_key)
            if not gs.keyspace_for_network_exists(network):
                logger.warning(
                    f"Skipping staleness check for {network}: keyspace missing"
                )
                continue
            current = gs.get_address_clusters(
                batch[["address"]].copy(), network, fresh=fresh
            )
            if current.empty:
                continue
            merged = batch.merge(
                current[["address", "cluster_id"]], on="address", how="inner"
            )
            if merged.empty:
                continue
            diverged = (merged["stored_cluster_id"] != merged["cluster_id"]).sum()
            checked = len(merged)
            per_network[f"{network}[fresh]" if fresh else network] = {
                "checked": int(checked),
                "diverged": int(diverged),
                "rate": float(diverged) / checked if checked else 0.0,
            }
            total_checked += checked
            total_diverged += int(diverged)

    overall = (total_diverged / total_checked) if total_checked else 0.0
    return overall, per_network


def _legacy_mappings_are_stale(per_network):
    """Whether the staleness check found a stored legacy mapping that differs
    from the graph datastore.

    One is enough, as in the sample of a narrowed rerun: the threshold of the
    check only decides whether there is a rerun. ``per_network`` is the second
    result of ``check_cluster_mapping_staleness``, where the entries of the
    fresh clustering are keyed ``<network>[fresh]``.
    """
    return any(
        stats["diverged"] > 0
        for key, stats in per_network.items()
        if not key.endswith("[fresh]")
    )


# A cluster-mapping batch is tried this often before the sync fails; the
# inserts are upserts, so a repeated batch leaves the rows that its first
# attempt stored as they are.
CLUSTER_MAPPING_BATCH_ATTEMPTS = 2
CLUSTER_MAPPING_RETRY_DELAY_S = 10
# A batch that runs this long writes the stacks of all threads of its worker
# to stderr, and again after every further interval: where a hanging batch
# waits is then in the log. A batch normally takes seconds.
CLUSTER_MAPPING_BATCH_STACK_DUMP_AFTER_S = 300


class ClusterMappingBatchError(RuntimeError):
    """A cluster-mapping batch failed in a pool worker, as plain text.

    The worker's original exception can hold driver objects (Cassandra
    connections with locks) that do not pickle. The pool then cannot send it
    back and the parent only sees ``MaybeEncodingError: ... cannot pickle
    '_thread.RLock' object`` (nightly sync 2026-11-24), without the cause.
    This one carries the original type, message and traceback as a string.
    """


def _insert_cluster_mapping_batch(
    network, ks_mapping, args, batch, fresh, legacy_rerun, written
):
    """One attempt at a batch. ``written`` counts the new and changed rows of
    the batch over all its attempts; this one adds its own."""
    tagstore = TagStore(args.url, args.schema)
    gs = None
    try:
        gs = GraphSense(
            args.db_nodes,
            ks_mapping,
            username=args.cassandra_username,
            password=args.cassandra_password,
        )
        if not gs.keyspace_for_network_exists(network):
            logger.error(
                "At least one of the configured keyspaces"
                f" for network {network} does not exist."
            )
            return (network, {})
        # Without a legacy rerun only the addresses that have no legacy
        # mapping yet are looked up there (the batch then says which).
        to_map = batch if legacy_rerun else batch[~batch["has_legacy_mapping"]]
        counts = {"resolved": 0}
        if not to_map.empty:
            clusters = gs.get_address_clusters(to_map, network, fresh=False)
            clusters["network"] = network
            new, changed = tagstore.insert_cluster_mappings(clusters, fresh=False)
            written.update(new=new, changed=changed)
            counts["resolved"] = len(clusters)
        counts.update(new=written["new"], changed=written["changed"])
        if fresh:
            # Dual-write during migration: fresh-marked networks map the same
            # addresses against the fresh membership into the *_v2 relations,
            # so legacy-id readers (v1) and fresh-id readers (v2) both stay
            # current until the legacy cluster tables are retired.
            fresh_clusters = gs.get_address_clusters(batch, network, fresh=True)
            fresh_clusters["network"] = network
            new, changed = tagstore.insert_cluster_mappings(fresh_clusters, fresh=True)
            written.update(fresh_new=new, fresh_changed=changed)
            counts.update(
                fresh_resolved=len(fresh_clusters),
                fresh_new=written["fresh_new"],
                fresh_changed=written["fresh_changed"],
            )
        return (network, counts)
    finally:
        # Shut the Cassandra session down here, not at process exit: a
        # worker that ended with requests in flight logged "cannot schedule
        # new futures after shutdown" for each of its driver retries.
        closers = (
            getattr(gs, "close", None),
            getattr(getattr(tagstore, "conn", None), "close", None),
        )
        for close in closers:
            if close is None:
                continue
            try:
                close()
            except Exception as e:
                logger.warning(f"Closing a cluster-mapping connection failed: {e!r}")


def insert_cluster_mapping_wp(
    network, ks_mapping, args, batch, fresh, legacy_rerun=True
):
    """Map one batch of addresses (pool worker); retried once on any error."""
    dumping = _dump_stacks_if_still_running(CLUSTER_MAPPING_BATCH_STACK_DUMP_AFTER_S)
    try:
        return _insert_cluster_mapping_attempts(
            network, ks_mapping, args, batch, fresh, legacy_rerun
        )
    finally:
        if dumping:
            faulthandler.cancel_dump_traceback_later()


def _dump_stacks_if_still_running(seconds):
    """Arm faulthandler to write every thread's stack to stderr after
    ``seconds`` and again after each further ``seconds``, until it is
    cancelled. Its watchdog thread needs no interpreter lock, so it also
    reports a worker that is blocked for good. False if stderr has no file
    descriptor to write to."""
    try:
        faulthandler.dump_traceback_later(seconds, repeat=True)
    except (AttributeError, OSError, ValueError):
        return False
    return True


def _insert_cluster_mapping_attempts(
    network, ks_mapping, args, batch, fresh, legacy_rerun
):
    # Each regime commits on its own, so the rows that a failed attempt stored
    # are unchanged rows for the next one. The count goes over all attempts:
    # "0 new, 0 changed" must mean that the batch wrote nothing.
    written = Counter()
    failure = None
    for attempt in range(1, CLUSTER_MAPPING_BATCH_ATTEMPTS + 1):
        try:
            return _insert_cluster_mapping_batch(
                network, ks_mapping, args, batch, fresh, legacy_rerun, written
            )
        except Exception as e:
            failure = (type(e).__qualname__, str(e)[:2000], traceback.format_exc())
            logger.warning(
                f"Cluster mapping of a batch of {len(batch)} {network} addresses "
                f"failed (attempt {attempt}/{CLUSTER_MAPPING_BATCH_ATTEMPTS}): "
                f"{failure[0]}: {failure[1][:300]}"
            )
            if attempt < CLUSTER_MAPPING_BATCH_ATTEMPTS:
                time.sleep(CLUSTER_MAPPING_RETRY_DELAY_S * attempt)
    name, msg, tb = failure
    raise ClusterMappingBatchError(
        f"cluster mapping of a batch of {len(batch)} {network} addresses failed "
        f"{CLUSTER_MAPPING_BATCH_ATTEMPTS} times: {name}: {msg}\n{tb}"
    )


def load_ks_mapping(args):
    if args.use_gs_lib_config_env:
        # Go through the config module rather than reading the YAML directly:
        # it resolves ${VAR} placeholders (so a password supplied via env var
        # is not passed to Cassandra as a literal "${VAR}" string) and honours
        # the GRAPHSENSE_CONFIG_YAML / .graphsense.yaml file overrides.
        from graphsenselib.config import get_config

        config = get_config()
        try:
            if not config.is_loaded():
                config.load()
        except Exception as e:
            logger.error(f"Could not load graphsense config: {e}")
            sys.exit(1)

        if args.use_gs_lib_config_env not in config.get_configured_environments():
            logger.error(
                f"Environment {args.use_gs_lib_config_env} not found in gs-config"
            )
            sys.exit(1)

        env = config.get_environment(args.use_gs_lib_config_env)
        args.db_nodes = env.cassandra_nodes
        args.cassandra_username, args.cassandra_password = (
            env.get_cassandra_credentials(readonly=True)
        )
        return {
            k.upper(): {
                "raw": v.raw_keyspace_name,
                "transformed": v.transformed_keyspace_name,
            }
            for k, v in env.keyspaces.items()
        }
    else:
        if args.ks_file and os.path.exists(args.ks_file):
            return json.load(open(args.ks_file))
        else:
            logger.error(f"Keyspace config file not found at {args.ks_file}")
            sys.exit(1)


def init_db():
    logger.error(
        "tagpack-tool init was retired"
        " in favor of tagstore init, please use this command"
    )
    sys.exit(1)


def _networks_with_changed_legacy_mappings(tagstore, gs, networks, sample_size):
    """Networks whose stored legacy mappings differ from the graph datastore.

    A legacy mapping does not change while its keyspace lives: a legacy
    cluster keeps its id and size, and an account-model address is its own
    cluster. After a rebuild of the keyspace the stored mappings are out of
    date. A random sample of them per network is looked up again; one
    difference in cluster id or size is enough to name the network. A size
    that the graph datastore cannot give at the moment is not a difference.
    """
    changed = set()
    for network in sorted(networks):
        if not gs.keyspace_for_network_exists(network):
            continue
        rows = tagstore.get_cluster_mapping_random_sample(network, sample_size)
        if not rows:
            logger.info(
                f"{network}: no stored cluster mapping in the sample, none "
                "compared with the graph datastore"
            )
            continue
        sample = pd.DataFrame(rows, columns=["address", "stored_id", "stored_size"])
        current = gs.get_address_clusters(sample[["address"]], network, fresh=False)
        if current.empty:
            logger.warning(
                f"{network}: none of {len(sample)} sampled cluster mappings was "
                "found in the graph datastore"
            )
            continue
        missing = int((~sample["address"].isin(current["address"])).sum())
        if missing:
            logger.warning(
                f"{network}: {missing} of {len(sample)} sampled cluster mappings "
                "were not found in the graph datastore"
            )
        both = sample.merge(
            current[["address", "cluster_id", "no_addresses"]], on="address"
        )
        size_known = both["no_addresses"].notna()
        differing = int(
            (
                (both["stored_id"] != both["cluster_id"])
                | (size_known & (both["stored_size"] != both["no_addresses"]))
            ).sum()
        )
        logger.info(
            f"{network}: {differing} of {len(both)} sampled cluster mappings "
            "differ from the graph datastore"
        )
        if differing:
            changed.add(network)
    return changed


def _address_batches(rows, columns, batch_size, networks):
    """Batches of at most ``batch_size`` rows of one network each, made while
    the rows come in. Rows of a network not in ``networks`` are left out."""
    at = columns.index("network")
    pending = defaultdict(list)
    for row in rows:
        network = row[at]
        if network not in networks:
            continue
        batch = pending[network]
        batch.append(row)
        if len(batch) == batch_size:
            del pending[network]
            yield network, pd.DataFrame(batch, columns=columns)
    for network in sorted(pending):
        yield network, pd.DataFrame(pending[network], columns=columns)


POOL_PROGRESS_INTERVAL_S = 60
# No workpackage finished for this long although some are running: their
# workers are taken to hang. A cluster-mapping batch normally takes seconds.
POOL_STALL_TIMEOUT_S = 900
# A stalled pool is replaced this often in one run; each time the
# workpackages it did not finish are run again in the new pool.
POOL_STALL_RESTARTS = 2
# How often the pool is looked at while no workpackage finishes.
POOL_POLL_INTERVAL_S = 1
# How long a pool that is being ended gets before its workers are killed.
POOL_TERMINATE_GRACE_S = 10


class PoolStalledError(RuntimeError):
    """The worker pool stopped finishing workpackages, also after it was
    replaced ``POOL_STALL_RESTARTS`` times."""


def _stop_stalled_pool(pool):
    """End a pool whose workers may hang, without waiting for them forever.

    ``terminate()`` sends the workers SIGTERM and then waits for each of them;
    a worker that is blocked outside the interpreter never handles the
    signal. So it runs in a thread, and the workers that are still alive
    after ``POOL_TERMINATE_GRACE_S`` are killed. Not the other way round: an
    idle worker killed while it waits for a task keeps the task queue's lock,
    and ``terminate()`` then waits for that lock.
    """
    workers = list(getattr(pool, "_pool", ()))
    stopping = threading.Thread(target=pool.terminate, daemon=True)
    stopping.start()
    stopping.join(POOL_TERMINATE_GRACE_S)
    if not stopping.is_alive():
        return
    for worker in workers:
        kill = getattr(worker, "kill", None)  # a ThreadPool's workers have none
        if kill is not None and worker.is_alive():
            logger.warning(f"Pool worker {worker.pid} did not stop; killing it.")
            kill()
    stopping.join(POOL_TERMINATE_GRACE_S)
    if stopping.is_alive():
        logger.warning("The stalled worker pool did not shut down; leaving it behind.")


def _map_in_pool(function, workpackages, processes, in_flight, describe=None):
    """``Pool.starmap`` that reads ``workpackages`` as the workers need them.

    At most ``in_flight`` workpackages are handed to the pool and not yet
    finished. Like ``starmap`` it waits for all of them, then returns their
    results in order or raises the first error. Logs the number of finished
    workpackages at most every ``POOL_PROGRESS_INTERVAL_S`` seconds, and
    while none finishes a warning with how many are running and for how long
    (``describe`` turns a workpackage into a few words for it).

    A pool that finishes nothing for ``POOL_STALL_TIMEOUT_S`` seconds is
    killed and replaced, and its unfinished workpackages run again: they
    must be safe to repeat. After ``POOL_STALL_RESTARTS`` replacements the
    next stall raises ``PoolStalledError``.
    """
    start = last_logged = last_finished = time.monotonic()
    todo = enumerate(workpackages)
    again = deque()  # (index, workpackage) of a stalled pool
    running = {}  # index -> (workpackage, handed out at)
    outcomes = {}  # index -> (succeeded, result or error)
    done = queue.SimpleQueue()
    restarts = 0

    def running_now(now):
        """A few words on the workpackages that are running, longest first."""
        longest = sorted(running.items(), key=lambda item: item[1][1])
        text = f"{len(running)} running, the longest for {now - longest[0][1][1]:.0f}s"
        if describe is not None:
            shown = ", ".join(describe(wp) for _, (wp, _) in longest[:3])
            text += f" ({shown}{', ...' if len(longest) > 3 else ''})"
        return text

    pool = Pool(processes=processes, maxtasksperchild=1)
    try:
        while True:
            while len(running) < in_flight:
                index, workpackage = (
                    again.popleft() if again else next(todo, (None, None))
                )
                if index is None:
                    break
                running[index] = (workpackage, time.monotonic())
                # Both callbacks run in the pool's result thread and only
                # pass the outcome on; this thread does the bookkeeping.
                pool.apply_async(
                    function,
                    workpackage,
                    callback=lambda value, i=index: done.put((i, True, value)),
                    error_callback=lambda error, i=index: done.put((i, False, error)),
                )
            if not running:
                break

            try:
                index, succeeded, value = done.get(timeout=POOL_POLL_INTERVAL_S)
            except queue.Empty:
                now = time.monotonic()
                # Quiet since the last result, or since the oldest running
                # workpackage was handed out if that was later (reading the
                # next workpackages can take long by itself).
                quiet = now - max(
                    last_finished, min(since for _, since in running.values())
                )
                if quiet >= POOL_STALL_TIMEOUT_S:
                    stalled = f"No batch finished for {quiet:.0f}s: {running_now(now)}."
                    if restarts >= POOL_STALL_RESTARTS:
                        raise PoolStalledError(
                            f"{stalled} The worker pool was already replaced "
                            f"{restarts} times; giving up."
                        )
                    restarts += 1
                    logger.error(
                        f"{stalled} Killing the worker pool and running them "
                        f"again in a new one (restart {restarts} of "
                        f"{POOL_STALL_RESTARTS})."
                    )
                    _stop_stalled_pool(pool)
                    pool = Pool(processes=processes, maxtasksperchild=1)
                    for stuck in sorted(running):
                        again.append((stuck, running.pop(stuck)[0]))
                    last_finished = last_logged = time.monotonic()
                elif (
                    quiet >= POOL_PROGRESS_INTERVAL_S
                    and now - last_logged >= POOL_PROGRESS_INTERVAL_S
                ):
                    last_logged = now
                    logger.warning(
                        f"No batch finished for {quiet:.0f}s ({len(outcomes)} "
                        f"finished after {now - start:.0f}s): {running_now(now)}. "
                        f"The pool is replaced after {POOL_STALL_TIMEOUT_S}s "
                        "without a finished batch."
                    )
                continue

            if index not in running:
                continue  # finished by a pool that was replaced meanwhile
            del running[index]
            outcomes[index] = (succeeded, value)
            now = last_finished = time.monotonic()
            if now - last_logged >= POOL_PROGRESS_INTERVAL_S:
                last_logged = now
                logger.info(
                    f"{len(outcomes)} batches finished after {now - start:.0f}s"
                )
        pool.close()
        pool.join()
    except BaseException:
        _stop_stalled_pool(pool)
        raise

    results = []
    for index in range(len(outcomes)):
        succeeded, value = outcomes[index]
        if not succeeded:
            raise value
        results.append(value)
    return results


def insert_cluster_mapping(
    url,
    schema,
    db_nodes,
    cassandra_username,
    cassandra_password,
    ks_file,
    use_gs_lib_config_env,
    update,
    batch_size=5_000,
    fresh_only=False,
    sample_size=2000,
):
    """Map tagged addresses to their clusters.

    ``update`` looks every address up again, else only the ones without a
    mapping. With ``fresh_only`` an update looks every address up again only
    in the fresh clustering. Legacy mappings are stored for addresses that
    have none; a network gets all of them again only when a sample of
    ``sample_size`` stored mappings differs from the graph datastore.
    """
    # Use the module-level class instead
    args = ClusterMappingArgs(
        url,
        schema,
        db_nodes,
        cassandra_username,
        cassandra_password,
        ks_file,
        use_gs_lib_config_env,
        update,
    )

    t0 = time.time()
    tagstore = TagStore(url, schema)
    ks_mapping = load_ks_mapping(args)
    logger.info("Importing with mapping config: ", ks_mapping)
    networks = ks_mapping.keys()
    gs = GraphSense(
        args.db_nodes,
        ks_mapping,
        username=args.cassandra_username,
        password=args.cassandra_password,
    )

    # Networks whose transformed keyspace carries the fresh-clustering marker
    # get dual-written: legacy mapping into v1 plus fresh mapping into *_v2.
    fresh_networks = {n for n in networks if gs.is_fresh_network(n)}
    if fresh_networks and not tagstore.cluster_mapping_table_exists(fresh=True):
        logger.error(
            f"Networks {sorted(fresh_networks)} run fresh clustering but this "
            "tagstore lacks the *_v2 relations; run `graphsense-cli tagstore "
            "init` against it first."
        )
        sys.exit(1)

    # legacy_rerun_networks: the networks whose every loaded address is looked
    # up in the legacy regime, and not only the ones without a mapping.
    if update and fresh_only:
        legacy_rerun_networks = _networks_with_changed_legacy_mappings(
            tagstore, gs, networks, sample_size
        )
        if legacy_rerun_networks:
            logger.warning(
                f"Stored legacy cluster mappings of {sorted(legacy_rerun_networks)} "
                "differ from the graph datastore (rebuilt keyspace?); mapping "
                "all their addresses again."
            )
        rows = tagstore.get_addresses_to_map(
            list(networks), sorted(fresh_networks | legacy_rerun_networks)
        )
        columns = ["address", "network", "has_legacy_mapping"]
    else:
        legacy_rerun_networks = set(networks)
        rows = tagstore.get_addresses(update)
        columns = ["address", "network"]

    # The addresses come in pages and go to the workers in batches as they
    # are read, so the run never holds all of them.
    mapped_networks = {n for n in networks if gs.contains_keyspace_mapping(n)}
    workpackages = (
        (
            network,
            ks_mapping,
            args,
            batch,
            network in fresh_networks,
            network in legacy_rerun_networks,
        )
        for network, batch in _address_batches(
            rows, columns, batch_size, mapped_networks
        )
    )

    nr_workers = int(cpu_count() / 2)
    logger.info(
        f"Processing batches of up to {batch_size} addresses for "
        f"{len(networks)} networks on {nr_workers} workers."
        + (
            f" Dual-writing fresh mappings for {sorted(fresh_networks)}."
            if fresh_networks
            else ""
        )
    )

    # The workers fork from this process, one per batch, for the whole run.
    # Everything asked of the graph datastore above is answered by now, so
    # its session is closed first: a fork while the driver's threads are at
    # work can leave the child with a lock that nothing releases.
    gs.close()

    processed_workpackages = _map_in_pool(
        insert_cluster_mapping_wp,
        workpackages,
        processes=nr_workers,
        in_flight=2 * nr_workers,
        describe=lambda wp: f"{wp[0]} batch of {len(wp[3])} addresses",
    )

    # Per network and regime: the addresses the graph datastore resolved, and
    # how many of their mappings were new or differed from the stored ones.
    totals = {}
    for network, counts in processed_workpackages:
        totals.setdefault(network, Counter()).update(counts)
    processed_networks = set(totals)

    for network, c in sorted(totals.items()):
        logger.info(
            f"{network} cluster mappings: {c['resolved']} resolved, "
            f"{c['new']} new, {c['changed']} changed"
        )
        if network in fresh_networks:
            logger.info(
                f"{network} fresh cluster mappings: {c['fresh_resolved']} resolved, "
                f"{c['fresh_new']} new, {c['fresh_changed']} changed"
            )

    tagstore.finish_mappings_update(networks)
    duration = round(time.time() - t0, 2)
    scope = "missing" if not update else "fresh and missing" if fresh_only else "all"
    logger.info(
        f"Inserted {scope} cluster mappings for {processed_networks} in {duration}s "
        f"({len(processed_workpackages)} batches)"
    )


def update_db(url, schema):
    tagstore = TagStore(url, schema)
    tagstore.refresh_db()
    logger.info("All relevant views have been updated.")


def _remove_duplicates(url, schema):
    tagstore = TagStore(url, schema)
    rows_deleted = tagstore.remove_duplicates()
    msg = f"{rows_deleted} duplicate tags have been deleted from the database."
    logger.info(msg)


def show_tagstore_composition(url, schema, csv, by_network):
    tagstore = TagStore(url, schema)
    headers = (
        ["creator", "group", "network", "labels_count", "tags_count"]
        if by_network
        else ["creator", "group", "labels_count", "tags_count"]
    )
    df = pd.DataFrame(
        tagstore.get_tagstore_composition(by_network=by_network), columns=headers
    )

    if csv:
        print(df.to_csv(header=True, sep=",", index=True))
    else:
        with pd.option_context(
            "display.max_rows", None, "display.max_columns", None
        ):  # more options can be specified also
            print(tabulate(df, headers=headers, tablefmt="psql"))


def show_tagstore_source_repos(url, schema, csv):
    tagstore = TagStore(url, schema)

    res = tagstore.tagstore_source_repos()
    df = pd.DataFrame(res)
    if csv:
        print(df.to_csv(header=True, sep=",", index=True))
    else:
        print(
            tabulate(
                df,
                headers=df.columns,
                tablefmt="psql",
                maxcolwidths=[None, None, 10, 50],
            )
        )


@cli.group("tagstore")
def tagstore():  # noqa: F811
    """database housekeeping commands"""
    pass


@tagstore.command()
@click.option(
    "--schema",
    default=DEFAULT_SCHEMA,
    help="PostgreSQL schema for GraphSense cluster mapping table",
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
def init(schema, url):
    """init the database"""
    init_db()


@tagstore.command()
@click.option(
    "-d",
    "--db-nodes",
    multiple=True,
    default=["localhost"],
    help='Cassandra node(s); default "localhost"',
)
@click.option("--cassandra-username", default=None, help="Cassandra Username")
@click.option("--cassandra-password", default=None, help="Cassandra password")
@click.option(
    "-f",
    "--ks-file",
    help="JSON file with Cassandra keyspaces that contain GraphSense cluster mappings",
)
@click.option(
    "--use-gs-lib-config-env",
    help="Load ks-mapping from global graphsense-lib config. Overrides --ks_file and --db_nodes",
)
@click.option(
    "--schema",
    default=DEFAULT_SCHEMA,
    help="PostgreSQL schema for GraphSense cluster mapping table",
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option(
    "--update",
    is_flag=True,
    help=(
        "Look every address up again in the fresh clustering. In the legacy "
        "clustering and on account-model networks only addresses without a "
        "stored mapping with a cluster size are looked up, unless "
        "--recheck-stored-cluster-mappings is given."
    ),
)
@click.option(
    "--recheck-stored-cluster-mappings",
    is_flag=True,
    help=(
        "With an update (--update or --auto-rerun-if-stale): also look up "
        "again the stored legacy and account-model mappings that have a "
        "cluster size. Without it these are only compared in a random sample "
        "per network (--staleness-sample-size), and a network whose sample "
        "differs is mapped again in full. Use it once after a rebuild of a "
        "keyspace."
    ),
)
@click.option(
    "--auto-rerun-if-stale",
    is_flag=True,
    help=(
        "Run a staleness check first; only do a full update if the divergence "
        "rate is at or above --staleness-threshold. Otherwise only newly-"
        "inserted addresses are mapped. Ignored if --update is also set."
    ),
)
@click.option(
    "--staleness-sample-size",
    type=click.IntRange(min=1),
    default=2000,
    show_default=True,
    help=(
        "Sample size *per network* for --auto-rerun-if-stale. Each eligible "
        "(non-eth-like) network is sampled independently. Also the sample "
        "size per network of the comparison of the stored mappings in an "
        "update, which samples the account-model networks too."
    ),
)
@click.option(
    "--staleness-threshold",
    type=float,
    default=0.05,
    show_default=True,
    help=(
        "Divergence rate (0.0-1.0) at or above which --auto-rerun-if-stale "
        "triggers a full update. Compared against the maximum per-network "
        "rate, so drift on any one chain is enough to trigger."
    ),
)
def insert_cluster_mappings(
    db_nodes,
    cassandra_username,
    cassandra_password,
    ks_file,
    use_gs_lib_config_env,
    schema,
    url,
    update,
    recheck_stored_cluster_mappings,
    auto_rerun_if_stale,
    staleness_sample_size,
    staleness_threshold,
):
    """insert cluster mappings"""
    if recheck_stored_cluster_mappings and not (update or auto_rerun_if_stale):
        raise click.UsageError(
            "--recheck-stored-cluster-mappings needs --update or --auto-rerun-if-stale"
        )
    update_fresh_only = not recheck_stored_cluster_mappings
    url = override_postgres_url(url)

    if auto_rerun_if_stale and not update:
        logger.info(
            f"Checking cluster mapping staleness "
            f"(sample={staleness_sample_size}, threshold={staleness_threshold:.2%})..."
        )
        overall, per_network = check_cluster_mapping_staleness(
            url=url,
            schema=schema,
            db_nodes=list(db_nodes),
            cassandra_username=cassandra_username,
            cassandra_password=cassandra_password,
            ks_file=ks_file,
            use_gs_lib_config_env=use_gs_lib_config_env,
            sample_size=staleness_sample_size,
        )
        for net, stats in per_network.items():
            logger.info(
                f"  {net}: {stats['diverged']}/{stats['checked']} "
                f"diverged ({stats['rate']:.2%})"
            )
        if per_network:
            max_net, max_stats = max(per_network.items(), key=lambda kv: kv[1]["rate"])
            max_rate = float(max_stats["rate"])
        else:
            max_net, max_rate = None, 0.0
        if max_rate >= staleness_threshold:
            # A differing legacy mapping is what a narrowed update only
            # samples for: the check found one, so everything is updated.
            update_fresh_only = update_fresh_only and not _legacy_mappings_are_stale(
                per_network
            )
            logger.info(
                f"Max per-network divergence {max_rate:.2%} on '{max_net}' "
                f">= threshold {staleness_threshold:.2%} "
                f"(overall {overall:.2%}); "
                + (
                    "updating the fresh clustering only."
                    if update_fresh_only
                    else "running full update."
                )
            )
            update = True
        else:
            logger.info(
                f"Max per-network divergence {max_rate:.2%} < threshold "
                f"{staleness_threshold:.2%} (overall {overall:.2%}); "
                "mapping new addresses only."
            )

    insert_cluster_mapping(
        url,
        schema,
        list(db_nodes),
        cassandra_username,
        cassandra_password,
        ks_file,
        use_gs_lib_config_env,
        update,
        fresh_only=update_fresh_only and update,
        sample_size=staleness_sample_size,
    )


@tagstore.command(name="check-cluster-mapping-staleness")
@click.option(
    "-d",
    "--db-nodes",
    multiple=True,
    default=["localhost"],
    help='Cassandra node(s); default "localhost"',
)
@click.option("--cassandra-username", default=None, help="Cassandra Username")
@click.option("--cassandra-password", default=None, help="Cassandra password")
@click.option(
    "-f",
    "--ks-file",
    help="JSON file with Cassandra keyspaces that contain GraphSense cluster mappings",
)
@click.option(
    "--use-gs-lib-config-env",
    help="Load ks-mapping from global graphsense-lib config. Overrides --ks-file and --db-nodes",
)
@click.option(
    "--schema",
    default=DEFAULT_SCHEMA,
    help="PostgreSQL schema for GraphSense cluster mapping table",
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option(
    "--sample-size",
    type=int,
    default=2000,
    show_default=True,
    help="Number of mapped addresses to sample (biased toward large clusters).",
)
def check_cluster_mapping_staleness_cli(
    db_nodes,
    cassandra_username,
    cassandra_password,
    ks_file,
    use_gs_lib_config_env,
    schema,
    url,
    sample_size,
):
    """Compare stored vs. current cluster_id for a sample of mapped addresses; print divergence."""
    url = override_postgres_url(url)
    overall, per_network = check_cluster_mapping_staleness(
        url=url,
        schema=schema,
        db_nodes=list(db_nodes),
        cassandra_username=cassandra_username,
        cassandra_password=cassandra_password,
        ks_file=ks_file,
        use_gs_lib_config_env=use_gs_lib_config_env,
        sample_size=sample_size,
    )
    if not per_network:
        click.echo("No eligible addresses sampled (eth-like networks are skipped).")
        return
    rows = [
        [net, stats["checked"], stats["diverged"], f"{stats['rate']:.2%}"]
        for net, stats in sorted(per_network.items())
    ]
    click.echo(
        tabulate(
            rows,
            headers=["network", "checked", "diverged", "rate"],
            tablefmt="github",
        )
    )
    click.echo(f"\nOverall divergence: {overall:.2%}")


@tagstore.command()
@click.option(
    "--schema",
    default=DEFAULT_SCHEMA,
    help="PostgreSQL schema for GraphSense cluster mapping table",
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
def refresh_views(schema, url):
    """update views"""
    url = override_postgres_url(url)
    update_db(url, schema)


@tagstore.command()
@click.option(
    "--schema",
    default=DEFAULT_SCHEMA,
    help="PostgreSQL schema for GraphSense cluster mapping table",
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
def remove_duplicates(schema, url):
    """remove duplicate tags"""
    url = override_postgres_url(url)
    _remove_duplicates(url, schema)


@tagstore.command()
@click.option(
    "--schema", default=DEFAULT_SCHEMA, help="PostgreSQL schema for tagpack tables"
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option("--csv", is_flag=True, help="Show csv output.")
@click.option(
    "--by-network", is_flag=True, help="Include currency/network in statistic."
)
def show_composition(schema, url, csv, by_network):
    """Shows the tag composition grouped by creator and category."""
    url = override_postgres_url(url)
    show_tagstore_composition(url, schema, csv, by_network)


@tagstore.command()
@click.option(
    "--schema", default=DEFAULT_SCHEMA, help="PostgreSQL schema for tagpack tables"
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option("--csv", is_flag=True, help="Show csv output.")
def show_source_repos(schema, url, csv):
    """Shows which repos sources are stored in the database."""
    url = override_postgres_url(url)
    show_tagstore_source_repos(url, schema, csv)


def print_quality_measures(qm):
    if qm:
        print("Tag and Actor metrics:")
        tc = qm["tag_count"]
        tca = qm["tag_count_with_actors"]
        print(f"\t{'#Tags:':<35} {tc:10}")
        if tc > 0:
            print(f"\t{' with actors:':<35} {tca:10} ({(100 * tca) / tc:6.2f}%)")

        au = qm["nr_actors_used"]
        auj = qm["nr_actors_used_with_jurisdictions"]
        print(f"\n\t{'#Actors used:':<35} {au:10}")
        if au > 0:
            print(f"\t{' with jurisdictions:':<35} {auj:10} ({(100 * auj) / au:6.2f}%)")

        au_ex = qm["nr_actors_used_exchange"]
        auj_ex = qm["nr_actors_used_with_jurisdictions_exchange"]
        print(f"\n\t{'#Exchange-Actors used:':<35} {au_ex:10}")
        if au_ex > 0:
            print(
                f"\t{' with jurisdictions:':<35} "
                f"{auj_ex:10} ({(100 * auj_ex) / au_ex:6.2f}%)"
            )

        print("Tag Quality Statistics:")
        print(f"\t{'Quality COUNT:':<35} {qm['count']:10}")
        print(f"\t{'Quality AVG:':<35}    {qm['avg']:7.2f}")
        print(f"\t{'Quality STDDEV:':<35}    {qm['stddev']:7.2f}")
    else:
        print("\tNone")


def show_quality_measures(url, schema, network):
    logger.info("Show quality measures")
    tagstore = TagStore(url, schema)

    try:
        qm = tagstore.get_quality_measures(network)
        c = network if network else "Global"
        print(f"{c} quality measures:")
        print_quality_measures(qm)

    except Exception as e:
        logger.error(f"Error: {e}")
        logger.error("Operation failed")


def calc_quality_measures(url, schema):
    t0 = time.time()
    logger.info("Calculate quality measures starts")

    tagstore = TagStore(url, schema)

    try:
        qm = tagstore.calculate_quality_measures()
        print("Global quality measures:")
        print_quality_measures(qm)

        duration = round(time.time() - t0, 2)
        logger.info(f"Done in {duration}s")
    except Exception as e:
        logger.error(f"Error: {e}")
        logger.error("Operation failed")


def low_quality_addresses(url, schema, threshold, network, category, csv, cluster):
    if not csv:
        print("Addresses with low quality")
    tagstore = TagStore(url, schema)

    try:
        th, curr, cat = threshold, network, category
        la = tagstore.low_quality_address_labels(th, curr, cat)
        if la:
            if not csv:
                c = network if network else "all"
                print(f"List of {c} addresses and labels ({len(la)}):")
            else:
                print("network,address,labels")

            intersections = []
            for (network_key, address), labels in la.items():
                if csv:
                    labels_str = "|".join(labels)
                    print(f"{network_key},{address},{labels_str}")
                else:
                    print(f"\t{network_key}\t{address}\t{labels}")

                if not cluster:
                    continue

                # Produce clusters of addresses based on tag intersections
                seen = set()
                for i, (e, n) in enumerate(intersections):
                    seen = e.intersection(labels)
                    if seen:
                        e.update(labels)
                        n += 1
                        intersections[i] = (e, n)
                        break
                if not seen:
                    intersections.append((set(labels), 1))

            if cluster:
                print("\nSets of tags appearing in several addresses:")
                s_int = sorted(intersections, key=lambda x: x[1], reverse=True)
                for k, v in s_int:
                    if v > 1:
                        print(f"\t{v}: {', '.join(k)}")
        else:
            if not csv:
                print("\tNone")

    except Exception as e:
        logger.error(f"Error: {e}")
        logger.error("Operation failed")


def list_low_quality_actors(url, schema, category, max_results, not_used, csv):
    tagstore = TagStore(url, schema)

    res = tagstore.get_actors_with_jurisdictions(
        category=category, max_results=max_results, include_not_used=not_used
    )
    df = pd.DataFrame(res)
    if csv:
        print(df.to_csv(header=True, sep=",", index=True))
    else:
        print("Actors without Jurisdictions")
        print(
            tabulate(
                df,
                headers=df.columns,
                tablefmt="psql",
                maxcolwidths=[None, None, 10, 10, 60, 10],
            )
        )


def list_top_labels_without_actor(url, schema, category, max_results, csv):
    tagstore = TagStore(url, schema)

    res = tagstore.top_labels_without_actor(category=category, max_results=max_results)
    df = pd.DataFrame(res)
    if csv:
        print(df.to_csv(header=True, sep=",", index=True))
    else:
        print("Top labels without actor")
        print(
            tabulate(
                df,
                headers=df.columns,
                tablefmt="psql",
                maxcolwidths=[None, None, 10, 50],
            )
        )


def list_addresses_with_actor_collisions_impl(url, schema, csv):
    tagstore = TagStore(url, schema)

    res = tagstore.addresses_with_actor_collisions()
    df = pd.DataFrame(res)
    if csv:
        print(df.to_csv(header=True, sep=",", index=True))
    else:
        print("Addresses with actor collisions")
        print(
            tabulate(
                df,
                headers=df.columns,
                tablefmt="psql",
                maxcolwidths=[None, None, 10, 50],
            )
        )


@cli.group("quality")
@click.option(
    "--schema",
    default=DEFAULT_SCHEMA,
    help="PostgreSQL schema for quality measures tables",
)
@click.option("-u", "--url", help="postgresql://user:password@db_host:port/database")
@click.option(
    "--network",
    default="",
    help="Show the avg quality measure for a specific crypto-currency network",
)
@click.pass_context
def quality(ctx, schema, url, network):
    """calculate tags quality measures"""
    ctx.ensure_object(dict)
    url = override_postgres_url(url)

    ctx.obj["url"] = url
    ctx.obj["schema"] = schema
    ctx.obj["network"] = network

    # Default behavior when no subcommand is provided
    if ctx.invoked_subcommand is None:
        show_quality_measures(url, schema, network)


@quality.command("calculate")
@click.pass_context
def calculate_quality(ctx):
    """calculate quality measures for all tags in the DB"""
    calc_quality_measures(ctx.obj["url"], ctx.obj["schema"])


@quality.command()
@click.pass_context
def show(ctx):  # noqa: F811
    """show average quality measures"""
    show_quality_measures(ctx.obj["url"], ctx.obj["schema"], ctx.obj["network"])


@quality.command()
@click.option("--category", default="", help="List addresses of a specific category")
@click.option(
    "--network",
    default="",
    help="Show low quality addresses of a specific crypto-currency network",
)
@click.option(
    "--threshold",
    type=float,
    default=0.25,
    help="List addresses having a quality lower than this threshold",
)
@click.option(
    "-c",
    "--cluster",
    is_flag=True,
    help="Cluster addresses having intersections of similar tags",
)
@click.option("--csv", is_flag=True, help="Show csv output.")
@click.pass_context
def list_addresses_with_low_quality(ctx, category, network, threshold, cluster, csv):
    """list low quality addresses"""
    low_quality_addresses(
        ctx.obj["url"], ctx.obj["schema"], threshold, network, category, csv, cluster
    )


@quality.command()
@click.option("--category", default="", help="List actors of a specific category")
@click.option("--max", type=int, default=5, help="Limits the number of results")
@click.option(
    "--not-used", is_flag=True, help="Include actors that are not used in tags."
)
@click.option("--csv", is_flag=True, help="Show csv output.")
@click.pass_context
def list_actors_without_jur(ctx, category, max, not_used, csv):
    """actors without jurisdictions."""
    list_low_quality_actors(
        ctx.obj["url"], ctx.obj["schema"], category, max, not_used, csv
    )


@quality.command()
@click.option("--category", default="", help="List actors of a specific category")
@click.option("--max", type=int, default=5, help="Limits the number of results")
@click.option("--csv", is_flag=True, help="Show csv output.")
@click.pass_context
def list_labels_without_actor(ctx, category, max, csv):
    """List the top labels used in tags without actors."""
    list_top_labels_without_actor(ctx.obj["url"], ctx.obj["schema"], category, max, csv)


@quality.command()
@click.option("--csv", is_flag=True, help="Show csv output.")
@click.pass_context
def list_addresses_with_actor_collisions(ctx, csv):
    """List actors with address collisions."""
    list_addresses_with_actor_collisions_impl(ctx.obj["url"], ctx.obj["schema"], csv)


def _run_on_async_tagstore(ctx, fn):
    """Run ``fn(TagstoreDbAsync)`` against the quality group's --url/--schema."""
    import asyncio

    from graphsenselib.tagstore.db.database import (
        enable_tcp_keepalive,
        get_db_engine_async,
    )
    from graphsenselib.tagstore.db.queries import TagstoreDbAsync

    url = ctx.obj["url"]
    for prefix in ("postgresql://", "postgres://", "postgresql+psycopg2://"):
        if url.startswith(prefix):
            url = "postgresql+asyncpg://" + url[len(prefix) :]
    # Quality runs hold pooled connections idle through long client-side
    # phases. pool_pre_ping replaces one that died meanwhile (e.g. over a VPN
    # outage), and keepalive fails a dead one mid-query instead of hanging.
    engine = enable_tcp_keepalive(
        get_db_engine_async(
            url,
            pool_pre_ping=True,
            connect_args={
                "server_settings": {"search_path": ctx.obj["schema"]},
                "timeout": 30,
            },
        )
    )

    async def run():
        try:
            return await fn(TagstoreDbAsync(engine))
        finally:
            await engine.dispose()

    return asyncio.run(run())


def _network_or_fail(ctx, network):
    network = network or ctx.obj["network"]
    if not network:
        raise click.UsageError("--network is required")
    return network


def _groups_list(groups):
    return [g.strip() for g in groups.split(",")] if groups else None


def _run_conflict_detection(
    ctx,
    network,
    groups,
    clustering,
    limit,
    addresses,
    check,
    relations,
):
    from graphsenselib.tagstore.ranking_conflicts import detect

    network = _network_or_fail(ctx, network)
    result = _run_on_async_tagstore(
        ctx,
        lambda db: detect(
            db,
            network,
            groups=_groups_list(groups),
            clustering=clustering,
            limit=limit,
            addresses=list(addresses) or None,
            ranking=check == "ranking",
            actors=check == "actors",
            relations=relations,
        ),
    )
    for key in sorted(result.n_candidates):
        click.echo(
            f"{key}: checked {result.n_candidates[key]} addresses "
            f"({result.n_mapped[key]} with a cluster mapping) and "
            f"{result.n_clusters[key]} clusters",
            err=True,
        )
    return result


def _emit_conflict_rows(rows, columns, fmt, out):
    from graphsenselib.tagstore.ranking_conflicts import reason_counts, write_rows

    if out:
        with open(out, "w", encoding="utf-8", newline="") as f:
            write_rows(rows, columns, fmt, f)
    else:
        write_rows(rows, columns, fmt, sys.stdout)

    for level, counts in sorted(reason_counts(rows).items()):
        summary = ", ".join(
            f"{k}={v}" for k, v in sorted(counts.items()) if k != "rows"
        )
        click.echo(f"{level}: {counts['rows']} findings ({summary})", err=True)


def _conflict_options(f):
    from graphsenselib.tagstore.ranking_conflicts import CLUSTERING_CHOICES

    options = [
        click.option(
            "--network", default="", help="Network to check, e.g. BTC (required)."
        ),
        click.option(
            "--groups",
            default="",
            help="Comma-separated ACL groups to read tags from "
            "(default: all groups, i.e. the internal view).",
        ),
        click.option(
            "--clustering",
            type=click.Choice(CLUSTERING_CHOICES),
            default="auto",
            show_default=True,
            help="Address->cluster mapping to use. auto = v2 where the network "
            "has v2 mappings (what REST reads), legacy otherwise.",
        ),
        click.option(
            "--format",
            "fmt",
            type=click.Choice(["csv", "json"]),
            default="csv",
            show_default=True,
        ),
        click.option("--out", default=None, help="Output file (default: stdout)."),
        click.option(
            "--limit",
            type=int,
            default=None,
            help="Check at most this many candidate addresses, and only their "
            "clusters (for a quick trial run).",
        ),
        click.option(
            "--address",
            "addresses",
            multiple=True,
            help="Check only this address and its cluster (repeatable).",
        ),
    ]
    for option in reversed(options):
        f = option(f)
    return f


@quality.command("ranking-conflicts")
@_conflict_options
@click.pass_context
def ranking_conflicts(
    ctx,
    network,
    groups,
    clustering,
    fmt,
    out,
    limit,
    addresses,
):
    """Exchange attributions hidden in the tag summary (read-only).

    Runs every exchange-tagged address through the same tag digest REST
    serves, and reports those whose best_actor/best_label is not one of their
    exchange tags (or the same organisation, declared as same_as or
    sub_service_of in the actorpacks, or a host it is nested_in), with reason
    codes. Also checks each multi-address cluster's
    selected definer against the confidence-weighted majority of its definers.
    """
    from graphsenselib.tagstore.ranking_conflicts import (
        RANKING_COLUMNS,
        ranking_rows,
    )

    result = _run_conflict_detection(
        ctx,
        network,
        groups,
        clustering,
        limit,
        addresses,
        "ranking",
        None,
    )
    _emit_conflict_rows(ranking_rows(result), RANKING_COLUMNS, fmt, out)


@quality.command("actor-conflicts")
@_conflict_options
@click.pass_context
def actor_conflicts(
    ctx,
    network,
    groups,
    clustering,
    fmt,
    out,
    limit,
    addresses,
):
    """Addresses and clusters attributed to more than one actor (read-only).

    Actor pairs declared as same_as, sub_service_of, nested_in or
    related_actors in the actorpacks are not reported.
    """
    from graphsenselib.tagstore.ranking_conflicts import ACTOR_COLUMNS, actor_rows

    result = _run_conflict_detection(
        ctx,
        network,
        groups,
        clustering,
        limit,
        addresses,
        "actors",
        None,
    )
    _emit_conflict_rows(actor_rows(result), ACTOR_COLUMNS, fmt, out)


@quality.command("list-bad-text")
@click.option(
    "--network",
    default="",
    help="Limit the tag scan to one network (pack headers and actors are "
    "always scanned).",
)
@click.option(
    "--format",
    "fmt",
    type=click.Choice(["csv", "json"]),
    default="csv",
    show_default=True,
)
@click.option("--out", default=None, help="Output file (default: stdout).")
@click.pass_context
def list_bad_text(ctx, network, fmt, out):
    """Mis-encoded or non-printable text already in the tagstore (read-only).

    Lists every distinct value in tag, tagpack, actor and actorpack fields
    that tagpack validation now rejects, with the pack it comes from and, for
    mis-encoded text, the probably intended text. Fix it in the pack.
    """
    from graphsenselib.tagstore.ranking_conflicts import write_rows
    from graphsenselib.tagstore.text_checks import BAD_TEXT_COLUMNS, find_bad_text

    rows = _run_on_async_tagstore(
        ctx, lambda db: find_bad_text(db, network or ctx.obj["network"] or None)
    )
    if out:
        with open(out, "w", encoding="utf-8", newline="") as f:
            write_rows(rows, BAD_TEXT_COLUMNS, fmt, f)
    else:
        write_rows(rows, BAD_TEXT_COLUMNS, fmt, sys.stdout)
    packs = {r["pack_uri"] for r in rows}
    click.echo(f"{len(rows)} bad values in {len(packs)} packs", err=True)


def main():
    """Main entry point for the tagpacktool_cli."""
    def_url, url_msg = read_url_from_env()

    if len(sys.argv) == 1:
        ctx = click.Context(cli)
        click.echo(cli.get_help(ctx))
        sys.exit(1)

    try:
        cli()
    except click.ClickException as e:
        if hasattr(e, "message") and "No postgresql URL" in str(e.message):
            logger.warning(
                "Missing required PostgreSQL environment variables for URL construction."
            )
        e.show()
        sys.exit(1)


if __name__ == "__main__":
    main()
