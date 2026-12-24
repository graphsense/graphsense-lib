SHELL := /bin/bash
PROJECT := graphsense-lib
VENV := venv
RELEASESEM := 'v2.29.2-rc.1'
WEBAPISEM := 'v2.24.0'
# Spark pipeline release track (spark/, tag shape spark-vX.Y.Z). Kept apart
# from the library track so a jar is only rebuilt and republished when the
# Scala side actually changes — see VERSIONING.md.
SPARKSEM := 'v26.12.1'


-include .env

gs_tagstore_db_url ?= 'postgresql+asyncpg://${POSTGRES_USER_TAGSTORE}:${POSTGRES_PASSWORD_TAGSTORE}@localhost:5432/tagstore'

all: format lint test build

# The webapi tag publishes the Python client to PyPI, so a pre-release
# library tag (-rc.N, -dev.N) does not create it: it comes with the stable
# release. Afterwards the package version setuptools_scm derives must be the
# library tag's (v2.29.0 was built as 2.24.0, the webapi tag on its commit);
# if not, the tags made here are removed again.
tag-version: check-api-bump
	@set -e; \
	git diff --exit-code; \
	git diff --staged --exit-code; \
	lib_tag=v$$(echo $(RELEASESEM) | sed "s/^['\"]\?v\?//" | sed "s/['\"]$$//"); \
	api_ver=$$(echo $(WEBAPISEM) | sed "s/^['\"]\?v\?//" | sed "s/['\"]$$//"); \
	client_tag=webapi-v$$api_ver; \
	created_tags=""; \
	if git rev-parse "$$lib_tag" >/dev/null 2>&1; then \
		echo "Tag $$lib_tag already exists (skipping)"; \
	else \
		git tag -a "$$lib_tag" -m "Library release $$lib_tag"; \
		created_tags="$$created_tags $$lib_tag"; \
	fi; \
	if git rev-parse "$$client_tag" >/dev/null 2>&1; then \
		echo "Tag $$client_tag already exists (skipping)"; \
	elif [[ "$$lib_tag" == *-* ]]; then \
		echo "Pre-release $$lib_tag: $$client_tag not created (it publishes the client; comes with the stable release)"; \
	else \
		git tag -a "$$client_tag" -m "Python client release $$client_tag (API $$api_ver)"; \
		created_tags="$$created_tags $$client_tag"; \
	fi; \
	if [ "$$(git rev-parse "$$lib_tag^{commit}")" = "$$(git rev-parse HEAD)" ]; then \
		scm_ver=$$(uv run python -m setuptools_scm | tail -n 1); \
		if ! uv run python -c 'import sys; from packaging.version import Version as V; sys.exit(V(sys.argv[1]) != V(sys.argv[2]))' "$$scm_ver" "$${lib_tag#v}"; then \
			echo "Package version would be $$scm_ver, not $${lib_tag#v}: is another tag on this commit taken for the version?"; \
			for t in $$created_tags; do git tag -d "$$t"; done; \
			exit 1; \
		fi; \
	fi; \
	if [ -n "$$created_tags" ]; then \
		echo "Created tags:$$created_tags"; \
	else \
		echo "No new tags created"; \
	fi

# An image reports the API version of the commit it was built from, so a
# library tag must not ship a changed OpenAPI spec under the last webapi
# version (v2.19.0-rc.1 did). The generated client code stands in for the
# spec: CI keeps it in sync, and it does not change for web/ refactors.
# Version strings are ignored; ALLOW_STALE_API=1 skips the check.
ALLOW_STALE_API ?= 0
check-api-bump:
	@set -e; \
	[ "$(ALLOW_STALE_API)" = 1 ] && exit 0; \
	last=$$(git describe --tags --abbrev=0 --match 'webapi-v*' HEAD 2>/dev/null) || exit 0; \
	api_ver=$$(grep -oP '__api_version__ = "\K[^"]+' src/graphsenselib/web/version.py); \
	[ "$$api_ver" != "$${last#webapi-v}" ] && exit 0; \
	changed=$$(git diff "$$last" HEAD -- clients/python/graphsense/api clients/python/graphsense/models \
		| grep -E '^[+-][^+-]' | grep -vcE '__version__|version of the OpenAPI document' || true); \
	if [ "$$changed" -gt 0 ]; then \
		echo "The OpenAPI spec changed since $$last ($$changed lines in the generated client),"; \
		echo "but the API version is still $$api_ver. Bump it first:"; \
		echo "  set WEBAPISEM in the Makefile, then make update-api-version && make run-codegen"; \
		echo "If the change needs no new API version: make tag-version ALLOW_STALE_API=1"; \
		exit 1; \
	fi

dev: install-dev
	 uv run pre-commit install

DANGEROUSLY_ACCELERATE_TESTS ?= 0

# Note: warnings policy ("error" + targeted ignores) lives in
# [tool.pytest.ini_options] filterwarnings in pyproject.toml, not as -W flags
# here, so it applies uniformly to every pytest invocation (incl. bare pytest).
ifeq ($(DANGEROUSLY_ACCELERATE_TESTS),1)
PYTEST_OPTS := -x -rx -vv --capture=no
PYTEST_MARK := -m "not slow"
else
PYTEST_OPTS := -x -rx -vv --cov=src --capture=no --cov-report term-missing
PYTEST_MARK :=
endif

test: install-dev
	DANGEROUSLY_ACCELERATE_TESTS=$(DANGEROUSLY_ACCELERATE_TESTS) uv run --exact --all-extras pytest $(PYTEST_OPTS) $(PYTEST_MARK)

# Directories whose tests need testcontainers (Cassandra/Postgres/Redis). They
# dominate wall-clock -- ~80s of a ~95s suite, and ~35s of that is container
# start/stop rather than test execution, because the fixtures are session-scoped
# so the cost is all-or-nothing per run.
CONTAINER_TEST_PATHS := tests/web tests/db tests/tagstore tests/integration

# The pre-commit gate (see .pre-commit-config.yaml). Drops the three things that
# make the full suite unusable in a commit loop: coverage (~18%, and nothing
# reads the local report), the `slow` marks, and the container directories.
# ~33s / 1307 tests instead of ~226s / 2327. Everything it skips is still gated
# by CI on every push and PR -- `make test-ci` runs the whole suite, slow marks
# included. No `install-dev` prerequisite: the `ensure-env` hook already syncs,
# and depending on it here made every commit sync twice.
test-fast:
	uv run --exact --all-extras pytest -x -rx -q -m "not slow" \
		$(addprefix --ignore=,$(CONTAINER_TEST_PATHS))

# Coverage measurement costs ~18% of suite runtime (127s vs 108s locally) and
# the report is only ever read from the CI log — nothing uploads it. The test
# matrix therefore runs it on one leg only and passes COVERAGE=0 on the rest;
# coverage of `src` does not differ by interpreter version. Defaults to on so a
# plain `make test-ci` still produces the report.
COVERAGE ?= 1
ifeq ($(COVERAGE),1)
COVERAGE_OPTS := --cov=src --cov-report term-missing
else
COVERAGE_OPTS :=
endif

# Runs the whole suite, `slow` marks included. Those tests are skipped by the
# local pre-commit gate (test-fast), so CI is the only place they run -- do not
# add `-m "not slow"` back here.
test-ci:
	uv run --exact --all-extras pytest  -x -rx -vv $(COVERAGE_OPTS) --capture=no

# Guards that the package still imports and works with only the base extras
# installed (no [all]). That is a packaging property, not an interpreter one, so
# CI runs this on a single matrix leg. Never measures coverage: it is a subset
# run whose numbers would only be confusing next to the full one. Like test-ci
# it does not filter `slow`: no CI target does, so that nothing can be skipped
# everywhere at once.
test-with-base-dependencies-ci:
	uv run --exact --no-dev --group testing --extra conversions --extra ingest --extra tagpacks --extra web pytest  -x -rx -vv --capture=no


# Build pre-baked Cassandra image with all test schemas (resttest_* + pytest_*)
# This speeds up test startup significantly by avoiding runtime schema creation
build-fast-cassandra:
	docker build -t graphsense/cassandra-test:4.1.4 tests/web/cassandra/

# NOTE: REST regression tests live in tests/regressions/ (separate project with own Makefile)

install-dev:
	uv sync --dev --all-packages --force-reinstall --all-extras

install:
	uv sync

lint:
	uv run ruff check tests src

type-check:
	uv run --all-extras ty check

mcp-validate-curation:
	uv run --exact --extra mcp graphsense-cli mcp validate-curation

ty:
	uv run --all-extras ty check

format:
	uv run ruff check --fix .
	uv run ruff format .

pre-commit:
	uv run --all-extras pre-commit run --all-files

check-semver:
	uv run python scripts/check_semver_versions.py

build:
	uv build

# Local development build of the Rust clustering extension.  Installs the
# compiled module into the current venv via maturin develop --release.
#
# Not needed for end users: `pip install graphsense-lib[clustering]` pulls
# pre-built wheels of `graphsense-clustering` from PyPI, produced by the
# .github/workflows/pypi-publish-clustering.yaml workflow.
build-rust:
	cd rust/gs_clustering && maturin develop --release

test-rust:
	cd rust/gs_clustering && cargo test

# --- Spark pipeline (spark/, Scala + sbt) ---------------------------------
# Needs a JDK (11 for tests, 17 to build release jars) and sbt on PATH.
test-spark:
	cd spark && sbt test

format-spark:
	cd spark && sbt scalafmt

lint-spark:
	cd spark && sbt compile && sbt scalafix

# Fat jar, versioned exactly like the release workflow does it.
build-spark-jar:
	@version=$$(echo $(SPARKSEM) | sed "s/^['\"]\?v\?//" | sed "s/['\"]$$//"); \
	cd spark && GITHUB_REF_TYPE=tag GITHUB_REF_NAME=v$$version sbt assembly

# Mints the spark-vX.Y.Z tag; pushing it triggers .github/workflows/
# spark_release.yml, which attaches the slim and fat jars to the release.
tag-spark-version:
	@set -e; \
	git diff --exit-code; \
	git diff --staged --exit-code; \
	version=$$(echo $(SPARKSEM) | sed "s/^['\"]\?v\?//" | sed "s/['\"]$$//"); \
	makefile_version=$$(sed -n "s/^RELEASE := '\?v\?\([0-9.]*\)'\?/\1/p" spark/Makefile); \
	if [ "$$version" != "$$makefile_version" ]; then \
		echo "Version mismatch: SPARKSEM=$$version, spark/Makefile RELEASE=$$makefile_version"; \
		exit 1; \
	fi; \
	tag=spark-v$$version; \
	if git rev-parse "$$tag" >/dev/null 2>&1; then \
		echo "Tag $$tag already exists (skipping)"; \
	else \
		git tag -a "$$tag" -m "Spark pipeline release $$tag"; \
		echo "Created $$tag - push it with: git push origin $$tag"; \
	fi

build-docker:
	docker build \
		--build-arg SETUPTOOLS_SCM_PRETEND_VERSION_FOR_GRAPHSENSE_LIB=$$(uv run python -m setuptools_scm) \
		-t graphsense-lib .

version:
	uv run python -m setuptools_scm

generate-tron-grpc-code:
	uv run python -m grpc_tools.protoc\
		--python_out=./src/\
		--grpc_python_out=./src/\
		--proto_path=./src/\
		./src/graphsenselib/ingest/tron/grpc/api/tron_api.proto
	uv run python -m grpc_tools.protoc\
		--python_out=./src/\
		--proto_path=./src/\
		./src/graphsenselib/ingest/tron/grpc/core/*.proto

click-bash-completion:
	_GRAPHSENSE_CLI_COMPLETE=bash_source graphsense-cli

# REST API server
GS_REST_DEV_PORT ?= 9000

serve-web:
	uv run --extra web uvicorn graphsenselib.web.app:create_app --factory --host localhost --port ${GS_REST_DEV_PORT} --reload

# Python client generation (requires running server on port 9000)
run-codegen: generate-python-client

generate-python-client:
	cd clients/python && $(MAKE) generate-openapi-client

show-versions:
	@lib_version=$$(echo $(RELEASESEM) | sed "s/^['\"]\?v\?//" | sed "s/['\"]$$//"); \
	api_cfg=$$(echo $(WEBAPISEM) | sed "s/^['\"]\?v\?//" | sed "s/['\"]$$//"); \
	api_version=$$(grep -oP '__api_version__ = "\K[^"]+' src/graphsenselib/web/version.py); \
	client_version=$$(grep -oP '^version = "\K[^"]+' clients/python/pyproject.toml); \
	echo "Library version: $$lib_version"; \
	echo "OpenAPI API version (Makefile): $$api_cfg"; \
	echo "OpenAPI API version (code): $$api_version"; \
	echo "Python client version: $$client_version"

# API version management
update-api-version:
	@version=$$(echo $(WEBAPISEM) | sed "s/^['\"]\?v\?//" | sed "s/['\"]$$//"); \
	sed -i 's/__api_version__ = .*/__api_version__ = "'$$version'"/' src/graphsenselib/web/version.py; \
	echo "Updated API version to $$version"

check-api-version:
	@version=$$(echo $(WEBAPISEM) | sed "s/^['\"]\?v\?//" | sed "s/['\"]$$//"); \
	file_version=$$(grep -oP '__api_version__ = "\K[^"]+' src/graphsenselib/web/version.py); \
	if [ "$$version" != "$$file_version" ]; then \
		echo "API version mismatch: Makefile WEBAPISEM=$$version, version.py has $$file_version"; \
		echo "Run 'make update-api-version WEBAPISEM=<x.y.z|vX.Y.Z>' to fix"; \
		exit 1; \
	else \
		echo "API version aligned: $$version"; \
	fi

# spark/build.sbt is the source of truth for the Scala job's compile-scope
# dependencies; config.py mirrors them for the slim artifact's --packages.
# Same generate/check split as update-api-version above.
sync-spark-packages:
	uv run python scripts/check_spark_packages.py --fix

check-spark-packages:
	uv run python scripts/check_spark_packages.py

sync-client-version:
	@version=$$(echo $(WEBAPISEM) | sed "s/^['\"]\?v\?//" | sed "s/['\"]$$//"); \
	sed -i 's/^version = ".*"/version = "'$$version'"/' clients/python/pyproject.toml; \
	echo "Synced Python client version to API version $$version"

update-client-version:
	@$(MAKE) sync-client-version WEBAPISEM=$(WEBAPISEM)

check-client-version:
	@version=$$(echo $(WEBAPISEM) | sed "s/^['\"]\?v\?//" | sed "s/['\"]$$//"); \
	file_version=$$(grep -oP '^version = "\K[^"]+' clients/python/pyproject.toml); \
	if [ "$$version" != "$$file_version" ]; then \
		echo "Client version mismatch: WEBAPISEM=$$version, pyproject has $$file_version"; \
		echo "Run 'make sync-client-version WEBAPISEM=<x.y.z|vX.Y.Z>' to fix"; \
		exit 1; \
	else \
		echo "Client version aligned to API: $$version"; \
	fi

# Docker targets for REST API
serve-docker:
	docker run --rm -it --network='host' -e NUM_THREADS=1 -e NUM_WORKERS=1 -v "${PWD}/instance/config.yaml:/srv/graphsense-rest/instance/config.yaml:Z" graphsense-lib:latest

# NOTE: Tagpack integration tests have moved to iknaio-tests-nightly repository
# Run: cd ../iknaio/iknaio-tests-nightly && make test-tagpack

.PHONY: all check-api-bump test test-fast install lint format build build-rust test-rust test-spark format-spark lint-spark build-spark-jar tag-spark-version pre-commit check-semver test-all type-check ty-check tag-version click-bash-completion generate-tron-grpc-code test-with-base-dependencies-ci test-ci serve-web run-codegen generate-python-client serve-docker build-fast-cassandra update-api-version check-api-version sync-spark-packages check-spark-packages sync-client-version update-client-version check-client-version show-versions mcp-validate-curation
