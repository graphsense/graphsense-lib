# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [Unreleased]
### Fixed
- **WETH9 and WTRX wraps and unwraps are token transfers.** `Deposit` is decoded as a mint from the null
  address and `Withdrawal` as a burn to it, for the WETH9 and WTRX contracts only. They emit no `Transfer`
  on wrap/unwrap, so token balances, totals and relations were off by each address's net unwraps. Matches
  the delta updater in graphsense-lib.

## [v26.12.1] 2026-12-22
### Added
- **Exchange rates finer than one per day.** A raw `exchange_rates` row may be
  for a UTC time in steps of 5 minutes (`date` = `2018-06-27 13:20`) instead of
  a day (`2018-06-27`). A block gets the latest rate within its hour, else that
  of its day. Any other date format now stops the job; before, such a row was
  ignored and its blocks got zero rates.
### Fixed
- **Exchange rates are matched to blocks by UTC day**, whatever the Spark
  session time zone. On a host with another time zone, blocks around midnight
  got the rate of the neighbouring day.
- **`AddressDecoder` decodes ZEC `tu1…` addresses** (lookup strings of NU8
  post-quantum transparent outputs, bech32 alphabet), the counterpart of the
  library's address codec since 2.26.1.

## [v26.12.0] 2026-12-14
Image-only release: the jars are built from the same code as v26.09.1.
### Fixed
- **The `graphsense-spark` image builds again.** `dlcdn.apache.org` no longer
  serves Spark 3.5.8; the tarball now comes from `archive.apache.org`. Spark and
  Hadoop tarballs are verified against the Apache sha512.
### Security
- **dsbulk 1.10.0 → 1.11.2** (GitHub release, sha256-verified): jackson 2.13 →
  2.21, netty 4.1.77 → 4.1.135, newer snappy and logback.
- **No YARN shuffle service jar in the image** (`/opt/spark/yarn`): only a YARN
  NodeManager loads it, never the standalone or local mode used here.
- Image rebuilt with current Ubuntu security updates (apt, curl, brotli,
  openssl, and the Go stdlib in `pebble`); release tags build without the layer
  cache so these are always current.
- The weekly Trivy alarm skips the bundled dsbulk like the Spark/Hadoop jars;
  its remaining findings need a dsbulk release.

## [v26.09.1] 2026-09-30
### Security
- **BouncyCastle `bcprov-jdk18on` 1.80 → 1.85.** Clears the four advisories
  filed against 1.80 since it was added: GHSA-9pwp-9qqc-pr26 (Name Constraints
  bypass, critical), GHSA-574f-3g2m-x479 (GOST 28147 CTR keystream reuse,
  critical), GHSA-qp49-qgx5-5m26 (ASN.1 nesting-depth guard reset, high) and
  GHSA-c3fc-8qff-9hwx (LDAP injection). Same coordinate, same packages; the
  only caller is web3j's Keccak hash for event signatures.
- The remaining Dependabot alerts on this build — jackson-core/databind 2.15.2,
  netty-handler 4.1.111 and commons-lang3 3.12.0 — are all in the `Provided`
  tree (`spark-sql`/`spark-graphx` 3.5.8, `cassandra-analytics-core` 0.3.0),
  i.e. the cluster's Spark, not the jar this build ships. Spark 3.5.9 pins the
  same versions, so they cannot be cleared from here.

## [v26.09.0] 2026-09-29
### Security
- **`org.web3j:core` dropped from the build.** Nothing imported it — the whole
  web3j surface is four calls in `Tokens.scala` (`EventEncoder`,
  `FunctionReturnDecoder`, `TypeReference`, `datatypes.Event`), all in
  `org.web3j:abi`. It was pulling okhttp, okio, Java-WebSocket, kotlin-stdlib,
  rxjava and jnr-unixsocket into the assembly jar, none of them reachable from
  any code path here and several carrying open advisories. The jar goes from
  19,207 to 14,747 classes and 32.6 MB to 24.9 MB.
- **BouncyCastle moved to `bcprov-jdk18on` 1.80.** `org.web3j:utils` pins
  `bcprov-jdk15on` 1.68, and no web3j release can fix it: that coordinate ends
  at 1.70 because BouncyCastle renamed the artifact at 1.71, and the advisories
  covering `>= 1.61, < 1.78` are only fixed under the new name. 4.9.8, the last
  web3j build on Java 8 bytecode, still pins 1.70. So `bcprov-jdk15on` is
  excluded from `abi` and `bcprov-jdk18on` added explicitly; the packages are
  identical, and it has to stay on the classpath because `EventEncoder` hashes
  the event signature through `org.web3j.crypto.Hash`, which calls Keccak.

### Changed
- **Layout options default per network, to the production layout.** One
  default per schema could not be right for every network, and it was not the
  production layout for any UTXO chain: a job started without layout options
  wrote bucket size 25000 and no bech32 prefix (so every `bc1q…` address landed
  in the `address_ids_by_address_prefix` partition `bc1q`), and trx got a
  `--block-bucket-size-address-txs` of 150000. The defaults now come from
  `NetworkDefaults` by `--network`: btc/ltc/bch/zec bucket size 5000, address
  prefix length 4, bech32 prefix `bc` / `ltc1` / none / none, coinjoin
  filtering on; eth/trx bucket size 25000, address and tx prefix length 5,
  block bucket size 150000 / 50000, 100 address-relation buckets. **Behaviour
  change** for callers that relied on the old defaults (e.g. `docker/submit.sh`
  for UTXO chains or trx): new keyspaces get the production layout. Explicit
  options are unaffected, and readers take the layout from each keyspace's
  `configuration` row. The table must match graphsense-lib's
  `get_default_data_configuration`; a parity test in graphsense-lib guards it.
- `docker/submit.sh` no longer shows a bucket size of 10000 it never passed:
  `TRANSFORM_BUCKET_SIZE` is now forwarded as `--bucket-size` when set, and the
  per-network default applies otherwise.
- scalatest 3.2.12 -> 3.2.19 (test scope).
- `docker/submit.sh` takes optional `CASSANDRA_USERNAME` / `CASSANDRA_PASSWORD`
  and forwards them as `spark.cassandra.auth.*`, so the Docker transformation
  job works against a cluster with `PasswordAuthenticator` enabled. Unset, it
  connects anonymously as before.
- **`scalacOptions += "-release:8"`.** Scala 2.12 always emitted Java 8
  bytecode, so the artifact never varied by build JDK — but the source was
  checked against whichever class library the builder had, so a Java 9+ stdlib
  call would compile on a 17 runner and throw `NoSuchMethodError` on the Java
  11 executors. The source is already Java 8 API-clean, so this costs nothing
  and makes the compiler enforce what the CI environment previously only
  happened to provide. It also keeps the published jar loadable on any JVM
  from 8 up, which is what makes a per-JVM build matrix unnecessary: every leg
  would emit a byte-identical jar.
- **`spark_tests.yml` runs a `[11, 17]` JVM matrix.** 11 is production
  (Cassandra 4.1 co-located, 8/11 only); 17 is the highest JVM Spark 3.5
  supports, and is now tested so that running on a newer JVM is observed rather
  than assumed — the jar loads anywhere, but module encapsulation and
  reflection behaviour differ. Java 21 would need Spark 4.0.
- **`spark_release.yml` builds on JDK 11**, matching `spark_tests.yml` and the
  cluster, where Cassandra 4.1 is co-located and supports 8/11 only. Building
  on 17 produced a loadable jar (Scala 2.12 emits Java 8 bytecode and no
  `-release` is set), but compiled the source against the JDK 17 class library,
  so a Java 12+ stdlib call would have compiled clean and thrown
  `NoSuchMethodError` on the executors. The release job runs no tests and
  `spark_tests.yml` fires on branches and PRs rather than tags, which made the
  release artifact the one build never exercised on the runtime JVM.

### Notes
- `org.web3j:abi` stays at **4.8.7 deliberately**. web3j moved to Java 17
  bytecode at 4.10.0 and Java 21 at 4.14.0; this builds on Scala 2.12.17 for a
  Java 11 cluster (Cassandra 4.1 is co-located and supports 8/11 only), so
  4.14.0 fails at `typer` with "bad constant pool index: 0" and would not load
  on the executors either. **Check a dependency's classfile major version
  before bumping it here** — nothing in the build enforces the ceiling.
- The remaining sbt advisories are transitive through `spark-sql`/`spark-graphx`
  and `cassandra-analytics-core`, all `Provided`: the cluster supplies those at
  runtime, so editing `build.sbt` changes the reported tree without changing a
  class the job loads. Remediation there is a cluster Spark upgrade.
- Verified on JDK 11: 84/84 tests, and the assembled jar has no base (non
  `META-INF/versions/`) class above Java 8 bytecode.

## [v26.08.2] 2026-08-28
### Changed
- The four account tx-count aggregations (`no_incoming_txs`,
  `no_outgoing_txs` and their `_zero_value` variants) now cast to Long
  (`TransformHelpers.saturateToLong`) and the `Address` model carries them
  as Long, so a fresh transform against the widened `bigint` schema
  (graphsense-lib 2.16.2) stores the true count instead of saturating at
  `Int.MaxValue`. Degrees and relation counts are bounded by the address
  universe, not by time, and stay on the 32-bit `saturateToInt`.

## [v26.08.1] 2026-08-21
### Fixed
- Address and entity tx counts and degrees no longer wrap into negative
  numbers once they pass 2^31. The transformed schema stores them as
  Cassandra `int`, and the aggregations cast the true count (a Long) with a
  plain `.cast(IntegerType)`, which truncates two's complement in Spark's
  default non-ANSI mode: the TRON USDT contract's 3,703,869,446 incoming txs
  were written as -591,097,850 and served that way by the REST API. All nine
  count/degree aggregations in the account transformation now go through
  `TransformHelpers.saturateToInt`, capping at `Int.MaxValue` — which is
  what the Python delta updater already did (`min(value, 2147483647)`), so
  the batch and incremental paths agree on the same address again. Both
  still under-report; widening the columns to `bigint` is tracked in
  graphsense-lib#133.

## [v26.08.0] 2026-08-20
### Fixed
- Retrying a TRX transform no longer skips a table that was only written
  half way. The "should I write this" guards asked whether the target table
  was empty, which cannot tell a finished write from one whose run died mid
  write — the retry then left the keyspace silently incomplete, and the
  operator had to remember to truncate partial tables by hand. Each table
  now gets a completion marker in the gs-cache directory
  (`<gs-cache-dir>/<keyspace>/_written/<table>`), written only after the
  write returned, and the guards consult those markers. Tables that already
  held data before markers existed are adopted as complete once, so existing
  keyspaces keep working; deleting the cache directory resets the state.
- A completed transform no longer reports failure because of a Spark shutdown
  race. `SparkContext.stop()` tears down the driver's RPC connections while
  in-flight callbacks may still be pending, which surfaces as
  `TransportResponseHandler: Still have N requests outstanding` plus a
  `RejectedExecutionException` from the already-shutting-down dispatcher pool
  (seen on Spark 3.5 at the end of a 17h TRX run, after every table was
  written). Shutdown is now best-effort and the job exits explicitly with 0
  once the transform is done, so the exit code reports the transform's
  outcome rather than teardown noise.

## [v26.07.5] 2026-08-20
### Fixed
- The TRX transform now pins its processed block range (`min/maxBlockToProcess`)
  to the gs-cache (`blockRangeToProcess` dataset). The cutoff is derived from
  the exchange rates, which advance with every daily rate ingest, so a retry
  that reused cached datasets (`computeCached`) silently recomputed everything
  live — filtered counts, max block timestamp, `summary_statistics` — against
  a NEWER horizon than the cached table content. Observed on the 2026-07/08
  TRX full transform: after eleven runs spanning a month, `summary_statistics`
  claimed the transform reached 2026-08-18 while the cached content ended at
  the first run's horizon (~2026-07-19) — a delta updater onboarded from that
  row would have silently skipped the difference. The first run resolves and
  stores the range; every rerun loads it (a diverging `--min-block`/
  `--max-block` is reported); deleting the cache directory re-resolves it.

## [v26.07.4] 2026-08-18
### Fixed
- Sidecar bulk writes now detect Cassandra partitions too large for the bulk
  writer and route those rows through the plain Spark Cassandra connector
  (CQL write path) instead, keeping the bulk path for everything else.
  cassandra-analytics 0.3.0's sorted-mode `CQLSSTableWriter` accumulates each
  whole Cassandra partition as an in-heap `PartitionUpdate` BTree before
  appending it to the sstable, and a partition key hashes to a single token,
  so no split count can divide it: a partition beyond a few hundred million
  rows OOMs its executor no matter how the write is tuned. Observed on the
  2026-07 TRX full transform, where two burst-shaped ~455M-row
  `address_transactions` partitions (one address-id group hammered inside one
  block bucket) killed 160g executors across three runs, surviving both a 9x
  smaller `--block-bucket-size-address-txs` and 4x more upload splits. The
  row-count threshold is `spark.graphsense.sidecar.maxRowsPerPartition`
  (default 50000000; <= 0 disables the check); detection costs one extra
  aggregation job over only the partition-key columns per table write.

### Changed
- The eth job persists `addressRelations` before writing it. It was
  recomputed from its persisted inputs three times — once for the row count
  and once for each of the two sorted relation writes (the new
  oversized-partition detection would have added a pass per write on top).

## [v26.07.3] 2026-07-28
### Changed
- Sidecar bulk writes now size their upload-task count per table via
  `spark.graphsense.sidecar.splits.<table>` (splits per ring token range,
  fallback `spark.graphsense.sidecar.splits.default`, default 1) instead of
  the hard-coded `number_splits=-1`, which derived one global split count
  from `spark.default.parallelism` for every table. Large tables need many
  splits so the biggest (unequal) token ranges still fit in executor memory,
  but cassandra-analytics 0.3.0 builds one never-closed sidecar client per
  upload task on the executors, so a global split count high enough for
  `address_transactions` made small-table writes exhaust the executors' file
  descriptors (`EPoll.create: Too many open files`, 2026-07-28 TRX run).

## [v26.07.2] 2026-07-23
### Fixed
- Null-safe the pegged-token fiat conversion (`toFiatCurrency` in the account
  transformation). `computeExchangeRates` zero-fills dates that are missing
  from the raw `exchange_rates` table, so the USD/EUR-peg cross rate divides
  `0/0`, which is NULL in Spark. The null survives per-transfer into the
  per-(address, token) aggregates: an address whose transfers of a token all
  fall on such a day gets a `fiat_values` list with a null element inside the
  `total_tokens_received/spent` map, and the Cassandra (bulk) writer rejects
  it with `NullPointerException: Collection elements cannot be null` — this
  killed the 2026-07-22 TRX full transform at the `address` write (one missing
  rate day, 2022-05-24, was enough). The cross rate is now coalesced to 0: on
  a day with unknown base rates a pegged transfer keeps its exact peg-currency
  value and reports 0 for the derived fiat currency, matching the existing
  "zero fiat values when no rate is known" behavior of unpegged tokens.

## [v26.07.1] 2026-07-21
### Fixed
- Removed the hard-coded `broadcast(exchangeRates)` join hint from the TRX
  encoded-transactions step. `exchange_rates` has one row per block, so the
  broadcast table grows with chain length; TRX (~75M blocks at 3s block time)
  now builds an 8.6 GiB broadcast relation, exceeding Spark's
  non-configurable 8 GiB broadcast limit and killing the transform 4+ hours
  in with `Cannot broadcast the table that is larger than 8.0 GiB`. No
  configuration can prevent it: the explicit hint bypasses
  `spark.sql.autoBroadcastJoinThreshold`, and `spark.sql.optimizer.disableHints`
  only strips unresolved `.hint()`-style hints — `functions.broadcast()`
  injects an already-resolved hint node that survives it (verified on Spark
  3.5.8). Without the hint the planner picks a
  sort-merge join, and AQE (enabled in the production properties) still
  converts back to a broadcast join at runtime whenever the actual rate set
  is small enough. The identical hint in the ETH transformation is kept:
  ETH's ~12s block time puts it around ~23M blocks / ~2.5 GiB, decades from
  the cap. Output is unchanged — this only affects the join strategy.

## [v26.07.0] 2026-07-07
### Added
- **Unpegged token support for the account model (ETH, TRX), mirroring
  graphsense-lib's extended token support.** `token_configuration` entries may
  now have no `peg_currency` (`pegCurrency = None` in the `TokenSet`). Such
  tokens are priced from per-token exchange rates instead of the native-coin
  rate: the transform reads the raw `token_exchange_rates(asset, date)` table
  (populated by the graphsense-lib rates ingest), maps the daily rates to
  per-block rows for every (asset, block) pair that saw a transfer of an
  unpegged token, writes them to the transformed
  `token_exchange_rates(asset, block_id)` table, and uses them to compute the
  fiat values of encoded token transfers (and therefore of all downstream
  aggregates: address/relation token values). Unpegged transfers with no
  fetched rate get zero fiat values, matching the graphsense-lib delta-updater.
  Keyspaces without the new tables (schema migration not applied yet) keep
  working: the read falls back to an empty rate set and the write is skipped,
  each with a warning.

## [v26.06.0] 2026-05-29
### Added
- Optional Cassandra Sidecar bulk-write path, selected with the `--writer`
  argument (`cassandra`, default, or `sidecar`). With `--writer sidecar`,
  transformed tables are written by generating SSTables on the Spark executors
  and streaming them into Cassandra through the Cassandra Sidecar (via the
  cassandra-analytics data source), bypassing the CQL coordinator/commitlog
  write path. The default keeps the Spark Cassandra connector write path
  unchanged.
- Release workflow now builds and attaches both the slim (`sbt package`) and
  fat (`sbt assembly`) jars as GitHub Release assets, so consumers can download
  a versioned jar from a public, token-free URL instead of GitHub Packages.
### Changed
- `build.sbt`: application runtime dependencies (scallop, spark-cassandra-connector,
  joda-time, web3j, graphframes) moved from `Provided` to compile scope so the
  assembly jar bundles them (graphframes in particular is not on Maven Central).
  Spark (`spark-sql`, `spark-graphx`) and the optional Cassandra Sidecar
  `cassandra-analytics-core` remain `Provided`. `sbt package` / `sbt publish`
  output and the existing spark-submit flow are unchanged.
### Fixed
- `docker/submit.sh` pinned the Spark Cassandra connector (`3.4.1`) and
  graphframes (`spark3.4`) packages to Spark 3.4 artifacts while the build
  targets Spark 3.5.

## [25.07.2] 2026-05-12
### Fixed
- Docker build failed on current `eclipse-temurin:11-jdk` (Ubuntu 25.10) because `apt-key` has been removed. Switched the SBT repository key handling to `gpg --dearmor` + `signed-by=` in `/etc/apt/keyrings/sbt.gpg`.
- `make build-docker` failed under Podman, which does not accept `--provenance=false`. The flag is now only passed when the local `docker` binary advertises support for it.
### Changed
- Bump Spark 3.5.3 → 3.5.8 (latest patch in the 3.5.x line) and pull the tarball from `dlcdn.apache.org` instead of `archive.apache.org` to avoid the rate-limited archive host.
- Bump Hadoop 2.7.7 → 2.10.2 (last patch in the 2.x line, wire/API-compatible) and switch its download from `archive.apache.org` to `dlcdn.apache.org` for the same reason.

## [24.07.0] 2025-06-26
### added
- new supported tokens for eth

## [24.11.1] 2024-12-06
### Fixed
- block difficulty and total difficulty can now be null

## [24.11.0] 2024-11-14
### Changed
- Upgrade to Spark 3.5.3
- Upgrade DataStax Spark Cassandra connector to 3.5.1
### Added
- max-block cli parameter for utxo currencies and eth to test with smaller datasets.

## [24.02.0] 2024-03-04
### Fixed
- excessive logging in container
- tron.trace callvalue overflow int -> bigint
### Changed
- Upgrade to Spark 3.4.2
- Upgrade DataStax Spark Cassandra connector to 3.4.1
- Simplified (record local) calculation of secondary ids
- Simplified (record local) calculation of tx ids (account model currencies)

## [24.01.0] 2024-01-08
### Added
- implemented transform for tron currency
- checkpoints and loading on HDFS
### Changed
- Upgrade to Spark 3.2.4
- Change package name graphsense-ethereum-transformation -> graphsense-spark
- integrated UTXO (BTC, ZEC, LTC, BCH transform)
- revised namespace structure (BREAKING: call is different path, new --network parameter needed!)

## [23.09/1.5.1] 2023-10-25
### Fixed
- duplicated txs ids in `block_transactions`

## [23.06/1.5.0] 2023-06-10
### Changed
- Include Ethereum internal transactions in `address`, `address_relations` tables. [#8](https://github.com/graphsense/graphsense-ethereum-transformation/issues/8)

## [23.01/1.4.0] 2023-03-29
### Changed
- Upgrade to Spark 3.2.3
- Changed handling of missing exchange rates values; don't fill with zeros,
  remove blocks, txs etc instead.

## [23.01/1.3.0] 2023-01-30
### Added
- Token Support for Ethereum stable coin tokens (WETH, USDT, USDC)
- Added Parsing of ETH-logs to support tokens
- Compute contracts from traces table
- Changed schema of `address_transactions`, `address`, `address_relations` to support tokens and their aggregated values.
- Balance table now contains on balance per currency (ETH and tokens)
- New table token configurations containing the supported tokens and their details
- Added scalafmt and scalastyle sbt plugins

## [22.11] 2022-11-24
### Added
- Added columns to `summary_statistics` table

## [22.10] 2022-10-10
### Changed
- Upgraded to Spark 3.2.1
- Updated Spark Cassandra connector to version 3.2.0

## [1.0.0] 2022-07-11
### Changed
- Updated raw Cassandra schema

## [0.5.2] 2022-03-10
### Changed
- Improved balance calculation
### Removed
- Removed tag handling (see graphsense/graphsense-tagpack-tool)

## [0.5.1] 2021-11-29
### Changed
- Upgrade to Spark 3
- Improved Cassandra schema
- Changed package name

### Added
- Added command-line arguments to spark submit script
- Added `trace` table
- Added balance calculation

## [0.5.0] 2021-05-31
### Changed
- Initial release
