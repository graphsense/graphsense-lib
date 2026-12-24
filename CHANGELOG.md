# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## Version Tracks

- `vX.Y.Z` tags track **Library** releases.
- `webapi-vA.B.C` tags track **Web API + Python client** releases.

Use one changelog file, but separate entries by track in each release window.

## [Unreleased]

### Library

#### Fixed
- **A cluster-mapping run (`tagpack-tool sync --rerun-cluster-mapping-with-env`, `tagstore insert-cluster-mappings`) no longer waits forever for a batch whose worker hangs.** The run waited for every batch without a limit and logged nothing while it waited, so one hanging worker held the sync and its lock until someone stopped it by hand. Now:
  - While no batch finishes, the run logs a warning once a minute: how many batches are running, for how long, and which (network and size).
  - After 15 minutes without a finished batch the worker pool is killed and replaced and the unfinished batches are mapped again (they are upserts). After two replacements the next stall fails the run with `PoolStalledError`.
  - A batch that runs for 5 minutes writes the stacks of all threads of its worker to stderr (`Timeout (0:05:00)!`), and again every 5 minutes, so the log shows where it waits.
  - The run closes its own graph datastore session before it starts the workers. They fork from the run's process, one per batch; with the session open, each fork happened next to the driver's running threads and could hand the child a lock that nothing releases. This is the likely cause of the hang, not a proven one.

## [2.29.1] - 2026-12-23

Replaces 2.29.0, which was built with the wrong package version. No change to the API (2.24.0) or to the Python client.

### Library

#### Fixed
- **The package version follows the library's `vX.Y.Z` tags only.** A release commit that also carries a `webapi-v*` tag could take its version from that one: 2.29.0 was built as version 2.24.0, so it did not reach PyPI and its image reports the wrong version. Use 2.29.1.

## [2.29.0] - 2026-12-23

The tag listing by label answers every page fast, for labels of any size and for callers of any access group; it has a new order and refuses labels shorter than three characters. API version 2.24.0. **Upgrading a tagstore needs the steps under "Upgrade" below.**

### Web API + Python client

#### Changed
- **`GET /tags?label=` lists the tags ordered by label, tagpack and tag id** (before: by tag id). For callers without a tag limit, `next_page` is an opaque token instead of a page number; a page number still works and continues with a token. Callers bound by `tag_list_max_items` keep page numbers.
- **`GET /tags?label=` refuses labels shorter than three characters** (422; 400 if only spaces make up the length). Such a search cannot be narrowed down and reads every label.

#### Fixed
- **`GET /tags?label=` no longer takes seconds when the matching tags are far apart**, or tens of seconds when the caller sees only few of the tags that carry the label. The time for a page no longer depends on how many tags carry the label or on how deep the page is.
- **Deep pages of `GET /tags/actors/{actor}/tags` stay fast.** A page far into a large actor read all of that confidence level's tags before its position.

### Library

#### Added
- **Tagstore: view `label_tagpack`, index `tag_label_tagpack_id_idx` and function `tagpack_key`** (`tagstore init`): the labels per tagpack and access group, and the tags of a label per tagpack in id order. `tagstore refresh-views` and `tagpack-tool sync` refresh the view with the others. Until the next refresh a label that is new in a tagpack is missing from the listing by label. While view or index are missing, the listing uses the previous query.

#### Upgrade
- On a large tagstore create the index before `tagstore init`, which would hold a lock on `tag` while building it: `CREATE INDEX CONCURRENTLY IF NOT EXISTS tag_label_tagpack_id_idx ON tag (label, tagpack_key(tagpack), id);` (after creating `tagpack_key` as in `init.sql`).
- Grant the REST API's database role `SELECT` on `label_tagpack`.
- Run the REST API and the tagstore sync on this version together: an older sync does not refresh the view.

## [2.28.1] - 2026-12-22

The tag listing by label ignores case and no longer takes tens of seconds for a label that many tags carry. The API version stays 2.23.0 (no OpenAPI change, no new Python client).

### Web API + Python client

#### Fixed
- **`GET /tags?label=` ignores case and is fast for very common labels.** The search was case-sensitive while its trigram index is not: for a label that many tags carry in another case (e.g. capitalised), Postgres fetched all of them and dropped them again, which took tens of seconds on a large tagstore, also for a search without hits. It now matches whatever the case, so a lowercase search also returns the capitalised labels (more results than before). No OpenAPI change.

## [2.28.0] - 2026-12-22

The tag summary names the host of a nested service, tagpacks can go into their own access group, and exchange rates can be finer than one per day. The API version stays 2.23.0 (no OpenAPI change, no new Python client).

### Web API + Python client

#### Changed
- **The tag summary shows the host of a nested service.** If an address has actor tags of an actor and of one it is `nested_in` (actorpack), `best_actor` and `best_label` name the host (e.g. the custodian or the exchange whose wallet it is), whatever the confidence of its tags: the nested actor's tags vote for the host. Before, the more confident tag won, so a hot wallet shared by several services was shown as one of them. The host's tag can be on the address itself or be the cluster definer tag the address inherits; other tags in the cluster and mentions do not count. `label_summary` still lists both. No OpenAPI change.

### Library

#### Added
- **Tagpacks can go into their own access group, visible only to the callers granted it.** The sync config takes `group:<name>` next to `public` and `private`, `tagpack insert` takes `--acl-group <name>`. In the REST API the caller's roles open a group: with the new setting `tagstore_group_role_prefix: tags-group-`, the role `tags-group-x` in `X-Consumer-Groups` opens group `x`, so a new group needs no REST config. Without the setting nobody sees the tags.
- **Exchange rates finer than one per day.** The raw `exchange_rates` table accepts rows for a UTC time in steps of 5 minutes (`date` = `2018-06-27 13:20`) next to the daily ones (`2018-06-27`), e.g. hourly or every 20 minutes. `delta-update` gives a block the latest rate within its hour, else that of its day, like the Spark pipeline (needs the next `spark-v*` release). The rate fetchers still write daily rates and ignore the finer rows when they resume.

#### Changed
- **`quality ranking-conflicts` follows the host-first tag summary:** a summary that shows the host an exchange is `nested_in` is no longer reported; one that shows the nested service and hides the host is.
- `compute_tag_digest` takes the relations as `nested_in`; `TagstoreDbAsync.get_nested_in` reads them from the actors' context and keeps them for 5 minutes.
- **`tagpack-tool sync` refuses an unknown access field in the repo list**, before importing anything, and the groups every caller sees (`group:public`, `group:develop`). Before, any value but `public` (a typo included) imported the repo as private.
- **The cluster mapping of the tagstore sync logs its progress once a minute** ("N batches finished after Ns") instead of one "Disconnected from [...]" line per batch, which is now a debug message.

#### Fixed
- **Removing duplicate tags keeps one copy per access group.** The newest of identical tags was kept whatever its group, so a private copy could delete the public one, and callers without private access lost the tag.

## [2.27.0] - 2026-12-17

`sync pause` and `sync resume` take several networks in one call, and `sync pause --wait` and `sync status` no longer take minutes on a large Redis. The API version stays 2.23.0 (no OpenAPI change, no new Python client).

### Library

#### Added
- **`sync pause` and `sync resume` take `-c` several times.** `pause --wait` pauses all given networks first, then waits for their running cycles in parallel (one line per network as it finishes, with the time waited) and shows their status once. Before, pausing six networks took twelve CLI starts.

#### Fixed
- **`sync status` and `sync pause --wait` no longer take minutes when the sync shares a large Redis.** Listing the daemon heartbeats scanned every key with SCAN's default COUNT of 10 (~900k round trips at ~9M keys, ~4 min per call, and `pause --wait` did it per network). It now scans with COUNT 10000 and reads the heartbeats with one MGET; `pause --wait` lists the daemons once per poll for all networks.

## [2.26.1] - 2026-12-17

ZEC ingest reads the post-quantum transparent inputs and outputs of NU8, and a failed Slack notification no longer writes the webhook URL into the logs. The API version stays 2.23.0 (no OpenAPI change, no new Python client).

### Library

#### Fixed
- **ZEC ingest reads NU8 post-quantum transparent inputs and outputs (`pqvin`, `pqvout`, ZIP 273).** A PQ output has no script, only a lock (format, scheme, commitment); it is stored under the lock's canonical lookup string, the ZIP 316 Revision 2 `tu1…` address that Zebra's address RPCs use, with the new address type `pq_p2sh` (14, shown as `PQ_P2SH`). Its index follows the legacy outputs, and a PQ input spends it like any other output, with value and address from its `prevout` or, without one, from the spent transaction. The ZEC address validator accepts `tu1…`. Before, the first transaction with PQ I/O stopped the ingest.
- **A failed Slack webhook post no longer writes the webhook URL into the logs.** All webhook posts go through `utils.slack.post_to_webhook`, which raises `SlackWebhookError` with the URL path redacted and without the original exception in its chain.

## [2.26.0] - 2026-12-15

Swap detection on eth and trx finds most swaps by what each address paid and got, and ZEC ingest reads the NU8 V7 transactions of Zebra 8.0.0. The API version stays 2.23.0 (no OpenAPI change, no new Python client).

### Web API + Python client

#### Changed
- **`GET /eth/txs/{tx}/conversions` finds most swaps by what each address paid and got, net per asset.** On a sample of 102,934 eth txs (3,000 random blocks), it reports 95.4 % of the 10,740 swaps of an offline reference labelling right, in place of 69.2 %, and 47 txs without a swap in the reference get one, in place of 267; 25 of the 47 are sales of a token that burns a share of each transfer, which the reference does not count as swaps. Unless the tx names the swapper, it is the sender of the tx if it swapped, else the maker of a filled 1inch order, else the contract the tx calls, else the first other address that swapped; a pool or other venue, a token contract and the zero address are never the swapper. The amounts are what the swapper paid and what the receiver got, net of refunds: a fee, token tax or tip paid in the sold asset is part of `from_amount` (before, the amount that reached the pool), and one paid in the bought asset is not part of `to_amount`. A payment in a third asset (e.g. a tip to the block builder in ether next to a swap of tokens) and amounts an address only passed on are not part of a swap. A swap of an asset that the tx mints or burns (adding liquidity, a vault deposit) is no swap: the tx mints at least half of the bought amount, or burns at least half of the paid amount. A token that burns or mints a share of each transfer, as a tax or a reward, stays a traded asset. What an address keeps of an asset it got from a counterparty and gave back to it (the proceeds of a sale added to the same pool as liquidity, liquidity taken out and put back) is no swap either.
- **A tx can have several swaps, and a swap can go to another address.** A bot that pays one asset at several pools and gets a different asset from each has one swap per pool; the same asset from each is one swap of the sums. When the bought asset goes to an address other than the payer (swap and send, swap and bridge), the swap is reported for the payer with that address as `to_address`. Before, such txs had no conversion.
- **`from_asset_transfer` and `to_asset_transfer` point to the biggest transfer of each side of a swap**, in place of the first.
- **An arbitrage is no swap.** An address that trades in a cycle back to the asset it started with (e.g. WETH to USDC to WETH) and keeps only its profit made hops, not swaps; a trade off the cycle stays a swap. A token that its own token contract sells (e.g. a presale) is no swap either.
- **`GET /trx/txs/{tx}/conversions` finds swaps as on eth.** On a sample of 31,751 trx txs (6,000 random blocks), it reports 83.7 % of the 5,418 swaps of an offline reference labelling right, in place of 8.8 %, and 42 txs without a swap in the reference get one, in place of 65. 24 of these 42 are sales of a token that burns a share of each transfer, and most of the others are swaps the reference does not find; some are 2021 vault contracts that swap half a deposit and add the rest as liquidity, where the liquidity add is netted into the swap amounts. Most of the swaps it does not find are ones the reference finds without a swap event, mostly bets of dice games. TRX and WTRX are one asset, as ETH and WETH are. The TRX of a tx are those of its successful calls without a token id, as the transformation counts them. The swap events of JustSwap (SunSwap v1), SunPump, SwapX and other Tron pools and order books mark swap txs.
- **On trx, conversion rows show addresses and token addresses in the base58 form (`T…`)**, as all other trx endpoints do; they were hex. `native` stays.

#### Fixed
- **`GET /eth/txs/{tx}/conversions` no longer answers HTTP 500** for a tx with a decoded `Swap` event without a sender field, or with a contract creation that failed.
- **On trx, a conversions request for `<tx>_I<n>` returns only the conversions of that internal tx.** Every `_I<n>` returned all conversions of the tx. The TRX that a tx itself pays is now named by the tx hash in `from_asset_transfer` or `to_asset_transfer`; it was named `_I0`, which on trx is the first trace of the block.
- **More venues are known:** Uniswap v1 exchanges, Carbon DeFi (`TokensTraded`), Ambient (CrocSwapDex) and the Allbridge Core bridge (`TokensSent`, which marks no swap). A swap event that the log signatures do not decode also marks a swap tx. An NFT transfer is no amount of a token, and the ether a contract creation or self-destruct sends counts as a transfer. A WETH-style `Deposit` or `Withdrawal` counts only when the native coin moved.
- **A swap whose bought asset goes into a bridge is no longer dropped when the external backend pairs that bridge.** `GET /{network}/txs/{tx}/conversions` removed every local conversion that named a leg of a paired bridge, so a swap of ETH for USDC that the tx then sends to arb through CCTP lost its `dex_swap` row and kept only the `bridge_tx` row. Without the backend, both rows were returned. A paired bridge now removes only a local row that names one of its legs in the same role (it pays what the bridge pays, or gets what the bridge pays out), which is the bridge itself. A swap whose payout the bridge carries on, or that spends the bridge's payout, stays.

### Library

#### Changed
- Dependency updates: uv and setup-uv in CI, and eight minor/patch updates of Python dependencies (fastapi, fastmcp, filelock, pydantic-settings, bitarray, giturlparse, rapidfuzz, ty).

#### Fixed
- **ZEC ingest reads NU8 V7 transactions (Zebra 8.0.0, Mainnet NU8 at block 3,685,000).** A V7 coinbase transaction has no transparent coinbase input; it is now recognised by its transaction-level `coinbase` object, whose `coinbaseData` becomes the block's `coinbase_param`. `valuePoolDeltas` is accepted and not read. Post-quantum transparent inputs and outputs (`pqvin`, `pqvout`) are not modelled yet: a transaction with any fails the ingest with a clear error instead of losing their value. Before, the first V7 transaction stopped the ingest on the unknown fields.

## [2.25.0] - 2026-12-10

Bridge rows of `GET /{currency}/txs/{tx}/conversions` can name the transfers around their legs, and MCP tool results carry a readable UTC date next to every Unix timestamp.

### Web API + Python client (webapi 2.23.0)

#### Added
- **Bridge rows name the transfers around their legs: `from_route`, `to_route`.** Two optional fields on the `bridge_tx` rows of `ExternalConversion` (`GET /{currency}/txs/{tx}/conversions`), each a list of transfer ids in the format of `from_asset_transfer` (`<tx_hash>_T<n>`), in flow order. `from_route` lists the source tx's token transfers that carried the bridged asset through router or executor contracts to the source leg's payer, back as far as each payer had one funder that passed on what it got; its first sender is the user only when the route reaches the tx's sender, and most routes stop earlier, at a contract or another account; `to_route` lists the destination tx's token transfers that carry the paid asset onward from the destination leg's payee. Only an external backend sets them: gs-rest passes them on for the rows it pairs, and a local half row takes the route of the backend's half of the same leg. Rows gs-rest computes itself (THORChain, Symbiosis, local halves) have none. A route never repeats a transfer that a `dex_swap` row of the same answer names: gs-rest cuts the backend's route against its own swap rows, `from_route` after the swap's last named transfer, `to_route` before its first. Absent when empty.

### Library

#### Added
- **Every Unix timestamp in an MCP tool result has a readable UTC date next to it.** `"timestamp": 1791482279` is followed by `"timestamp_utc": "2026-10-08T17:57:59Z"`. The same holds for `before_timestamp`, `after_timestamp`, `timestamp_min`, `timestamp_max`, `first_usage`, `last_usage` and `lastmod`, at any depth. Models that converted the numbers themselves got some dates wrong by one day. The integers stay, and the server instructions tell the model to quote the `_utc` value. MCP only: the REST API and the output schemas of the MCP tools are unchanged. See `src/graphsenselib/mcp/README.md`, "Response shape conventions".

#### Changed
- Dependency updates: the uv build image 0.13.13, a new eclipse-temurin 11 base digest and seven minor/patch updates of Python dependencies.

## [2.24.1] - 2026-12-07

Fixes a hang of `tagpack-tool sync` and of other commands that run a worker pool. The API version stays 2.22.0 (no OpenAPI change, no new Python client).

### Library

#### Fixed
- **A worker pool that is closed right after it started no longer hangs.** A pool worker that got the stop signal (SIGTERM) while it still ran another library's at-fork hook survived it, and the parent waited for it forever. This happened mostly on a repo with no tagpacks to insert. Such a worker now stops at once.

## [2.24.0] - 2026-12-04

`GET /eth/txs/{tx}/conversions` finds swaps through more protocols, and a cluster-mapping run needs less memory and writes only the mappings that changed. The API version stays 2.22.0 (no OpenAPI change, no new Python client).

### Upgrade notes
- **Run one cluster-mapping rerun with `--recheck-stored-cluster-mappings`** on an existing tagstore after the upgrade: `tagpack-tool sync` with `--rerun-` or `--auto-rerun-cluster-mapping-with-env`, or `tagstore insert-cluster-mappings` with `--update` or `--auto-rerun-if-stale`. Without the flag, a rerun no longer looks up stored legacy and account-model mappings again (see Library, Added).

### Web API + Python client

#### Fixed
- **`GET /eth/txs/{tx}/conversions` finds swaps through PancakeSwap v3 pools, 0x OTC orders, 1inch limit orders, UniswapX orders and the 0x Settler.** They had no conversion, because the event or the call that marks the swap was not known: `Swap` of the PancakeSwap v3 pools, `OtcOrderFilled` of the 0x Exchange Proxy, `OrderFilled` of the 1inch Limit Order Protocol v3, `Fill` of the UniswapX reactors and, for the 0x Settler, which emits no event that marks a swap, the calls `exec` (0x AllowanceHolder) and `executeMetaTxn`. A tx sent straight to the Settler (`execute`) is found as before, through the events of its pools. All of it is read from the logs and the input of the tx, which the endpoint loads already.
- **A swap that someone else sends for the user is reported for the user.** A relayer sends a gasless 0x Settler swap (`executeMetaTxn`), and a filler sends the fill of a UniswapX order. The conversion now names the address that signed (`msgSender` of the call, `swapper` of the `Fill` event); it named a pool or the filler, or was missing. Such a tx, and one that fills 1inch orders of one maker, is also no longer skipped when its transfers have the shape of those of an MEV bot. A tx that names several users, or a user without a swap in it, is handled as before.
- **A swap whose amounts come in several transfers is one conversion with the summed amounts**, e.g. a sell that an aggregator splits over two pools; such a tx had no conversion. The amounts are summed when the address that swaps is the sender of the tx, or is named by the tx, and sends exactly one asset and gets exactly one other asset. `from_asset_transfer` and `to_asset_transfer` point to the first transfer of each side; a request for one of the other transfers of the swap returns no conversion.

### Library

#### Added
- **A cluster-mapping rerun no longer looks up stored legacy and account-model mappings again.** Legacy clusters never merge between two rebuilds of a keyspace, and on account-model networks an address is its own cluster, so these mappings cannot change. A rerun now looks every address up again only in the fresh clustering; elsewhere only addresses without a stored mapping with a cluster size. It also reads only these addresses. A random sample of 2000 stored mappings per network is compared with the graph datastore first, and a network with a difference is mapped again in full. `--recheck-stored-cluster-mappings` (on `tagpack-tool sync` and `tagstore insert-cluster-mappings`) restores the full lookup: run it once on an existing tagstore after the upgrade and after a rebuild of a keyspace. See `tagpack/docs/README.md`, "What a rerun looks up".

#### Changed
- **A cluster-mapping run no longer holds all addresses in memory.** It reads them in pages from a server-side cursor and hands them to the workers in batches while it reads. On a test store of 2M addresses the main process peaked at 194 MB in place of 1,035 MB, and the peak no longer grows with the number of addresses. Postgres keeps the addresses of the run in a temporary file (about 60 bytes per address) until the run has read them. The number of batches is now logged at the end of the run. See `tagpack/docs/README.md`, "Memory of a mapping run".
- **A cluster-mapping run writes a mapping only when it changed, and logs what changed.** A full rerun rewrote every row. On a test store of 2M addresses in which no cluster changed, it now writes 0.3 GB of WAL in place of 1.6 GB, and the mapping tables no longer grow. The `INSERTED/UPDATED <n> cluster mappings` line is replaced by `<NET> cluster mappings: <n> resolved, <n> new, <n> changed` (and `<NET> fresh cluster mappings: ...`) per network. A mapping counts as changed when its cluster id, defining address or size differs. `TagStore.insert_cluster_mappings` returns `(new, changed)`.
- **`--cluster-staleness-sample-size` (`sync`) and `--staleness-sample-size` (`tagstore insert-cluster-mappings`) must be at least 1.** A value below 1 was accepted and drew no sample.

#### Fixed
- **Tag summary `best_label`: many mentions no longer outrank one attribution.** Without a best actor, the best label was the label with the most confidence weight, so e.g. 30 dark web crawl mentions at confidence 20 (`tag_type` `mention`) beat one market tag at 90. A mention only says that a web page names the address, so the best label is now taken from the tags other than mentions, and from mentions only if there is nothing else. `label_summary` and its relevance are unchanged. The tagstore ranking-conflict report's `MENTION_WINS` no longer comes up for such addresses.
- **Parallel tagpack insert no longer logs `KeyboardInterrupt: Received SIGTERM` tracebacks from pool workers.** Leaving the worker pool calls `terminate()`, which sends SIGTERM to workers still waiting for the task queue. They had inherited graphsense-cli's SIGTERM-as-interrupt handler, so each one printed a traceback, mostly after a repo with few or no tagpacks. Forked children now get the default SIGTERM back right at fork (`utils/signals.py`) and exit quietly. Inserts and counts are unchanged, and the main process keeps unwinding on SIGTERM so it still releases its locks.
- **An address whose cluster size could not be read is no longer flagged as mapped**, so a run without `--update` looks it up again.

## [2.23.1] - 2026-12-02

### Library

#### Fixed
- **eth delta update failed on duckdb 2.0** (`IO Error: Could not connect to server ... retry quota for '<s3 endpoint>' exhausted: requests to this host keep failing`). The delta-table reads (`DeltaTableConnector._query_blocks`) handed duckdb every file of the table and filtered the partitions only in SQL, so each query sent one HEAD and one GET per file: on a table with 2,650 partitions 5,308 S3 requests for one block. duckdb 1.5 worked through them slowly; duckdb 2.0 sends them in parallel and gives up on the host once its retry quota is used up, which hit eth (the most partitions) first. Only the files of the queried partitions are passed now (`files_of_partitions`): 10 requests for the same query, and the same rows.

## [2.23.0] - 2026-12-02

### Web API + Python client (webapi 2.22.0)

#### Added
- **`is_possible_service` on cluster responses** (`GET /{currency}/clusters/{cluster}`, `GET /{currency}/addresses/{address}/cluster`, embedded neighbor clusters, bulk). The same structural judgment as on address responses, from the same functions: on UTXO networks more than 100 addresses or an in/out degree above 7500, on account networks (where the cluster is the address) the address rules including the tx rate. An address and its cluster now always agree, so a client that loads only clusters no longer needs its own copy of the thresholds. Computed from the cluster row the response is built from: no extra database reads. Absent from older servers and from external backends.
- **`token_currency` takes several comma-separated assets** (e.g. `ETH,USDT`, case-insensitive) on the tx lists and links of addresses and clusters and on tx flows; the MCP `list_txs_for` tool takes the same. One asset behaves as before. An empty value now means no filter. In links, the counterparty side stays restricted to the requested assets, so the native asset is read there only when it was requested.

#### Fixed
- **An MCP client hanging up just as the server starts its reply no longer logs `RuntimeError: No response returned.`** The `/mcp` mount counted the reply as started before it was out. When the disconnect cancelled that send, the start was lost and the mount did not send its 499. It now counts the start only once it is out, and answers this case like the others: an empty 499 and one WARNING (`mcp/disconnect.py`).

### Library

#### Changed
- **Dependency updates, four of them major versions:** duckdb 2.0, pyarrow 26, gunicorn 27 and python-dateutil 4.0; also deltalake 1.7, fastmcp 4.2 (now the minimum for the `mcp` extra) and new base image digests in the Dockerfile.

## [2.22.1] - 2026-12-02

### Fixed
- **ZEC ingest from Zebra 7.2.0 nodes.** Zebra 7.2.0 adds `nsmValueBalance` (the NU7 Network Sustainability Mechanism balance) to verbose `getblock` responses, and the strict RPC field check rejected every block with `Unknown RPC fields ['nsmValueBalance']`. The field is not stored and is now ignored like `chainSupply` and `valuePools`. Upgrade the ingest before or together with a Zebra 7.2.0 node.

## [2.22.0] - 2026-11-25

### Upgrade notes
- **New tagstore materialized views `best_cluster_tag_winner` and `best_cluster_tag_winner_v2`: create them once** with their two `CREATE MATERIALIZED VIEW` and `CREATE UNIQUE INDEX` statements from `tagstore/db/init.sql` (each builds the view right away, which takes about as long as one refresh of it). `graphsense-cli tagstore init` creates them too, but on an existing tagstore it also recreates `address_quality` empty and re-imports the bundled taxonomies. **Grant `SELECT` on both views to the REST API's database role** when that role is not their owner (a role created only with `GRANT SELECT ON ALL TABLES` has no rights on newer objects); without the grant the API falls back to the old lookup and logs one WARNING per regime. **Order: first move every job that runs `tagstore refresh-views` / `tagpack-tool sync` to this version, then create the views, then deploy the REST API.** An older refresh does not know the new views, so they would go stale at the next sync and could point to tags that a re-inserted tagpack replaced; the cluster would then show no cluster tag. Until then the REST API logs one WARNING per clustering regime and picks best cluster tags the old way. `tagstore refresh-views` refreshes them after `best_cluster_tag`/`best_cluster_tag_v2`, which adds the time of one `DISTINCT ON` pass over those views to each refresh.
- **A name in `included_bridges` changes the public `GET /eth/txs/{tx}/conversions` answer**, also without an external backend: with `across`, `debridge`, `layerzero`, `wormhole` or `relay` listed, an eth tx with that protocol's event gains a half bridge row. Add a name only when the external backend under `external_backends.delegated_conversions` already knows the protocol, or its rows stay halves. eth Relay fills are the exception: they need the backend, and with it down a fill shows no bridge.
- **Tag listings by actor and by label: bounded pages, keyset paging, an optional limit per caller.** `GET /tags/actors/{actor}/tags` and `GET /tags?label=...` without `pagesize` used to return every matching tag in one response (millions for a big actor or a common label); now they return 100 per page, and a `pagesize` above 500 is lowered to 500. Actor tag pages hand out opaque `next_page` tokens (base64url, versioned; they hold where the next page continues) instead of page numbers, so every page costs the same however deep (before, page *n* skipped *n* pages in the database: seconds per page deep into a big actor); page numbers are still accepted and continue with a token. `next_page` stays an opaque string, as documented: a client that follows it gets every tag, in more and smaller pages; a client that read one response as the complete list has to page now. New REST options: `tag_list_max_items` (unset: no limit) lets callers page only through the first N tags of both listings, by page number, and refuses deeper pages and tokens with 400; `tag_list_unrestricted` (`{on_header: {<header>: <regex>}}`, like `show_private_tags`) exempts matching callers, who get the tokens.
- **Cassandra unavailable is a 503 now, not a 500.** When the driver has no usable connection to any Cassandra node (`NoHostAvailable`: all nodes marked down, pools shut down or overloaded), the REST API answers `503 {"detail": "Database temporarily unavailable, please retry"}` with `Retry-After: 5` and logs one ERROR per outage (warnings after that, until 120 s without one). Clients that treated it as a 500 see a different code; the dashboard retries 503s with backoff.
- **Slack notifications of ERROR lines are collapsed and sent in the background** (`logging.slack` in the REST config, defaults need no change). The first occurrence of an error is posted at once with the last 30 traceback lines; repeats within the same 5-minute window are posted as one count at its end. With Redis (the file store's or tag access logger's, or `logging.slack.redis_url`) the workers of one deployment share one message; without it each worker posts its own. `window_s: 0` posts every line as before. The SMTP error mails run behind a queue as well.
- **CoinGecko rates now treat a missing USD price as a gap.** With `--abort-on-gaps` (and in the pre-ingest rates step of `ingest from-node`), a day CoinGecko has no price for exits 15 when it is at the end of the window (retried next run) and 2 when it is inside it. Re-run `exchange-rates coingecko ingest` without `--abort-on-gaps` to write around a permanent hole.

### Web API + Python client (webapi 2.21.0)

#### Added
- **`GET /eth/txs/{tx}/conversions` reports half bridges of Across, deBridge, LayerZero, Wormhole and Relay.** With the protocol's name in `included_bridges`, an eth tx with that protocol's event gets a half bridge, as a CCTP tx did since 2.21.0, and an external backend can pair it. The readers live in `defi/bridging/halves/`, one module per protocol, and use the logs the conversions route loads anyway: Across SpokePool deposits and fills (V2.0 to V3), deBridge DLN orders and fills, LayerZero OFT sends and deliveries (Stargate V2 and USDT0 included), Wormhole Portal Token Bridge sends and redeems, Relay Depository deposits. A reader counts an event only when the protocol's own contract vouches for it; the LayerZero reader requires the matching EndpointV2 packet in the same tx.
- **Bridge rows name their protocol: `protocol`, `protocol_app`, `transfer_id`.** Three optional fields on the `bridge_tx` rows of `ExternalConversion`, half rows included. `protocol` and `protocol_app` are open strings. The known values of `protocol` are `across`, `cctp`, `debridge`, `layerzero`, `wormhole` and `relay`, those of `protocol_app` are `stargate` and `usdt0` on LayerZero. Clients must tolerate new values. `transfer_id` is the protocol's own id as its explorer searches it. The Python client is regenerated.
- **A conversions bridge row that is not final says so: `partial_reason`.** When an external backend could not read the other chain right now (`counter_lookup_failed`) or ran out of time (`counter_lookup_timeout`), the affected `bridge_tx` row carries the reason in the body and the answer goes out with `Cache-Control: no-store`. A half row without the field is final. No response header carries the reason.
- **An eth Relay fill answers its bridge row.** A fill logs no Relay event, so no half can be read for it. gs-rest checks the calldata shape of the tx row it has loaded (`halves/relay.fill_shaped`), asks the external backend for such a tx and takes its Relay row that pays on eth in this tx. No row from the backend means no bridge row, which covers a refund and any other payment of that shape. gs-rest holds no copy of Relay's wallet list.
- **An eth half row takes what only the backend knows.** When the backend answers a half of its own for the same leg, the eth half takes its `partial_reason`, a `transfer_id` it lacks and the name of a chain neither side serves: a Wormhole send to Solana says `to_network: solana` where it said `unknown`.

#### Changed
- **`GET /search` ranks actors by how they match, not by trigram similarity alone.** An actor's id, label and context aliases are matched: exact match first, then prefix, then a label word starting with the query, then substring (queries of 4+ characters); fuzzy look-alikes are returned only when nothing matches directly. "binance" no longer lists BTFinance, BooFinance & co., and "Binance.US" or "tornado cash" find their actor through its alias. The query takes ~25 ms on ~4k actors (was ~3 ms), and needs PostgreSQL 16+ (`IS JSON`).
- **The currency-role check covers the backend's half rows.** A caller who lacks a gated currency that any row names, a half row included, gets none of the backend's rows. Before, only complete pairs were checked.

#### Fixed
- **Tag summaries list `creators` and `sources` sorted.** Both came from sets, so the same tags gave them in a different order per worker process and request (as `concepts`, `actors` and `tag_types` already are, they are now sorted). Responses are byte-identical across workers and deployments, which caches and response comparisons rely on.
- **An oddly shaped log of a bridge event no longer fails the conversions of its transaction.** The protocol whose reader cannot read it gives no half row for that transaction, and the error is logged. The swap rows and the other protocols' rows stay.
- **A backend's 501 with reason `budget_exhausted` counts as a timeout.** The eth half then carries `partial_reason: counter_lookup_timeout` and the answer is not cached. Before, it read as "nothing to pair" and the half could be cached as final.
- **Several native legs in one tx keep their pairs.** Four Across fills in one eth tx share the bare tx hash as their leg; the merge matched every pair with every sibling half and dropped all of them as ambiguous. It now compares the transfer id when both rows carry one, and asset and amount for a bare leg.
- **Best cluster tags of heavily tagged clusters are fast.** `best_cluster_tag` holds every candidate (each definer tag of the cluster), and every lookup joined and sorted all of them to return one: for clusters with very many definer tags, `tag_summary?include_best_cluster_tag=true` of any of their addresses, the cluster itself (`/clusters/{id}`) and neighbor lists containing such a cluster took seconds. The new `best_cluster_tag_winner` views hold the winner per cluster and ACL group (same order: confidence, tagpack id, tag id); a lookup now takes the best of at most one row per caller group, which is the same tag. Single and batch lookups use them when they exist.
- **An error burst no longer blocks the API.** Every ERROR line was posted to Slack with a synchronous request from inside the logging call, on the event loop, for up to the Slack timeout (~13 s): during an outage each failing request stalled its worker further. Now `emit()` only enqueues; a thread per worker posts. The SMTP handler sends from a queue listener thread too.
- **A few parallel cluster `/links` requests between large clusters can no longer take the whole API down.** The cluster filter resolved the cluster id of every input and output address of a candidate batch (up to `links_adaptive_fetch_size_cap` txs) at once, putting tens of thousands of statements on the driver's connections; the driver reported them overloaded, missed heartbeats and marked every Cassandra host down, so every request of that worker failed with `NoHostAvailable`. Each address is now resolved once per request, at most `MAX_ROW_LOOKUP_CONCURRENCY` (100) at a time, and the matching stops at the inputs when the source cluster is not among them.
- **New `max_concurrent_statements` (database config, default 1024): a per-process cap on Cassandra statements in flight.** Excess statements wait for a slot instead of overloading the driver's one connection per host; `0` restores the old unbounded behavior.
- **A `/links` request that runs into `address_links_request_timeout` now answers 408 and logs a warning** (`GsTimeoutException`) instead of an unhandled 500 with an ERROR log (and an exceptions notification per request).
- **Address lookups make one Cassandra query fewer.** The deprecated `status` field of an address is now always `"clean"`; the per-address `dirty_addresses` lookup behind it is gone. The field itself will be removed after 2026-12-31: clients must not require it.
- **An MCP client hanging up while its request body is still being read no longer logs `starlette.requests.ClientDisconnect` at ERROR.** The 2.21.0 fix only covered a client leaving during the tool call. The `/mcp` mount now answers this case the same way too: an empty 499 and one WARNING (`mcp/disconnect.py`).

### Library

#### Added
- **`tagpack-tool tagpack validate` flags chain names used as network** (`Bitcoin`, `bitcoin-cash`, `BNB Smart Chain` instead of `BTC`, `BCH`, `BSC`). The tagstore stores the network as written, upper-cased, and cluster mapping only reads tags with a network code, so such a tag shows on its address but never reaches its cluster. New option `--network-names off|warn|error` (default `warn`; `error` fails the pack). A network that falls back to the currency counts too (`currency: Ripple` without a network). The aliases are in `tagpack/constants.py` (`NETWORK_ALIASES`): plain chain names only, no token standards (`ERC20`, `TRC20`, `BEP20`) and no name that is itself a known network code (`MATIC`).

#### Fixed
- **`tagpack-tool sync`: a failing cluster-mapping batch no longer hides its cause behind `MaybeEncodingError`.** A worker's exception could hold Cassandra driver objects (locks) that do not pickle, so the pool could not send it back and the sync failed with `MaybeEncodingError: ... cannot pickle '_thread.RLock' object` after all other batches had run. Each batch is now retried once (the inserts are upserts); if it fails again the worker raises `ClusterMappingBatchError` with the network, batch size, original type, message and traceback as text. Workers also shut their Cassandra session and tagstore connection down after each batch, instead of exiting with requests in flight ("cannot schedule new futures after shutdown").
- **CoinGecko exchange rates no longer drop days without a word.** A missing day used to pass the checks and be removed by `ingest()`; it is now logged, and `--abort-on-gaps` stops on it (see the upgrade note). The first day of each window is requested again (the window started at 23:59:59 of that day), dates are computed in UTC rather than the host time zone, each request asks for at most 180 days instead of 181, HTTP errors (bad key, rate limit) are raised with their status instead of an unpacking error, and the `Accept` header is `application/json`.

## [2.21.0] - 2026-11-19

`GET /eth/txs/{tx}/conversions` reports Circle CCTP bridges, which an external backend can pair with the other chain's leg. Tag summaries gain per-label `actors` and `tag_types`, and `report-tag` takes optional `concepts`. A Redis restart no longer fails requests until gs-rest is restarted, and `tagpack-tool sync` refreshes the views once instead of twice. API version 2.20.0 (new Python client; additive fields only).

### Upgrade notes
- **Create the tagstore index before deploying**, or `GET /tags/actors/{actor}/tags` gets slower than before for callers with private tag access: `CREATE INDEX CONCURRENTLY tag_actor_confidence_id_idx ON tag (actor, confidence, id) WHERE actor IS NOT NULL;`
- **`is_possible_service` flags more addresses on account networks** (busy senders and payout wallets); UTXO networks are unchanged.
- **MCP `open_url` is on by default** when downloads are served from `GS_MCP_PATHFINDER_REST_URL` (default `https://api.iknaio.com`). Set `GS_MCP_PATHFINDER_OPEN_URL_ENABLED=false` to keep it off.
- **`external_backends.delegated_conversions`** is refused by images before this one; set it only together with 2.21.0.
- **`tagpack-tool sync` with a cluster mapping no longer refreshes the views when the mapping fails**; they are refreshed by the next successful sync.
- **Python API: `get_conversions_from_db` returns `DetectedConversions` and `TxsService.get_conversions` returns `TxConversions`**, not lists; read `.conversions` (and `.half_bridges`).

### Web API + Python client

#### Added
- **`GET /eth/txs/{tx}/conversions` reports Circle CCTP bridges, and an external backend can pair them.** With `cctp` in `included_bridges`, an eth tx with a funded CCTP `DepositForBurn` or a `MintAndWithdraw` (V1 or V2, from Circle's eth TokenMessenger) gets a half bridge: graphsense-lib reads the eth leg but cannot find the other chain's. A burn's half bridge names its funding USDC Transfer, the destination network and recipient, `to_asset` `unknown`, `to_amount` 0 and `to_asset_transfer` `pending`; a mint's names its payout Transfer and the source network, with the other fields `unknown` and `from_amount` 0, like THORChain's partial bridges. With `external_backends.delegated_conversions: {eth: {url, api_key}}`, a tx with a half bridge asks that backend for `GET /eth/txs/{tx}/conversions?only_bridges=true`, sub-tx suffix included (a root trace, `<tx>_I<n>` that is the whole tx, asks for the bare hash), and each of its `bridge_tx` rows replaces the one half bridge whose leg it names; other halves stay, and a row naming no half is dropped. A request that already carries `only_bridges` is answered locally, so a backend whose upstream fallback points here cannot loop. A V1 `replaceDepositForBurn` (the event without its funding and burn Transfers) is no half bridge. `only_bridges` tells the backend that the swaps are the local detection's, so it need not read or price them; a backend that ignores it is fine, since only its `bridge_tx` rows are taken. Other txs cost no backend call and no extra read. When the backend cannot pair the tx (a 404 or 501, logged with the reason it sent, see the next entry) or fails (an error, an unreadable answer, a 429, unreachable, or slower than `merge_timeout_s`, 5 s by default), the half bridge is served; a failure is logged as on the merges and names the backend in `X-Ikn-Backends-Declined`, but starts no `failure_skip_s` window. The currency opt-out and roles apply as to the other external-backend features. The startup log warns when `delegated_conversions` is set but `included_bridges` lacks `cctp`, and about any `included_bridges` name no reader knows. gs-rest versions before this one refuse the `delegated_conversions` key, so set it only together with this version.
- **Debugging the CCTP pairing with Loki: one line per pairing call, per merge and per skipped burn, and a request id.** Three INFO lines with a logfmt tail (`| logfmt` in LogQL) say from the log alone why a tx was not paired and what the merge did; they replace the "cannot pair (404 or 501)" line. `event=bridge_pairing`, once per pairing call (middleware rule 6): `backend` (its origin: scheme, host, port; never userinfo or a query string), `network`, `tx` (the identifier sent), `status` (`-` without an answer), `ms`, `rows` (the `bridge_tx` rows naming the tx), `reason`, `backend_request_id` (the backend's `X-Request-Id`), `request_id`, `consumer`. `reason` is the `reason` of the backend's 501 body when it sends one (the iknaio adapter does, e.g. `mint_not_found`, `iris_pending`, `unserved_destination`), else `paired`, `empty`, `not_found`, `timeout`, `transport_<Type>` (e.g. `transport_ConnectError`), `rate_limited`, `http_<status>`, `invalid_json`, `invalid_rows`, `entitlement` (rows withheld because the caller lacks a network they name) or `skipped` (not asked, a merge's skip window). `event=bridge_merge`, once per conversions request with half bridges: `tx`, `halves`, `paired_rows`, `accepted`, `ambiguous`, `no_match`, `local_dropped`, `kept_halves`. `event=cctp_half_skipped`, for a `DepositForBurn` that is no half bridge, now at INFO instead of DEBUG: `reason` (`unfunded_burn`, `no_minter_burn`, i.e. a V1 replacement), `tx`, `log_index`, `version`. The volume is bounded: one pairing and one merge line per request, one skipped line per event. Every request gets a request id: an incoming well-formed `X-Request-Id` (at most 64 of `[A-Za-z0-9._-]`) is kept, else one is minted; it is echoed in the `X-Request-Id` response header, sent as `X-Request-Id` on every backend call (merge, pairing, proxy), and appended as `request_id=<id>` to every line of the external-backends logger, so a backend's lines join ours. Queries, with `{job="gs-rest"}` and `{job="adapter"}` as placeholders for the real streams:
  - why tx X was not paired: `{job="gs-rest"} |= "event=bridge_pairing" | logfmt | tx=~"(?i)0xabc.*"`
  - refusals per reason, last 24 h: `sum by (reason) (count_over_time({job="gs-rest"} |= "event=bridge_pairing" | logfmt | reason!="paired" [24h]))`
  - slow pairings: `{job="gs-rest"} |= "event=bridge_pairing" | logfmt | ms > 2000`
  - the backend's side of one request, with the `request_id` of its line: `{job="adapter"} | json | request_id="<id>"`
  - merges that kept a half: `{job="gs-rest"} |= "event=bridge_merge" | logfmt | kept_halves > 0`
  - skipped burns: `{job="gs-rest"} |= "event=cctp_half_skipped" | logfmt | reason="no_minter_burn"`

  The pairing, merge and skipped-burn lines need `logging.level: INFO`; the external-backends and bridge-reader loggers take the configured level. The skipped-burn lines carry the request id too. These lines are diagnostics and can never change an answer: a failure in building or writing one (a handler that raises, a message that does not format) is contained, and a 501 body is read for its `reason` only when it is at most 64 KB and parses (a deeper or unreadable body is `http_501`). A request id and a reason code must match whole (a trailing newline is rejected), a backend's `X-Request-Id` is validated before it is logged, and a logfmt value with a control character is quoted with it escaped (`\n`, `\r`, `\t`, `\xNN`), so a line is always one line. Every line that names a backend, the pairing's as well as the failure, retry, outage and recovery lines and `X-Ikn-Backends-Declined`, names it by its origin. A failed call's lines (the outage alert, the still-down warning, the retry line) say the exception's type (`ConnectError`, `RemoteProtocolError`, ...) and the path without its query, never the exception's text: a transport writes that text itself and may quote the URL with whatever credential it carries, a query-only `api_key` included. The MCP tools' partial-result note maps the header's origins back to the configured backends, so a backend configured with a path or a trailing slash (`https://backend.test/api/`) is still named by its networks, and backends sharing an origin pool theirs.
- **Each `label_summary` entry of a tag summary now has `actors` and `tag_types`:** the distinct actors and tag types (`actor`, `attribute`, `mention`, ...) of the tags merged into that label, sorted. Labels merge by normalized text, so one entry can mix tags, which is why these are lists. A label with `actors` is an actor label, so clients can rank every actor label above other labels and mentions, not only `best_label`. `actors` is the raw view: unlike `best_actor` it ignores the high-confidence-actors setting, and it includes the actors of cluster-inherited tags (`inherited_from` is only set when all of a label's tags are inherited). Private tags that are obfuscated contribute no actor. The MCP `lookup_address` tool keeps `actors` per label, where set. Both fields are optional in the spec.
- **`POST /tags/report-tag` takes optional `concepts`**, a list of concept ids from the concept taxonomy (`GET /tags/taxonomies/concept/concepts`), e.g. `hot_wallet`, `cold_wallet`, `deposit_wallet`. They are stored on the reported tag only (its `tag_concept` rows, shown in `additional_concepts`), together with the concepts copied from the actor as before (if one is given); the actor itself is not changed. A user can so say what kind of wallet an address is. Duplicates and surrounding spaces are dropped; an unknown id is rejected with 400 and nothing is stored. A report that repeats an existing tag still returns the first report's id and keeps that report's concepts.

#### Changed
- **`external_backends` and each backend entry ignore config keys they do not know, with a startup warning.** Like the top level, they no longer refuse an unknown key, so a config file shared with a newer image still loads; v2.20 refused to start over `delegated_conversions`. Startup logs one WARNING naming every unknown key (`Ignoring config keys this version does not know: external_backends.…`), so a misspelled key still shows up. Images before this one still refuse unknown keys there.
- **`GET /tags/actors/{actor}/tags` no longer slows down with the actor's total tag count.** Each page used to sort all tags of the actor. For callers with private tag access, it now reads the head of each confidence from a new index and costs what the page depth costs. Callers without it keep the old query, which starts from the few tagpacks they can see. Order, response and `page` tokens are unchanged. Create the index on existing tagstores **before** deploying; without it the endpoint gets slower than before:
  `CREATE INDEX CONCURRENTLY tag_actor_confidence_id_idx ON tag (actor, confidence, id) WHERE actor IS NOT NULL;`
- **MCP `build_pathfinder_file`: the open-in-Pathfinder link (`open_url`) is on by default where it can work, and comes first.**
  - **Three modes:** `GS_MCP_PATHFINDER_OPEN_URL_ENABLED` is now three-state.
    - `true`: always mint the link.
    - `false`: never mint it, and don't advertise it.
    - Unset (the new default): auto.
  - **Auto mode:** the feature is advertised, and each call mints the link only when the file's `download_url` lies on the new `GS_MCP_PATHFINDER_REST_URL` (default `https://api.iknaio.com`). That is the REST host the Pathfinder at `GS_MCP_PATHFINDER_BASE_URL` imports `?import=` files from. With the defaults, the hosted app/API pair gets the link without any configuration. Test, local and self-hosted servers, whose downloads live elsewhere, get no link that would fail to resolve.
  - **Text order:** the tool's text block now leads with `Open in Pathfinder: <open_url>`, and the download link follows in brackets. Hosts that only render the text show the clickable link first.
  - **Upgrade note:** deployments that relied on the old "off unless set" default and serve downloads from `https://api.iknaio.com` now get the link. Set `GS_MCP_PATHFINDER_OPEN_URL_ENABLED=false` to keep it off.

#### Fixed
- **A Redis restart no longer makes requests fail with 500 until gs-rest is restarted.** The tag access logger's and the file store's Redis clients were built with `redis.asyncio.from_url()`, whose connection pool, unlike `Redis(host=...)`, retries zero times: after a restart every pooled connection was dead and failed one request each (`ConnectionError: Connection closed by server`, e.g. on `tag_summary`). Both clients now come from `graphsenselib.web.redis_client.make_async_redis`: 3 retries with jittered exponential backoff (0.1 s to 2 s) on connection errors and timeouts, and a health check (`PING`) on a connection idle for more than 30 s. Tag access logging is now best effort: if Redis still fails, the request returns its tags and one WARNING says how many accesses were not counted. The startup log no longer prints a Redis URL's user and password (`redis://***@host`).
- **`privacy_preserving_tag_notifications` now takes effect.** The tag service read `privacy_preserving_tag_notification` (singular), which is not a config field, and fell back to `True`, so setting it to `false` never put the reported tag into the Slack notification. With the default (`true`) nothing changes: Slack gets the report id and the address only.

### Library

#### Changed
- **`get_conversions_from_db` and `TxsService.get_conversions` return a result object instead of a list.** `get_conversions_from_db` returns `DetectedConversions` and `TxsService.get_conversions` returns `TxConversions`; both have `conversions` and `half_bridges` (tuples, filtered to the sub-tx suffix by `get_conversions`). `half_bridges` are the bridges of `included_bridges` that graphsense-lib finds only half of (Circle CCTP, `defi/bridging/delegated.py`), each a `Bridge` (a row in `TxConversions`) with the other chain's leg `pending` or `unknown`. They are found in the logs the conversions are read from, so they cost no extra read.
- **`is_possible_service` also flags busy senders on account networks.** Besides `in_degree > 7500` or more than 500 incoming txs, an address now counts as a possible service with `out_degree > 7500` (a payout wallet: few deposits, very many recipients), or with at least 500 txs at 100 or more txs per day over its active span (first to last tx). Before, an address that paid out to tens of thousands of recipients in a few days but had under 500 incoming txs was not flagged. Calibrated on trx/eth: the new rules add hot-wallet-like senders and almost no low-activity addresses. UTXO networks are unchanged (judged by their cluster).
- **`tagpack-tool sync` refreshes the views once, after the cluster mapping.** With `--run-`, `--rerun-` or `--auto-rerun-cluster-mapping-with-env`, the views were refreshed before the mapping and again after it. Nothing in between reads them (the mapping reads the `address` table), so the first refresh is dropped; on a large tagstore this saves about half an hour per sync. Without a mapping the views are refreshed once, as before. If the mapping fails, the views are not refreshed in that run.

#### Fixed
- **A dropped keep-alive connection no longer takes an external backend down.** gs-rest's external-backends middleware marked the backend down on its first failed request, so a single request sent on a connection the adapter had just closed (`RemoteProtocolError: Server disconnected without sending a response`) caused 503s on all of the backend's networks until its next answer, plus a Slack alert. Such a request (also a read or write reset) is now sent once more on a fresh connection before it counts as a failure; refused connections and timeouts are not retried. Only read requests are retried (GET/HEAD and the bulk POSTs). The backend client also closes idle connections after 2 s, before uvicorn's default 5 s keep-alive on the adapter side.

## [2.20.3] - 2026-11-02

`tagpack-tool sync --clone-filter blob:none` clones the tagpack repos without old file versions, so a large repo's cache shrinks while `lastmod` stays exact. Also: user-reported BCH tags on a cashaddr are stored in legacy form, and a sync daemon with an unconfigured `-c` network exits 2 at startup. The API version stays 2.19.0 (no OpenAPI change, no new Python client).

### Library

#### Added
- **`tagpack-tool sync --clone-filter blob:none` clones tagpack repos without the contents of old file versions.** A git partial clone: the first clone and the repo cache get smaller (most of a large repo's history is old file versions), and `lastmod` stays exact, because its single `git log --no-renames --name-only` walk needs commits and trees only. Git keeps the filter in the repo config, so later fetches stay partial and a reset downloads only the files it writes. Off by default. An existing full clone in `--repo-cache-dir` is kept as it is (re-cloning a large repo would cost a long run); delete its cache directory once to re-clone it partially.

#### Changed
- **The cross-chain pubkey jobs are no longer marked alpha.** `transformation pubkey-update`, `pubkey-detect`, `pubkey-compact`, `pubkey-load` and `pubkey-update-all` drop the `[ALPHA]` tag from their help and no longer print the alpha warning to stderr. `top-untagged-addresses` and `raw-to-transformed` stay alpha.

#### Fixed
- **Conversions: other protocols' memos are no longer taken for THORChain deposits.** The THORChain check matched a memo on its first character alone, so e.g. Bridgers (SWFT) BTC deposits with a memo like `Sys:to:USDT(TRON):…` were sent down the THORChain bridge path. A memo's function (the text before the first `:` or `|`) must now also be one of thornode's inbound functions. Responses for those txs stay `[]`; on EVM, such input data no longer triggers a THORChain vault lookup. A memo whose function has trailing whitespace (`s :BTC.BTC:addr`), which thornode refunds, now gives `[]` instead of a partial bridge.
- **An MCP client hanging up mid tool call no longer logs `RuntimeError: No response returned.` and pages Slack.** With the 2026-07-28 MCP protocol, the mcp SDK cancels a call whose client disconnected and returns without a response; the REST app's `BaseHTTPMiddleware`s turned that into an unhandled 500. The `/mcp` mount now answers such a request with an empty 499 (never reaches the gone client) and logs one WARNING with method, path and duration (`mcp/disconnect.py`).
- **User-reported BCH tags on a cashaddr are stored in legacy form, so they are found and cluster-mapped.** `add_user_reported_tag` (`POST /tags/report-tag`) only lowercased hex addresses and kept a cashaddr as typed, while address lookups and the cluster mapping use the legacy form the tagpack importer stores; such a tag never showed up. It now uses the importer's `normalize_tag_address`, which also converts a cashaddr without the `bitcoincash:` prefix (the importer kept those as typed too; the REST lookups accept them). A malformed cashaddr is still stored as typed, with a warning. Tags reported before the fix keep their cashaddr identifier until repaired.
- **`sync run` exits 2 at startup when a `-c` network or the `sync` section is missing from the config**, before starting any network, instead of warning once and idling. A typo in a compose service's `-c` now shows as a failing container. A network removed from the config while the daemon runs still only warns; `--once` is unchanged (runs the configured networks, then exits 2).

## [2.20.2] - 2026-11-01

`tagpack-tool sync` with `--repo-cache-dir` is fast again: the local-changes check ran once per tagpack file and cost hours on a reused cache. The API version stays 2.19.0 (no OpenAPI change, no new Python client).

### Library

#### Fixed
- **`tagpack-tool sync` / `tagpack insert` check a repo for local changes once, not once per file.** `is_dirty()` (a full `git diff`) ran for every tagpack file; on a reused `--repo-cache-dir` checkout each diff took 1-2 s, so a 1,961-file repo spent about four hours there instead of three minutes. The check now runs once per repo (`exit_if_repo_modified`), same outcome on local changes.
- **`--repo-cache-dir` checkouts get their git index refreshed after each fetch**, so later `git diff`s no longer re-read the whole working tree ("racily clean" entries left by the clone).

## [2.20.1] - 2026-10-30

Security fix: a failing `graphsense-cli` command no longer prints local variables, which included DB URLs with passwords, loaded configs and API keys. The API version stays 2.19.0 (no OpenAPI change, no new Python client).

### Upgrade notes
- **Tracebacks no longer list local variables.** Set `GRAPHSENSE_TRACEBACK_LOCALS=1` to get them back for local debugging. If you kept logs of failing `graphsense-cli` runs, rotate the credentials that appear in them.

### Library

#### Security
- **Tracebacks no longer list local variables.** `graphsense-cli` printed every frame's locals on an uncaught exception (rich, `show_locals=True`), so a failing command wrote DB URLs with passwords, loaded configs and API keys into its output and from there into cron logs and log aggregation. Locals are now off; `GRAPHSENSE_TRACEBACK_LOCALS=1` turns them back on for local debugging. If you collected such logs, rotate the credentials that appear in them.

#### Fixed
- **`tagpack-tool tagstore show-source-repos` no longer crashes on a tagpack without `uri`** (NULL in the tagstore: `AttributeError: 'NoneType' object has no attribute 'startswith'`); such tagpacks show up as one empty entry.

## [2.20.0] - 2026-10-29

`graphsense-cli sync run` gains scheduled tasks (e.g. the weekly cross-chain pubkey update), and Delta Lake compaction no longer deletes files a running Spark job still reads. The API version stays 2.19.0 (no OpenAPI change, no new Python client).

### Upgrade notes
- **Vacuum keeps removed Delta Lake files for 48h** (was 0), so storage of compacted-away files is freed two days later.
- **`sync run --once` exits 2** when the `sync` section or the `-c` network is missing from the config (was 0).

### Web API + Python client

#### Changed
- **A non-JSON error answer from the notifications service** (e.g. a proxy's HTML error page) is no longer passed to the client; the client gets the status and its reason phrase, and the body is logged.

### Library

#### Added
- **`sync run` runs scheduled tasks** (`sync.tasks`): a graphsense-cli command at a time of day (UTC), optionally on one weekday, on one daemon of the task's channel at a time. A missed time is caught up, a failure alerts and is retried every `retry_minutes`, and the last run survives restarts. `sync status` lists the tasks; `sync pause/resume --task <name>`. Replaces the cron line of the weekly pubkey update.
- **`transformation pubkey-update-all`**: `pubkey-update --skip-detect` for every network with a delta sink (or `-n`, in that order), then `pubkey-detect`, `pubkey-compact` and, for a delta sink, `pubkey-load`, as one job.
- **Tagpack validation names the t1 address behind a ZIP-320 TEX address** (`tex1…`) in its hint; the chain, and so the tagstore lookup, only has the t1 form.

#### Changed
- **`sync run` warns once, not every second, when the `sync` section or a `-c` network is missing from the config**; with `--once` it then exits 2 instead of 0.
- **Sync jobs log the config file they run with**, instead of "Running version … without a config".
- **Compatible with pandas 3.1** (no `inplace=True`, deprecated there). Dependency updates: pandas 3.1.0, fastapi 0.162.0, authlib 1.9.1, dnspython 2.9.0 (GHSA-45c3-73f7-pv4m), aiohttp 3.14.4, uv image 0.13.6; Python client: python-dateutil 3.0.0.

#### Fixed
- **Delta Lake compaction no longer deletes files a running Spark job still reads.** Vacuum kept no removed files (retention 0), so a transformation or `pubkey-update` that overlapped a compaction of its source network could fail mid-read on a missing parquet file. Removed files are now kept for 48h; storage of compacted-away files is freed that much later. The time of the last vacuum is stored in the table property `graphsense.lastVacuum`, since a vacuum that deletes nothing leaves no commit to schedule `auto_compact` on.
- **The legacy ingest pipeline (`GRAPHSENSE_LEGACY_INGEST`) honours `ingest_config.reorg_backoff_blocks`**; it always used the built-in backoff.
- **`--auto-compact-last-n 0` is refused** like `auto_compact_last_n: 0` in the config; it silently fell back to the default.
- **A stop while taking a Redis lock no longer leaves the lock behind**, also in the moment between acquiring it and starting work.

## [2.19.0] - 2026-10-28

`graphsense-cli sync run` replaces the per-network cron jobs with one continuously running sync daemon; the REST API gains address notifications (off by default) and drops the sunset `/entities` routes.

### Upgrade notes
- **Python 3.10 is no longer supported** (`requires-python = ">=3.11, <3.14"`). The Docker images were already on 3.13; the Python client still supports 3.10.
- **`delta-update update` always runs the full updater** (formerly `--updater-version 2`). `--updater-version 1`, `--write-new`/`--write-dirty` are gone; `--updater-version 2` is still accepted.
- **`--write-batch-size 1` no longer selects a per-transaction mode**; it is a normal WAL-protected batch of one block. A leftover `*_deltaupdate_*_crashreport.err` under `/tmp` marks a block that was only partly applied and is no longer read: finish that run with 2.18.x before upgrading, or 2.19 skips the rest of that block.
- **The `/{currency}/entities/...` routes and `/addresses/{address}/entity` answer 404** (sunset 2026-10-31); use the `/clusters` equivalents. The entity-named bulk operations and the deprecated `entity` fields stay.
- **`notifications.service_token`** is refused by older gs-rest versions; set it only together with this version.
- **`Dockerfile.transformation` is removed**; use the main image.

### Web API + Python client

#### Added
- **Address notifications under `/notifications/*`**, enabled with `notifications.enabled` and `notifications.url`. Subscriptions and the feed of notified transactions are forwarded to the gs-notifications service with the gateway's identity headers and an optional `service_token`. Requests are validated before forwarding (control characters in labels, oversized ids, `hourly` → 422); the service's answers are passed through unchanged, an unreachable service is 502, a timeout 504. Hidden from the OpenAPI spec and the Python client unless `notifications.include_in_schema` is set (then labelled beta).
- **`/capabilities` lists the deployment's optional services** (`services`: name, availability, version, contract version, beta, and for notifications the supported `networks`), read from each service's `/meta` and cached for a minute.

#### Changed
- **`entity` is optional in the OpenAPI schema of `Address`, `Cluster` and `Entity`.** The server still sends it; Python client: `Address.entity` is `Optional[int]`.

#### Removed
- **The `/{currency}/entities/...` routes and `/{currency}/addresses/{address}/entity`** (see Upgrade notes). Python client: `EntitiesApi`, `AddressesApi.get_address_entity`, `EntityAddresses`/`NeighborEntities` and `graphsense raw entities` are gone; using them raises an error naming the replacement.

#### Fixed
- **`/search` finds bech32 addresses written in uppercase** (`BC1Q…`, as in QR codes), also by prefix.
- **A mixed-case bech32 address gets 400 "upper and lower case mixed"** instead of "checksum mismatch".
- **Networks served by an external backend accept upper-case names** (`/BNB/...`), like core networks.
- **Cluster neighbor search answers 400 for an unsupported `key`** (e.g. `actors`) instead of 500.

### Library

#### Added
- **`graphsense-cli sync run`: a daemon that keeps networks up to date continuously.** Per network it polls the node and the raw/transformed heights and runs `ingest from-node`, `delta-update update` and Delta Lake compaction checks as child processes, so lag is one poll plus the reorg backoff instead of up to an hour. Configured under `sync:` (`sync.networks`); one daemon per network (`-c`) or per `--channel`. It checks for reorgs deeper than the backoff before every ingest, alerts on repeated failures and on lag, and stops cleanly on SIGTERM (`stop_grace_seconds`, default 480), so an image switch is a plain `docker compose up -d`. `sync status`, `sync pause [--for] [--wait]` and `sync resume` manage it; state lives in Redis when configured.
- **Ingest and delta-update defaults in the keyspace config** (`ingest_config.sinks`, `auto_compact`, `auto_compact_last_n`, `reorg_backoff_blocks`; new `delta_update_config` with `write_batch_size`, `parallel_workers`, `forward_fill_rates`, `pedantic`), so manual runs, cron and the daemon behave the same. CLI flags still win.
- **`ingest delta-lake auto-compact`** runs the compaction check on its own (exit 0 not due, 11 no schedule, 911 lock held).
- **SIGTERM unwinds `graphsense-cli` like Ctrl-C**, so a stopped job releases its Redis locks.
- **Tagpack address validation:** `tagpack validate --address-validation {off,warn,error}`, per-tag `address_validation: skip`, and `--invalid-addresses-report <file.tsv>` listing every invalid address with an offline hint (wrong network, hex-encoded, truncated, private key, autofill run, …). More networks are checked (EVM chains, SOL, XRP, and for multi-chain tokens ALGO, EOSIO, TON), against the tag's `network` rather than its currency; the token → chain list is updated. Undecoded escape sequences are reported.

#### Changed
- **Shorter built-in reorg backoff: zec 150 → 100 blocks, bch 15 → 10**, still covering the deepest reorg the nodes accept.

#### Removed
- **Python 3.10 support**, the **v1 delta updater**, the **per-transaction UTXO delta-update mode** and **`Dockerfile.transformation`** (see Upgrade notes). Security updates in the lockfile: Pillow 13.0.0, certifi, GitPython, virtualenv.

#### Fixed
- **Forward-fill no longer writes zero exchange rates for the newest block.** When the raw tip was the only block without rates (the first block of a day, just after the previous day's rates arrived), the rate frontier came back as -1 and the delta update stored zero fiat values for that block.
- **Base58Check address validation checks version byte and length**, so BTC no longer accepts private or extended keys and BCH no longer accepts TRON addresses; ZEC Sapling (`zs1…`) and unified (`u1…`) addresses are accepted. Mixed-case bech32 is named as such.
- **Tags by address, actor and cluster are paged in a stable order** (tag id breaks confidence ties), so pages no longer repeat or drop tags.
- **ETH/TRX delta updates write the tx-id mapping and secondary-id buckets before the address rows**, so a busy address no longer briefly answers 500 or misses its newest txs.
- **ETH/TRX delta updates with one worker no longer fail serializing token maps into the WAL.**
- **`ingest from-node` exits 12 ("nothing to ingest") when the node is behind raw**, instead of failing an assertion.
- **The post-ingest staleness alert is sent at most once an hour per currency.**
- **LTC ingest recognises MWEB outputs** instead of warning `ScriptParseError` for every block; stored data is unchanged.
- **TRX ingest's gRPC retry policy uses the 5 attempts gRPC allows** (it silently clamped the configured 9), with backoff from 20 s up to 120 s, so a node restart of several minutes is ridden out as documented.
- **Forward-filling today's exchange rate is logged at INFO**, not as an hourly WARNING; a missing earlier day still warns.

## [2.18.2] - 2026-10-27

### Library

#### Fixed
- **ETH ingest works against Erigon 3.8.** Erigon 3.8 reports a reverted contract creation as `{gasUsed, output}`, the way it reports a reverted call, instead of `{address, code, gasUsed}`. Ingest stopped with `Unknown RPC fields ['output'] in trace.result (create)`. The revert data is now stored in `output`, as before. `to_address` stays empty, because the contract was never deployed (older Erigon versions filled in the address it would have had). Derived tables are unaffected, since they only use successful traces.

## [2.18.1] - 2026-10-15

### Web API + Python client

#### Fixed
- **A failed external backend no longer slows down every merged answer.** A backend that could not be reached or did not answer in time cost every merge (`/stats`, `/capabilities`, `/search`, the twin lookup the dashboard makes per added address) the full `external_backends.merge_timeout_s`. Merges now leave it out for `external_backends.failure_skip_s` (default 30 s) and name it in `X-Ikn-Backends-Declined`; any answer from it ends the window early, and proxied requests still go to it.
- **Cross-chain twins by public key are listed whichever network an address is asked on.** They were only complete on eth: a btc, trx, ltc, bch or zec address missed its key's addresses on the externally served networks, and an address on one of those missed its btc, trx, ltc, bch and zec twins. The backends are now asked about the key's eth address when the key was used on Ethereum, and an address on an externally served network gets the local pubkey rows of the same address; a failing local lookup leaves those rows out instead of failing the answer.

## [2.18.0] - 2026-10-15

New read-only `quality` commands find where the tag summary hides an address's exchange attribution, actor clashes and garbled text in the tagstore; tied cluster tags are now picked deterministically.

### Upgrade notes
Without any setting changed:
- **Ties between equally confident cluster tags are decided deterministically** (the tagpack whose id sorts first, then its first tag; stable across a re-insert of a pack) instead of by whichever row Postgres returns. Labels of tied clusters no longer change between requests, but can differ from what was shown before.
- **Validation reports more, rejects nothing new:** garbled or non-printable text and unknown `same_as`/`related_actors` ids are warnings; null characters fail as before. Actorpacks using the new context fields still validate and insert with older versions.
- **Pack files are read as UTF-8** regardless of the locale; a rapidyaml parse failure falls back to PyYAML instead of aborting.
- **`POSTGRES_PORT` is now honoured** when tagpack-tool builds the URL from `POSTGRES_*`; environments that set it for something else connect to that port.
- **Packs below a `header.yaml` are read by the fast YAML loader**, which now gives PyYAML's result, so nothing changes for them except that an unquoted `0x…` is text instead of a number (with either loader). Packs elsewhere, already read by the fast loader, can read differently than before where they relied on its old JSON behaviour (see Fixed).
- **Address lookups answer 400 instead of 404 for an unindexed BTC, LTC, BCH (legacy) or ZEC address with a wrong checksum** (see Fixed). Clients that treat 404 as "no transactions yet" now get an error for such typos.
- **The `actors` of addresses and clusters list fewer actors:** only those of actor-type tags (see Changed). An actor that only a mention or event tag carries no longer appears there, unless `tag_summary_only_propagate_high_confidence_actors` is turned off.
- **An external backend that fails no longer turns shared answers into 500s.** `/stats`, `/capabilities`, `/search` and cross-chain twin lists answer 200 without its networks and name it in `X-Ikn-Backends-Declined`; a request on one of its networks answers 503 with `Retry-After: 30` instead of 500. A backend that does not answer a merge within the new `external_backends.merge_timeout_s` (default 5 s) is left out; proxied requests keep `timeout_s`.

### Library

#### Added
- **`tagpack-tool tagpack validate --jobs N` validates packs in parallel** (`0` = one process per CPU). With more than one job every pack is validated and every failure reported; with the default `1` the run stops at the first invalid pack, as before. Parsing is unchanged. On a synthetic repo of 300 packs of 5,000 tags each: 75 s with one job, 40 s with two, 22 s with four.
- **`tagpack-tool quality ranking-conflicts` and `quality actor-conflicts` (read-only).** `ranking-conflicts` runs every exchange-tagged address of a network through the same tag digest REST serves (direct tags plus the cluster's best definer, `only_propagate_high_confidence_actors=True`), lists the ones whose `best_actor`/`best_label` is not an exchange tag of theirs, and gives each a reason code (`INHERITED_WINS`, `ACTOR_THRESHOLD_DROPPED`, `MENTION_WINS`, `DIRECT_HIGHER_CONF`, `NON_EXCHANGE_CLUSTER_DEFINER`, `DEFINER_TIE`, …). It also checks each multi-address cluster's selected definer against the majority of its definers (each tagpack votes once per actor, weighted `exp(confidence / 10)`; this vote is the check's own estimate, REST does not use it). `actor-conflicts` lists addresses with more than one actor and clusters whose definers or members disagree on the actor; actor pairs declared as `same_as` or `related_actors` in the actorpacks are not reported. Mention tags never count as exchange attributions: their category describes where the address was mentioned (e.g. a dark-web page), not its owner. Both write stable-sorted CSV or JSON (`--out`) and print per-reason counts to stderr. They read only the tagstore: cluster ids come from its address→cluster mapping (`--clustering auto|legacy|v2|both`). `--limit N` checks only N addresses and their clusters, for a quick trial run; add `-v` (`graphsense-cli -v tagpack-tool …`) to see progress.
- **Actorpacks can declare `same_as` and `related_actors` in an actor's `context`.** `same_as` marks another actor entry as the same organisation (rebrand, duplicate), `related_actors` a different organisation that legitimately tags the same addresses (e.g. a custodian and its wrapped token). Validation rejects self-references and pairs listed in both fields and warns about ids not in the same pack. Actors declared `same_as` no longer get the "share the same domain / twitter_handle / coingecko_id / defilama_id, consider merging" warnings. Older versions ignore the fields, so actorpacks can use them right away. See `tagpack/docs/README.md`.
- **Actorpacks can declare `sub_service_of` and `nested_in` in an actor's `context`.** `sub_service_of` names the one actor this one belongs to as a product or division of the same organisation (e.g. an exchange's mining pool). `nested_in` lists actors whose addresses or accounts this one runs on as a separate organisation (e.g. an exchange that keeps its funds with a custodian, a service operating through exchange accounts). Validation rejects self-references, an id in both fields and `sub_service_of` cycles, and warns about ids not in the same pack; `sub_service_of` pairs get no "consider merging" warning. `quality actor-conflicts` does not report either pair. `quality ranking-conflicts` accepts a summary that shows the same organisation (`same_as`, `sub_service_of`) or a nested service instead of the address's exchange tag, but still reports a summary that shows the host and hides the nested service. The tag summary itself is unchanged. Older versions ignore both fields.
- **`tagpack-tool quality list-bad-text` (read-only).** Lists every value already in the tagstore that tagpack validation now rejects (see below), per tagpack or actorpack and field, with the probably intended text for mis-encoded values, so it can be fixed in the pack.

#### Deprecated
- **The `watch` module (`graphsense-cli watch money-flows`) is deprecated and will be removed in a release after 2027-04-09.** Invoking it prints a deprecation notice; constructing `FlowWatcherFactory` raises a `DeprecationWarning`. It still works unchanged until then.

#### Fixed
- **The fast YAML loader reads files as PyYAML does.** It used to go through JSON, which turned some unquoted values into something else: digits with an exponent (`12E34`, address-like strings) into numbers or `inf`, `inf`/`nan` into `.inf`/`.nan`, aliases (`*id001`, written by `yaml.dump` for repeated lists) into the literal text, and kept `yes`/`no`, `~`, `012` as text. Now rapidyaml only parses and unquoted values are interpreted with PyYAML's rules. With that, packs in a directory with a `header.yaml` use the fast loader too (before, all of them went through PyYAML); only packs with an `!include` still use PyYAML. In both loaders an unquoted `0x…` stays text instead of a hexadecimal number. The differences of older versions are listed in `tagpack/docs/README.md` ("How TagPack files are parsed"). Validation of a 300-pack repository below a `header.yaml`: 74 s → 42 s (one job), 21 s (two jobs).
- **`tagpack-tool` disappeared after a fresh install.** SQLAlchemy 2.1 no longer installs `greenlet` by default, and the tagstore's asyncio engine needs it; the `tagstore` extra now declares `sqlalchemy[asyncio]`. When an optional CLI (`tagpack-tool`, `tagstore`) cannot be imported, `graphsense-cli` now reports the import error and the extra to install instead of "No such command".
- **Claude Code sees the whole MCP server instructions and every tool description.** Claude Code cuts both at 2048 characters without telling the server. The instructions were 7.4k characters, so only the first rules reached the model and the Pathfinder link and tag field guidance never did; `build_pathfinder_file` (5.4k) and `lookup_tx_details` (3.1k) lost their ends too. The instructions now hold only cross-tool rules (1.9k); per-tool guidance moved into the tool descriptions, argument detail into the input schema, and the tag field fallback order into `list_tags_by_address`. A test keeps everything under 2048.
- **Investigations start with an investigator, not with `trace-funds`.** With the Claude Code plugin, Claude picked the shared `trace-funds` skill directly for "trace the funds from …" and skipped the investigators, so no investigator set how far to go. The shared skills' descriptions now say an investigator loads them and to pick one first.
- **A tagpack the fast YAML parser rejects no longer aborts with a bare `ExceptionParse`.** rapidyaml's exception carries no message (it prints line and column to stderr); loading now retries with PyYAML, which either loads the file or fails with the line and column of the error.
- **Tagpacks and actorpacks are read as UTF-8 whatever the machine's locale.** Files were opened with the platform default encoding, so on a non-UTF-8 locale an insert stored UTF-8 text as mojibake.
- **tagpack-tool reads `POSTGRES_PORT`.** The URL built from `POSTGRES_*` environment variables used to hard-code port 5432; it now uses `POSTGRES_PORT` when set.
- **`tagpack add-actors` keeps `!include`d headers and the file's formatting (#33).** It used to write back the merged in-memory pack, inlining the header's fields along with defaults filled in on load (`confidence`, `network`) and JSON-encoded `context` values. It now edits the file as written: it inserts the new `actor` lines and updates `lastmod`, and leaves everything else, including comments and the `header: !include …` reference, unchanged. When a change can't be made as a line edit (tags in `{…}` flow style), it warns and rewrites the whole file: the header stays an `!include`, but comments are lost.
- **`tagpack add-actors` no longer moves a shared actor to pack level.** When every tag it asked about got the same actor, it moved that actor to the pack and removed `actor` from all tags. That also hit tags it hadn't asked about: with `--categories` it raised `KeyError` on tags outside the filter, and it silently replaced an actor a tag already had. Each tag now keeps the actor assigned to it.
- **UTXO ingest fails loudly instead of reading a missing amount as 0 (#182).** Hardening only; no node emits these shapes and the parsed output is unchanged on all mainnet ZEC blocks. A ZEC transaction or Orchard/Ironwood bundle with spends, outputs or actions but no `valueBalanceZat`, a Sprout joinsplit with `vpub_old`/`vpub_new` but no `*Zat` integer, and a vout without `value` (any network) now raise. ZEC Sprout amounts and outputs are read from the integers (`vpub_*Zat`, `valueZat`). zcashd < 2.0.7 is no longer accepted for transactions with joinsplits.
- **UTXO ingest with `resolve_inputs_via_cassandra` recomputes `fee` after resolving inputs (#183).** It was left at the exporter's value, which leaves out the transparent inputs and is usually negative. Only the Delta lake stores the UTXO fee, and nothing reads it; the default configuration was not affected.
- **UTXO ingest with `resolve_inputs_via_cassandra` can write to the Delta lake (#189).** Inputs resolved from Cassandra carried the stored integer address type, which the parquet schema rejects (`ArrowTypeError`), so the batch reached neither sink. The resolver now returns the type name, as for outputs seen in the same run. The default configuration was not affected.
- **A delta update whose worker is killed (e.g. by the OOM killer) now fails instead of hanging with its locks held.** With `--parallel-workers` > 1, the pool waited for the surviving workers on its way out, and one still busy with its chunk ignored the executor's SIGTERM (workers ignore it on purpose), so the run hung without logging anything: its lock heartbeat kept going, so no stale-lock alert fired either. On an error the pool now kills its workers and the exception reaches the caller, which releases the locks; the next run replays the torn batch from the WAL. A run that ends normally or after Ctrl-C still lets every chunk finish. The pool also starts all its workers up front: started on demand, a worker that died right after starting could go unnoticed, with the same hang.
- **`ingest from-node` with an exchange-rates provider no longer warns `Token-rate pre-ingest … failed: table token_configuration does not exist` on UTXO networks.** The token-rate step ran for every network, but only account-based networks (ETH, TRX) have tokens; it now runs only there. Nothing else changes: the warning was the only effect, and block ingest always continued.
- **The UTXO delta update needs far less memory and time for batches with large CoinJoins**, which create one address relation per input/output pair. Writes are now sent 10,000 at a time without keeping each statement and result (about 5 KB → 0.15 KB per change; a timeout retries only the failing chunk), merging the per-transaction deltas is linear instead of quadratic, and the cluster delta no longer deep-copies the address delta. What gets written is unchanged.
- **`tagpack-tool` no longer hangs forever after a network outage.** A tagstore connection whose server side was gone (e.g. after a VPN drop) looked open, so a `quality` run waited for an answer that never came, without an error. Connections now use TCP keepalive and a TCP user timeout, so a dead one fails within about two minutes, and the `quality` commands' pool replaces a connection that died while idle (`pool_pre_ping`). Long queries on a live server are not affected.
- **An outage of an external backend alerts once instead of once per request.** Its first failure logs at ERROR (the Slack level), later ones at WARNING, and the first answer after it logs how long it lasted. MCP tools no longer alert per call on the backend's 503. Each worker process alerts once.
- **MCP tool results that leave out the externally served networks say so.** During an outage `search`, `get_statistics` and `lookup_address` with cross-chain addresses start with a note naming the missing networks, so a missing hit reads as not checked instead of not found.

#### Changed
- **MCP `lookup_address` reads the cluster from `/addresses/{address}/cluster`** instead of the deprecated `/addresses/{address}/entity`, which is sunset on 2026-10-31. The response is unchanged.
- **MCP clients without the plugin now find the investigation skills.** The server instructions name the investigators and say to pick one before any tracing, read from `skill://<name>/SKILL.md` when the skills aren't installed. The model does this only when the user asks for an investigation, so a single lookup costs no extra tokens.
- **`investigate-strict` is the default investigator** (was `investigate-advisor`). Without a hint on how far to go, an investigation answers what was asked and stops. Ask for next steps to get the advisor.
- **Tagpack and actorpack validation reports mis-encoded and non-printable text (warning for now).** A field is reported if it contains UTF-8 that was read as Latin-1/cp1252, also when only part of it is damaged (e.g. `Ð\x9bÐ\x98Ð¤` for `ЛИФ`, `MÃ¼nchen` for `München`; the message names the probably intended text), or if it contains control characters other than tab and line breaks. Each pack logs one summary warning; the values are still inserted, because some generated packs carry many of them and are being repaired at their generators. A later release will reject them (`TEXT_PROBLEMS_ARE_ERRORS`). Null characters are still rejected. The check now covers actorpacks and looks inside lists; `quality list-bad-text` lists what is already in the tagstore and `scripts/one-off-fixes/fix_tagpack_mojibake.py` repairs pack files.
- **sqlmodel is no longer capped `<0.0.45`.** The tagstore's datetime columns (`lastmod` on tagpack, actorpack, actor and tag; `created` on address) are now declared as `DateTime(timezone=False)` explicitly, so sqlmodel 0.0.45+ no longer maps them to `timestamptz` and rejects naive values. The generated column type is unchanged (`TIMESTAMP WITHOUT TIME ZONE`), so existing tagstores need no migration.

### Web API + Python client

The API and client versions move to 2.18.0, in line with the library.

#### Changed
- **The `actors` lists of addresses and clusters count only actor-type tags,** the same tags the tag summary's best actor is chosen from. A mention or event tag keeps its actor as a link (it still appears in the tag list and under the actor), but no longer lists that actor as one of the address's or cluster's actors: a forum post about a gambling site or a ransom payment to an exchange deposit address names whom the label refers to, not who controls the address. REST ties this to the tag summary's setting `tag_summary_only_propagate_high_confidence_actors` (on by default): with it off, the lists show every tag's actor as before. `quality actor-conflicts` always applies the rule.
- **`POST /graph/summary` and `POST /graph/compare` carry request body examples** in the OpenAPI spec, with real BTC transactions and addresses, so the generated Python client docs show a working call instead of an empty `Model()`.

#### Fixed
- **A mistyped BCH CashAddr or TRX address in a REST request is rejected with 400 instead of resolving to a different address.** Neither checksum was verified, and a truncated or extended CashAddr decoded to an unrelated legacy address. User input now goes through a checked conversion (checksum, hash length, padding); ingest keeps the unchecked fast path for node data. The same lookups now also accept a CashAddr with an uppercase or missing `bitcoincash:` prefix or an all-uppercase payload, all-uppercase bech32 on BTC and LTC, and the `41…` hex form of TRX addresses. Tagpack import verifies CashAddr checksums too, and keeps a mistyped one as written (with a warning) instead of converting it.
- **A BTC, LTC, BCH (legacy) or ZEC address with a wrong checksum that is not indexed now gets 400 instead of 404,** naming the checksum mismatch as a probable typo. Before, a mistyped base58 or bech32 address looked like a valid address that has no transactions yet. The check runs only after the lookup found nothing, so an indexed address is never rejected whatever its checksum, and it only judges the checksum (either bech32 constant counts, any witness version), so unusual but real outputs are never called typos. `nonstandard` placeholders and unrecognised formats still get 404.
- **An outage of the external backend (the lite networks' service) no longer takes the core networks down with it.** `/stats`, `/capabilities`, `/search` and twin lists failed with 500 for every network, so the dashboard did not start and MCP `search` and `get_statistics` failed for everyone; a hung backend held each of them for 60 s first. They now answer the core networks' part: in under 0.1 s with the backend down, after `merge_timeout_s` (5 s) with it hung. A request on one of its networks gets a 503 the browser can read (the generic 500 carried no CORS headers).
- **The headers the dashboard reads are named in `Access-Control-Expose-Headers`** (`X-Ikn-Backends-Declined`, `Retry-After`, `X-Served-By`): on a request with credentials browsers read the `*` wildcard as a header named `*`.

## [2.17.0] - 2026-09-30

### Upgrade notes
- **Full transforms now honour `data_configuration`.** `transformation raw-to-transformed` passes the keyspace layout to the Spark job instead of letting the job use its own defaults. A configured value that differs from graphsense-lib's defaults now fails the command unless `--override-defaults` is given. Use Spark pipeline `spark-v26.09.1` or later.
- **Tagstore:** existing databases need `GRANT INSERT ON TABLE public.address TO userinsertedtags;` (new databases get it from `tagpack/init.sh`). To give already-reported tags cluster mappings, run `scripts/one-off-fixes/backfill_tag_addresses.py apply`, then a cluster-mapping run and `tagstore refresh-views`.
- **REST with external backends:** currency role gating is on by default for externally served networks. Deployments without a gateway that sets the roles header must set `auth.enforce_currency_roles: false`.
- **Dependencies:** fastmcp `>=4.0`; sqlmodel is capped `<0.0.45`.

### Library

#### Added
- **CoW Protocol swaps in tx conversions.** Every order in a CoW settlement is reported as its own `dex_swap`. ETH sell orders placed through the eth-flow contract are linked from the placement tx to the settlement that filled them. Turn it off with `cow_protocol_swaps: false` (`GSREST_COW_PROTOCOL_SWAPS=false`).
- **`graphsense-cli monitoring check-consistency`** checks that raw, Delta Lake and transformed keyspaces agree over the last N blocks (default 100). It covers bookkeeping (pending WAL, interrupted batches), per-block tx, trace and log counts, exchange rates, and a sampled recount of UTXO address counters. It is read-only and exits 92 on failure, so it can gate cron jobs. `--topic` sends failures to a notification topic.
- **Direction-aware Pathfinder layout** and the new `graphsense-cli convert gs-files layout` command. Each tx's inputs and outputs are looked up through the REST API: senders go left, receivers right, and swaps and bridges are arranged the way Pathfinder shows them. Without lookups it falls back to the previous layout. MCP `build_pathfinder_file` uses the new layout. New public helpers: `layout_metrics`, `spec_from_pathfinder`, `annotate_tx_flows`, `annotate_conversions`.
- **MCP investigation skills.** The MCP server serves agent skills as `skill://` resources (`GS_MCP_SKILLS_ENABLED`, `GS_MCP_SKILLS_DIR`). The repository is also a Claude Code plugin marketplace: `claude plugin marketplace add graphsense/graphsense-lib`.
- **Named and hex colors in Pathfinder files.** `build_pathfinder_file` (MCP) and `builder_from_spec` accept a node `color` as a Pathfinder annotation palette name (`green`, `red`, `orange`, `blue`, `purple`, `pink`, `yellow`, `gold`, `cyan`, `dark_green`, exported as `ANNOTATION_PALETTE`), a `#rrggbb` / `#rrggbbaa` hex string, or RGBA floats as before. Palette colors, including a hex that matches a swatch, keep the dashboard's exact values, so the annotation dialog shows them as selected. The tool description now tells agents to color nodes by their role in the case.
- Tx identifiers accept lowercase sub-tx markers (`…_t1` as well as `…_T1`).

#### Changed
- The default transformed `data_configuration` for trx and eth now matches the Spark job defaults: trx `bucket_size` 25000, `block_bucket_size_address_txs` 150000 (eth) / 50000 (trx), `addressrelations_ids_nbuckets` 100.
- Dependencies: fastmcp 4, deltalake 1.6.6, bcprov-jdk18on 1.85 for the slim Spark submit path.

#### Fixed
- **Delta updater:** batch writes are applied in dependency order (entities, lookup prefixes, relations, deletes, then the checkpoint). REST no longer briefly sees an address whose cluster row is not written yet, which used to cause HTTP 500s. The rows written are the same as before.
- Addresses of user-reported tags are registered in the tagstore, so they get cluster mappings.
- The MCP server sends its instructions again when run from the Docker image; the file was missing from the wheel.
- A malformed `GRAPHSENSE_SLACK_TOPICS` is now logged at startup instead of silently disabling Slack notifications.

### Web API + Python client

The API and client versions move to 2.17.0, in line with the library.

#### Added
- **External backends.** A network without a Cassandra keyspace can be served by a GraphSense-API-compatible backend, configured under `external_backends` (`enabled`, `networks: {code: {url, api_key}}`). Requests for that network are proxied to the backend. Tags stay local, and `/stats`, `/search`, `/capabilities` and pubkey `related_addresses` merge the backend's entries into the local answer. Clients can opt out per request with `X-Ikn-Currency-Opt-Out: all-light`.
- **Currency role gating** for externally served networks, configured under `auth` (`roles_header`, `currency_role_prefix`, `gated_currencies`, `enforce_currency_roles`). A request needs the `currency-<code>` role, otherwise it gets a 403. Listings leave out the currencies the caller cannot access.
- **`GET /capabilities`** lists, per network, the feature families that are not available there (`relations`, `clusters`, `tags`, `conversions`, `exact_stats`).
- **`is_possible_service`** on address detail responses, a structural heuristic for exchanges and other services.
- **`qualifiers`** on `Address`, marking lower-bound (`gt`) or approximate (`approx`) values. Only external backends set it.

#### Changed
- `/{currency}/txs/{tx_hash}/conversions` returns CoW Protocol swaps (see Library).

#### Fixed
- `POST /tags/report-tag` for an already reported tag returns the existing report id instead of a 500, and no longer sends a duplicate notification.

## [2.16.4] - 2026-09-22

### Library

#### Added
- **ZEC transactions now carry a per-pool breakdown of their shielded value.** `sapling_value_balance`, `orchard_value_balance` and `ironwood_value_balance` are emitted on every transaction record in zatoshi, positive when value left that pool. They exist because the pool is *not* recoverable downstream: every shielded input and output is address-less and identical once emitted, and the bundle that produced it is not stored anywhere, so attributing a shielded row to Sapling, Orchard or Ironwood after the fact would need another node read. Two of three pools would be no use either — the remaining rows would stay ambiguous between Sprout and Sapling — so Sapling is reported alongside the two new ones. Nothing consumes them yet: the parquet sink builds its table with `pa.Table.from_pylist(mapping=data, schema=...)` and logs uncovered fields at debug, and the Cassandra sink prepares its insert from the table's own columns, so both ignore the three keys until the parquet schema declares them. The Cassandra raw schema does not change and the graph output is unaffected.
- **`spark/build.sbt` is now the single source of truth for the Scala job's
  dependencies.** `DEFAULT_SCALA_JOB_PACKAGES` mirrors its compile-scope
  entries so the `slim` artifact can pass them to `spark-submit --packages`,
  and nothing enforced that mirroring — the two drifted silently whenever the
  sbt build changed, and a slim run would only find out as a
  `NoClassDefFoundError` on a cluster. `scripts/check_spark_packages.py` parses
  the declaration block and either fails (`make check-spark-packages`) or
  regenerates the lists (`make sync-spark-packages`), wired into pre-commit
  exactly like `update-api-version`. It caught a real drift on its first run:
  `bcprov-jdk18on` had been added to the sbt build and never mirrored. If the
  declaration shape ever changes, the parser exits with an error rather than
  silently matching nothing.
- **`--exclude-packages` on the slim submit path.** `--packages` resolves
  transitively, so an artifact the sbt build excludes came straight back:
  without this the slim path re-resolved `bcprov-jdk15on` through
  `org.web3j:utils`, undoing the BouncyCastle swap. The new
  `DEFAULT_SCALA_JOB_EXCLUDES` is generated from the build's `exclude(...)`
  clauses by the same script, and is only emitted alongside `--packages`.

#### Changed
- **`DEFAULT_SCALA_JOB_PACKAGES` drops `org.web3j:core`**, tracking the same
  removal in `spark/build.sbt` (see `spark/CHANGELOG.md`): nothing in the Scala
  job imports it. This list only feeds the `slim` artifact's `--packages`;
  production runs `fat`, where the assembly jar is authoritative.
- **The pre-commit gate is now a fast subset; CI runs everything.** The hook
  ran the full suite with coverage and no marker filter, so a commit cost ~236s
  — and more than half of that was one test, which resolved a bogus hostname
  (`redis://invalid-host`) and paid whatever the local resolver charged for a
  dead name: 120s on a box behind a blackholing DNS server, instant on CI. With
  that fixed, `make test-fast` drops coverage (nothing reads the local report),
  the `slow` marks and the four testcontainer directories (`tests/web`,
  `tests/db`, `tests/tagstore`, `tests/integration` — ~80s of a ~95s suite,
  mostly container start/stop, since the fixtures are session-scoped and the
  cost is all-or-nothing). A typical commit is now ~33s / 1307 tests.
  `make test-rust` joins the hook path-gated on `rust/**` (0.06s warm) and the
  `codegen` hook is no longer `always_run`: 7s of Docker plus the Java
  openapi-generator now fires only for `src/graphsenselib/web/`, the client
  templates and the compat patches, which are its only inputs. The hook prints
  as `pytest: fast subset only (no slow/container tests)` rather than
  `pytest-check`, which read exactly like a full-suite pass. `semver-check` and
  `ensure-env` drop their `stages: [pre-commit, pre-push]`: `make dev` runs
  `pre-commit install`, which installs the `pre-commit` hook only, so the
  pre-push half had never fired. README, `CLAUDE.md` and
  `.github/copilot-instructions.md` document what each target covers and what
  it costs -- the latter two had claimed `make test-ci` skips slow tests.
- **CI no longer skips `slow` tests, and the Spark job no longer path-filters.**
  Every CI pytest invocation passed `-m "not slow"`, so the three `slow`-marked
  tests ran only on a developer's machine — and the fast local gate would have
  left them running nowhere at all. `make test-ci` now runs the suite in full
  (2326 tests, ~104s), and so does `make test-with-base-dependencies-ci` (2046
  passed / 26 skipped, ~78s) -- no CI target filters `slow` any more, so nothing
  can be skipped everywhere at once. `spark_tests.yml` likewise ran on a path list covering
  `spark/`, the delta updater and `transformed_*.sql`; since sbt is not run
  locally at all, that list was the only thing standing between a new file
  feeding the delta/Spark contract and an unnoticed drift, so it now runs on
  every push and PR.
- **Dependency bumps: the `uv-minor-patch` group (22 packages), setuptools
  84.0.0, the `docker-images` group (uv 0.12.9, a new temurin 11 digest) and
  arrow 59.3.0 in `rust/gs_clustering`.** Notable inside the group: fastapi
  0.136.3 -> 0.141.1, sqlmodel 0.0.38 -> 0.0.42, rapidyaml 0.13.0 -> 0.15.2,
  redis 8.0.0 -> 8.1.0, cassandra-driver 3.30.0 -> 3.30.1, ty 0.0.73 -> 0.0.79.
  **`ruff` is deliberately held at 0.15.17**: 0.16 widens the default rule set
  and reports 3442 findings (2741 autofixable) on a tree that is clean today,
  which is what failed every job on the group's PR -- the tests passed there.
  Adopting it is a separate change, either the autofixes or an explicit
  `lint.select`.
- **A second round of bumps taken from the open Dependabot PRs: `anyio` 4.13.0
  -> 4.14.2 (#170), the `uv` build image 0.12.9 -> 0.12.16 (#165) and `arrow`
  59.3.0 -> 60.0.0 in `rust/gs_clustering` (#164).** All seven open Dependabot
  PRs are based on `master`, which is 32 commits behind this release window, so
  none could be merged as it stands: `develop` already carries most of the
  `uv-minor-patch` group, and the "from" versions in those PR tables are
  master's, not this branch's. The three above were applied by hand instead, as
  in 2.16.3, and verified here rather than on the PR — the full Python suite
  (2397 passed, 1 skipped, containers and `slow` included), `ruff`, `ty` and
  `cargo test` (22 passed) against the updated locks. `arrow` 60 is a major
  bump, but confined to the clustering extension: it adds `arrow-cmp`, moves
  the transitive `atoi` to 3.1.0, and needed no source change in the crate.
- **The github-actions group (#167) and the `clients/python` group (#166) were
  applied as well.** #167 pins `docker/setup-buildx-action` to v4.4.0 and
  `docker/build-push-action` to v7.4.0 across the three image workflows and
  moves `actions/setup-java` v5 -> v6 in the three Scala ones; both SHAs were
  re-verified against their tags before pinning. Its red `spark-test` job was
  **not** the bump: the failure is a JVM `OutOfMemoryError: Java heap space` in
  `org.graphsense.utxo.TransformationTest`, `spark_tests.yml` is green on every
  recent `develop` run, the sbt heap options are identical on both branches,
  and re-running that exact job on that exact commit passed. setup-java v6
  changes distribution handling, caching and the Zulu/Azul API — nothing that
  touches heap.
- **#166 was not a lockfile-only bump, and hid a real bug.** `click` 8.4.2 ->
  8.5.0 moved `get_text_stream` behind a module-level `__getattr__` that raises
  a `DeprecationWarning` (removal in Click 9.0), and the CLI resolved its
  stderr through it on every write. The deprecation hook resolves that stream
  inside a `try/except Exception`, so under the client's `-W error` suite the
  warning *became* the exception the hook swallows and every "endpoint is
  deprecated" message vanished —
  `test_deprecation_header_triggers_stderr_warning` is what caught it, and no
  amount of bumping `ty` fixed the matching `call-non-callable` diagnostic,
  because the annotation really is `-> object`. `graphsense/cli/context.py` now
  resolves `sys.stderr` directly, which is what the helper returned anyway and
  what the hook already does for `stream=None`. The client is **not**
  re-released in this window: on click 8.x the bug is invisible under Python's
  default warning filters, so the fix rides the next `webapi-v*` release.
  Verified with the client's own gate — `lint`, `type-check`, `test-ci` (122
  passed, `-W error`) and `test-compat`.
- **Two Dependabot PRs are deliberately left for their own change.** `fastmcp`
  3.4.2 -> 4.0.3 (#169) is a major carrying `mcp` 1.28.1 -> 2.2.0, and it fails
  `tests/mcp/test_server_integration.py::test_tool_surface_shape`, where
  `Tool.inputSchema` is now the deprecated spelling of `input_schema`; it also
  crosses the DNS-rebinding host check that made `GS_MCP_ALLOWED_HOSTS`
  necessary in the first place, so it wants a deployment check rather than a
  same-day bugfix slot. `ruff` 0.16.7 stays held for the reason above, and that
  keeps the rest of #168 with it: `filelock` 3.32.6, `grpcio` and
  `grpcio-tools` 1.84.0, `psycopg2-binary` 2.9.13, `build` 1.6.1 and `ty`
  0.0.81.

#### Fixed
- **Tagstore: `0x` hex addresses are lowercased on every network, not just
  ETH.** A token tag without an explicit `network` (e.g. `currency: USDT`)
  gets the currency as its network, which skipped the ETH-only lowercasing, so
  checksummed addresses were stored verbatim and never matched the exact,
  lowercase lookup the API does. The insert path and the validation
  duplicate-key check now share one normalizer (`tagpack.utils.
  normalize_tag_address`), and the tagstore lookups (single and batch
  subject-id queries, user-reported tags) normalize incoming `0x` ids the same
  way; batch results stay keyed by the ids the caller passed. Validation now
  warns when a tag's network is a token rather than a chain. Existing rows are
  not rewritten; fix them with
  `UPDATE tag SET identifier = lower(identifier) WHERE identifier ~ '^0x[0-9a-fA-F]+$' AND identifier <> lower(identifier);`
  after removing rows whose lowercase twin already exists, or by reimporting
  the affected tagpacks with `--force` (which drops their old rows).
- **UTXO ingest no longer aborts on transaction versions >= 2^31 from
  Bitcoin Core >= 28.0.** Core 28.0 changed the tx version to `uint32`
  (bitcoin/bitcoin#29325), so its RPC reports the two negative-version txs in
  BTC block 256818 as 2591798512 and 2187681472. The raw `transaction.version`
  column is `int`, and the bind failed (`'i' format requires -2147483648 <=
  number <= 2147483647`), stopping any BTC ingest that reaches that block. The
  parser now wraps such versions to the signed int32 older nodes returned, so
  the stored value matches keyspaces ingested from pre-28 nodes and no schema
  change is needed.
- **`transformation raw-to-transformed --local` keeps a configured
  `local[N]` master.** The flag used to force `spark.master=local[*]`
  unconditionally, so a `spark.master: local[1]` in the `spark_config`
  profile was silently widened to all cores. A local master from the config
  is now kept; a non-local master (e.g. `spark://…`) is still replaced by
  `local[*]`, now with a warning.
- **Every `ArrowInvalid` from the delta sink took the shrink-the-row-group
  retry, not just the two it was meant for.** The guard read
  `if "large_binary" in ste or "named input expected length":` -- the second
  operand is a bare string literal, so the condition is always true and the
  `else: raise e` beneath it was dead code. An unrelated Arrow error therefore
  spent up to 20 attempts halving `max_row_group_size` before surfacing as
  "Could not write delta-file after 20 attempts", which names neither the real
  error nor the file. Found by the `ty` bump below, which is the entire reason
  that bump is worth taking.
- **Running the suite without a Docker daemon now skips the container-backed
  tests instead of erroring ~1000 times.** #160 made a daemon-less machine
  *collect*, but every test requesting the Cassandra/Postgres/Redis fixtures
  still failed at setup with a full urllib3 traceback each. The session
  fixtures now ping the daemon once (5s timeout, so a dead `DOCKER_HOST` is
  cheap) and skip with one reason plus a summary banner when it does not answer.
  On CI (`CI` set) an unreachable daemon stays a hard error -- skipping there
  would turn a broken runner green while covering nothing. (#161)
- **ZEC Orchard and Ironwood value balances are accounted as shielded inputs and outputs.** The parser recorded shielded flows from Sprout `vjoinsplit` and Sapling `valueBalance` only; the NU5 `orchard` and NU6.3 `ironwood` bundles were blacklisted wholesale, so every transparent↔Orchard and transparent↔Ironwood flow was invisible and `input_value`, `output_value` and `fee` were computed from the transparent, Sprout and Sapling sides alone. One code path now loops over both pools and reads the bundle's **`valueBalanceZat`**, which is already in zatoshi and must not go through `_btc_to_satoshi`; the float `valueBalance` beside it is deliberately not read, because Zebra renders it with a helper named `lossy_zec` that its own documentation says must not be used for consensus-critical calculations (`zebra-rpc/src/methods/types/zec.rs`). The sign convention is Sapling's — positive means value left the pool, so it becomes a shielded input; negative becomes a shielded output of the negated amount. A fully-shielded NU5 transaction makes the size of the old error concrete: `bd84ece1a1f9930085768a880d99445ee1ee13686c2e5979b30d920e90866517` at height 1,687,194 moves +89,000 zat out of Sapling and −88,000 zat into Orchard for a 1,000 zat fee, where the parser previously saw the Sapling leg alone and reported a fee 89× too large. **This needs a re-ingest from NU5 activation (height 1,687,104) and a re-transform to take effect**, since shielded I/O is synthesized at ingest time and blocks already in the lake keep their old values.
- Two consequences of that re-transform are worth stating plainly, because neither is a simple value refresh. **Existing relation values shift**: `totalInput` is the denominator in `inValue / totalInput * outValue`, and it is summed over *all* inputs with no address filter (`Transformator.plainAddressRelations`, mirrored by `get_total_input_sum` in the delta updater), so adding a shielded leg lowers `estimatedValue` on the transparent relations of a mixed transaction rather than only adding rows. And **cluster membership can change**: `is_coinjoin` reads `input_count`, `output_count` and the output-value histogram, and shielded I/O is appended before those counts are taken, so a new leg can flip the `coinjoin` flag — which `computeAddressCluster` consumes. Treat the re-transform as a full cluster rebuild with possible attribution shifts. This is the behaviour Sprout and Sapling legs have always had, not a new hazard, but it now applies to far more transactions.
- A third point is about reading the result rather than producing it: **a positive shielded balance is usually not an unshielding.** Most often it is the fee of a fully-shielded transaction, paid out of the pool. Mapping it to a shielded input is right for value conservation and matches what Sapling has always done, but a `shielded` input must not be read as a z→t transfer.
- No `spark/` change accompanies this. `computeRegularInputs` and `computeRegularOutputs` filter `size(col("input.address")) === 1`, so address-less shielded I/O never reaches the address graph, while `plainAddressRelations` explodes every input without that filter and therefore picks the new legs up on its own; the delta updater mirrors both. There is no Scala path that reads shielded I/O by type — the Scala tree contains no occurrence of `shielded` at all.
- **Sapling now reads its integer `valueBalanceZat` too**, so all three pools take the same field rather than leaving one on a float. On values this is a no-op — `round(float * 1e8)` is exact at ZEC supply scale, and 665,685 mainnet transactions sampled across the whole Sapling range agreed on every one — so it cannot disturb existing Sapling data. It was worth confirming rather than assuming, because both Sapling keys are `Option` fields in Zebra's RPC types and a missing one would drop the shielded row silently rather than raise: the two are written from a single construction site in Zebra (both `Some`, or both `None`) and from adjacent `pushKV` calls inside one guard in zcashd, and a scan of 112,958 blocks — eleven contiguous 10,000-block windows from Sapling activation to the tip, plus a stride sweep of the whole range — found the pair present together on 665,685 of 665,685 transactions, across transaction versions 4, 5 and 6, with no case of the float appearing alone. `valueBalance` and `valueBalanceZat` therefore exchange places between `_TX_KNOWN_KEYS` and `_TX_BLACKLIST`.
- **The bundle is validated strictly rather than read permissively**, so the next pool Zcash adds fails loudly instead of being silently dropped. `validate_rpc_fields` does not recurse, so the bundle, each of its actions and its `flags` object are enumerated at their own level. `orchard` and `ironwood` move into the transaction's known keys as *optional* entries — validation works by set difference, so an absent known key never raises — deliberately **without** a transaction-version gate: Zebra emits `orchard` on every transaction including pre-NU5 v1–v4 ones, where it is present but empty — confirmed on 328,134 NU6.3 transactions and on pre-NU5 transactions of all four versions down to block 1 — while zcashd gates it on `nVersion >= ZIP225` (v5) and has no Ironwood field at all, so any version gate would be wrong against one node or the other. The transaction-level `valueBalanceZat` is read as Sapling's own balance and is separate from the identically-named key inside each bundle, which is read per pool; the two share a name but not a meaning, and the transaction-level float `valueBalance` beside them is blacklisted. `flags` also lists `enableCrossAddress` in advance: ZIP-229 defines that third bit and Zebra already carries it in its consensus types (`zebra-chain/src/orchard/shielded_data.rs`), but its RPC `OrchardFlags` struct exposes only `enableSpends` and `enableOutputs`, so no node emits it today — listing it now keeps the alert for a genuinely unexpected fourth flag while removing a break that would otherwise hit every Ironwood transaction at once the moment Zebra adds the serde field.

#### Removed
- **`graphsenselib.utils.pipeline`** and its tests. Nothing has imported the
  multiprocessing `Pipeline` since the account ingester was rewritten, and its
  tests failed on every `spawn` platform (macOS, Windows): the stages carried
  `mp.Queue`/`mp.Event` objects into child processes, which cannot be
  re-pickled. Linux forks, so only local macOS runs saw it. (#161)
- **The `exchange-rates coindesk` provider (`fetch`/`ingest`) and
  `graphsenselib.rates.coindesk`.** It called CoinDesk's old Bitcoin Price
  Index API (`api.coindesk.com/v1/bpi`), which CoinDesk has shut down: the
  hostname no longer resolves, so every run died with a bare
  `NameResolutionError`, and the API had stopped returning recent rates as
  far back as 2022. CoinDesk's surviving data API is the former CryptoCompare
  API (CoinDesk acquired CCData/CryptoCompare in 2024), so use
  `exchange-rates cryptocompare` with a `cryptocompare_api_key` from
  https://developers.coindesk.com/ instead. `scripts/dev-ingest.sh` no longer
  calls it.

## [2.16.3] - 2026-08-28

### Library

#### Security
- **Dependency bumps closing eight open Dependabot alerts.** `gitpython` 3.1.50 → 3.1.59 (six advisories, including arbitrary git-repo creation outside the working tree via an unvalidated `.gitmodules` submodule name), `aiohttp` 3.14.2 → 3.14.3, `cryptography` 48.0.1 → 50.0.0, and `pyo3` 0.23 → 0.29 in the Rust clustering extension (GHSA-36hh-v3qg-5jq4 out-of-bounds read in `nth`/`nth_back` for `PyList`/`PyTuple` iterators, plus two lesser ones). The `pyo3` bump could not be done on its own: `arrow`'s `pyarrow` feature also links the native `python` library, and cargo refuses a graph with two crates claiming the same `links` value, so `arrow` had to move 54.3 → 59 in the same step. That in turn needed three call-site changes — `Python::allow_threads` is now `Python::detach`, the `PyObject` alias is gone, and `ToPyArrow::to_pyarrow` returns a `Bound<'py, PyAny>` rather than an owned `Py`. The remaining open alert, `ecdsa` GHSA-wj6h-64fc-37mp (Minerva timing attack on P-256), has no patched version in any release and cannot be bumped away; `ecdsa` is only the `fast=False` fallback behind coincurve in pubkey validation.

#### Added
- **The Scala/Spark dependency tree is now visible to the dependency graph.** Dependabot has no sbt ecosystem — its JVM support is `maven` and `gradle` only — so `spark/build.sbt` had never produced a dependency-graph entry or a single alert in the repo's history, leaving `spark-sql`/`spark-graphx` 3.5.8, `spark-cassandra-connector` 3.5.1, `scallop`, `scalatest` and the sbt plugins entirely unmonitored. A new `spark_dependency_graph.yml` workflow runs `scalacenter/sbt-dependency-submission` on pushes to `master` that touch the sbt build, submitting the resolved graph through GitHub's Dependency Submission API so alerts fire normally. This buys **alerts only** — Dependabot still cannot update sbt, so remediation stays a manual `spark/build.sbt` edit.

#### Changed
- **Freshly transformed account keyspaces now store real 64-bit tx counts.** The v2.16.2 schema widening (`no_incoming_txs`/`no_outgoing_txs` and their `_zero_value` variants to `bigint`) was inert: the Spark aggregations still saturated at `Int.MaxValue`. The four tx-count aggregations now cast to Long (`TransformHelpers.saturateToLong`), so the next fresh transform stores true counts (TRON USDT's ~3.7e9 incoming txs instead of a capped 2147483647); degrees and relation counts stay 32-bit-saturated, bounded by the address universe rather than by time. The Python delta updater now resolves its `min(value, 2^31-1)` cap from the live schema instead of applying it unconditionally: `prepare_entities_for_ingest` takes a `count_cap`, and `resolve_tx_count_cap` reads `address.no_incoming_txs` out of `system_schema.columns` and passes `None` when it is `bigint`. On a widened keyspace the cap was not merely lossy but destructive — the merge reads the stored total, adds the delta and writes the result back, so a capped write returns a *smaller* number than it read, and TRON USDT's 3.7e9 would collapse to 2147483647 on the first batch that touched it. Keyspaces created before the widening keep their 32-bit columns forever (Cassandra cannot `ALTER int -> bigint`) and still cap, because an over-2^31 write there fails the whole ingest batch; the probe falls back to the cap whenever the column type cannot be established, which is the safe direction. The UTXO path is unaffected: it uses the separate `generic.prepare_entities_for_ingest`, which never capped.
- **Dependency bumps taken from the open Dependabot PRs**: `protobuf` 6.33.6 → 7.36.0 with `grpcio`/`grpcio-tools` 1.81.1 → 1.83.0, plus `pydantic-settings` 2.15.0, `filelock` 3.32.4 and `orjson` 3.12.0. Applied on `develop` rather than merged, since every one of those PRs was based on `master`. `protobuf` 7 is a major bump and the TRON gRPC `_pb2` modules are imported function-locally, so a green suite proves nothing about them — they were imported explicitly and round-tripped against the new runtime instead. The checked-in generated code is left as it is: it loads and serializes correctly under protobuf 7, and `make run-codegen` (the pre-commit codegen hook) only regenerates the OpenAPI client, not the TRON stubs, which come from the separate `generate-tron-grpc-code` target.
- **The Spark image publish workflow's actions are no longer years behind the main image build.** `spark_docker_publish.yml` was still on `docker/login-action` v3.0.0, `docker/metadata-action` v5.0.0 and `docker/build-push-action` v5.0.0 while `docker-build.yml` had already moved to v4.6.0 / v7.3.0; `sigstore/cosign-installer` goes 3.4.0 → 4.1.2. Same pins the grouped Dependabot PR proposed, SHA-verified against their tags.

#### Fixed
- **Exchange-rate fetches can no longer hang an ingest forever.** Every HTTP call in `rates/` was issued without a timeout — the four provider requests (`coingecko`, `coinmarketcap`, `cryptocompare`, `coindesk`, plus the token-rates contract lookup) and the ECB FX download, which `pd.read_csv(FX_URL)` performed through `urllib.request.urlopen` with the socket default of `None`. With no read timeout and no `SO_KEEPALIVE`, a connection that is established and then silently dropped (a NAT/firewall/LB reaping an idle flow) parks in `recv()` with no OS-level timer that will ever wake it. This was worse than a stalled run: `ingest` performs the exchange-rates step *before* it acquires the ingest lock, so a wedged process held nothing, blocked nothing, and was invisible to the lock's own stale-holder alerting — the next cron tick simply started another ingest that ran fine while the corpses accumulated, unnoticed until someone looked at `ps`. All six call sites now pass a shared `HTTP_TIMEOUT` of `(5, 60)` `(connect, read)`, and the ECB zip is fetched with `requests` into a buffer (`rates.utils.read_csv_url`) rather than by pandas. The retrying adapter the providers already mounted is now shared as `rates.utils.rates_session()`; because it retries read timeouts on GET, a transient stall is still retried and only a persistent one fails, in bounded time. Note the read timeout bounds *silence between reads*, not total request duration — which is exactly the failure being fixed, not a new cap on legitimately slow responses.
- **Two remaining reader paths no longer misread wrapped 32-bit tx counts.** `get_addresses_light` (the delta updater's change-detection read) fed raw counts into its "did anything change" comparison, and the top-untagged job summed raw `no_incoming_txs + no_outgoing_txs` for its ranking and `min_txs` filter — a wrapped negative (TRON USDT: −591M for ~3.7e9 real txs) made the busiest address look nearly idle in both. Both now saturate first (`saturate_int32_count` on the read path, a `when(col < 0, Int.MaxValue)` column expression Spark-side), matching the REST read path's existing normalization; true bigint values from rebuilt keyspaces pass through unchanged.
- **Dependabot stopped proposing dependency updates it had already been asked for.** Version updates for the `uv` ecosystem hit the default `open-pull-requests-limit` of 5 and stalled, so nothing was bumped while advisories accumulated; and three manifests were not configured at all — `clients/python` and `tests/regressions` (each its own uv project with its own lockfile) and `rust/gs_clustering` (cargo), which is why the `pyo3` alerts never produced a pull request. `.github/dependabot.yml` now covers all three, groups uv minor+patch bumps into one weekly PR per project so the PR slots stay free, and groups `pyo3` with `arrow` for cargo, since the two only resolve when they move together. `spark/` gained coverage too: `directory: "/"` picks up the two root Dockerfiles but not subdirectories, so `spark/Dockerfile` (`eclipse-temurin:11-jdk`) had none — it now has its own `docker` entry, carrying the same Java-11 major/minor `ignore` as the runtime image's `java11` stage. Note that closing a Dependabot PR unmerged tells Dependabot not to re-propose that release — a manual bump of the same dependency is the way to clear the alert.
- **A Redis ingest lock left behind by a killed process no longer blocks ingest silently.** Two independent gaps let an eth ingest fall 32h behind without a single notification. (1) The Redis lock was released only in a `finally`, so a holder that died hard (OOM kill during auto-compaction, SIGKILL, reboot) never released it, and the key — an opaque uuid — survived until someone deleted it by hand, naming neither who held it nor since when. The lock value now identifies its holder as `{host, pid, acquired_at, nonce}`, readable with `redis-cli GET <key>` (host and pid are for the human reading the alert — in a container they are a discarded container id and pid 1, and nothing decides anything from them; the nonce keeps the value unique, since `release()` is a compare-and-delete against it), and the holder stamps a heartbeat in a sibling `<key>:heartbeat` while it works. A contender that finds a holder which has gone quiet for more than 15 minutes sends a Slack notification to the `exceptions` topic naming the host, the pid, how long it has been silent and the `redis-cli DEL` needed to break the lock — rate-limited to one report per lock per hour via a `SET NX EX` marker. Because the heartbeat measures *silence* rather than runtime, a legitimately hour-long job keeps stamping and is never reported. Nothing ever takes the lock away from its owner: there is deliberately **no TTL** (a lease must be renewed, and any renewal stall — Redis unreachable, the process stopped or thrashing, a long GIL-holding call — expires the lock while the holder is still writing, putting two ingest processes on one delta table), and no automatic reclaim (proving a pid is dead only works on the same host and in the same pid namespace, and gets it *wrong* elsewhere). A stalled heartbeat can therefore only cause a false alarm, never a released lock. (2) `ingest from-node` exited with code 911 on lock contention *before* reaching its post-ingest staleness check — and 911 is deliberately whitelisted in the Slack exception context, since contention normally just means the previous run is still going. A stuck lock therefore produced one log line per cron run and nothing else. The staleness check now runs on the contention path too (exit code 911 unchanged), so a lock that stays stuck past the configured `raw_ingest_staleness_threshold` raises the same alert as any other stalled ingest.

### Web API + Python client

#### Changed
- **The `graphsense-python` client now requires Python 3.10+** (was 3.9+). Python 3.9 has been end-of-life since October 2025, and supporting it forked the client's lockfile: uv had to keep a second, older resolution pinned under `python_full_version < '3.10'`, which is where the open `urllib3` (GHSA-qccp-gfcp-xxvc, GHSA-mf9v-mfxr-j63j), `requests` (GHSA-gc5v-m9x4-r6x2) and `pytest` (GHSA-6w46-j5rx-g56g) advisories lived — unfixable without dropping 3.9, since the patched releases all require 3.10. With the floor raised the fork collapses to a single resolution on `urllib3` 2.7.0, `requests` 2.34.2 and `pytest` 9.1.1. The library itself has required `>=3.10` all along. Needs a `WEBAPISEM` bump before release.

## [2.16.2] - 2026-08-24

### Library

#### Changed
- **Account (eth/trx) transformed-schema tx counts widened from `int` to `bigint`** (`address.no_incoming_txs`, `no_outgoing_txs` and their `_zero_value` variants). Transaction counts are unbounded in time and have outgrown 32 bits — the TRON USDT contract sits at 3.7e9 incoming txs, stored as a wrapped negative. Cassandra cannot `ALTER` an `int` column to `bigint`, so there is no migration: existing keyspaces keep 32-bit columns until they are rebuilt, and the writers still cap at `Int.MaxValue` so they stay compatible with both widths. Degrees and relation counts stay `int` — both are bounded by the address universe rather than by time.

### Web API + Python client (webapi-2.15.3)

#### Fixed
- **`/links` no longer times out on nodes whose tx count is 32-bit-wrapped.** The endpoint scans the smaller side of the pair, chosen by comparing the raw `no_outgoing_txs` and `no_incoming_txs` columns — but a count past 2**31 written by an older Spark jar is stored *negative*, so a wrapped node looked smaller than every counterparty and the scan walked its multi-billion-row history instead. The TRON USDT contract is such a node, and the same wrapped value also disabled the sparse-direction race. Both comparisons now saturate first, turning affected requests from a timeout into a sub-second response.
- **`list_cluster_neighbors` / `list_entity_neighbors` no longer crash with `relations_only=true` when tag obfuscation is active.** With `relations_only=true` a neighbor is returned as a bare cluster id rather than an expanded cluster object; the obfuscation plugin assumed the expanded shape and raised `AttributeError: 'int' object has no attribute 'best_address_tag'`, aborting the (bulk) response mid-stream. Id-only and absent neighbor references are now skipped — they carry no tags or actors to obfuscate.

## [2.16.1] - 2026-08-24

### Library

#### Fixed
- **Delta-lake compaction no longer inherits the ingest's memory floor.** Auto-compaction runs in the process that just ingested, and neither allocator returns pages unprompted (Arrow's mimalloc pool has no wall-clock purge; the Rust extensions use glibc malloc), so both phases stack their high-water marks. Under a hard memory cap the kernel kills on peak RSS across the process lifetime, not the live set — enough to OOM a 30 GiB container mid-`OPTIMIZE`. Unused heap is now released before compaction and after each table.

### Web API + Python client (webapi-2.15.2)

#### Changed
- **/links slow tail fixed: pathological requests drop from a median 26.5s to 2.3s (worst cases from 100s+ gateway kills to seconds), the overall median from 6.9s to 1.3s, with ~48x fewer Cassandra queries and results and page tokens byte-identical; no band regresses.** The endpoint intersects two addresses' tx histories with no edge→tx index; the async read path now (a) grows the candidate batch adaptively up to `links_adaptive_fetch_size_cap`, (b) scans consecutive empty block buckets concurrently (`txs_secondary_group_scan_window`), (c) probes the larger side only in the direction and asset a link can actually have, (d) fetches large probe rounds as single-partition `transaction_id IN (...)` batches (`links_probe_in_batch_size`, activating above `links_probe_in_min_statements`), (e) races the opposite scan direction for sparse edges after a 1s hedge, but only when the scanned side's tx count exceeds a size bound (`links_sparse_direction_race_enabled`, `links_direction_race_min_candidates` — fixes ascending scans whose links sit at the end of a huge history without spawning second scans for small requests on slow cluster days), and (f) pipelines candidate fetching with probing on slimmed candidate columns. Every optimization is default-on with its own config kill switch; rejected tunings from the ablation are documented in the config field descriptions. Verified on 105 production-sampled requests (0 result or page-token diffs) plus new edge-case regression tests.
- **`/addresses/{address}/neighbors` is faster, especially with actor/label info included.** Neighbor lookups now fetch actors, labels and address data in a few grouped database calls per page instead of one round trip per neighbor, with results unchanged.
- **`/entities/{entity}/addresses` (and its `/clusters/{cluster}/addresses` alias) is faster.** Actor lookups, member address rows and UTXO first/last-tx summaries are now fetched in a few grouped database calls per page instead of one round trip per address, with results unchanged.
- **`/addresses/{address}/txs` and `/entities/{entity}/txs` are faster for UTXO networks.** Listed transactions are now resolved with a slim grouped-`IN` read of just the fields the page needs (hash, height, timestamp, coinbase) instead of one full-row point read per transaction; unchanged when `strict_data_validation` is enabled, since that path still needs the full inputs/outputs.
- **`/search`'s tag-label matching can now be served from a `label_search` materialized view** of distinct `(label, acl_group)` pairs instead of trigram-scoring every tag row, cutting common-word queries from several seconds to well under one on large TagStores, with byte-identical results. Opt in per deployment with `use_label_search_view: true` after running `graphsense-cli tagstore init` to create the view (default off, since the view doesn't exist until then).
- **`/entities/{entity}/neighbors` is faster, most visibly on slow pages.** The page's cluster rows, root addresses and tag data are each fetched in a few grouped calls instead of one chain per neighbor, and the Cassandra reads no longer share a concurrency limit that exists to protect the TagStore connection pool — that limit still governs every path that actually opens pooled connections, and the tag work for a page now uses a single shared connection, so pool pressure is lower than before. Results unchanged.
- **`/addresses/{address}` is faster.** Tag, rate and address lookups that used to run one after another now overlap, and the first/last transaction is read with only the columns the response needs.
- **`/txs/{tx_hash}/flows` and `/txs/{tx_hash}/conversions` are faster.** The transaction is fetched once and reused instead of being re-read per sub-query, and the log and trace scans run together.

#### Fixed
- **Paging with a token that points before an address's first transaction no longer returns HTTP 500.** On account-model networks the transaction scan widens its block-group window after a sparse round; a page token whose group fell outside the address's own range collapsed that window to nothing and the scan raised an error instead of simply finding no more results. Such tokens occur in normal client traffic — for instance one minted against an older data generation — and production answers them with 200. Introduced with the scan-window widening in this release window, so no released version is affected.

## [2.16.0] - 2026-08-21

### Library

#### Added
- **The Scala Spark transformation pipeline now lives in this repository, under `spark/`.** It was the standalone `graphsense-spark` repo; the two have to stay in lockstep to be correct — the Spark pipeline is the ground truth for every derived table, and a delta-updater change Spark cannot reproduce is a divergence that only surfaces at the next full re-run. The move was a subtree merge, so the original commit SHAs still resolve. `spark/` keeps its own toolchain (sbt, scalafmt/scalafix, `spark/CHANGELOG.md`) and its own release track, `spark-vYY.MM.P` — see VERSIONING.md. CI runs the Scala suite on changes to `spark/**` *and* to `src/graphsenselib/deltaupdate/**` or the transformed schema, which is the drift catcher the split repos could not have.
- **The `ghcr.io/graphsense/graphsense-spark` image is published from this repo again**, on `spark-v*` tags. Its workflow did not come across in the move and the first monorepo Spark release shipped without one. The image keeps its own package name rather than following the repository (which would collide with the library image), and the `spark-` prefix is stripped so published tags stay `vYY.MM.P` as before.
- **`full_transform_args.release_tag_prefix`** selects which release track a jar version resolves within. The defaults now point at this repo's `spark-v*` track (`repo: graphsense/graphsense-lib`, `release_tag_prefix: "spark-"`), so an unpinned setup resolves the newest jar built from `spark/`. Jars for `v26.08.0` and earlier were published by the standalone `graphsense-spark` repo, which is archived rather than deleted so those assets keep resolving — pin one by setting `repo` back to `graphsense/graphsense-spark` with an empty prefix. GitHub's "latest release" endpoint is repo-wide, so in a repo publishing several tracks an unprefixed lookup can return a Python-only release that carries no jar. Jar downloads also fall back to the GitHub API when a release's asset is not named after its tag, turning a bare 404 into either a working URL or an error naming the assets that are actually present.

#### Fixed
- **The API no longer reports negative transaction counts or degrees.** These columns are Cassandra `int` (32-bit), and the Spark full transform cast the true count — a Long — with a plain cast, which truncates two's complement rather than saturating: the TRON USDT contract's 3,703,869,446 incoming txs were stored as `-591,097,850` and served verbatim. The Spark side now caps at `Int.MaxValue` (`spark/`, released separately), matching what the delta updater already did (`min(value, 2147483647)`), and reads normalize the same way so keyspaces written by older jars stop emitting negatives without needing a re-transform. Both paths under-report; widening the columns to `bigint` is tracked in #133.

#### Changed
- **Dependency bumps: `pyarrow` 25.0.0 → 25.0.1, `bitarray` 3.9.1 → 3.10.1.** Both are Dependabot bumps; `bitarray` 3.10 rewrites `util.ba2int()` / `util.int2ba()`, which the UTXO address codec leans on, so the full suite was run against the pair together rather than each in isolation.
- **The pinned `uv` helper image in the `Dockerfile` moves to 0.12.5 and the `java11` stage picks up the current Temurin 11 JRE digest.** Only the digest moves — the stage stays on Java 11 on purpose (prod Spark executors are capped there by Cassandra 4.x on the shared hosts, and a Java-17+ driver breaks Kryo task-result deserialization).
- **Dependabot no longer proposes `python` or `eclipse-temurin` major/minor bumps for the Docker images.** The grouped weekly docker PR kept offering `python` 3.13 → 3.14, which cannot build (`requires-python = ">=3.10, <3.14"`, no `psycopg2-binary`/`pyspark` wheels for 3.14, and a hardcoded `/usr/local/lib/python3.13` prune path in the runtime stage), and `eclipse-temurin` 11 → 22, which would defeat the whole point of the `java11` stage. Both are now `ignore`d for major/minor in `.github/dependabot.yml`, with the reasoning inline; digest and patch updates still flow. Raising either is a deliberate change that has to move `pyproject.toml` and the Dockerfile paths along with it.

## [2.15.4] - 2026-08-19

### Web API + Python client (webapi-2.15.1)

#### Changed
- **Bulk requests are now bounded in size, and their fan-out is bounded independently of what the caller asks for ([GHSA-372j-2wgf-23ch](https://github.com/graphsense/graphsense-lib/security/advisories/GHSA-372j-2wgf-23ch), CWE-770, CVSS 7.5; reported by EQSTLab).** `POST /{currency}/bulk.{json,csv}/{operation}` took its request body as an unvalidated `Dict[str, Any]` and built one coroutine per item of every list in it, with no upper bound on list length; `asyncio.as_completed` then scheduled the whole batch at once. The `asyncio.Semaphore` already in place bounds how many backend calls run *concurrently* — it never bounded how many coroutines were *created*, so the cost of serving a bulk request grew without limit while the cost of sending one stayed flat. Three changes:
  - **Key lists are capped at `max_bulk_items` (default 10,000).** A longer list is rejected with a 400 naming the offending key rather than silently truncated. This is the same bounding pass that `pagesize`, `num_pages` and `depth` got in webapi-2.15.0 — list length was the one input it missed. **Breaking for clients sending more than 10,000 items in one bulk call**; operators who need more can raise `max_bulk_items` in `config.yaml`, and the Python client now splits long lists automatically (below).
  - **Request bodies are capped at `max_request_body_bytes` (default 8 MiB)** by a new `RequestBodySizeLimitMiddleware`, which answers 413 before the body is parsed. The item cap alone cannot bound the memory a request costs: FastAPI reads and `json.loads`-es the entire body *before* the route handler runs, and a multi-megabyte list of integers costs an order of magnitude more as parsed Python objects than as wire bytes. Bodies declaring an oversized `Content-Length` are refused without invoking the application at all; chunked bodies are counted as they stream. `0` disables the check for deployments that would rather cap this at the proxy.
  - **Task creation is bounded, not just task execution.** `asyncio.as_completed` is replaced by `bounded_as_completed`, which creates coroutines lazily and keeps at most 4x the configured backend concurrency (minimum 64) alive at a time, cancelling what is still pending if the consumer stops early. A bulk request's memory now scales with the configured concurrency instead of with the caller-supplied list length.
- **Bulk CSV responses start streaming again after the header-inference window.** `to_csv_generator` awaited the first ~100 rows to infer its header and then collected *every* remaining operation into a list before writing anything, so on a large request the whole result set was buffered before the first byte went out. It now consumes the same iterator lazily for the remainder. Fewer than 100 rows, header inference and column ordering are unchanged.
- **`GraphSense.bulk()` splits long key lists across several requests** (`chunk_size`, default 5,000) and merges the responses, so callers are unaffected by the new server-side item cap. JSON row lists are concatenated; CSV chunks are re-keyed onto the union of their headers, because each response carries its own server-inferred column set and two chunks of one query can legitimately disagree. `chunk_size=0` restores the previous single-request behaviour.

### Repository

#### Added
- **`SECURITY.md`** — private reporting via GitHub Security Advisories or `contact@iknaio.com`, response-time targets, supported versions, and an explicit scope statement covering the parts that are trusted by design (gateway-enforced authentication, database credentials, configuration and plugins as code).


## [2.15.3] - 2026-08-19

### Library

#### Fixed
- **`tagpack-tool ... --use-gs-lib-config-env <env>` crashed with `AttributeError: 'dict' object has no attribute 'cassandra_nodes'`.** 2.15.2 routed that flag through the config module (so `${VAR}` placeholders and file overrides are honoured) instead of a raw `yaml.safe_load`, but `AppConfig.load_partial()` — the bootstrap used for the `tagpack-tool`, `tagstore`, `web`, `convert` and `mcp` commands — assigned every section with a plain `setattr`, which bypasses pydantic validation. `config.environments` therefore held raw dicts, `is_loaded()` was already true so the strict `load()` never ran, and `get_environment()` handed back a dict whose `.cassandra_nodes` access blew up. For a `tagpack-tool sync` this surfaced at the very end of the run, after the repo sync had already taken the better part of an hour. `load_partial` now validates each value against its declared field type before assigning, so the partial path produces the same `Environment` / `KeyspaceConfig` models as the strict path; a section that fails to validate is still tolerated (it keeps its default and is reported), but is now also logged as a warning naming the field and the error instead of being stored raw and failing far away from the cause.

## [2.15.2] - 2026-08-18

### Library

#### Added
- **`examples/gs-files/gs_file_roundtrip.py` documents the `.gs` save-file API end to end.** A runnable script that builds a pathfinder spec, checks it with `verify_structural`, lays it out with the standard `apply_hierarchical_layout`, encodes it via `builder_from_spec`, and decodes it back through `decode_gs` / `structure` / `summarize` with a byte-identical round-trip assertion. The graph is real on-chain BTC data, because a `.gs` file is a set of *references* the pathfinder UI resolves against the backend — invented ids produce a file that opens with unconnected nodes, which the inline comments call out along with the tx-must-be-in-both-`txs`-and-`tx_ids` join rule. A PEP 723 header pins the library version, so `uv run --script examples/gs-files/gs_file_roundtrip.py` works from a bare copy of the file with no checkout; the docstring records the per-API minimum versions (`.gs` codec 2.13.0, current layout 2.13.5, warning-clean `verify_structural` 2.15.2) and the example itself runs unmodified on 2.15.1.

- **The cross-chain pubkey dataset now also derives the uncompressed-key address forms for ZEC and BCH.** `utils/pubkey_to_address` emitted only the compressed-key form for Zcash `t1` and Bitcoin-Cash CashAddr (the uncompressed ZEC variant was commented out), while legacy P2PK outputs — which ingest derives network-aware, hashing the key exactly as it appears in the script — overwhelmingly carry *uncompressed* keys. Such an ingested address could therefore never join back to its pubkey on those two chains. `t1_p2pkh_uncomp` and `p2pkh_cashaddr_uncomp` are now derived too, mirroring what the BTC side already did. Affects newly built `pubkey_by_address` data; existing datasets need a rebuild to gain the extra forms. A DOGE P2PK version byte was added alongside for consistency between the two ingest code paths (DOGE is not ingested at the moment), and a new `tests/ingest/test_pubkey_address_version_parity.py` pins the three separate version-byte tables (`rpc_utxo._PUBKEY_ADDRESS_VERSION`, `utxo._NETWORK_SCRIPT_PARAMS`, `pubkey_to_address.MAINNET_ADDRESS_SPECS`) against each other so they cannot drift apart silently.

- **The Docker image now ships a secondary Java 11 runtime at `/opt/java11`** (Temurin 11 JRE, ~136 MB) next to the default Java 17. Spark jobs submitted from the container against a standalone cluster whose executors run Java 11 need a Java-11 driver: with `spark.serializer=KryoSerializer` (the full-transform profiles), Kryo serializes JDK-internal field layouts that differ between major Java versions, so a Java-17 driver fails to deserialize task results from Java-11 executors (`java.io.EOFException` in `TaskResultGetter`). Opt in per run with `JAVA_HOME=/opt/java11`; nothing else changes — the image default remains Java 17, and Temurin bundles its own CA truststore so no cert mounts are needed. Previously this required bind-mounting a JDK and cacerts from the host.

#### Changed
- **Pulling a new Docker image after a code-only release now downloads a few MB instead of ~500 MB.** The runtime stage installs the locked third-party dependency tree (an `uv export` of `uv.lock`, computed in the builder stage) as its own layer, and the two locally-built wheels go in afterwards with `--no-deps` — so the big site-packages layer's digest only changes when the lockfile changes, not on every release. The `uv` helper image and the Temurin 11 base are pinned (version tag / digest) in named build stages: their moving tags invalidated every subsequent layer, re-shipping unchanged apt/Java/dependency layers to prod even for no-op rebuilds, and `FROM` lines are what Dependabot can bump (it ignores images referenced from `COPY --from`). Ownership `chown`s were folded into the layers that create the files, since a standalone `chown -R` duplicates everything it touches into a fresh layer. Dependabot now also watches the `docker` and `github-actions` ecosystems, so those pins and the SHA-pinned workflow actions get weekly grouped bump PRs.
- **The Docker image's third-party dependencies are now exactly the versions in `uv.lock`.** Previously the image resolved `graphsense-lib[all,transformation]` against PyPI at build time, so it shipped whatever latest versions happened to satisfy the ranges — a set nothing had ever tested together (an image built on 2026-07-14, for instance, ran `protobuf` 7.35.1 while CI and the lockfile were on 6.33.6). The image now matches the tested environment, and dependency updates reach it through the usual `uv lock` / Dependabot flow. `gunicorn` in particular is lockfile-pinned via the `web` extra instead of installed floating. Two build-time guards protect the `--no-deps` install of the local wheels: `uv pip check` for base requirements, plus an import assert for the optional CLI groups (`tagpack`, `web`, `transformation`, `mcp`), which `cli/main.py` imports under `try/except ImportError` and would otherwise drop silently if an extra's dependency went missing.
- **The baked Spark-executor environment (`/opt/graphsense/spark-env.tar.gz`) now carries the same locked versions as the driver.** It is built by its own `uv pip install --target` of the crypto stack the Python UDFs need, which until now resolved freely against PyPI on build day — so the executors could run different versions than the driver process submitting the job. In the last image built that way the executors got `eth-utils`/`eth-typing` 6.0.0 against the driver's locked 5.3.1/5.2.1, a major-version skew across the UDF boundary, plus smaller skews in `annotated-types`, `bitarray`, `ckzg`, `regex` and `typing-extensions`. That install is now constrained to the `uv.lock` resolution, and a build-time assert compares every package in the archive against the image's installed version and fails on any divergence.

#### Removed
- **The unused Elm admin UI and the tagstore REST interface were removed.** The `tagpack/admin-ui/` Elm-Land frontend and the `src/graphsenselib/tagstore/web/` FastAPI app (base + admin routers plus the bundled single-page-application statics) never saw production use and are deleted, along with their `serve-tagstore`/`package-ui` Makefile targets. The tagstore CLI, database, config and algorithms modules are unaffected; tag data is served through the main REST API in `src/graphsenselib/web/`.

#### Fixed
- **The `graphsenselib.pathfinder` verifiers no longer break on the documented string shorthand.** `builder_from_spec` documents (and `apply_hierarchical_layout` honours) a bare-id form for `addresses` / `txs` — `"txs": ["e67a0550…"]` instead of `[{"id": "e67a0550…"}]` — but both verifiers assumed every entry was a dict. `verify_structural` guarded with `"id" in item`, which on a `str` is a *substring* test rather than a key test, so shorthand entries silently vanished from the id sets: every edge then looked like it referenced txs/addresses "not in `txs`/`addresses`", while genuine orphan-tx and duplicate-id problems went undetected. `verify_against_backend` was worse — a shorthand entry reached `_network_of` as a `str` and raised `AttributeError: 'str' object has no attribute 'get'`, crashing the verify of a spec the encoder accepts. Both now normalize entries up front. The MCP `build_pathfinder_file` path was never affected (it always builds dicts from its pydantic models).

- **Delta-updater `--parallel-workers` no longer masks worker database errors as `TypeError: cannot pickle '_thread.RLock' object`.** When a query in a `ParallelDbPool` worker process failed terminally (retries exhausted), the driver exception — e.g. `NoHostAvailable`, whose `errors` dict is keyed by `cassandra.pool.Host` objects, each holding an `RLock` — could not be pickled back to the parent, so the executor replaced it with the opaque pickling `TypeError` and the real failure was lost. Worker tasks now run through a guard that re-raises pickle-safe exceptions unchanged and converts unpicklable ones into a `ParallelWorkerError` carrying the original exception's formatted traceback.
- **Cassandra username/password auth is now configurable on every code path.** Three gaps would have surfaced when switching a cluster to user/password auth. (1) `tagpack`'s `--use-gs-lib-config-env` read `~/.graphsense.yaml` with a raw `yaml.safe_load`, bypassing the config module: `${VAR}` placeholders were **not** resolved, so a password supplied via environment variable reached Cassandra as the literal string `"${VAR}"`, and `GRAPHSENSE_CONFIG_YAML` / `.graphsense.yaml` file overrides were ignored. It now goes through `get_config()` like every other path. (2) `DbFactory.from_config(readonly=True)` replaced the credentials with `readonly_username`/`readonly_password` unconditionally, so an environment that configures only `username`/`password` would have connected anonymously; the read-write pair is now the fallback, taken atomically so a readonly user is never sent with the read-write password. Shared as `Environment.get_cassandra_credentials()`. (3) `tagpack`'s `GraphSense` client passed `cassandra_nodes` straight to the driver with no port handling, so the `host:port` entries accepted everywhere else silently resolved to a bad host and the port was never applied.
- **`cassandra_nodes` `host:port` parsing is shared rather than reimplemented four times.** `utils/cassandra.split_nodes_and_port` (dependency-free, so both the ingest hot path and the Spark session builder can use it) replaces the copies in `db/cassandra.py`, `tagpack/graphsense.py`, `transformation/spark.py` and `transformation/cli.py`. All callers now warn on conflicting ports instead of silently dropping them, and the bulk-transform pre-flight keyspace check uses every configured node as a contact point instead of only the first.
- **Listing address/entity transactions by `min_date` no longer includes transactions timestamped before `min_date` (issue #52).** `get_min_max_height` translated the date window into an inclusive block-height range but set the lower bound to `before_block` — the last block with timestamp ≤ `min_date` — so a whole block of transactions dated *before* `min_date` leaked into the result (the last row of a `desc` page fell before the requested start). The lower bound is now the first block with timestamp ≥ `min_date` (`before_block` only when it sits exactly on the boundary, otherwise `after_block`), with `min_date` past the chain tip yielding an empty range. The `max_date` bound is unchanged (still inclusive via `before_block`).
- **Sporadic `CRC mismatch on header …` failures are gone: both Cassandra connections (synchronous and asynchronous/REST-serving) now pin native protocol v4.** The error is a client-side segment-framing bug in the Python driver (upstream, unresolved: [CASSANDRA-19971](https://issues.apache.org/jira/browse/CASSANDRA-19971) / PYTHON-1337) triggered under load — not data corruption on the node. Checksummed segment framing exists *only* on protocol v5, which the driver negotiated by default, so pinning v4 removes the failure at the source; v4 still compresses (lz4 at the frame level). Nothing needs v5 — the one v5-ism relied on, statement-level keyspace, is handled version-independently in `CassandraDb.execute` (2.15.0). The earlier 2.15.0 attempt to retry on `CrcException` never fired: that exception is raised on the driver's reactor thread and never reaches the caller — the driver defuncts the connection and callers see a `ConnectionShutdown` carrying the CRC text (failing every in-flight request at once). `TRANSIENT_DB_ERRORS` now lists `ConnectionShutdown` instead, so genuine defuncts (heartbeat loss, node restart) are ridden out by `_execute_with_backoff` too.

#### Security
- **Dependency bumps closing two advisories.** `pydantic-settings` to 2.14.2 (GHSA-4xgf-cpjx-pc3j) and the `ecdsa` floor from `>=0.13` to `>=0.19.2` (CVE-2026-33936); `mcp` moved to 1.28.1 in the same pass. The `ecdsa` floor only became raisable once `chainside-btcpy` and its `ecdsa==0.13` pin were dropped in 2.15.0; `ecdsa` is the `fast=False` fallback behind coincurve in pubkey validation.

### Web API + Python client

#### Added
- **`examples/gs-files/gs_file_roundtrip_client.py` is the client-side counterpart of the new graphsense-lib `.gs` example.** Same real BTC graph, same encode/layout/decode flow through the vendored `graphsense.gs_files`, and byte-identical output — verified against `graphsense-python` 2.15.0. It has no spec-checking step, since `graphsenselib.pathfinder` (`verify_structural` / `verify_against_backend`) is not vendored into the client. A PEP 723 header pins the client, so `uv run --script` runs it without a checkout.

#### Changed
- **The README now documents that the REST YAML config takes precedence over the `GS_CASSANDRA_ASYNC_*` / `GSREST_*` environment variables.** The variables are a per-key *fallback*, not an override — the reverse of the usual convention, and the reverse of how the CLI config (`.graphsense.yaml`, `GRAPHSENSE_*`) resolves the same conflict. Setting `GS_CASSANDRA_ASYNC_PASSWORD` therefore has no effect on a deployment whose config file already pins `database.password`; referencing `${CASSANDRA_PASSWORD}` from the file is the way to keep a secret in the environment. Docs only; no behavior change.
- **The neighbor endpoints now document which response fields are edge-scoped vs. the neighbor's own lifetime attributes (issue #58).** On `GET /{network}/{addresses,entities,clusters}/{id}/neighbors`, `value` and `no_txs` describe the edge between the queried node and the neighbor, while the embedded address/entity object carries the neighbor's own lifetime data (its `first_tx`/`last_tx`, balance, degrees, …) — a distinction that previously had to be inferred. The OpenAPI schema now carries descriptions on those fields and on `Address`/`Entity` `first_tx`/`last_tx` (first/last transaction over the whole history, independent of any neighbor/direction/date filter), and the neighbor endpoint descriptions spell out the edge-vs-lifetime split. Descriptions only; no wire-format change.

#### Fixed
- **Entity ids outside the representable range are treated as absent instead of returning a 500.** Public entity ids exist only in `[0, 2**31)` (legacy, int32-bound in Cassandra and in the tagstore's `int4` mapping columns) or `[2**33, 2**33 + 2**31)` (the fresh-cluster offset plus an int32-bound raw id). Ids in the gap or beyond reached the databases unchecked and blew up on the bind: an asyncpg `DataError` on `/clusters/{id}/tags`, a cassandra `struct.error` on `/entities/{id}` and its subresources. A new `is_representable_entity_id` guard at the data layer makes every route reproduce its existing absent-id behaviour (404 where an absent id 404s, an empty result where an absent id is empty), without issuing a query.
- **Bulk `get_rates` no longer truncates its response mid-stream.** The service returned internal pydantic `Rate` models nested inside a plain dict; `flatten(format="json")` passes dicts through untouched, so `json.dumps` raised `TypeError: Object of type Rate is not JSON serializable` *after* the 200 header had been sent — `bulk.json`/`get_rates` clients received a truncated body. The models are now dumped at the service boundary.
- **Date-filtered queries on a network whose chain does not start at block 0 no longer 500 (TRX).** The binary search in `get_block_by_date` assumed every height in `[0, no_blocks - 1]` has a row in the raw block table, but TRX ingest starts at block 1. A `min_date`/`max_date` below the first stored block's timestamp made the search probe height 0, `get_block_timestamp` returned `None`, and the comparison raised an unhandled `TypeError`. The search's lower bound is now clamped to the first stored block. (While there, an `alru_cache` on the search was dropped: its key included the per-call `get_timestamp` closure, so every lookup missed and the cache only accumulated dead entries — block timestamps are already cached in the db layer.)
- **The links-timeout error on ETH/TRX now names the addresses in their canonical form** instead of printing the raw byte representation.
- **`openapi.json` no longer publishes a `CurrencyStats` example that violates its own schema.** The examples on the web models are hand-maintained dicts and nothing checked them against the models they illustrate, so a field rename left one behind: `CURRENCY_STATS_EXAMPLE` still carried `schema_type`, renamed to `network_type` on the model, making both the `CurrencyStats` and the `Stats` example invalid against the schema shipped beside them. Two examples were also incomplete in ways clients noticed: `AddressTag` omitted `tag_type` and `Stats` omitted `request_timestamp`. All three are fixed, and a new `tests/web/test_openapi_examples.py` validates every model example against its model, rejects keys the model does not declare, and pins per-model field coverage to a shrink-only baseline so the next rename cannot pass silently. Examples/docs only; no wire-format change.

## [2.15.1] - 2026-07-29

### Library

#### Fixed
- **ZEC ingest no longer aborts on NU6.3 ("Ironwood") v6 transactions.** Zcash activated NU6.3 on mainnet at block 3,428,143 (2026-07-28), adding a new shielded pool and a v6 transaction format; Zebra 6.0.0 serializes its bundle as a per-transaction `ironwood` object (the same shape as `orchard`). The JSON-RPC exporter's strict field validation — which deliberately raises on unrecognized node fields rather than silently dropping data — did not know the key and failed every block from activation onward with `Unknown fields in transaction response: ironwood`. `ironwood` is now blacklisted alongside `orchard`: like Orchard's, its value balance lives *inside* the bundle object, not in the transaction-level `valueBalance` (which stays Sapling-only), so no field the parser reads has moved. Note the pre-existing consequence, unchanged by this fix and shared with Orchard since NU5: transparent↔Ironwood flows are not recorded as shielded inputs/outputs — only Sprout `vjoinsplit` and Sapling `valueBalance` are. Block-level NU6.3 additions need no change; the Ironwood pool appears only inside the already-ignored `trees` and `valuePools`.

## [2.15.0] - 2026-07-14

### Library

#### Added
- **Fresh UTXO clustering: a PySpark one-off bootstrap plus incremental clustering in the delta updater.** `transformation cluster` clusters a whole chain in one run (streaming into an in-process Rust union-find) and writes the new `fresh_*` tables. The delta updater then keeps them current per batch. Cluster ids are canonical `min(address_id)`, and only multi-member clusters are stored (a missing address is its own singleton). Coinjoin co-spends are excluded, matching the legacy Scala transform. Cluster statistics are updated with every batch (`recompute-cluster-stats` remains as an optional backstop), and the fresh writes commit together with the rest of the delta batch, so a crash replay cannot double-count them. **Deployments already running fresh clustering from pre-release builds must run the stats recompute once at upgrade.**
- **Fresh clusters are served through self-describing entity ids.** Entity ids at or above 2^33 route to the fresh tables, ids below to the legacy `cluster` table. The shift is a REST-boundary translation only, so no data migration is needed. Activation is a per-keyspace marker written by the one-off bootstrap as its final step and requires no REST configuration change or restart. Once the marker is present, address responses carry a `fresh_cluster_id`. Singletons are synthesized on read, while degrees and cluster relations are still served via the legacy cluster.
- **`GRAPHSENSE_TAGSTORE_FRESH_CLUSTERS` flips the tagpack cluster-mapping feeder to the parallel `*_v2` relations**, reading membership from the fresh tables. Cluster-tag reads route on the public id, so inherited cluster tags resolve via the fresh id once active. The first v2 fill needs a full `--rerun-cluster-mapping-with-env`.
- **`deltaupdate --parallel-workers` now also covers the UTXO updater (v2).** Batch reads and writes fan out to the worker pool, and it composes with in-loop fresh clustering and the WAL. `TX` application mode stays single-process.
- **New `transformation top-untagged-addresses` CLI command (ALPHA) ranks the most active addresses that carry no tag yet.** A PySpark job reads the transformed `address` table, ranks by `--sort-by txs|value|fiat|degree` (`--fiat-currency USD|EUR`), removes every address the tagstore already knows, and writes the top `--limit` rows to CSV or Parquet (`--out-path`, `--format`). A local path becomes a single driver-written file, an `s3://` path a Spark-written directory of part files. Every row carries all four activity metrics. On UTXO networks it also carries a `cluster_tagged` flag, set when the address itself is untagged but its cluster has a tag (null on account-model networks). To stay off the full ~1e9-row address table, the job ranks a candidate pool of `--limit × --candidate-multiplier` (default 50) before tag-filtering, warning when tagged addresses exhaust the pool. The tagstore is probed with chunked indexed lookups rather than scanned (psycopg2 via `--tagstore-db-url`, default `GS_TAGSTORE_DB_URL`, plus `--tagstore-schema`), and each run logs the candidate pool's tag coverage.
- **New `convert scan-for-addresses` CLI command scans text/SQL files (and compressed containers) for cryptocurrency addresses.** Extraction is deliberately permissive. The real filter is checksum validation (reusing `utils/address.py:validate_address`), which drops the many address-shaped false positives in DB dumps (hashes, session ids, base64 blobs). Validates BTC (legacy/bech32), LTC (legacy/bech32), ETH (EIP-55), TRX, ZEC (transparent) and XRP, and reports XMR as candidates only. Compressed inputs (gzip/zlib/bz2/xz/zip/tar, recursively, plus GraphSense `.gs` files) are unwrapped transparently, with `--carve` to inflate zlib/gzip streams embedded in binaries and a decompression-bomb budget. Opt-in `--tx-hashes` reports 64-hex tx-hash *candidates* (format-only, not checksum-verifiable, so the command warns that SHA-256 digests/tokens are picked up too). Supports `--json`, `--context`, and rejected-candidate listing. The `convert` command group is now also reachable as `file` (e.g. `graphsense-cli file scan-for-addresses ...`). Adds `validate_xrp_address` (and `xrp`) to `utils/address.py:validate_address`.
- **MCP `build_pathfinder_file` can now return an `open_url` deep link that opens the built graph directly in Pathfinder (feature-flagged, off by default).** The Pathfinder dashboard's `?import=<id>` loader takes the file store's opaque download token and fetches `<REST>/download/<id>` itself, so alongside `download_url` the tool mints `{pathfinder_base_url}/pathfinder?import=<token>` (base URL from the existing `GS_MCP_PATHFINDER_BASE_URL` setting, default `https://app.iknaio.com`). Gated behind the new `GS_MCP_PATHFINDER_OPEN_URL_ENABLED` flag (default `false`): when off, the link is not minted, the `open_url` key is omitted from the structured content, and the feature is not advertised anywhere: the open-url passages of the tool description and of the bundled server instructions (marked with `<!-- feature:pathfinder-open-url -->` comments) are stripped at registration/handshake time. When on, the link is included in the structured content, the text fallback block, the tool description and the server instructions. It only needs the stored token, so it survives `download_url` link-building failures. Requires the file store to be enabled and the dashboard to point at the same REST host.
- **SunSwap V3 `PoolCreated` events are now decoded, restoring DEX-pair detection on TRON.** SunSwap V3 is a Uniswap V3 fork whose factory appends a trailing `poolLength` field to the `PoolCreated` event. That extra parameter changes the event signature and therefore its `topic0`, so the log did not match the existing Uniswap V3 `PoolCreated` entry and was silently skipped. A dedicated ABI entry for the SunSwap V3 `topic0` (`0x20a108fa…`) is added to `log_signatures` in `datatypes/abi.py`. `token0`/`token1`/`fee` remain indexed and the extra `poolLength` field is decoded but unused, so `get_pair_from_decoded_log` (which keys on the `PoolCreated` name) now picks up SunSwap V3 pairs.
- **Unpegged tokens (no USD/EUR/ETH `peg_currency`) are supported and priced from a new per-token exchange-rate track.** Such tokens now flow through ingest and the API instead of raising in the value-conversion path (`map_rates_for_peged_tokens`) or the ingest price computation (`get_prices`), which previously rejected anything not pegged to ether/euro/usd (limiting the set to stablecoins and wrapped native coins). Mirroring the native rate pipeline, the `rates … <provider> ingest` commands (and the pre-ingest hook run by `ingest`) fetch daily prices for every unpegged token in `token_configuration` across **all** providers (coingecko, coinmarketcap and cryptocompare, but not coindesk, which is BTC-only), preferring the token's **contract address** and falling back to its ticker. Prices land in a new raw `token_exchange_rates(asset, date)` table. The delta-update maps them to per-block rows in a transformed `token_exchange_rates(asset, block_id)` table and uses them to price stored aggregates (`total_tokens_received`/`_spent`, relation `token_values`) and per-tx token values / balances. Tokens with no fetched rate carry their raw on-chain amount with empty/zero fiat (the retained fallback). `peg_currency` may now be null on `token_configuration`, and `--no-token-rates` skips fetching. Historical aggregates reflect real fiat only for newly (re)processed blocks. A backfill/re-transform fills older data.

#### Changed
- **The `chainside-btcpy` dependency is gone: the native output-script parser is now the only `parse_script` implementation.** The btcpy-free parser ran in production shadow mode against btcpy for a month (2026-06-03 → 2026-07) with the one divergence found fixed (the 2.14.1 LTC nonstandard-script incident) and no further mismatches, so the legacy btcpy parser, the shadow comparator, and the `chainside-btcpy` package (6 years unmaintained, LGPLv3) are removed from the `ingest` extra. Parser behaviour is unchanged: the native implementation is byte-identical to btcpy on every probed and fuzzed input, quirks included. Dropping btcpy also frees its `ecdsa==0.13` pin, letting `ecdsa` float from 0.13 to current 0.19.x (`ecdsa` is only the `fast=False` fallback behind coincurve in pubkey validation).
- **The `setuptools<80.9` caps are gone.** The caps only silenced the `pkg_resources` deprecation warning, and nothing imports `pkg_resources` at runtime anymore (verified against setuptools 83: test suite, warning-free import, byte-identical wheel payload). It stays a dependency of the `transformation` extra: pyspark 3.5 imports `distutils` at runtime, which on Python ≥ 3.12 only exists through setuptools' shim (dropping it broke `createDataFrame(pandas_df)` in the Python-3.13 image). The build backend and the `testing`/`dev` groups keep an uncapped `setuptools`.
- **Token support scales to hundreds of configured tokens (was limited to a handful), switchable via one config flag.** Several serving paths previously expanded *every* supported token into a separate concurrent Cassandra query per request (address/entity tx listing, neighbor links, per-address balances). Now the fan-out is bounded to the tokens an address *actually* used, read direction-aware from the address row's `total_tokens_received`/`total_tokens_spent` maps (new `get_address_token_assets` helper). Per-address balances are fetched in a single partition read (`currency` is a clustering column of the `balance` table), and the sync `get_token_configuration` no longer caps at `LIMIT 100`. A new database option `fanout_bounding_and_links_precheck_enabled` (default `true`, env `GS_CASSANDRA_ASYNC_FANOUT_BOUNDING_AND_LINKS_PRECHECK_ENABLED`) gates this bounding plus the links relations pre-check (immediate empty result when no directed edge exists, early stop once all `no_transactions` edge txs are found). Set it `false` to restore the previous unbounded/full-scan behavior if the aggregates are incomplete (e.g. an outdated transform). Independently, the serving path now warns when an address's token maps reference a token **not** in `token_configuration` (invisible to the per-token queries either way), pointing operators at the real fix: adding the token.
- **RPC UTXO ingest now aborts on unresolved inputs instead of silently writing them null.** When a spent input cannot be resolved to a value/address after the output cache and `getrawtransaction` (in practice only on a misconfigured node, missing `txindex=1` or pruned), the exporter previously wrote the input with null value/addresses, silently corrupting fees, balances, address relations and clustering downstream. It now raises with a descriptive message naming a sample offending tx, so the misconfiguration surfaces at ingest instead of as corrupt data later. A new config flag `fail_on_unresolved_inputs` (**default `true`**) controls this. Set it `false` to restore the old warn-and-write-null behavior. It is superseded by `fill_unresolved_inputs=true`, which fills dummy values (value=0, `nonstandard` address) instead. If that is set, ingest does not abort. Coinbase inputs (no `spent_transaction_hash`) never trigger it.

#### Fixed
- **The account (ETH/TRX-style) delta-updater no longer inflates total supply by the gas fees of failed transactions.** The miner is credited the fee for every transaction including reverted ones (`txFeeDebits`, unguarded), but the payer was only debited `if tx.from_address in address_hash_to_id`, and a sender that appears *only* in failed transactions is absent from the successful-trace address set, so its debit was silently dropped and the fee minted from nowhere. Such fee-only senders are now added to the address set (getting an id + a zero-stat address row with the `-1` tx sentinel, mirroring miner rewards) so their gas-fee debit lands and the fee balances. This is a forward-only delta-updater correction: the addresses it introduces will diverge from the Spark-transformed keyspace until the corresponding Spark fix is applied via a full re-transform. The REST API already tolerates these zero-tx (`first_tx_id = -1`) address rows.
- **The UTXO delta updater nets flows per (tx, address) before deriving relations and statistics, matching the Spark transform.** An address on both sides of a tx was counted in both directions, creating relation and stats rows Spark never writes. `/links` deliberately keeps unnetted semantics, since an address taking change still genuinely received an output. Keyspaces updated by earlier versions keep the extra rows until a re-transform.
- **Tagpack cluster-mapping no longer aborts on a dangling `cluster_id` reference** (a cluster whose stats row is not yet written). The unknown cluster size is stored as NULL rather than a fabricated 1, which would misroute a real cluster's tags.
- **Resuming an append ingest after a mid-chunk crash no longer produces duplicate Delta rows.** Orphaned side-table rows left by the crashed chunk are removed before the resume.
- **Address responses no longer 500 on zero-tx address rows** (`first_tx_id = -1`, written for fee-only senders and miner rewards): `first_tx`/`last_tx` are optional and the sentinel is guarded.
- **`address_id` resolution is now cached, cutting redundant Cassandra point-lookups across the read path.** `CassandraDb.get_address_id` backs `get_address`, `get_address_entity_id`, `list_address_txs_ordered` and the links path, so the same address was re-resolved several times per request (and repeatedly across requests for hot addresses). It now uses a hit-only `@alru_cache`: assigned `address_id`s are immutable so hits are cached, while misses raise an internal sentinel (`_AddressIdNotFound`) so a not-yet-ingested address is never cached and is always re-resolved. Reduces coordinator load and tail latency more than average single-request latency.
- **`/{addresses,entities}/{id}/links?neighbor=…` timeouts on large Ethereum/TRON addresses are reduced in two edge cases** (large-address links queries in general can still be slow). The links query (re)discovers the directed edge `id → neighbor` by paging the smaller node's `address_transactions` history. `CassandraDb.list_links` now first point-looks-up the edge in the `*_outgoing_relations` tables (reusing `list_neighbors(..., targets=[neighbor])`, on account-model networks only, since UTXO relations are netted and cannot answer raw io membership), which helps exactly where the old behavior was pathological: (1) when no direct edge exists (e.g. two exchange-scale addresses with no shared txs), the query returns immediately instead of walking the full history into the 30 s timeout, and (2) once all of the edge's `no_transactions` txs have been found, paging stops instead of scanning the rest of the partition. Queries whose edge txs sit deep in a large history behave as before. The cluster/entity links path also gains the `asyncio.wait_for` request-timeout wrapper the address path already had (reusing `address_links_request_timeout`), so slow cluster-links queries fail fast instead of hanging.
- **`links?neighbor=…&token_currency=…` restricts the counterparty fetch to the requested token.** In `list_links` the `second`-side fetch previously pulled the native asset alongside the token for every page, which (a) let non-token events leak into a token-filtered result (e.g. the native contract-call trace when the neighbor is the token contract, which passed the address-only filter but is not a token transfer) and (b) multiplied the per-page fan-out against a possibly huge counterparty partition. It now fetches only the requested token's rows. A genuine token transfer still produces a token row on the second side so no real link is dropped. (Non-token queries are unchanged.)
- **Listing address transactions on account-model networks no longer 500s while the delta-updater is writing the current batch.** A tx id read from `address_transactions` could not yet be resolved in `transaction_ids_by_transaction_id_group` (the updater shards its data writes without cross-table ordering, so mid-batch readers can see one table before the other), and `list_txs_by_ids_eth` crashed with `TypeError: 'NoneType' object is not subscriptable` (seen in prod on `/eth/addresses/<a>/txs?direction=out&order=desc`). Such in-flight txs are now dropped from the response (with a warning log) and appear on the next request. To avoid masking real data inconsistencies, the tolerance is tightly scoped: summary statistics are committed strictly after all data writes, so a legitimately in-flight tx always lies **above** the last committed block. Misses at or below it still raise, now as a `DBInconsistencyException` naming the tx ids and table instead of a bare `TypeError`. Result alignment with the requested ids is preserved via `None` placeholders so `normalize_address_transactions` cannot silently pair wrong tx data with wrong ids.
- **Sporadic `CRC mismatch on header …` failures during synchronous reads are now retried automatically.** The error is a client-side protocol-v5 segment checksum failure in the Python driver (upstream, unresolved: [CASSANDRA-19971](https://issues.apache.org/jira/browse/CASSANDRA-19971) / PYTHON-1337), typically triggered under load on lz4-compressed responses, not data corruption on the node. `CrcException` is added to `TRANSIENT_DB_ERRORS`, so `CassandraDb._execute_with_backoff` rides it out like the other transient errors. Since the driver defuncts the affected connection, the retry runs on a fresh one and typically succeeds on the first attempt. Previously the error surfaced straight to callers (e.g. `db logs get-dex-pairs` logging `Failed to process block …` and deferring the block to the next run).
- **The async read path no longer blocks the event loop on Cassandra reconnect**, and the batch read helpers now ride out transient stalls with the same backoff as synchronous reads.
- **Search no longer mishandles unicode ligatures** (PDF copy-paste can render `ff` as the single character `ﬀ`). Search input is folded back to plain ASCII before validation.
- **`CassandraDb.execute(keyspace=…)` no longer depends on native protocol v5 to target the right keyspace.** The statement-level keyspace flag is silently dropped by the driver on protocol < v5, which would have sent bare-table-name queries (notably the schema migration runner's `UPDATE configuration …`) to whatever keyspace the session had active. `execute` now also switches the session keyspace for the duration of the call whenever it differs from the requested one, making the behavior protocol-version-independent.
- **`db logs get-dex-pairs` no longer hangs at shutdown (and no longer drops trailing result batches).** The writer's stop sentinel was sent by the last reader to shut down, but `multiprocessing.Queue` is only FIFO per producing process (each process flushes items through a background feeder thread), so the sentinel could overtake another reader's still-buffered final batch. The writer then exited early ("Got None, writer out.") while that batch was stuck in a now-unread, full pipe. The owning reader could never flush it, its `join()` blocked forever, and the batch was silently lost. The main process now joins all readers first (the writer is still consuming, so every feeder thread can drain) and only then sends the writer sentinel itself. The reader-count bookkeeping (`MPCounter`) is gone from the command.
- **`db logs get-dex-pairs` now works end to end instead of failing on every block and crashing the writer.** Three bugs were compounding: (1) `get_pair_from_decoded_log` read the raw Cassandra `Row` (a namedtuple) with string subscripts (`log_raw["tx_hash"]`), raising `tuple indices must be integers or slices, not str` for every log, fixed to attribute access (`log_raw.tx_hash` / `log_raw.log_index`), (2) the writer's shutdown path called `logger.log("…")` without a level, crashing with `TypeError`, fixed to `logger.info`, and (3) per-block errors killed the whole worker (and, once made non-fatal, exposed a deadlock because no shutdown sentinels were ever enqueued). Readers now log-and-continue per block, one `None` sentinel is sent per worker so `join()` terminates, and failed blocks are threaded back to the writer and left un-marked so a re-run retries only them.
- **Transaction identifiers with an unknown sub-transaction type prefix (e.g. `<hash>_Q1`) returned 500.** The sub-transaction parser raised a bare `Exception`, bypassing the invalid-input handling of every endpoint that accepts a tx hash. It now raises `ValueError`, which surfaces as a 400 with a proper message.
- **`tagpack`/`actorpack insert` no longer crashes on a detached-HEAD checkout that is not a tag.** Building the backlink URI resolved the tree name via `repo.active_branch`, with a fallback that only handled tag checkouts. On any other detached HEAD (e.g. GitHub Actions checking out a PR merge commit) it crashed with `AttributeError: 'NoneType' object has no attribute 'name'`, which is why the tagstore test fixtures failed on pull-request CI runs while push builds passed. The tree name now falls back to the commit sha, which is equally valid in a `/tree/<name>/` URL.
- **Tagpacks that combine header-level `concepts` with per-tag `category`/`abuse` no longer cross-contaminate concepts between tags.** `Tag.__init__` appended into the shared header-level `concepts` list in place, so every tag in such a pack accumulated the union of all tags' category/abuse values, producing wrong `tag_concept` rows on ingest. The list is now copied per tag. Tagpacks ingested previously under this pattern need re-ingest.
- **UTXO delta-updater summary statistics no longer inflate quadratically in per-tx (`TX`) application mode.** `get_bookkeeping_changes` accumulates its deltas into the statistics row in place and runs once per tx, but was handed the running totals instead of the current tx's deltas, so a 3000-tx block added ~4.5M to `no_transactions`/relation counters instead of 3000. It now receives per-tx deltas. `BATCH` mode was already correct.
- **Undecodable ERC-20/TRC-20 `Transfer` logs are logged instead of silently dropped.** The token-transfer decoder swallowed every exception and returned `None` with no signal (an in-code `TODO` admitted it), hiding data loss. It now emits a warning with the log index and token address.
- **UTXO watchpoints fire in the correct direction and honour value thresholds.** Received outputs were classified as outgoing flows, so `on_incoming` never fired and `on_outgoing` fired on receipts for all UTXO chains. Outputs are now incoming. The JSON watchpoint provider also read a misspelled `value_lgt` key, silently discarding `value_gt` thresholds. It now reads `value_gt` (falling back to the old key for existing configs).
- **Slack webhook posts no longer hang without a timeout.** `requests.post` in the Slack utility had no timeout and is called synchronously on error paths (including the API 500 handler on the event loop), so a blackholed webhook host could stall workers during an error storm. Both posts now use a bounded connect/read timeout.
- **`find_highest_block_with_exchange_rates` no longer crashes on non-monotonic block timestamps at the UTC day boundary.** Block timestamps in UTXO chains are not strictly monotonic (miner clock skew up to ~2h), so right after midnight UTC a block can map to the new (still rate-less) calendar day while a *later* block still maps to the previous day (observed 2026-07-08: block 957103 stamped 00:00:56 UTC without rates, block 957104 stamped before midnight with rates). The frontier search assumed a clean present→absent boundary and died with a bare `AssertionError`, blocking the delta updater. It now lowers the frontier to the highest block below which rates are contiguous (logged as a warning), so `forward_fill_rates` covers the skewed blocks. A gap wider than the 200-block skew window (a real hole: missing rate day or missing blocks) raises a descriptive `ValueError` instead.
- **Exchange-rate import treats "DB already at/past the fetch window" as a no-op instead of an error exit.** When the newest rate in the raw `exchange_rates` table lies beyond the end date, which defaults to yesterday, the last complete day (e.g. after manually forward-filling today's rate), all four providers (cryptocompare, coindesk, coingecko, coinmarketcap) aborted with `Error: start date after end date.` and a non-zero exit, breaking update pipelines. The resume case now logs "nothing to fetch" and exits cleanly. An explicitly passed start date after the end date remains a hard error.
- **The batch trace exporter no longer retries `trace_block` up to 225 times against a dead endpoint.** `_fetch_traces_for_blocks` wrapped `make_batch_request` (which already retries transient failures 15× with exponential backoff and session reset) in a second 15× retry loop, nesting to 15×15 attempts and hammering an unreachable node for over an hour before failing. The redundant outer loop is removed.
- **The TRON gRPC exporter now warns when it fabricates receipts for transactions missing `TransactionInfo`.** Such txs were silently recorded with `status=1` (success), zero fee/energy, and no logs or traces, indistinguishable from a genuine free successful tx. A per-block warning now reports how many receipts were fabricated so the data loss is visible.
- **`tagpack` cluster-mapping no longer marks unmapped addresses as mapped.** `finish_mappings_update` flagged every not-yet-mapped address in a network as `is_mapped=true` even when its mapping was skipped/failed (e.g. the address is not yet in the graph keyspace), permanently excluding it from future incremental runs. It now flags only addresses that actually received a row in `address_cluster_mapping` (join-based), and self-heals once the mapping exists.
- **Legacy sync-`TagStore` quality/actor CLI queries work again.** Four commands (`quality list_addresses_with_low_quality`, `quality list_labels_without_actor`, `quality list_addresses_with_actor_collisions`, `actorpack list_address_actor`) referenced columns dropped from the schema (`tag.address`, `tag.category`, `address_quality.address`): two crashed, two swallowed the error into "Operation failed" and silently returned nothing. Ported to the current schema (`identifier`, `tag_concept`, `tag.actor`), and the wrong `t.label = a.id` actor join is now `t.actor = a.id`.
- **The MCP endpoint no longer returns `421 Misdirected Request` behind a reverse proxy on FastMCP ≥ 3.4.3.** FastMCP 3.4.3 added DNS-rebinding protection that validates the request `Host` against an allowlist defaulting to localhost only, so a proxied public host (`api.iknaio.com`, …) is rejected with 421 on every request, while the mounting code passed no allowlist. A new config option `GS_MCP_ALLOWED_HOSTS` (comma/space-separated, matched with `fnmatch`, so `*` and `*.example.com` wildcards work) is now threaded into `http_app(allowed_hosts=…)`. It defaults to `*.iknaio.com`, `*.ikna.io`, which covers the hosted deployments. Override it for other deployments. The wiring is version-safe: on FastMCP ≤ 3.4.2 (which doesn't validate the Host) the argument is skipped cleanly.
- **Bulk endpoints no longer bypass private-tag obfuscation.** The obfuscation plugin skips `/bulk` paths and bulk responses stream via `StreamingResponse`, which never passes through the plugin's response hook, so `POST /bulk.{csv,json}/list_tags_by_address` returned raw `label`/`source`/`tagpack_uri`/`actor` for private tags that the equivalent non-bulk endpoint redacts. The bulk handler now applies the same obfuscation hooks to each result before flattening: private-tag fields are blanked while the row set (and counts) stay identical.
- **`list_txs` on TRON no longer 500s when a trace is not found.** The TRX branch of `normalize_address_transactions` lacked the ETH branch's guard and used an unassigned `trace` on a trace-not-found row, raising `UnboundLocalError` for the whole request. It now mirrors the ETH handling (marks the row as an error, value 0).
- **Address/entity tx listings no longer 500 under the default config when a page contains multiple sub-transfers of one tx.** With `strict_data_validation` (default on) the assert compared the unique-tx count to the page row count, tripping whenever one tx contributed several rows (e.g. multiple token transfers). It now validates against the deduplicated tx-id set.
- **`list_neighbors` no longer misattributes counterparty addresses when an address row is missing.** It zipped a filtered address list against the unfiltered relation rows, so one absent row (possible while the delta-updater is writing) shifted every subsequent neighbor onto the wrong address string. Addresses are now keyed by id.
- **Tag digest `inherited_from` works, and its relevance scoring no longer re-sorts per label.** The `inherited` flag was AND-ed with an initial `False`, so it could never become true and `inherited_from` was always `null`. It now correctly reports `cluster` when every contributing tag is inherited. The word-counter sort in the relevance loop is hoisted out of the per-label loop.
- **Cluster label lookups no longer bleed across networks.** `get_labels_by_clusterid` resolves a cluster to its addresses via `address_cluster_mapping`, whose `gs_cluster_id` is only unique per network, but applied no network predicate, so a numeric cluster id matched cluster #N on every chain and returned the labels of unrelated same-numbered clusters (and could not use the `(network, gs_cluster_id)` index). The cluster→address resolution is now scoped to the requested network, while tag matching itself stays network-agnostic by design. Label search additionally escapes `%`/`_` wildcards in user input and paginates with a deterministic order.
- **The file-store download token is no longer written to application logs.** `url_for` logged the full download URL (including the bearer token) at WARNING on every mint. The token is now redacted and the diagnostic lowered to DEBUG.

### Web API + Python client (webapi-2.15.0)

#### Added
- **New currency-less `POST /graph/summary` (beta).** The request body carries a list of mixed-network references (`GraphTxRef`/`GraphAddressRef`, each naming its own `network`), so a single call can summarize transactions and addresses spanning several chains. Fiat is not selected by a request parameter: every monetary value is emitted for both `eur` and `usd` via the shared `Values`/`Rate` pattern. The response carries a `txs` and/or `addresses` block (one per requested reference type), each holding an `overall` rollup aggregating across all its references plus a `networks` list with one entry per distinct network. Unknown references do not fail the request: they are dropped and reported per network in a machine-readable `nodes_not_found` note (`items` carries the refs). The request 404s only when fewer than 2 of a list's references exist. Duplicate references (including spelling variants of one node) collapse and are reported per network in a `duplicates_collapsed` note. Sub-transaction identifiers (`<hash>_T1`) are rejected with a 400, since their legs are aggregated under the base hash anyway. Value totals are gross (UTXO txs contribute their full output sum, change included), documented as such in the schema. `total_fee` is always known on UTXO networks (`0` for an all-coinbase set). On account chains `null` means fee data was unavailable for at least one tx (partial sums are never emitted). Also exposed as the MCP tool `graph_summary`. Marked **beta** (`x-beta` in the OpenAPI spec): the contract may still change without a deprecation cycle.
- **New `POST /graph/compare` (beta).** Currency-less like `/graph/summary` (references carry their own `network`), and each compared item now echoes back its `network` field. Remains BTC-only for now. A non-btc reference is rejected with a 400 that names the offending network(s). The verdict exposes only the categorical `relation` tier. The internal numeric `confidence`/`score_total` and the per-signal `weight` stay backend-only until calibrated against ground-truth data. Verdict notes are structured `{code, message}` objects with a closed code vocabulary (like the summary notes), and `linkage_hits` lists the fired linkage gates as the machine-readable positive counterpart of `discriminator_hits`. Sub-transaction identifiers (`<hash>_T1`) are rejected with a 400. Signal `per_tx` observations are natively typed (booleans for flag signals, an integer for `tx_version`, categorical strings for bucket signals, sorted string/integer lists for overlap and id sets, where `null` means not derivable and an empty list means computed but empty) instead of stringified encodings. The per-request work cap (20k combined inputs/outputs) is enforced on cheap header reads before any input/output data or heuristics are fetched. A 404 enumerates every missing tx hash, so a stale request is fixable in one round. Script types come from the ingest-time `address_type` classification stored on every raw v3 input/output (address-prefix inference remains only as a fallback for keyspaces without the column), so P2PK, multisig and OP_RETURN outputs now classify correctly and nonstandard outputs are part of the fingerprint. Marked **beta** (`x-beta` in the OpenAPI spec): the contract may still change without a deprecation cycle.
- **Address responses carry a `fresh_cluster_id` field once fresh clustering is active on the keyspace** (see the fresh-clustering entries in the Library section), absent otherwise.
- **`graphsense file scan-for-addresses` brings the address scanner to the standalone `graphsense-python` client.** The scanner package is vendored from `src/graphsenselib/convert/address_scan/` via `clients/python/scripts/sync_address_scan.py` (pre-commit `sync-address-scan` + `make check-address-scan` guard drift), mirroring the existing `gs_files` vendoring. To keep the client dependency-free, the sync rewrites the two graphsenselib imports: address validation points at a new **stdlib-only** `graphsense/address_scan/validators.py` (base58check, bech32, pure-Python keccak for EIP-55, ripple base58check for XRP), and `.gs` decoding reuses the vendored `graphsense.gs_files.parser`. graphsenselib itself continues to use its lib-backed `utils/address.py`. The two validator implementations are pinned together by `tests/convert/address_scan/test_validators_crosscheck.py`.

#### Changed
- **`pagesize`, bulk `num_pages` and graph `depth` are now bounded to prevent one-request denial-of-service.** `pagesize` was uncapped, bulk `num_pages` was unbounded and consumed recursively (large values raised `RecursionError` mid-stream, delivering a truncated-but-200 body), and `depth=0` disabled the BFS depth stop entirely (graph-wide walk bounded only by the request timeout). These now carry validated bounds (`pagesize ≤ 5000`, `1 ≤ num_pages ≤ 100`, `1 ≤ depth ≤ 7`), and the BFS depth stop is `>=` so an out-of-range value can never disable it. **Breaking for clients relying on larger values**: e.g. `pagesize=10000` was previously accepted and now returns 422.

## [2.14.7] - 2026-06-30

### Library

#### Fixed
- **TRON factory-deployed contracts are now flagged with `is_contract=true`.** Contract detection for TRON only recognized contracts deployed by a top-level `CreateSmartContract` transaction (via `receipt_contract_address`). A contract deployed by a *factory* contract — where the top-level transaction is a `TriggerSmartContract` and the new contract appears only as an internal `create` trace — was never flagged (e.g. the PEPE TRC20 token `TMacq4TDUw5q8NFBwmbY4RLXvzvG5JTkvi`). `is_contract_trace` now detects TRON `create` traces (the adapter remaps the internal-tx `note` onto `call_type`), and the delta-update emits a minimal, value-free entity delta carrying only `is_contract=true` for the created address — value, tx-count and balance accounting stay on the call traces, unchanged. This brings the incremental Python delta-updater in line with the Spark transform (`computeContracts`), which already unioned trace- and tx-based creation detection. Takes effect for newly (re)processed blocks; to repair already-ingested keyspaces in place without a full re-transform, use the new `scripts/backfill_trx_is_contract.py` PySpark job (recomputes the contract-address set from the raw keyspace and flips only the `is_contract` column on the transformed `address` table via a partial CQL upsert; idempotent, dry-run by default with an explicit `--write` to apply, and reads connection/Spark details from `graphsense.yaml` like the `scripts/pubkey/*` jobs).

### Web API + Python client (webapi-2.13.5)

No changes.

## [2.14.6] - 2026-06-24

### Library

#### Added
- **`recover_base58_case` recovers the original letter-casing of a base58check string whose case was lost** (e.g. an address that was upper- or lower-cased). base58check carries a 4-byte SHA256d checksum and SHA256 is not invertible, so there is no algebraic shortcut: `graphsenselib.utils.address.recover_base58_case` enumerates the valid case variants of each letter and returns the first one whose checksum is intact. The search is pruned to genuinely case-ambiguous characters (digits and the asymmetric `i`/`o`/`l` are fixed) and stops at the first match (the 32-bit checksum makes a hit effectively unique), so a typical 34-char address (~2^24..2^28 variants) resolves in seconds to minutes. Companion helpers `iter_base58_case_recovery` (lazy generator of all matches) and `count_base58_case_candidates` (search-space size) are also exported; a `max_candidates` guard prevents accidental runaway searches. Applies to base58check only — bech32 (`bc1…`, `ltc1…`) is spec-defined as single-case so there is nothing to recover.

#### Fixed
- **Cross-chain pubkey lookups no longer surface Bitcoin Cash addresses in `bitcoincash:` CashAddr form.** BCH addresses were materialized into the `pubkey_by_address` dataset in the modern CashAddr encoding (e.g. `bitcoincash:qqtmf0v6...`), while the rest of the system keys BCH addresses by their legacy base58 form (`13AM4VW2...`, ingest normalizes CashAddr → legacy). The two encodings of the same address showed up as duplicate graph nodes in `GET /{network}/addresses/{address}/related?address_relation_type=pubkey`. The reader (`get_cross_chain_pubkey_related_addresses`) now normalizes every derived address to its canonical user form (CashAddr → legacy base58 for BCH; a no-op for already-canonical networks) and dedupes on `(currency, address)`, so the encodings collapse to a single node. No dataset rebuild is required — the fix is applied per request on read.
- **`GET /{network}/addresses/{address}/neighbors?only_ids=...` returned 500 on an invalid `only_ids` value for trx.** A garbage TRON id (e.g. `only_ids=dummy`) canonicalized via `validate=False` to empty bytes `b""`, which `bytes_to_hex` maps to `None`, crashing `scrub_prefix` with `AttributeError: 'NoneType' object has no attribute 'startswith'`. An empty/unknown id is now treated as a not-found neighbor and silently dropped (matching the existing behavior for valid-but-unknown ids and for utxo networks), so `get_address_id` short-circuits to `None` before issuing an empty-partition-key query to Cassandra.

### Web API + Python client (webapi-2.13.5)

#### Added
- **API docs now carry an MCP authentication note.** The "AI assistant access (MCP)" section of the OpenAPI description ends with an authentication note telling users the OAuth client ID (`iknaio-mcp`) to use when adding the MCP connector. The text is the new `docs_mcp_auth_note` config field (env `GSREST_DOCS_MCP_AUTH_NOTE`); override it for a different client ID or set it to an empty string to omit the note (e.g. deployments without OAuth).

## [2.14.5] - 2026-06-22

### Library

#### Fixed
- **Weekend FX-rate gaps spuriously aborted exchange-rate (and block) ingestion, stalling updates for fiat-converted currencies.** Two compounding bugs: (1) the per-day FX forward-fill only ran *within* the import window, so a Monday update whose window is just Sat+Sun (the ECB publishes no weekend rates) had no in-window anchor to fill from and aborted with "found missing values ... Probably a weekend". The FX rate is now forward-filled over a gap-free daily index from the full ECB history (`forward_filled_fx_rate`), so weekend / not-yet-published days correctly inherit the most recent known rate even when the anchor lies before the window. Fixed across all three providers (`coingecko`, `coinmarketcap`, `cryptocompare`). (2) The pre-ingest exchange-rates step (folded into `ingest from-node`) used to run as a separate command whose recoverable-gap exit (`SystemExit(15)`) was tolerated, so block ingestion still ran; after fusing it in, that exit aborted the entire command. The wrapper now treats the recoverable gap (exit 15) as a warning and continues with block ingestion, while still propagating critical multi-day gaps (exit 2) and any other error.

#### Added
- **MCP server advertises a connector icon and website URL in the `initialize` handshake.** New `GSMCPConfig` fields populate the MCP `serverInfo` `icons`/`websiteUrl` fields for spec-compliant hosts. `website_url` defaults to `https://www.iknaio.com/`; the icon defaults to the bundled favicon the REST app already serves at `/docs_assets/favicon.png` (same asset as the API docs) — a root-relative URL the host resolves against the server origin. Override the icon with `icon_url` (+ `icon_mime_type`, `icon_sizes`) — set an absolute, unauthenticated URL (not a data URI) for hosts that don't resolve relative refs — or suppress either by setting it to an empty string. Note that some hosts (e.g. Mistral) ignore `icons` entirely and derive the connector logo from the origin favicon instead.

### Web API + Python client (webapi-2.13.5)

No changes.


## [2.14.4] - 2026-06-16

### Library

#### Fixed
- **WAL serialization failed for the account model (TRX), aborting delta updates.** The account-model delta updater reads current DB values through the process-parallel reader, which hands UDT values back as `PlainRow` (an attribute-access view that rebinds to UDT columns on write). Those `PlainRow` objects enter `DbChange.data`, but `wal.py` had no msgpack ext handler for the type, so staging the redo log raised `TypeError: Cannot serialize ...PlainRow into the WAL payload`. The UTXO path was unaffected because its values are `DeltaValue` dataclasses. Added a generic `PlainRow` ext handler (encodes its dict recursively, decodes back to `PlainRow`) so the value tree rebinds byte-identically on replay regardless of UDT shape.
- **WAL serialization failed for arbitrary-precision integers (account model).** Cassandra `varint` columns hold values of unbounded magnitude — e.g. high-decimal token balances — and these exceed msgpack's native signed/unsigned 64-bit range. msgpack routes such ints to the `default` callback, where they hit the unknown-type guard and raised `TypeError: Cannot serialize ...int into the WAL payload`. Added a big-int ext handler that encodes the value as a decimal string (and decodes it back), preserving it exactly so it rebinds to `varint` identically on replay; recursion covers big ints nested inside `DeltaValue`/`PlainRow`.

### Web API + Python client (webapi-2.13.5)

No changes.

## [2.14.3] - 2026-06-16

### Library

#### Added
- **Crash-safe delta updates via an opt-in redo write-ahead log (WAL).** Delta updates compute aggregate columns (balances, tx/relation counts, summary statistics) read-modify-write and store the *absolute* result, so a crash partway through a batch's writes left the keyspace partially mutated and the next run — resuming from the last checkpoint — *recomputed* the block against that polluted state, double-counting every aggregate. With the WAL enabled, each batch's fully-resolved change set is staged durably **before** any of it is applied and cleared only **after** the whole set (data + bookkeeping) is acknowledged; on the next run the updater first **replays** any pending record verbatim (idempotent, since the stored writes are absolute values) and **never recomputes** a partially-applied batch. The WAL lives in a `delta_updater_wal` table in the transformed keyspace (chunked msgpack payload + a header row written last as the commit point), so the log is shared across independent container runs rather than lost with a container-local file; a `code_version` stamp refuses to replay records written by an incompatible binary. **On by default** as a mandatory safety net — opt out by setting `delta_updater_wal_enabled: false` in the config or passing `delta-update update --no-enable-wal` (flag overrides config); when disabled the WAL is fully inert (nothing staged, no recovery, table not created). (Single-writer mutual exclusion still relies on the existing `create_lock`; consolidating that onto a Cassandra LWT lock is a separate, deferred change.) The `code_version` fence can be overridden for a single run with `--force-wal-replay`: on a version-mismatched record it prints a loud warning and asks for an interactive yes/no confirmation before replaying the staged absolute values verbatim (the chunk-count and checksum verification still run, so torn/corrupt payloads are always rejected). Declining, or a non-interactive session, re-raises the mismatch and aborts.
- **`deltaupdate --parallel-workers` — process-parallel batch reads/writes for the account model.** The Cassandra delta-update batch reads and persists are client-CPU-bound on the driver, so they can be spread across worker processes. The new `--parallel-workers N` flag (account model only; default `1` keeps the existing single-process behavior) runs them on a `ParallelDbPool` of `N` processes, each building its own Cassandra `Cluster` after spawn (the driver is not fork-safe). Rows are flattened to a picklable form before crossing the process boundary and rebound byte-identically through the driver UDT serializer on the other side. The parent owns graceful shutdown: workers ignore `SIGINT`/`SIGTERM` so a Ctrl-C or group `SIGTERM` cannot tear a worker down mid-chunk — the parent finishes the in-flight batch, breaks at the next batch boundary, and drains the pool via its sentinel queue; each worker closes its session on exit via `atexit`.

#### Fixed
- **UTXO ingest now derives P2PK output/prevout addresses when the node omits them, network-aware (enables Zebra as a ZEC node).** P2PK locking scripts (`<pubkey> OP_CHECKSIG`) have no canonical address, so nodes report `type: "pubkey"` but may omit `addresses`/`reqSigs` — zcashd populates them, Zebra (and modern Bitcoin Core) do not. The parser previously reclassified those as `nonstandard` with a synthetic `sha256(script)` id that can never be mapped back to the real address, so a Zebra-ingested ZEC keyspace would silently diverge from a zcashd one. `_parse_output`/`_parse_input` now derive the address from the script hex using the chain's address version (BTC `0x00`, LTC `0x30`, ZEC t1 `0x1cb8`, BCH legacy `0x00`), keep the node's `pubkey` type, and fill `required_signatures=1`, so a P2PK output parses byte-identically whether or not the node returned the address. `parse_script` (the `enrich_txs` resolution path for genuinely non-standard scripts) is now network-aware too — it encodes p2pkh/p2sh/p2pk/multisig with the chain's version bytes and treats segwit-shaped scripts as non-standard on chains without segwit (e.g. ZEC); the btcpy shadow-validation runs only for BTC, the one encoding btcpy supports. The exporter and `enrich_txs` take a `network` argument (threaded from `SourceUTXO`, the transformer, the `ingest` entrypoint, and the watch flow provider); the address-present and BTC paths are byte-for-byte unchanged. Also blacklists Zebra's per-tx `blockhash`/`blocktime`/`confirmations`/`height`/`in_active_chain`/`time` fields.
- **`ingest from-node` graceful stop now breaks at the next file-chunk boundary instead of the next partition (TRX).** The shutdown flag was only polled per partition, so a stop request could wait up to a whole partition (≈100k blocks on TRX) before taking effect. Each file-chunk is already a durable append commit, so breaking mid-partition is safe and resumes from the last ingested block; the flag is now polled per file-chunk, cutting graceful-stop latency from up to 100k blocks to ≤1k.
- **Post-ingest staleness check was skipped when no new blocks were available.** In append mode without an explicit `--start-block`, `ingest from-node` exits with code 12 when the raw keyspace is already at the node's highest block — and that early exit also skipped the built-in staleness check, which is exactly the scenario it must alert on (a node that stopped syncing produces "no new blocks" forever while the raw keyspace goes stale). The no-new-blocks path now raises `NothingToIngestError` (a `SystemExit` subclass with code 12, so `ingest dump-rawdata` and wrapper scripts keying on exit 12 are unaffected) and `ingest from-node` runs the staleness check before exiting with the unchanged exit code 12.

### Web API + Python client (webapi-2.13.5)

No changes.

## [2.14.2] - 2026-06-11

### Library

#### Fixed
- **`exchange-rates cryptocompare` (fetch/ingest/dump) crashed with `KeyError: 'Data'`.** CoinDesk switched off anonymous access to `min-api.cryptocompare.com` around 2026-06-08 (archived responses still carry data on June 5, first `401 "API key required"` on June 9); the API now returns `{"Data": {}, "Err": ...}` and the unguarded `["Data"]["Data"]` access turned that into a bare KeyError. Affects every graphsense-lib version, independent of any code change. The provider now sends an API key from the new `cryptocompare_api_key` config field (`Authorization: Apikey` header; key is required, like the other providers) — this also covers the pre-ingest exchange-rates step of `ingest from-node` — and API error responses abort with the API's error message plus a hint where to get a key, instead of a KeyError. The regression ingest runners pick the key up from the `CRYPTOCOMPARE_API_KEY` environment variable.
- **`.gs` files could carry the same EVM address twice with different casing.** A pathfinder spec listing an ETH address both EIP-55-checksummed and lowercase produced two nodes for the same address (and a single checksummed entry collided with the canonical lowercase node in the pathfinder UI). `GsBuilder` now canonicalizes EVM-style hex identifiers — addresses (`0x` + 40 hex) and tx hashes (64 hex, optional `0x`, account-model `_T<n>`/`_I<n>` sub-payment suffixes preserved) — to lowercase, and merges duplicate addresses, txs, and agg edges on their normalized `(network, id)` (labels/colors are folded into the first occurrence, `starting_point` is OR-ed, edge `tx_ids` are unioned). The hierarchical layout and both pathfinder verifiers compare ids in the same canonical form; `verify_structural` additionally warns when a spec lists the same address or tx more than once, so agents building files via `build_pathfinder_file` get told to fix their spec.

### Web API + Python client (webapi-2.13.5)

No changes.

## [2.14.1] - 2026-06-10

### Library

#### Fixed
- **`parse_script` shadow-validation divergence on nonstandard scripts (LTC prod ingest crash).** The btcpy-free native output-script parser classified any script ending in `<pubkey-push> OP_CHECKSIG` as p2pk, silently skipping prefix opcodes (e.g. `OP_5 OP_5 OP_ADD OP_DROP <pk> OP_CHECKSIG` seen on LTC), while btcpy correctly treats such scripts as nonstandard — tripping the deliberately-loud shadow `AssertionError` and aborting `ingest from-node`. The native parser is now a faithful reimplementation of btcpy's token-based template matching, byte-identical on every probed and fuzzed input (0 divergences over 200k adversarial scripts plus exhaustive single-byte probes): exact single-push p2pk; token-template p2pkh/p2sh/segwit-v0 (non-minimal pushes accepted, as btcpy does); nulldata's `<1-83>` payload constraint incl. small-int payloads; hybrid (0x06/0x07) uncompressed pubkeys; and btcpy's full multisig quirks (numeric N from any push, unvalidated M slot, invalid-format keys dropped rather than rejected, truncated-trailing-push tolerance, and `IndexError` parity on empty-payload N/M pushes).

#### Added
- **Built-in pre-ingest exchange-rates update for `ingest from-node`.** When `ingest_config.exchange_rates_provider` is set in `graphsense.yaml` (`coingecko`, `coinmarketcap`, or `cryptocompare` — the first two need their API key in the config, cryptocompare needs none), the command ingests the latest exchange rates from that provider into the raw keyspace before ingesting blocks — equivalent to running `exchange-rates <provider> ingest --abort-on-gaps` first, which it replaces. Unfillable rate gaps abort the run with the same exit codes as the standalone command, so blocks are never ingested ahead of their rates. `--exchange-rates-provider` overrides the configured provider per run; `--no-exchange-rates` skips the step. Requires the cassandra sink (skipped with a warning otherwise); with no provider configured the behaviour is unchanged.
- **Built-in post-ingest staleness check for `ingest from-node`.** After a successful ingest run the command now performs the same check as `monitoring monitor-raw-ingest`: if the timestamp of the highest ingested raw block is older than a configured tolerance, a warning is logged and sent to a notification topic. This replaces the separate `monitoring monitor-raw-ingest` invocation after every ingest run. The tolerance is configured per network in `graphsense.yaml` (`ingest_config.raw_ingest_staleness_threshold`, in hours, e.g. `btc: 10`, `trx: 72`) and can be overridden per run with `--staleness-threshold`; `--no-staleness-check` skips the check, `--staleness-topic` selects the notification topic (default: `exceptions`). With no tolerance configured the behaviour is unchanged. The check requires the cassandra sink (it reads the raw keyspace) and is skipped with a warning otherwise. `monitoring monitor-raw-ingest` still works for standalone/cron use.

### Web API + Python client (webapi-2.13.5)

No changes.

## [2.14.0] - 2026-06-09

### Library (v2.14.0)

#### Added
- **`transformation raw-to-transformed` — drive the external graphsense-spark Scala job from graphsenselib.** ⚠️ **ALPHA** — the command interface and behaviour may change, and invoking it prints an alpha warning. New CLI command that replaces the standalone bash `spark-submit` driver: it creates a fresh transformed keyspace, downloads the graphsense-spark release jar from a public GitHub Release asset (cached locally), and launches the job via `spark-submit`. Supports self-contained or slim jars, an optional Cassandra Sidecar bulk-write path, and a dry run that prints the resolved command without side effects. The command is backend-neutral, so a future native-PySpark backend can be selected without changing how it is invoked.
- **`transformation pubkey-update` / `pubkey-compact` / `pubkey-detect` / `pubkey-load` — cross-chain pubkey → address lookup.** ⚠️ **ALPHA** — the command interface and behaviour may change, and invoking these prints an alpha warning. `pubkey-update` reads new transactions from a currency's source Delta Lake, extracts signing pubkeys into a shared cross-chain Delta store, and writes derived addresses for any pubkey newly observed on 2+ chains to either Cassandra or a Delta table. `pubkey-compact` deduplicates that store between runs; for multi-chain backfills `pubkey-detect` runs the cross-chain detection once over the fully-appended store; and `pubkey-load` loads a delta-only run's result into Cassandra, so the heavy extraction can run without production-Cassandra stress and be reviewed before the throttled write. Extraction covers the common UTXO input/output script types and the ETH/TRX account side (recovering the signing key, with a from-address self-check on ETH), and address derivation adds Bitcoin Cash CashAddr. BCH defaults its start block to the fork height so shared pre-fork BTC history isn't re-extracted into trivial cross-chain collisions. secp256k1 public-key validation now uses libsecp256k1 by default, far faster than the pure-Python path. The cross-chain materialisation persists only pubkeys it successfully derived at least one address for, so off-curve / special keys are retried on the next pass rather than silently consumed.
- **Environment-variable substitution in config files.** String values in config files may now reference environment variables (with optional defaults and an escape for literals), resolved at load time across all config-loading paths (CLI, REST, and the typed loader). Useful for keeping secrets like DB URLs and credentials out of committed config files. Backwards compatible: configs without placeholders are unchanged.
- **Overridable Spark Maven packages.** The Spark transformation session's Maven packages (previously hardcoded) can now be overridden per-package via config, so only the ones you want to change need to be specified while the defaults stand. The S3 connector is still added only when S3 credentials are present, and the existing full-replace escape hatch still wins.
- **Baseline inheritance for `s3_configs` and `spark_config`.** Both config sections can now define a shared `baseline` entry that every other named entry inherits from (its own keys win), removing per-entry duplication — e.g. a common S3 endpoint/region with only the credentials differing, or a shared Spark baseline with named profiles overriding it. `spark_config` still accepts its legacy flat form unchanged. Fully backwards compatible with configs that omit `baseline`. Every `transformation` command that starts a Spark session also takes a `--spark-profile` flag to select a profile per run (defaulting to the baseline).
- **Reader can merge cross-chain pubkey mappings from multiple keyspaces.** The REST reader's cross-chain pubkey keyspace setting now accepts a list as well as a single keyspace. When several are configured it looks the queried address up in each, derives addresses from every key found, and merges the results — so a validated new keyspace can be served alongside the legacy one, which still holds keys the new pipeline cannot reproduce exactly (e.g. doge-sourced cross-chain keys). Keyspaces lacking the lookup table are skipped, and the feature enables when at least one has it. On startup the service logs the resolved set once (`cross-chain pubkey lookup active on keyspaces: [...]`, or a `disabled` line), so it is visible on a running instance which keyspaces are actually used. Fully backwards compatible: a single keyspace behaves exactly as before.
- **Trivial cross-chain address detection for BTC↔BCH and TRX↔ETH, independent of the pubkey table.** Cross-chain address lookups now also surface the script-equivalent address on the paired chain even when the pubkey table has no entry for the queried address: BTC↔BCH via legacy/cashaddr normalisation (segwit addresses are correctly excluded, as they are not script-equivalent across the fork), and TRX↔ETH via address-format conversion in both directions. Results are deduped against pubkey-backed entries, and the API wire format is unchanged.

#### Changed
- **`transformation` commands renamed for clarity.** The two job commands now name their source → destination directly: `run` → **`delta-to-raw`** (loads the Cassandra raw keyspace from Delta Lake) and `run-full-transform` → **`raw-to-transformed`** (raw → transformed via the graphsense-spark job). Both are renamed outright with no aliases — update any scripts that invoked `transformation run`.
- **Docker image: multi-stage build, runtime shrunk from ~2.3 GB → ~1.7 GB.** The `Dockerfile` was split into a `builder` stage and a fresh `python:3.13-slim-bookworm` runtime stage. All build-time tooling — `gcc`/`g++`/`make`/`cmake`, the Rust toolchain, `curl`, and `libpq-dev` headers — now lives only in the builder and is verified absent from the shipped image; the runtime stage `COPY`s just the two pre-built wheels (`graphsense_lib` + `graphsense_clustering`) out of the builder. This replaces the previous single-stage build that installed the toolchain and then tried to `apt-get purge` / `rustup self uninstall` it back out within one layer. Runtime OS deps are now scoped to exactly what runs in-container: `openjdk-17-jre-headless` (PySpark — Java 17, since Java 21 dropped the `DirectByteBuffer(long,int)` Arrow 12 needs), `libpq5` (psycopg runtime lib, not the `-dev` headers), and `git` / `git-lfs` / `openssh-client` (GitPython + tagpack repo operations). `numpy`'s bundled OpenBLAS `.so` files are deliberately left un-`strip`ped (stripping corrupts their page-aligned LOAD segments and breaks `import numpy`); `__pycache__` dirs are dropped instead. Verified in the built image: `git` 2.39.5, `git-lfs` 3.3.0 (`git lfs install` applied), OpenJDK 17, `gs_clustering` imports, duckdb `httpfs` pre-installed, and a real local `SparkSession` (PySpark 3.5.8) starts and runs.

#### Fixed
- **Date scalars inside a tagpack/actorpack `context` block no longer break parsing.** When a `context` field is written as a YAML mapping, a bare date value (e.g. `valid_from: 2022-09-23`) is parsed by PyYAML into a `datetime.date`. `Tag`/`Actor` construction serialized that mapping to a JSON string via `json.dumps` without a `default` handler, raising `Object of type date is not JSON serializable`. Both call sites (`tagpack.py`, `actorpack.py`) now pass `default=str`, matching the existing `to_json()` helpers, so dates become ISO strings.
- **Taproot / P2TR (`bc1p…`) addresses no longer flagged "possible invalid" in tagpack validation.** The native segwit validator (`utils/address.py:bech32_validate`, used by BTC/LTC) only accepted the bech32 checksum constant (witness v0), so witness v1+ addresses — which BIP-350 encodes with bech32m (constant `0x2BC830A3`) — failed the checksum and were reported as possible invalid by `TagPack.verify_addresses`. Validation is now BIP-173/BIP-350-aware: it decodes the witness version, requires bech32 for v0 (with a 20- or 32-byte program) and bech32m for v1–v16, and validates the witness-program length via a `bech32_convertbits` helper. Mixed-case and over-length (`>90`) inputs are also rejected per spec. Verified against the BIP-350 test vectors (Taproot and v16 now pass; v0-with-bech32m and corrupted checksums correctly fail).
- **py4j DEBUG chatter silenced in verbose mode.** `configure_logging` now pins the `py4j` logger to `INFO`, so running a PySpark job at `-vvv` (DEBUG) no longer floods output with a pair of `Answer received: …` / `Command to send: …` lines for every JVM↔Python call, while graphsenselib's own DEBUG logs are kept. py4j warnings/errors still surface.
- **`get_spent_in_txs` / `get_spending_txs` now raise `BadUserInputException` instead of an unhandled `ValueError` for non-hex transaction hashes.** When passed a non-hex string (e.g. a BTC address like `bc1q…` or `35usp…`) as the transaction hash, both methods in `db/asynchronous/cassandra.py` called `bytearray.fromhex(tx_hash)` directly, raising an uncaught `ValueError` (which surfaced as an HTTP 500 in the REST layer). They now convert the hash once inside a guard that raises `BadUserInputException` (`"<hash> does not look like a valid transaction hash."`), matching the existing behaviour of `get_tx_by_hash`.

### Web API + Python client (webapi-2.13.5)

No changes.

## [2.13.5] - 2026-05-27

### Library (v2.13.5)

#### Added
- **Async Cassandra reader can downgrade LOCAL_QUORUM to LOCAL_ONE on transient unavailability.** New opt-in `CassandraConfig.consistency_level_fallback` (default `false`). When set, `GraphsenseFallbackToLocalOneRetryPolicy` downgrades a LOCAL_QUORUM read to LOCAL_ONE on the FIRST `Unavailable` / `ReadTimeout` if at least one replica is alive — letting the web tier survive a rolling restart on RF=2. Strictly scoped: one downgrade per query, only LOCAL_QUORUM is touched (QUORUM/ALL/EACH_QUORUM left alone), writes never downgraded. Trade-off: read-after-write consistency is dropped for those reads.
- **Optional Redis-backed file store and `/download/{token}` route.** New `web/file_store.py` (`RedisFileStore`, reusable `FileStore` protocol) holds files as TTL'd Redis hashes keyed by a 256-bit CSPRNG token; the route is a plain Starlette route, excluded from OpenAPI. New `FileStoreConfig` on `GSRestConfig`: `enabled` (default `false`), `redis_url`, `download_path` (`/download`), `ttl_s` (1800), `max_file_bytes` (5 MiB), `base_url`, `key_prefix`, `embed_resource`. URLs derive from `X-Forwarded-*`/`Host` with `base_url` override. Multi-worker safe; disabled by default.
- **Pathfinder verifier package (`graphsenselib.pathfinder`) and `verify=true` default on `build_pathfinder_file`.** A new top-level package — independent of MCP, importable by CLI / scripts / the python client — exposes two verifiers callers can mix and match:
    - `verify_structural(spec)` — sync, pure stdlib, no backend. Catches in-spec inconsistencies that produce visually broken `.gs` files: agg_edges without txs / tx_ids, references to ids not in their list, orphan txs, and **stray addresses** (listed but not used as any edge endpoint and not declared `starting_point=true`).
    - `verify_against_backend(spec, *, default_network, backend)` — async, takes a minimal `GraphsenseBackend` Protocol (`address_exists`, `tx_addresses`). Cross-checks against on-chain reality: address exists, tx exists, AND both endpoints of every edge are in the tx's participant set (the original `9e44196...` mediation failure mode). Concurrency-capped via semaphore (default 8) to avoid the 2026-05-04 pool-exhaustion shape.

  The shipped `RestBackend` adapter wires it to any graphsense REST deployment via httpx (in-process or out-of-process); python-client callers can write a ~15-line `asyncio.to_thread` adapter against the same Protocol. `build_pathfinder_file` runs both verifiers by default, merges findings into `summary.warnings` AND the TextContent block, and downgrades backend transport errors to a single "verifier unavailable" warning so a flaky backend never sinks a structurally valid build. Pass `verify=false` to skip backend checks while drafting (structural checks still run).

#### Changed
- **`build_pathfinder_file`: tidy-tree hierarchical layout, UI-matched spacing, and a `download_url` channel.** The hierarchical layout (used whenever a node is flagged `starting_point=true`) now builds a BFS spanning tree and walks it post-order, so every descendant stays on the same side as its ancestor and branches no longer cross; txs snap to the mean y of their endpoints, then a per-column single-linkage clustering pass (threshold `y_step / 2`) spreads multi-tx piles along y so an N-tx edge no longer collapses onto a single visible point (observed: 73 of 83 txs invisible before the fix). Layout constants (`_HIER_Y_STEP`, `GsBuilder._ROW`) moved from `3.0` to `2.5` to match the Pathfinder UI's own defaults (`Config/Pathfinder.elm`). When a file store is configured the tool stashes the `.gs` file and returns an additive `download_url` in `structured_content` (the channel weak MCP hosts can still use); the embedded resource is still sent unless `file_store.embed_resource=false`. The tool is now async. Backwards compatible — without `file_store` config the only change is `download_url: null`.
- **`build_pathfinder_file` MCP-side input pattern accepts underscore.** `_ID_PATTERN` is now `^[a-zA-Z0-9_]{1,150}$` so the documented account-model sub-payment identifier form `<hash>_I<n>` (internal trace) / `<hash>_T<n>` (token transfer) passes validation. Affects `build_pathfinder_file`, `lookup_tx_details`, `list_txs_for`, `list_tx_flows` and the other consolidated MCP tools — previously they rejected `_`-bearing ids with `Invalid tx hash`. The rejection message is also reworded to make clear it's a format check at the input boundary, not a verify finding ("…has an invalid format … This is a format check at the input boundary, NOT a verify finding"), so agents stop reaching for `verify=false` to work around a format complaint.
- **`build_pathfinder_file` docstring guidance.** `_TxSpec.id` no longer nudges callers toward the suffixed identifier unconditionally on account-model chains: bare `tx_hash` is the natural choice for the native transfer; `<hash>_I<n>` / `<hash>_T<n>` is for pointing at a specific sub-payment. `label` field descriptions tell the model not to restate attribution tags or transaction date/value (the UI already shows them) and to reserve `label` for case context. Description-only encoding-unchanged.

#### Fixed
- **MCP tool selection for "what currencies are supported?".** Weaker hosts (observed on Mistral Le Chat "Work" mode) picked `list_supported_tokens` instead of `get_statistics` and per-network-iterated empty token lists into "supports an extremely wide range of currencies". `tools.yaml` and `instructions.md` now disambiguate explicitly — `get_statistics` is THE source for supported networks; `list_supported_tokens` carries a negative cross-reference and notes that an empty list does NOT mean the network is unsupported. Description-only change.
- **Tagpack / actorpack `!include` now resolves against the repo root when called without an explicit `header_dir`.** Previously `gs tagpack validate <file>` only worked when run from the tagpack repo root. A new helper `find_pack_root` walks up ≤ 3 ancestors looking for `packs/` or a `.git` directory; the first match becomes the include `base_dir`. Explicit `header_dir` still wins; with no root found, the loader falls back to pyyaml-include's CWD-relative default.
- **Slack exception notifications now cover the MCP path.** Three gaps closed: (1) the Slack handler is now attached to the `graphsenselib.mcp` logger tree (siblings of `graphsenselib.web.app`, so handler propagation wasn't reaching them); (2) a new `ErrorLoggingMiddleware` (`mcp/error_logging.py`) registered on the FastMCP instance calls `logger.exception(...)` on any unhandled tool/resource/prompt exception before re-raising; (3) backend HTTP 5xx responses (previously wrapped as `ToolError` by `_get_json` / `_get_json_optional` and silenced) now log at `ERROR` via a new `_raise_backend_http_error` helper before raising. Caller-side errors stay silent: `ToolError`, `ResourceError`, `PromptError`, `fastmcp.exceptions.ValidationError` and `pydantic.ValidationError` are all in `_EXPECTED_MCP_ERRORS` — they're contract, not incidents, and 4xx upstream responses are model-fixable inputs (`tx not found`, `bad address`), not ops issues.
- **`build_pathfinder_file` robustness on weak MCP hosts (Mistral Le Chat).** Four behaviours that collectively kept Mistral-style hosts from rendering the tool's result correctly:
    - The docstring no longer claims the model receives the `.gs` bytes (the bytes travel in a resource channel the model cannot read; the old wording made hosts that drop the embedded resource fabricate base64 / `data:` URLs).
    - `PathfinderSpec` declares an optional `layout` field so the common LLM mistake of nesting `layout` inside `spec` no longer fails with a Pydantic `extra_forbidden` validation error — when the top-level argument is the default (`"auto"`) and `spec.layout` is set, the latter wins; explicit top-level `layout` still takes precedence.
    - The tool always appends a `TextContent` block carrying the download URL (or an "embedded in this response" line) so hosts that only render `content` and ignore `structured_content` still surface a usable response.
    - Verifier findings are folded into that same `TextContent` block under a `Warnings — fix the spec and rebuild:` section, so the original 9e44196... failure mode (warning fired in `structured_content`, host dropped it, agent shipped a broken `.gs`) cannot recur on content-only renderers.
- **Verifier `RestBackend.tx_addresses` requests `include_io=true` & `include_nonstandard_io=true`.** UTXO `inputs` / `outputs` are declared `Optional[...] = None` on the REST response model and excluded from the body when not requested (`response_model_exclude_none=True`). Without the params, the adapter returned an empty address set for every UTXO tx and the mediation check fired the misleading warning `tx involves {}` on every tx-mediated edge — even for byte-identical files that had previously passed verification. Account-model bodies carry `from_address` / `to_address` unconditionally, so the flags are no-ops there. Locked in by both a wire-level regression test on the query string and an end-to-end test that drives the adapter through a real FastAPI route with the same `response_model_exclude_none` contract.

### Web API + Python client (webapi-2.13.5)

#### Changed
- **`graphsenselib.convert.gs_files` hierarchical layout output has changed shape.** Downstream consumers that call `apply_hierarchical_layout` directly or build `.gs` files via `GsBuilder` and depend on exact coordinates / byte-identical output will see drift: the layout now uses a BFS-tidy-tree (subtree-clustered), row pitch matches the Pathfinder UI defaults (`_HIER_Y_STEP` 3.0 → 2.5, `GsBuilder._ROW` 3.0 → 2.5), and multi-tx edges are de-overlapped along y instead of stacking on a single point. The decoded structure (addresses, txs, edges, ids, labels) is unchanged — only the `(x, y)` coordinates differ. See the Library section for design details.

## [2.13.4] - 2026-05-20

### Library (v2.13.4)

#### Added
- **New MCP tool `build_pathfinder_file` produces a `.gs` save file from an investigation agent's findings.** The agent passes addresses, transactions, and aggregated edges accumulated via `lookup_address` / `list_neighbors` / `list_txs_for`; the tool returns the `.gs` bytes as an MCP embedded resource (`BlobResourceContents`, MIME `application/octet-stream`, URI `file:///<filename>.gs`) so clients can hand it to the user as a downloadable attachment without feeding the blob through the model — `structured_content` carries only `{filename, summary}` (layout, counts, warnings). Layout is automatic: a new BFS-hierarchical layout (`apply_hierarchical_layout` in `src/graphsenselib/convert/gs_files/encoder.py`) runs whenever at least one node is flagged `starting_point=true` — anchors at column 0, every other node placed by hop distance with txs as stepping stones, within-level order following the spec (so writing the most relevant nodes first puts them near the top of their column); otherwise the columnar `GsBuilder` defaults apply. The docstring spells out the join semantics (a tx renders only when listed in `txs` AND referenced from `agg_edges.tx_ids`) with a worked example, and `summary.warnings` (`_collect_warnings`) flags four common authoring mistakes that render an empty/abstract graph: edges with no `txs`, edges missing `tx_ids`, `tx_ids` referencing hashes not in `txs`, and `a`/`b` endpoints not in `addresses` (advisory only, unknown-id lists truncated to ten). Input boundary uses the same conservative currency/id guards as elsewhere in `src/graphsenselib/mcp/tools/consolidated.py`. Registered in `src/graphsenselib/mcp/curation/tools.yaml` under `consolidated_tools` with `replaces: []` — net new surface, no existing tool or endpoint changed.

#### Changed
- **MCP hides the deprecated `entity` and `status` fields on every address, cluster, and raw-tag response.** Both fields are already flagged `deprecated: true` in the OpenAPI schema (`Address.entity`, `Address.status`, `Entity.entity`, `NeighborEntity.entity`, `AddressTag.entity`) and the REST surface dual-emits `entity` alongside the preferred `cluster` alias for backwards compatibility; surfacing both via MCP made the LLM double-read or pick the wrong one. `entity` and `status` are now added to `_LEGACY_ADDRESS_FIELDS`, `entity` to `_LEGACY_CLUSTER_FIELDS`, and a new `_LEGACY_TAG_FIELDS = {"entity"}` is applied to each row in `list_tags_by_address` (`src/graphsenselib/mcp/tools/consolidated.py`). REST endpoints and OpenAPI schemas are unchanged — the deprecation markers continue to advertise the field as legacy for non-MCP consumers.

#### Fixed
- **Type-checker warnings: `namedtuple("Row", ...)` calls in `tests/schema/test_apply_migrations.py` now use names that match their variables (`TransformedRow`, `RawRow`).** Pure rename — no behavioural change; clears the two `mismatched-type-name` diagnostics from `uv run ty check`.

### Web API + Python client (webapi-2.13.2)

No changes.

## [2.13.3] - 2026-05-18

### Library (v2.13.3)

#### Added
- **`tagpack sync` keeps a persistent git repo cache instead of re-cloning every run.** Previously each repo in the sync list was cloned afresh into a throwaway temp directory. Synced repos are now kept under a stable cache directory and refreshed with a `git fetch` (`_sync_repo`/`_repo_workdir` in `src/graphsenselib/tagpack/cli.py`); only changed objects are downloaded. The refresh is authoritative — `fetch` + `checkout` + `reset --hard` + `clean -fdx` — so a reused checkout is identical to a fresh clone, and a missing/corrupt/wrong-remote cache is transparently re-cloned. New `--repo-cache-dir` option overrides the location (defaults to a `graphsense_tagstore_sync_repos` folder in the system temp directory). Non-breaking: no existing option changed and sync results are unaffected.

#### Fixed
- **Delta-update hardened against Cassandra-outage corruption mid-flush.** `DbWriterMixin.apply_changes` now also retries `Unavailable` and `NoHostAvailable` (previously only `WriteTimeout`/`OperationTimedOut`), so a recoverable database outage is waited out — bounded by `stop_after_attempt` — instead of aborting a half-flushed batch and leaving the keyspace inconsistent; statements are bound once with literal values, so retries are idempotent. Additionally, pure auto-resume runs (no explicit `--start-block`/`--end-block`) now refuse to continue when `summary_statistics` points at a block with no matching `delta_updater_history` row — a sign the last bookkeeping write was torn — turning a silent double-count/skip into an actionable stop. New `TransformedDb.delta_updater_history_has_block` point-read backs the guard, which can be bypassed with `--disable-safety-checks`. Changes in `src/graphsenselib/db/analytics.py` and `src/graphsenselib/deltaupdate/deltaupdater.py`.

### Web API + Python client (webapi-2.13.3)

#### Added
- **API docs now describe the MCP (Model Context Protocol) interface.** A non-technical "AI assistant access (MCP)" section was added to the API description shown at the top of the Swagger UI / ReDoc pages (`API_DESCRIPTION` in `src/graphsenselib/web/app.py`). It explains, for a general audience, that the same deployment exposes an MCP endpoint at the `/mcp` path which lets AI assistants query GraphSense in natural language, and how to connect one. Docs-only and additive — no endpoint, schema, or generated-client behaviour changed.

## [2.13.2] - 2026-05-18

### Library (v2.13.2)

#### Changed
- **`.gs` save-file parser: `entity` renamed to `cluster` across the exposed interface.** `graphsenselib.convert.gs_files` now exports `GraphCluster` instead of `GraphEntity`; the structured dataclasses use `GraphData.clusters` (was `.entities`) and `GraphCluster.cluster_id` (was `.entity_id`). The `convert gs-files decode` JSON output emits `clusters`/`cluster_id`, and `summary` reports `n_clusters` (was `n_entities`). Breaking for downstream consumers of the structured output or the public dataclasses. The vendored copy in the `graphsense-python` client (`graphsense.gs_files`, used by `graphsense gs`) is synced to match.

#### Fixed
- **`tagpack insert` resolved each file's last-commit time with a separate full-history `git log` walk.** `get_uri_for_tagpack` called `list(repo.iter_commits(paths=file))` per tagpack — `O(files x history)` — and used only the newest commit. The most recent commit time of all files is now resolved in a single `git log --name-only` pass (`get_last_commit_times` in `src/graphsenselib/tagpack/tagpack.py`), and the per-file fallback uses `max_count=1` so `git rev-list` stops at the first match. Same results, applied to both `tagpack insert` and `actorpack insert`.

### Web API + Python client (webapi-2.13.2)

#### Changed
- **`graphsense gs` CLI: `.gs` parser output renamed `entity` → `cluster`** (vendored `gs_files` module synced from graphsenselib). `decode` emits `clusters`/`cluster_id`; `summary` reports `n_clusters`. See the Library entry above.

## [2.13.1] - 2026-05-13

### Library (v2.13.1)

#### Changed
- **MCP: `labels` removed from the top level of every address, cluster, and neighbor response.** The upstream REST surface attaches a quick-aggregate `labels` field alongside the structured `tag_summary`, which conflicted with `tag_summary.labels` (the renamed `label_summary`) and caused LLMs to double-count or mis-attribute tags. `labels` now appears in MCP output only inside `tag_summary` (from `lookup_address` / `list_tags_by_address`). Implemented by extending `_LEGACY_ADDRESS_FIELDS` and `_LEGACY_CLUSTER_FIELDS` in `src/graphsenselib/mcp/tools/consolidated.py`; the existing neighbor strip is unchanged.

#### Fixed
- **Tagpack reinsert was slow (~8 s per pack) due to a missing FK index.** `tag.tagpack` (FK to `tagpack.id` with `ON DELETE CASCADE`) had no index, so every `DELETE FROM tagpack` in the `--update`/`force_insert` path triggered a sequential scan of the entire `tag` table to resolve the cascade. On an 80 M-row tag table a single delete spent ~7.9 s inside the `tag_tagpack_fkey` trigger; 8 k packs took the better part of a day. Added `index=True` on `Tag.tagpack_id` in `src/graphsenselib/tagstore/db/models.py`. Existing deployments must also create the index on the live DB, e.g. `CREATE INDEX CONCURRENTLY IF NOT EXISTS tag_tagpack_idx ON tag (tagpack);`.
- **`TagStore` read-only helpers leaked an `idle in transaction` connection for the entire dispatcher run.** `get_ingested_tagpacks`, `get_ingested_actorpacks`, and `get_actor_alias_mapping` issued SELECTs through a `psycopg2` connection with `autocommit=False` and never committed or rolled back, leaving the main process holding a transaction snapshot for hours during a tagpack insert. That pinned the DB-wide `xmin` horizon (blocking autovacuum cleanup on every table) and would have stalled `CREATE INDEX CONCURRENTLY` indefinitely. Each helper now calls `self.conn.rollback()` before returning.

### Web API + Python client (webapi-2.13.0)

No changes.

## [2.13.0] 2026-05-13

### Library (v2.13.0)

#### Added
- **PySpark Delta Lake → Cassandra bulk-ingest transformation** (`src/graphsenselib/transformation/`). New CLI `graphsense-cli transformation run --env <env> --currency <c>` reads raw blockchain data from Delta Lake tables and writes it to a Cassandra raw keyspace via the `spark-cassandra-connector`. Supports BTC/LTC/BCH/ZEC (UTXO) and ETH/TRX (account) schema types; UTXO transformation derives `transaction_spending`, `transaction_spent_in`, `block_transactions`, and `tx_prefix` lookups from base transactions, account transformation handles varint binary columns. Options include `--start-block`, `--end-block`, `--create-schema`, `--raw-keyspace` override, `--delta-lake-path` override, `--local` (Spark local mode), `--debug-write-audit` (per-Spark-partition row counts and PK skew), and `--patch` for account-chain incremental runs (rejected for UTXO because spend tables are not window-local). Two-phase locking: phase 1 pins a top-block snapshot under the delta-ingest lock to avoid tearing concurrent ingest, phase 2 holds the transformed-keyspace lock for the Spark run (ingest is not blocked once phase 1 releases). New `[transformation]` extra (`pyspark>=3.5,<4.0`), separate `Dockerfile.transformation`, and Java JRE baked into the main Docker image so the main entrypoint can launch Spark without a sidecar.
- **One-off UTXO address clustering CLI** `graphsense-cli transformation cluster --env <env> --currency <c>` (`src/graphsenselib/transformation/clustering.py`). Reads transactions via point/range queries in `--chunk-size`-block chunks (default 1000), feeds them to the Rust clustering engine, and streams the resulting mapping back to `fresh_address_cluster` / `fresh_cluster_addresses` in the transformed keyspace. No PySpark dependency. Options: `--start-block`, `--end-block` (auto-detected from raw keyspace if omitted), `--concurrency` (default 100), `--write-chunk` (default 100 000). Gated behind `GRAPHSENSE_FRESH_CLUSTERING_ENABLED`; the prior PySpark clustering path was retired in favour of this one.
- **`graphsense-clustering` Rust crate** (`rust/gs_clustering/`, PyO3 + maturin) shipped as abi3 PyPI wheels. Public Python surface: `Clustering` class with `process_transactions`, `get_mapping`, `rebuild_from_mapping`, `get_diff`. New `[clustering]` extra in `pyproject.toml` (`graphsense-clustering>=0.1.0`); local checkouts build the crate from source via an `editable` `tool.uv.sources` entry.
- **Incremental fresh clustering inside UTXO delta update.** When `GRAPHSENSE_FRESH_CLUSTERING_ENABLED=true`, `run_fresh_clustering` runs once per update range (not per batch), reads only affected clusters with dense ID remapping, uses real exchange rates and address IDs from the transformed keyspace, and writes to the `fresh_*` tables. CQL moved to `TransformedDb`; raw CQL removed from update logic. Disabled by default — runtime behaviour matches develop with the env var unset (no writes, no reads, no Rust import).
- **Fresh-clustering schema and migrations.** New UTXO transformed tables `fresh_address_cluster` and `fresh_cluster_addresses`; new `fresh_cluster_id` field on the address API endpoint. Transformed-keyspace migrations are now applied on startup (`GraphsenseSchemas().apply_migrations(..., keyspace_type="transformed")`); the first transformed migration `transformed_utxo_0_to_1` ships in this release.
- **Raw UTXO tx schema additions**: `sequence`, `version`, `lock_time` projected from Delta to Cassandra and surfaced via the new transformation pipeline. New `is_rbf_signaled` BIP125 predicate in `graphsenselib.utils`.
- **Auto-catch-up of diverged sinks before forward run** (`src/graphsenselib/ingest/`). When a mixed `--sinks delta --sinks cassandra` append finds the registered sinks at different highest blocks, the runner now executes a single-sink `IngestRunner` over `[laggard_h+1, target]` for each laggard (sharing source/transformer instances and the outer lock stack) before falling through to the forward run. Regression coverage in `tests/regressions/` for catch-up-vs-sync-from-start equivalence, merge-boundary chain-truth/equivalence for ETH, and replaying a `trx_raw` mid-chunk gap.
- **`--patch` mode for account-chain transformation** (also surfaced on `ingest from-node` via `merge` write-mode and shared `_run_auto_compact` helper). Lifts the empty-keyspace guard so the transformation can extend or repair an existing account / account_trx raw keyspace via PK-upsert writes; rows outside `[start-block, end-block]` are untouched. Account chains only — UTXO is rejected because spend-link tables are computed over the full block range loaded by Spark. New `--auto-compact` / `--auto-compact-last-n` options on `ingest from-node` mirror the soon-to-be-deprecated `ingest delta-lake ingest` flags.
- **Per-resource locking** across ingest, delta-update, and transformation (`src/graphsenselib/utils/locking.py`). Lock keys that previously mixed reader and writer identity (compound `{raw_ks}_{transformed_ks}`, currency-based `delta_ingest_{currency}`) are replaced with locks keyed on the actual mutated resource. New `delta_ingest_lock_name(delta_lake_path, currency)` helper makes the delta-side lock derivable from the path so transformation and ingest agree on the key without sharing config.
- **`ingest_complete` marker write-ordering and rename.** The bootstrap-marker state table introduced in 2.11.0 is now written as the **last** PySpark transformation write, so its presence is an atomic "this keyspace is usable" signal even if the run is aborted mid-stream. The table itself is renamed from `bootstrap_marker` → `ingest_complete`, the constant and row builder are centralised in `src/graphsenselib/db/`, and the configuration seed now uses the target keyspace name (not the prefix).
- **Transformation startup banner** logging env, currency / schema type, delta source (with bucket + endpoint for S3 paths), target keyspace (with `(override)` marker), Cassandra nodes, block range, pinned top block, Spark mode (`local[*]` vs cluster), and patch flag — printed before the Spark session opens so cluster runs are diagnosable from the driver log alone.
- **Per-partition write audit** (`--debug-write-audit`) prints per-Spark-partition row counts and partition-key skew before each Cassandra write to diagnose stragglers; adds one shuffle per write. Cassandra write metrics emitted on completion.
- **Curve `TokenExchange` events added to swap detection** (`src/graphsenselib/datatypes/abi.py`). Adds the four canonical event variants (StableSwap and CryptoSwap, plus their underlying variants) tagged `["curve", "swap"]`, so Curve pool swaps (3pool, tricrypto, …) are no longer resolved as `UNKNOWN`. Regression test covers a USDC→USDT 3pool swap.
- **UTXO delta-update cross-version regression test suite** under `tests/regressions/`. Ingests a BTC range, runs PySpark Delta Lake → Cassandra transformation, then runs the UTXO delta-updater with the local checkout and a reference release (default v2.12.3) into separate transformed keyspaces and diffs the result. Captures per-side wall time and works against arbitrary previous releases via the `RELEASE_REF` env var. Shared `lib/` package, conftest fixture factories, and slimmer per-module test files factored out across the regressions tree.
- **MCP (Model Context Protocol) server** mounted inside the existing FastAPI app at `/mcp` (override via `GS_MCP_PATH`). LLM clients (Claude Code, Claude Desktop, Cursor, custom agents) can query graphsense directly without a separate process. Auto-attached in `create_app`, `create_app_from_dict`, and `create_spec_app` via `_maybe_attach_mcp`; silent no-op when the `[mcp]` extra is not installed. Transport: streamable-http, `stateless_http=True` by default (set `GS_MCP_STATELESS_HTTP=false` to opt in to stateful). Disable entirely with `GS_MCP_ENABLED=false`. Implementation in `src/graphsenselib/mcp/`.
- **Curated MCP tool surface** driven by a positive-list YAML at `src/graphsenselib/mcp/curation/tools.yaml`. Out of FastAPI's 44 routes, 17 are surfaced (18 with `search_neighbors` configured): 11 passthroughs (`get_statistics`, `search`, `get_block`, `get_block_by_date`, `list_block_txs`, `list_tx_flows`, `get_exchange_rates`, `list_supported_tokens`, `get_actor`, `list_taxonomies`, `list_concepts`), 6 hand-written consolidated tools that collapse common chains (`lookup_address`, `lookup_cluster`, `lookup_tx_details`, `list_neighbors`, `list_txs_for`, `list_tags_by_address`), and an optional external forward to the proprietary `search_neighbors` service. Curation drift is caught at boot and via the CI gate `graphsense-cli mcp validate-curation`.
- **`graphsense-cli mcp validate-curation`** — CI-friendly subcommand that validates the curation YAML against the live FastAPI app (uses the minimal spec app, no DB required) and exits non-zero on drift.
- **Pathfinder deep-link instructions** for MCP clients. Server-side `instructions` (the MCP analogue of a system prompt) are sourced from `curation/instructions.md` and substituted with the configured `pathfinder_base_url` (default `https://app.iknaio.com`) so LLMs can build links like `{base}/pathfinder/btc/address/<addr>`. Override via `GS_MCP_INSTRUCTIONS` / `GS_MCP_INSTRUCTIONS_FILE` / `GS_MCP_PATHFINDER_BASE_URL`.
- **External request routing** for the MCP fan-out wrappers. By default, consolidated tools dispatch in-process via httpx `ASGITransport`; set `GS_MCP_INTERNAL_BASE_URL` to route fan-out calls through a real HTTP client so each call traverses upstream middleware. Originating MCP request headers are forwarded on every internal call in both modes.
- **New `[mcp]` extra** in `pyproject.toml` (`fastmcp>=3.2,<4.0`, `pyyaml>=6.0`, transitively pulls `[web]`). Also added to the `[all]` extra.

#### Changed
- **`block` table is now written last** in every ingest path (`src/graphsenselib/ingest/`). `get_highest_block()` reads `MAX(block_id)` from the block table as the resume marker, so a mid-chunk crash (e.g. Cassandra coordinator timeout) could otherwise advance the marker past partially-written side tables. The transformer dicts previously emitted `block` first; sinks now write it after all dependent tables land.
- **Delta auto-compact scoped to recent partitions.** `optimize.compact` now accepts a `last_n_partitions` argument and forwards it as a `partition_filters` predicate, so weekly auto-compact only rewrites partitions that could plausibly have received writes since the last run. Older raw-data partitions are immutable and no longer touched. `deltalake` bumped to **1.5.1**.
- **`graphsense-cli transformation run --s3-config NAME` is now required for S3 delta paths.** The transformation CLI no longer derives S3 credentials from the delta sink's `s3_config` field or the top-level `s3_credentials` fallback; users pick a named entry from `s3_configs` explicitly. Missing/unknown names raise an error listing the available choices.
- **Spark app name renamed** to `graphsense-bulk-ingest-{currency}-{env}` (`src/graphsenselib/transformation/factory.py`) so cluster dashboards group the new transformation runs separately from the Scala lineage.
- **Docker image**: main runtime image shrunk from **5.3 GB → 2.1 GB** while gaining the Rust clustering crate and the Java JRE needed for PySpark. Regression tests now use the main `Dockerfile` directly; the previous separate test image was retired.
- **Dependencies refreshed** (`uv.lock`); pyproject.toml constraints bumped where appropriate. See "Dependencies" below.

#### Fixed
- **`get_latest_tx_id_before_block` could restart `_next_tx_id` at 0 on a non-empty keyspace.** When the immediately preceding `block_transactions` row was missing but the `block` table had advanced past that gap, the function returned `-1` and the next allocation silently overwrote existing tx_ids. Now distinguishes a fresh keyspace from a gap in `block_transactions` and refuses to allocate at 0 when prior data is present.
- **`apply_migrations` used the wrong PK column for transformed-config tables.** The version-bump UPDATE was built with `WHERE id = …`, but transformed configuration tables key on `keyspace_name` (only raw configurations have `id`). The first transformed migration (`transformed_utxo_0_to_1`) blew up with `AttributeError: 'Row' object has no attribute 'id'`; now selects the correct PK column per keyspace type.
- **Legacy ingest UDT shape and `lock_time` naming** reconciled with the new schema fields.
- **`access_list.storageKeys` → `storage_keys`** in the PySpark transformation output (Cassandra column name).
- **Transformation runs** previously read S3 credentials from the wrong sink config; now resolved from the per-sink `s3_config` reference, with Spark packages aligned to the iknaio cluster defaults and all Cassandra nodes passed from config (not just the first).

#### Performance
- **`run_fresh_clustering` rewritten with targeted point reads** and dense ID remapping — reads only the clusters affected by the update range instead of scanning the full transformed keyspace.
- **Spark transformation throughput**: Arrow-optimized UDFs enabled, transaction writes repartitioned by partition key (not range), Cassandra writes tuned with parallel table writes, `SinglePartition` bottleneck in `tx_id` computation eliminated. Net: per-partition write audit shows balanced shards on production-sized BTC runs.

### Web API + Python client (webapi-2.13.0)

#### Added
- **`graphsense gs` CLI group** for reading `.gs` save files (Pathfinder / Graph dashboards) without installing `graphsenselib`. Subcommands: `txs FILE` and `addresses FILE` emit a uniform `{"network", "id"}` shape that pipes directly into `lookup-tx` / `lookup-address` (via the standard `--address-jq '[].id' --network-jq '[].network'` selectors), enabling one-line re-hydration of every reference in a saved graph. `decode FILE` (optionally `--raw`) and `summary FILE` round out the group. Records are deduped by `(network, id)` by default; `--no-dedupe` retains repeats.
- **`graphsense.gs_files` Python API** — pure-stdlib decoder/encoder for `.gs` files, vendored from `src/graphsenselib/convert/gs_files/` so the standalone `graphsense-python` package picks up the reader without adding `graphsenselib` as a runtime dependency. Public surface mirrors the source: `decode_gs`, `structure`, `summarize`, `to_jsonable`, `GsBuilder`, plus the typed dataclasses (`PathfinderData`, `GraphData`, …).
- **Sync tooling for the vendored module.** `clients/python/scripts/sync_gs_files.py` copies the source verbatim with a `DO NOT EDIT` header on each file; `make -C clients/python sync-gs-files` writes, `make -C clients/python check-gs-files` is the drift check. A repo-level pre-commit hook (`sync-gs-files`) runs the write step automatically when either the source dir, the vendored copy, or the sync script changes. `cli.py` is excluded from the sync — the client wires its own `rich_click`-integrated CLI in `graphsense/cli/gs.py` so it inherits the global `-f / -o / -d / --input` plumbing.

#### Changed
- `clients/python/.openapi-generator-ignore` now also covers `graphsense/gs_files/*` and `scripts/*` to keep the vendored copy and sync utilities out of the generator's overwrite path.
- **`ext.client.lookup_address` never folds the best address tag into the cluster.** The convenience client now passes `include_best_address_tag=False` when fetching the parent cluster so the cluster summary is not contaminated by the address-level best tag of the address being looked up.
- **`ext.io`** input/output plumbing cleaned up (jq selector behaviour, error handling, and dedup logic exercised by new tests in `tests/test_ext_io.py`).

### Dependencies

#### Changed
- See commit `43aa309` (`update dependencies`) and the follow-up bump in this release window. `uv.lock` regenerated.

## [2.12.6] 2026-05-11

### Library (v2.12.6)

#### Fixed
- **Erigon 3.4 emits `blockTimestamp` on per-transaction RPC objects, which the field validator rejected.** `validate_rpc_fields` in `src/graphsenselib/ingest/rpc_eth.py` raised `Unknown RPC fields ['blockTimestamp'] in transaction` and aborted ingestion against nodes on the new release. `parse_transaction_json` already receives `block_timestamp` from the enclosing block, so the per-tx copy is redundant — it is added to `_TX_BLACKLIST` rather than to the parsed key set. Logs already carried the same field in newer Erigon releases and were already blacklisted; receipts (`eth_getTransactionReceipt`) and `eth_getBlockReceipts` were verified against `erigon/3.4.1/linux-amd64/go1.25.10` and need no change. Fix in commit `d8b5d5f` (`cover all rpc fields of erigon 3.4`).

### Web API + Python client (webapi-2.12.0)

No changes.

## [2.12.5] 2026-05-08

### Library (v2.12.5)

#### Changed
- **UTXO delta-update halves its relation read fan-out.** The address- and cluster-relation phases in `src/graphsenselib/deltaupdate/update/utxo/update.py` used to fire two batches of point reads per edge — one against `{address,cluster}_incoming_relations` and one against `{address,cluster}_outgoing_relations` — to look up the same edge from both sides. Both rows carry identical payload (`no_transactions`, `estimated_value`); only the partition keys differ, and those are derived from the address/cluster ids the updater already holds. `prepare_relations_for_ingest` in `src/graphsenselib/deltaupdate/update/generic.py` now reads only the incoming row and writes the merged result to both tables; Cassandra UPSERT covers the (asserted-impossible) case where the outgoing row was missing for an existing incoming row. Mirror of the account-side fix landed in v2.12.x (`DU: build outrelations from inrelations instead of querying`, ed8fea0). Net effect: ~50 % fewer relation point reads per UTXO delta-update batch across **both** address and cluster phases.

#### Fixed
- **`address_outgoing_relations.no_transactions` (and `cluster_outgoing_relations.no_transactions`) silently failed to increment on the update branch.** In `prepare_relations_for_ingest` (`src/graphsenselib/deltaupdate/update/generic.py`), the update path wrote `outr.no_transactions + delta.no_transactions` to the incoming row but only `outr.no_transactions` to the outgoing row — the delta was dropped on the outgoing side. Long-standing: present since the initial commit of the file (`d7818eb`, "delta updater version 2"). New-edge inserts were unaffected (they wrote `delta.no_transactions` to both sides correctly), so the drift accumulated only when an existing edge received additional transactions in a later batch. Outgoing-side `no_transactions` therefore reflected the count at the edge's first appearance, not the running total. As a side effect of the read-symmetry refactor above, both writes now derive from the same `inr.no_transactions + delta.no_transactions` expression and stay in sync. Backfill of historical drift is **not** included; rows correct themselves whenever the edge is touched again, but stale values otherwise persist.

### Web API + Python client (webapi-2.12.0)

No changes.

## [2.12.4] 2026-05-08

### Library (v2.12.4)

#### Changed
- **Gunicorn worker `timeout` raised 30 → 300 s** in the Dockerfile. Wide BTC txs with `?include_heuristics=all` legitimately need more than 30 s when the tagstore is cold; the previous limit silently SIGKILL'd the worker mid-request and APISIX returned 502 around 59 s (its own default route timeout retrying once on the upstream RST).
- **`TagsService.get_tag_summaries_by_subject_ids` now logs per-phase timings** (`pg_tags`, `cassandra_cluster_ids`, `pg_best_cluster`, `digest`, `total`) at DEBUG and emits a `WARNING` when total ≥ 10 s. Future regressions in this hot path are pinpointable from logs without a profiler attach.
- **`tagpack-tool sync` now logs per-phase wall-clock at INFO.** Each sub-step (init, per-repo clone / actorpack / tagpack insert, remove duplicates, refresh views, quality metrics, cluster-mapping staleness check, cluster-mapping import) is bracketed by start/done lines via a `_timed_phase` context manager, plus a final total. Operators can now see where time goes on multi-repo runs without instrumenting by hand.

#### Fixed
- **`TagstoreDbAsync.get_best_cluster_tags_for_clusters` shipped every cluster_definer tag back to Python** (regression introduced in v2.12.1's pool-exhaustion fix). The batched SQL builder dropped the `LIMIT 1` from the singleton query and reduced in Python, which is fine when each cluster has a handful of cluster_definer tags, but pathological for a heavily-tagged cluster: with `joinedload(Tag.concepts)` (a collection), the result set grows as `cluster_tag_count × concepts_per_tag` for *each* requested cluster. Observed: **298 s for one cluster** on a wide BTC tx whose 78 inputs all mapped to the same heavily-tagged cluster (timing line: `pg_best_cluster=298.149s` out of `total=298.633s`). Rewritten as two queries: (1) `SELECT DISTINCT ON (cluster_id) cluster_id, tag_id ... ORDER BY cluster_id, confidence.level DESC` picks the winner per cluster at the DB layer with no joinedloads (result-set bounded by `len(cluster_ids)`), (2) hydrate Tag + relationships only for the winning tag_ids. Same external contract — parity tests in `tests/web/test_tag_summaries_batch_parity.py` continue to pass. Affects both call sites: `get_tag_summaries_by_subject_ids` (CoinJoin FP-suppression on wide UTXO txs) and `entities_service.list_entity_neighbors` with `include_labels=true`.

### Build / packaging

#### Fixed
- **GHCR package description shows "No description provided"** despite the Dockerfile setting `LABEL org.opencontainers.image.description`. Once buildx publishes an attestation manifest list (the default in build-push-action v5+, visible as "OS / Arch 2" on the GHCR page), the UI reads the description from the **manifest annotation**, not from the image-config LABEL. Fix in `.github/workflows/github-packages-publish.yaml`: set `DOCKER_METADATA_ANNOTATIONS_LEVELS=manifest,index` on `docker/metadata-action`, and pass both `labels: ${{ steps.meta.outputs.labels }}` and `annotations: ${{ steps.meta.outputs.annotations }}` to `docker/build-push-action`. Description text is sourced automatically from the GitHub repo description. Also bumped `docker/metadata-action` 5.0.0 → 5.10.0 (gains `outputs.annotations` + the `DOCKER_METADATA_ANNOTATIONS_LEVELS` env, both added in 5.5.0) and `docker/build-push-action` 5.0.0 → 6.19.2 (gains the `annotations` input, added in 5.1.0; v6 is a non-breaking bump that adds workflow-level build summaries).

### Web API + Python client (webapi-2.12.0)

No changes.

## [2.12.3] 2026-05-08

### Library (v2.12.3)

#### Changed
- **Cluster-mapping staleness check is now per-network.** Sampling switched from a global `LIMIT N` (which was dominated by BTC's heavy-hitter clusters and effectively starved other chains) to `ROW_NUMBER() OVER (PARTITION BY network)`, so each eligible network gets up to `--staleness-sample-size` / `--cluster-staleness-sample-size` rows independently. The auto-rerun gate now triggers when the **maximum** per-network divergence rate ≥ threshold (was: weighted overall rate), so drift on smaller chains is no longer hidden by a clean BTC sample. Total Cassandra read cost grows from `sample_size` to `N × sample_size`.

#### Fixed
- **`LabelSummary.concepts` order is now deterministic** (`sorted(...)` instead of `list(set(...))`). The previous `set`-derived ordering was hash-dependent and could differ between Python versions, causing `TagSummary` equality comparisons to flake on 3.10 vs 3.11.
- **Resource files missing from Docker image** (regression introduced in v2.12.2 when `.git/` was removed from the build context). With `include-package-data = true` but no VCS root, setuptools_scm's file finder returned an empty list, so the wheel shipped zero `*.yaml` / `*.csv` / `*.sql` / `*.proto` resources — taxonomy loading (`concepts.yaml`, `countries.csv`, `confidence.csv`) and schema loading (`*.sql`) blew up at container startup. Fixed by declaring an explicit `[tool.setuptools.package-data]` table in `pyproject.toml` so file inclusion no longer depends on a present `.git`. Verified: a no-git build now ships the same 35 data files as the with-git build.

### Build / packaging

#### Added
- **CI guard for image resource files** (`.github/workflows/docker-build.yml`). After the existing smoke build, the workflow now `docker run`s an importlib probe inside the tagged image that asserts every package whose data files load at runtime (`graphsenselib.tagpack.db`, `graphsenselib.tagpack.conf`, `graphsenselib.schema.resources`, `graphsenselib.schema.resources.migrations`, `graphsenselib.tagstore.db`, `graphsenselib.ingest.resources`) and exercises the production `_load_taxonomies(...)` code path that crashed in 2.12.2. Catches future packaging regressions at the deployed-artifact layer on every push.

### Web API + Python client (webapi-2.12.0)

No changes.

## [2.12.2] 2026-05-07

### Library (v2.12.2)

#### Added
- **Batched tag-summary lookup** for the CoinJoin/Wasabi-1.x exchange-FP-suppression heuristic. New tagstore facade `TagstoreDbAsync.get_tags_by_subjectids(subject_ids, groups, network=None)` runs a single `Tag.identifier IN (:ids)` query and returns `Dict[subject_id, List[TagPublic]]`. New service method `TagsService.get_tag_summaries_by_subject_ids(network, subject_ids, tagstore_groups, include_best_cluster_tag=False)` returns `Dict[subject_id, TagSummary]` using ≤2 Postgres queries (one for direct tags; one for cluster-definer tags via `get_best_cluster_tags_for_clusters` when requested). Cluster-id resolution runs upfront against Cassandra (separate pool) so no fan-out hits the tagstore pool.

#### Changed
- **`_any_input_is_exchange` heuristic** now calls the batched path, replacing the previous per-address `gather_bounded` over `tags_service.get_tag_summary_by_address`. Postgres traffic per heuristic check drops from `2N+1` to `≤2` queries regardless of the number of inputs.
- **`CoinJoinDbCallbacks.get_tag_summary` renamed to `get_tag_summaries`** with batched signature `(currency, [subject_ids]) -> Dict[subject_id, TagSummary]`. The only caller (`txs_service`) is updated; external code constructing `CoinJoinDbCallbacks` directly must follow.

### Build / packaging

#### Changed
- **Docker version computation moved to the host.** The Dockerfile no longer COPYs `.git/` into the image. setuptools_scm now reads `SETUPTOOLS_SCM_PRETEND_VERSION_FOR_GRAPHSENSE_LIB`, computed on the host/runner where the full worktree and tags are available. `make build-docker` and both GitHub Actions workflows (`docker-build.yml` smoke test, `github-packages-publish.yaml` deploy) compute & pass the build-arg. No `fallback_version` — builds without the arg fail loudly rather than ship a sentinel-versioned image. Fixes images being labelled `2.13.0.dev0+gdb0370179.dYYYYMMDD` even when built from a clean release tag, caused by the previous selective-COPY pattern leaving the in-container git index reporting deleted tracked files.

### Web API + Python client (webapi-2.12.0)

No changes.

## [2.12.1] 2026-05-07

### Library (v2.12.1)

#### Added
- **Cluster mapping staleness check** for `tagpack-tool`: a sample of mapped addresses (biased toward large clusters via `gs_cluster_no_addr`) is compared against the current clustering in the graph datastore, and a full cluster-mapping rerun is triggered only when divergence crosses a threshold. New flags:
  - `tagpack-tool sync --auto-rerun-cluster-mapping-with-env <env>` (with `--cluster-staleness-sample-size`, default 2000, and `--cluster-staleness-threshold`, default 0.05).
  - `tagpack-tool tagstore insert-cluster-mappings --auto-rerun-if-stale` (with `--staleness-sample-size` / `--staleness-threshold`).
  - New diagnostic command `tagpack-tool tagstore check-cluster-mapping-staleness --use-gs-lib-config-env <env>` prints a per-network divergence table without writing to the DB.

  The existing `--rerun-cluster-mapping-with-env` and `--run-cluster-mapping-with-env` flags are unchanged. Eth-like networks (ETH/TRX) are skipped by the check since `cluster_id == address_id` and drift is not possible.

- **`max_concurrency` field on `TagStoreReaderConfig`** (env: `GRAPHSENSE_TAGSTORE_READ_MAX_CONCURRENCY`) caps the number of concurrent Postgres-touching coroutines per gs-rest request. Defaults to `max(2, pool_size // 3)` so a single wide request leaves headroom for concurrent traffic; can be overridden per-deployment. A `model_validator` rejects configs where `pool_size + max_overflow < max_concurrency` at config load. The active value is read at runtime via `get_tagstore_max_concurrency()` and registered on REST startup via `set_active_tagstore_config()`.

#### Changed
- **`TagStoreReaderConfig.pool_timeout` default lowered from 300 → 10 seconds.** The previous 5-minute default turned slow tagstore queries into request-time deadlocks; 10 seconds fails fast and surfaces real saturation.

#### Fixed
- **gs-rest Postgres pool exhaustion** (root cause of the 2026-05-04 incident). Every wide tagstore-touching code path now bounds its `asyncio.gather` fan-out via a shared `gather_bounded` helper using `TagStoreReaderConfig.max_concurrency`. Sites covered:
  - `_any_input_is_exchange` heuristic (`/<currency>/txs/{hash}?include_heuristics=all` on wide BTC txs)
  - `_add_labels` (every `list_*_neighbors include_labels=true` request)
  - `list_address_neighbors` per-neighbor `get_address` gather when `include_actors=true`
  - BFS fan-out in `clusters_service` (`recursive_search`, `bfs`)
  - Per-neighbor `db.get_entity` fan-out in `list_entity_neighbors`
- **Per-call `AsyncSession` amplification** in `entities_service.list_entity_neighbors`: replaced N×3 per-neighbor tagstore calls with three batched queries (`get_best_cluster_tags_for_clusters`, `get_nr_tags_for_clusters`, `get_actors_for_clusters`) sharing one Postgres session. Per-request session demand for `pagesize=100&include_actors=true` drops from ~300 to 1.
- **Per-call session reuse** in `entities_service.get_entity`: three sequential tagstore calls now share one `AsyncSession` (was 3).

### Web API + Python client (webapi-2.12.0)

No changes.

## [2.12.0] 2026-04-07

### Library (v2.12.0)

#### Added
- **`.gs` tx-graph encoder**: new `convert/gs_files` encoder/CLI to produce `.gs` files from transactions, used to render tx-graphs on the dashboard.
- **tx_id mismatch safety check** in async Cassandra access to surface inconsistencies early.
- **`tagpack-tool sync` locking**: optional file/Redis lock (per target DB) to prevent conflicting concurrent sync runs. Disable with `--no-lock`.
- **`tagpack-tool insert` repo logging**: the final "Processed N/M TagPacks…" message and Slack failure notification now include the repo/folder name.



#### Changed
- **Versioning**: documented dev-version scheme (new `VERSIONING.md`), reworked GitHub Actions publish workflows (PyPI + GitHub Packages) and CI tagging.
- **FastAPI** dependency upgraded.
- **Cassandra retries**: more robust retry handling in both sync and async drivers.

#### Fixed
- Block-range logging restored for `ingest --info`.
- Port config docs in environment / Cassandra settings.
- PostgreSQL session fan-out issues in tagstore-backed entity, tag, and cluster services (removes per-call `AsyncSession` amplification on BFS-style queries).
- Remaining gaps in the entity → cluster transition (REST models, addresses route/service, generated Python client `Cluster`/`NeighborCluster`/`NeighborEntity` models).

### Web API + Python client (webapi-2.12.0)

#### Added
- **Python client CLI MVP** (`graphsense` command): `raw` mirror of the OpenAPI surface, convenience commands, bulk command, output formatting/IO pipes, ext client/bundlers, full docs (`docs/cli/*`, `docs/ext/*`) and a dedicated test workflow.
- Improved CLI ergonomics: `rich-click` based help (coloring, option grouping), help shown when no args are given, improved error handling, more convenience commands and tests.

#### Changed
- Documentation now advertises `uv` as the recommended install path.
- Patched remaining gaps in the entity → cluster transition (Python client `Cluster`/`NeighborCluster`/`NeighborEntity` models).

#### Fixed
- CI workflow: correct tagging of `latest` for GitHub Packages publish.

## [2.11.0] 2026-04-29

### Library (v2.11.0)

#### Added
- **New ingest pipeline**: replaced ethereum-etl and bitcoin-etl with direct batch RPC for all chains.
- **Dual-sink pipeline**: `from-node --sinks delta --sinks cassandra` ingests to both Delta Lake and Cassandra in a single pass.
- **TRX gRPC source**: replaced HTTP-based TRX ingestion with native gRPC for higher throughput.
- **UTXO prevout resolution**: verbosity 3 support for BTC/BCH; `getrawtransaction`-based input resolution for LTC/ZEC. Removes the Cassandra dependency on ingest and enables input resolution for Delta Lake ingest.
- **ETH Pectra fields**: `requestsHash`, `authorizationList`, `y_parity`, `parentBeaconBlockRoot`, `uncles`, `creationMethod`.
- **EIP-2930/4844 Cassandra fields**: `access_list` stored in Delta and Cassandra schema.
- **Named S3 configs**: per-sink S3 references via `s3_configs` in `graphsense.yaml`.
- **Config validation**: warn on unknown keys at all nesting levels instead of failing; optimal `source_max_workers` defaults per currency; new `source_max_workers` knob for tuning RPC concurrency.
- **Sink-level locking**: independent locks for Delta and Cassandra sinks; single lock for ingest+compact.
- **Sink divergence detection**: refuse to ingest when Delta and Cassandra sinks have diverged.
- **`ingest_complete` marker**: bootstrap-marker state table for keyspace auto-discovery.
- **Node-restart resilience**: HTTP RPC and Tron gRPC retries now tolerate up to ~5 minutes of node downtime.
- `ingest` module added to ty type-checking scope.

#### Changed
- UTXO addresses stored as plain text instead of custom binary encoding in delta lake. (breaking, needs delta lake re-intest from node)
- Delta Lake writes and compaction use ZSTD level 5 compression.
- Reduced Delta pre-compaction file sizes by ~10× and lowered output cache limit.
- Increased Cassandra driver heartbeat timeout to avoid spurious retries.
- Tag summary: lower weight on `darkweb` and `unknown` tags; more emphasis on high-confidence tags.
- `semver-check` now accepts full SemVer 2.0 prerelease and build-metadata identifiers.
- Registry pattern for `dump.py`, decoupled transform/sink boundary.
- Obfuscation plugin RESt: easier toggle flags for debugging
- Replaced the `cashaddress` dependency with a local implementation.

#### Performance
- Significantly sped up Tron and Ethereum ingest (parallelized source I/O, chunk-level pipelining, gRPC instead of REST for Tron, faster hex/bytes conversions, in-place sorts, merged transform passes).

### Web API + Python client (webapi-2.11.0)

#### Added
- New `/{currency}/clusters/...` endpoints (`get_cluster`, `list_cluster_addresses`,
  `list_cluster_neighbors`, `list_cluster_links`, `list_address_tags_by_cluster`,
  `list_cluster_txs`, `search_cluster_neighbors`) that supersede the
  corresponding `/entities/...` endpoints. Both sets return identical data;
  new integrations should use `/clusters/...`.
- New `cluster` field on `Address`, `Cluster`/`Entity`, and `AddressTag` response
  models. Dual-emitted alongside the existing `entity` field.
- New `Cluster`, `NeighborCluster`, `NeighborClusters`, `ClusterAddresses` types
  in the generated Python client (subclasses of the `Entity*` types, so both
  are usable during the deprecation window).
- RFC 9745 `Deprecation: true` response header, RFC 8594 `Sunset` response
  header (per-route sunset dates) on the `/entities/...` endpoints, and a
  `Link` header with `rel="deprecation"` on every deprecated route. Clients
  can detect these without parsing the OpenAPI schema.
- Written deprecation policy in the API description (visible in `/docs` and
  in the generated spec).

#### Deprecated
- `/{currency}/entities/...` endpoints — use `/{currency}/clusters/...` instead.
- `entity` field on `Address`, `Cluster`, `NeighborEntity`, and `AddressTag` —
  use `cluster` instead.
- `status` field on `Address` — legacy field, no replacement.

All deprecated surfaces continue to work; see the "Deprecation policy" section
of the API description for the support window.

## [2.10.7] 2026-04-17

### Library (v2.10.7)

#### Fixed
- loading tags with invalid tron addresses failed with unhandled error


## [2.10.6] 2026-04-17

### Library (v2.10.6)

#### Changed
- improved tag validation output (stdout)

#### Fixed
- reduced false positive rate for coinjoin detection module.
- fixed disalignment of tag validation and db uniqueness constraints.


## [2.10.5] 2026-04-16

### Library (v2.10.5)

#### Fixed
- Tagpack validation now catches duplicate tags that would later violate the tagstore unique constraint after network/address normalization.
- Malformed BCH CashAddr values no longer abort processing during normalization; they are reported as warnings in validation and insert paths.

### Web API + Python client (webapi-2.10.0)
no changes

## [2.10.3] 2026-04-15

### Library (v2.10.3)

#### Fixed
- Thorbridge issue with unsuppored return shape (9a645b5557accbe5f6ba139ea637dc9315a20d9bdfedebf642a429ace19d45da)
- Swap issue with unspecified dst (b42ba68eb68bc4cff3b0f1069fd413912cc1ec0296e3e95f2c38d03bde337ced)

## [2.10.4] 2026-04-15

### Library (v2.10.4)

#### Fixed
- fix swap detection regression

### Web API + Python client (webapi-2.10.0)
no changes

## [2.10.3] 2026-04-15

### Library (v2.10.3)

#### Fixed
- Thorbridge issue with unsuppored return shape (9a645b5557accbe5f6ba139ea637dc9315a20d9bdfedebf642a429ace19d45da)
- Swap issue with unspecified dst (b42ba68eb68bc4cff3b0f1069fd413912cc1ec0296e3e95f2c38d03bde337ced)

### Web API + Python client (webapi-2.10.0)
no changes

## [2.10.2] 2026-04-15

### Library (v2.10.2)

#### Changed
- Improved retry handling for delta updates
- Sorted CoinJoin consensus sources by descending confidence for deterministic heuristics output
- Updated utxo heuristic parameters

#### Fixed
- Fixed loading all conversions when input is `root_trace`
- Fixed loading environment variables in Web subsystem (Tagstore parameters)
- thorchain nodes changed, more resilient http requests.

### Web API + Python client (webapi-2.10.0)
no changes

(The `/clusters/...` rename and `/entities/...` deprecation that previously
appeared here were merged after `webapi-v2.10.0` was tagged and ship in
`webapi-2.11.0`; see the [2.11.0] entry for details.)

## [2.10.1] 2026-04-03

### Library (v2.10.1)

#### Fixed
- Performance issues on large coinjoin txs e.g. 698a08f9d9fae6a4fde83501efd989e2b7392bbf9354ce60b921295315434a90
- Fixed heuristics caused errors on coinbase txs (no inputs)

### Web API + Python client (webapi-2.10.0)
no changes

#### Fixed
- Fixed Python client documentation examples and bad user input handling

## [2.10.0] 2026-04-02

### Library (v2.10.0)

#### Added
- Coinjoin detection heuristics for UTXO transactions
- Change address detection heuristics with configurable `include_heuristic` option (`all_change`)
- Currency safeguards for heuristics to prevent applying heuristics on unsupported networks
- Exchange tagging check for coinjoin heuristics
- Default values for ingest data configurations
- GitHub action to run examples on a regular basis
- Strict actor mapping in tagpack tool validation

#### Changed
- Tagpack tool validate by default checks actor taxonomy
- Updated dependencies

#### Fixed
- Fixed `TypeError: can't compare offset-naive and offset-aware datetimes` in exchange rates
- Fixed bad user input handling on IO access REST API

### Web API + Python client (webapi-2.10.0)

#### Added
- Heuristics for UTXO transactions (coinjoin and change detection)

#### Changed
- Removed extensions from Swagger/OpenAPI spec
- Internal service headers no longer exposed in REST API

#### Fixed
- Fixed Python client documentation examples and bad user input handling


## [2.9.12] 2026-03-25

### Library (v2.9.12)

#### Fixed
- fixed unhandled exception in only_ids parsing
- fixed loading of slack exception notification topics.

### Web API + Python client (webapi-2.9.9)

#### Fixed
- fixed (internal) header explicitly exposed in report tag endpoint


## [2.9.11] 2026-03-23

### Library (v2.9.11)
no changes

### Web API + Python client (webapi-2.9.8)

#### Fixed
- Fixed handling of "body" parameter in bulk requests of python client
- Fixed `_preload_content=False` being silently ignored in bulk requests, causing `FileNotFoundError` when streaming CSV into pandas


## [2.9.10] 2026-03-13

### Library (v2.9.10)

#### Fixed
- Fixed handling of swaps to unknown networks in utxo

### Web API + Python client (webapi-2.9.6)
no changes

## [2.9.9] 2026-03-12

### Library (v2.9.9)

#### Added
- REST startup now supports optional Tagstore schema initialization via `GSREST_ENSURE_TAGSTORE_SCHEMA_ON_STARTUP` when the Tagstore database has not been initialized yet.

#### Changed
- REST configuration can now be provided via the `web` section in `.graphsense.yaml`.
- REST `direction` query parameters remain optional but now only accept `in` or `out` when provided.
- REST API startup no longer fails when `gs-tagstore` is an optional dependency now. If it fails or is not configured a dummy tag provider is added.
- Swap queries for thorchain no longer raise errors on UTXO networks.

#### Fixed
- `graphsense-cli db block get-nr --date` no longer fails with `TypeError: can't compare offset-naive and offset-aware datetimes` when using the documented `%Y-%m-%d %H:%M:%S` input format.
- `graphsense-cli db block get-nr --date` now also accepts timezone-aware input in `%Y-%m-%d %H:%M:%S%z` format (e.g. `+00:00`).
- Testcontainer-based tests now work in Podman setups.
- Cross-chain fork handling now uses the correct address for cross-chain pubkey lookup.

### Web API + Python client (webapi-2.9.6)
#### Changed
- direction parameter for /txs endpoints are now an enum (in, out) instead of a string.
- /entities/{entity}/search is now deprecated.

## [2.9.8] 2026-02-26

### Library (v2.9.8)

#### added
- OpenAPI style-able docs with logo and better descriptions.
- Copilot repository instructions

#### changed
- `setuptools_scm` versioning scheme now uses `only-version` to support semver-style prerelease tags like `vX.Y.Z-dev.N` and avoid build-time `.dev` bump errors.
- Improved api documentation text.


### Web API + Python client (webapi-2.9.5)
no changes


## [2.9.7] 2026-02-25

### Library (v2.9.7)

#### changed
- CLI config loading now treats `web`, `tagpack-tool`, and `tagstore` as optional-config command groups, allowing these commands to run without a valid `.graphsense.yaml`.
- Top-level command detection in CLI config loading now skips global options (including `--config-file`) before resolving command-specific loading behavior.

#### added
- Integration tests for `graphsense-cli web openapi`, `graphsense-cli tagpack-tool --version`, and `graphsense-cli tagstore version` to verify behavior without a loaded GraphSense config file.

### Web API + Python client (webapi-2.9.5)
no changes

## [2.9.6] 2026-02-23

### Library (v2.9.6)

#### fixed
- Tagstore cluster mapping import: normalize pandas/numpy scalar values before PostgreSQL batch insert, preventing SQL errors like `psycopg2.errors.InvalidSchemaName: schema "np" does not exist` when `np.float64` values are present.
- Tagpack GraphSense query execution: replace warning-only handling of failed concurrent Cassandra statements with tenacity retries and hard-fail after retry exhaustion.

### Web API + Python client (webapi-2.9.5)
no changes

## [2.9.5] 2026-02-19

### Library (v2.9.5)

#### added
- Add git lfs to docker image

#### changed
- Docker image now bakes DuckDB `httpfs` extension and delta update loads `httpfs` reliably in containerized runs.~

#### fixed
- Tagstore ingest: Fix duplicate removal with different contexts

### Web API + Python client (webapi-2.9.5)

#### changed
- Changed versioning scheme

## [2.9.4] 2026-02-18

### fixed
- Fixed datetime-related regression in monitoring

## [2.9.3] 2026-02-18

### added
- Added Redis to ingest dependency group

## [2.9.2] 2026-02-18

### added
- Added Redis-based locking support via new config options `use_redis_locks` and `redis_url`

### fixed
- Fixed import chain in conversions to avoid unintended dependency from tagpacks to swaps by moving swap import to runtime

## [2.9.1] 2026-02-16

### fixed
- Fixed Python client PyPI publish action variable name

## [2.9.0] 2026-02-16

### added
- Added Python 3.12 and 3.13 support
- Added FastAPI-based graphsense-REST API module
- GSREST_DISABLE_AUTH env var to skip API key auth in openapi.json
- Added slow running regression tests

### changed
- Dropped support for Python 3.9 (EOL)
- web: Upgraded openapi generator v5 -> v7
- web: Added option to config web via graphsense.yaml
- Updated dependencies: ruff, pandas, requests, pyarrow, deltalake

### fixed
- Fix pagination page string conversion bug

## [2.8.19] 2026-02-05

### added
- UTXO receive detection for THORChain bridges
- `get_address_tx_range` for faster `list_address_txs`

### changed
- less strict tag deduplication procedure.
- updated Readme to promote uv use
- removed unused dependency aiohttp
- updated dependencies
- dropped calender versioning scheme, only semvar from now
- improved THORChain bridge matching
- improved `get_address` speed

### fixed
- token_currency detection for THORChain ETH→token swaps
- UTXO tx lookup in match_sending_transactions


## [25.11.18/2.8.18] 2026-01-28

### added
- Thorchain Bridges: Support ETH direct vault deposits where memo is in tx input data (no router logs)
- Thorchain Bridges: Validate deposit addresses by checking single outgoing neighbor is a known router
- Thorchain Bridges: Add script_hex exposure in TxValue for UTXO OP_RETURN memo parsing
- Thorchain Bridges: Use DB-first approach for UTXO networks with Thornode API fallback for older blocks

## [25.11.17/2.8.17] 2026-01-26

### added
- Faster delta updater by translating in-relations to out-relations and no balance and relation queries for new addresses.

## [25.11.16/2.8.16] 2026-01-26

### changed
- Move dependencies from tagpacks to tagstore

## [25.11.15/2.8.15] 2026-01-26

### changed
- Move dependencies from tagpacks to tagstore

## [25.11.14/2.8.14] 2026-01-26

### added
- Optional dependency group for tagstore. Tagstore remains included in tagpacks

## [25.11.13/2.8.13] 2026-01-23

### changed
- Delta updater: Restructured Cassandra and Delta Lake queries

### added
- More logging in delta updater

## [25.11.12/2.8.12] 2026-01-15

### changed
- Actorpacks: Move aliases to context field
- Improved logging in tagpack-tool: Send errors to slack; cassandra retries are now warnings, not errors

### fixed
- Tagpack insertion is now atomic - removed early commit

### added
- Support for aliases on tagpack insert
- Faster tagpack reading and validation
- --use-pyyaml flag to use legacy reader for tagpack insert and validate

## [25.11.11/2.8.11] 2025-12-17
### fixed
- Tagpack actor validation

## [25.11.10/2.8.10] 2025-12-15
### fixed
- better retry on ingest (also for prepared statements)
### changed
- cash table column lookups for requests for 10 minutes

## [25.11.9/2.8.9] 2025-12-11
### fixed
- Fix unexpected behavior of resolve_tx_id_range_by_block where min_height was ignored when larger than the current highest block. List address transaction now return an empty response if min_height>current_highest_block.

## [25.11.8/2.8.8] 2025-12-11
### added
- add concept of deposit_wallet

## [25.11.7/2.8.7] 2025-12-10
### changed
- add flag to disable strict data checks, useful for debugging and testing

## [25.11.6/2.8.6] 2025-12-10
### changed
- Account ingest now always resyncs the last to batches, for easier error recovery.
### fixed
- fix traces not found handling.

## [25.11.5/2.8.5] 2025-12-5
### fixed
- bch spurious btc like address in tx f39592c35da4260b06baa47f62a181fe95b3d7b45b5205879552b4b22c852abf

## [25.11.4/2.8.4] 2025-11-24
### fixed
- http connection issues delta lake

## [25.11.3/2.8.3] 2025-11-20
### Changes
- added fee field to accountTxs

## [25.11.2/2.8.2] 2025-11-19
### Changes
- removed unknown network warnings in tagpack validation
- actor recommendation without db connection
- new flag --auto-compact for automatic delta lake compaction on a schedule
### fixed
- delta lake connection issues when using when using union_by_name=True


## [25.11.1/2.8.1] 2025-11-13
### fixed
- fixed parsing error in enum for tag inheritance marker

## [25.11.0/2.8.0] 2025-11-06
### changed
- Tags: tag summary only propagates actors from high confidence tags
- Search: search now support more config options to select what to include
- Search: search for more address patterns eg. addresses with 0x33d0 short prefixes and postfixes, e.g. 0x33d0...8f65
- Chore: better retry handling and logging
### added
- Tags: tags are now derived from other chains if the addresses are derived from the same pubkey
- Tags: tag type attribute which is not used tag summary actor propagation (e.g. for tags like sanction lists this is useful)
- Tags: introduced attribute tags and improve tag summary actor inheritance
- Tags: new tag concepts funder, deployer, white_list, black_list, gov_white_list
- Tags: tag summary now supports transformation before digest computation (for e.g. redacting private information)
- Tags: option to avoid data leaks to slack for tag notifications
- Schema: new fields to utxo raw keyspace script_hex for inputs and outputs txinwitness for inputs
- Schema: new fields for account raw keyspace vrs (signature data)
- Schema: added migration support for cassandra schemas
- Ingest: credential support for grpc endpoints
### fixed
- error for swaps where graph is not weakly connected
- error for bridge txs with nonsensical affiliate fee data


## [25.09.7/2.7.7] 2025-10-03
### fixed
- handling of thorchain bridges that target an unsupported asset. (e.g. cd884dafc0e2294be028dfc41d3a7d043e0a36b94b112339993d753f50b27677)


## [25.09.6/2.7.6] 2025-10-03
### fixed
- handling of exotic tron transactions (on addr, TMNS5BrLWVYiNDSgHvxmuojoPEhq9cPddM and tx f0b31777dcc58cbca074380ff6f25f8495898edba2da0c43b099b3f276ae3d74)


## [25.09.5/2.7.5] 2025-10-02
### fixed
- logging instead of exception for unknown wormhole bridegeing strategy

## [25.09.4/2.7.4] 2025-09-30
### fixed
- add exponential backoff for ingest retries.

## [25.09.3/2.7.3] 2025-09-16
### fixed
- allow datetime values in lastmod of tagpack and tag, instead of only date

## [25.09.2/2.7.2] 2025-09-15
### changed
- added better handling for thorchain bridge
- updated btc/eth-etl dependencies (added new fields txinwitness, vrs)

### added
- code to compute pubkey from vrs eth
- typing checks via ty


## [25.09.1/2.7.1] 2025-09-05
### changed
- added retry logic for bridging requests

## [25.09.0/2.7.0] 2025-09-04
### added
- added services layer form gs-rest
- added tagpack-tool and gs-tagstore-cli functionality (See Readme)
### changed
- improved swaps and bridge decoding support


## [25.08.0/2.6.0] 2025-08-07
### added
- bridging support to conversions endpoint
- moved database access to gslib from gs-rest

### changed
- renamed swap extra dependencies to conversions
- support for python 3.11

### fixed
- uniform tx id handling in rest-interface

## [25.07.3/2.5.3] 2025-07-08
### added
- add optional environment to slack logging handler
- add default_environment to gs_config

## [25.07.2/2.5.2] 2025-07-04
### added
- Slack logging handler

## [25.07.1/2.5.1] 2025-06-26
### added
- monitoring monitor-raw-ingest cli command

## [25.07.0/2.5.0] 2025-06-25
### added
- some utility functions to harmonize with gs-rest
- added support for cassandra user and password authentication
### changed
- improved algo for swap detection and analysis
- added optional dependencies swaps, ingest, all

## [25.06.0/2.4.11] 2025-06-02
### added
- event signatures/decoding for swaps and trading pair creation
### changed
- change from pyScaffold -> uv, black; isort; flake8 -> ruff

## [25.03.2/2.4.10] 2025-03-28
### changed
- higher default timeout to avoid errors on big inserts

## [25.03.2/2.4.10] 2025-03-28
### changed
- higher default timeout to avoid errors on big inserts

## [25.03.1/2.4.9] 2025-03-14
### changed
- better retry handling on big inserts

## [25.03.0/2.4.8] 2025-03-07
### changed
- updated dependencies, goodconf, pydantic etc.
### added
- database tests via testcontainer
- testing of exchange rates import
- vcr for tests with web dependencies
- ruff instead of flake8, black and isort

## [25.01.0/2.4.7] 2025-01-02
### fixed
- Delta updater now marks contract addresses for eth and tron

### changed
- Updated deltalake dependency to 0.22.3

## [24.08.5/2.4.6] 2024-12-11
### fixed
- parse address for anchor output

## [24.08.5/2.4.5] 2024-12-11
### fixed
- allow anchor script type in btc-like currencies

## [24.08.4/2.4.4] 2024-11-11
### fixed
- delta update failed after erigon 3 update, missing reward traces

## [24.08.3/2.4.3] 2024-11-1
### fixed
- handle no tx > int32 max for trx (truncate)

## [24.08.2/2.4.2] 2024-10-31
### fixed
- allow null values in binary columns for delta tables

## [24.08.1/2.4.1] 2024-08-22
### fixed
- cleanup of print and log statements

## [24.08.0/2.4.0] 2024-08-20
### changed
- removed ingest to-csv, replacement is export to delta lake, which is more efficient
- renamed delta lake-commands ingest dump-rawdata -> ingest delta-lake ingest; ingest optimize deltalake -> ingest delta-lake optimize
- removed fs-cache helper for trx and eth delta-update, now uses delta lake directly
- removed typechecked dependency, removed disk-cache dependency

## [24.07.7/2.3.7] 2024-07-16
### fixed
- tron delta-dump: fix missing transferto_address in some tron traces

## [24.07.6/2.3.6] 2024-07-15
### fixed
- tron delta-dump freezes on grpc asyncio requests
- safer handling of ctrl-c on delta-dumps

## [24.07.5/2.3.5] 2024-07-08
### fixed
- increase timeout limit for s3 requests from the default 30s to 300s

## [24.07.4/2.3.4] 2024-07-08
### added
- Allow optimizing single delta table
### fixed
- Add timeout for grpc calls to fix freezing of trx ingest

## [24.07.3/2.3.3] 2024-07-02
### fixed
- limit compaction parallelism delta lake

## [24.07.2/2.3.2] 2024-07-02
### fixed
- evaluating tables to fix in optimize deltalake step, remove direct boto3 dep.

## [24.07.1/2.3.1] 2024-07-02
### fixed
- passing s3 credentials to boto3

## [24.07.0/2.3.0] 2024-07-02
### added
- Write raw data to delta tables on s3 or local using graphsense-cli dump-rawdata
- graphsense-cli optimize-deltalake to optimize tables of a currency (vacuum and/or compact)

## [24.02.10/2.2.10] 2024-06-17
### fixed
- Fixing release tag issue

## [24.02.9/2.2.9] 2024-06-17
### fixed
- numpy 2.0.0 problem (numpy.dtype size changed error)
### added
- cryptocompare exchange rates to have a free version again (graphsense-cli exchange-rates cryptocompare)
- graphsense-cli trace event to print prettyfied event logs for tron and eth

## [24.02.8/2.2.8] 2024-05-28
### fixed
- fixed coingecko z-cash currency key to fetch exchange rates
### added
- coinmarketcap allow configuration of api key for pro api (free is not available anymore)

## [24.02.7/2.2.7] 2024-05-28
### added
- graphsense-cli exchange-rates coingecko to allow fetching exchange rates via coingecko pro api

## [24.02.6/2.2.6] 2024-04-10
### fixed
- csv export with new version of ethereum etl 2.4

## [24.02.5/2.2.5] 2024-04-08
### fixed
- performance problem (timeouts) on fetching transactions per block for utxo currencies.

## [24.02.4/2.2.4] 2024-03-19
### fixed
- tron delta update: missing tx_hash for traces in deployment txs.

## [24.02.3/2.2.3] 2024-03-11
### changed
- Changed number of backoff blocks used in ingestion to avoid spurious data (mostly lowered)

## [24.02.2/2.2.2] 2024-03-06
### fixed
- gracefully handle inconsistencies in address relations

## [24.02.1/2.2.1] 2024-03-04
### fixed
- Warning instead of exception on ingest filelock timeout

## [24.02.0/2.2.0] 2024-03-04
### changed
- full delta updates for tron and ethereum
- block tx table to long format instead of Cassandra lists (breaking)
### fixed
- off by one error in utxo delta updates

## [24.01.2/2.1.2] 2024-02-07
### changed
- change consistency level Cassandra, consistency_level=LOCAL_QUORUM, serial_consistency_level=LOCAL_SERIAL

## [24.01.1/2.1.1] 2024-02-07
### fixed
- address.first_tx_id and last_tx_id should be long type

## [24.01/2.1.0] 2024-01-09
### added
- ingest now works stores additional details/tables in raw keyspace (tx_type, fees)
- new field for address table, zero value tx stats (eth and trx)
- graphsense-cli config get --path function to access config values for scripting
### changed
- more robust retry handling on ingest
### fixed
- minor bug with system.exit handling and slack notifications
- timestamp micro instead of milliseconds bug trx transactions

## [23.09/2.0.0] 2023-11-21
### fixed
- new pk for summary stats to avoid duplicate entries. Breaking: needs recreation of table

## [23.09/1.8.3] 2023-11-07
### fixed
- ingest default config to raw keyspace on create to avoid problems.

## [23.09/1.8.2] 2023-10-24
### fixed
- handle error missing quotes field on coinmarketcap exchange rates ingest

## [23.09/1.8.1] 2023-10-06
### fixed
- handle zcash shielded inputs in import

## [23.09/1.8.0] 2023-10-02
### Added
- added flag forward-fill-rates to allow transform even if no current rates are available (last rate avail is used)

## [23.09/1.7.6] 2023-10-06
### fixed
- fix performance degradation on because of inefficient config lookups

## [23.09/1.7.5] 2023-10-02
### fixed
- (critical) delta update only inserts coinbase txs

## [23.09/1.7.3] 2023-09-21
### fixed
- setup automatic pypi publish with github actions

## [23.09/1.7.1] 2023-09-20
### Added
- ingest/delta update test script to setup a fully functional Cassandra instance for development (script/dev-ingest.sh)
### Fixed
- fixed bug on empty output list on coinbase txs.

## [23.06/1.7.0] 2023-09-12
### Added
- delta updater support for pseudo coinbase address

## [23.06/1.6.1] 2023-09-11
### Fixed
- inconsistent db state after write timeout -> added retry logic for delta updater on write timeouts

## [23.06/1.6.0] 2023-08-18
### Added
- ingest for utxo now creates new tables for transaction references

## [23.06/1.5.0] 2023-06-12
### Added
- added cli ingest command (ingest from-node) for ethereum-like currencies [#6](https://github.com/graphsense/graphsense-ethereum-etl/issues/6)
- added cli ingest command to export node data to csv
- added cli ingest commands (ingest from-node) for btc-like currencies [#4](https://github.com/graphsense/graphsense-bitcoin-etl/issues/4)
- add ingest to parquet files as ingest output option, additional to cassandra [#2](https://github.com/graphsense/graphsense-lib/issues/2)
- alpha support for transaction-monitoring [#4](https://github.com/graphsense/graphsense-lib/issues/4)
- compatibility with tron data in raw keyspaces [#3](https://github.com/graphsense/graphsense-lib/issues/3)

### Fixed
- delta updater bug with zero value and zero fee txs in btc

## [23.03/1.4.0] 2023-03-29
### Added
- added cli command graphsense-cli db logs get-decodeable-logs to decoded logs in a given block range.
- added all event definitions to decode all USDT event logs

## [23.01/1.3.0] 2023-01-30
### Added
- added keyspace name to monitoring output
- slack notifications and cli notify endpoint
- exception notification via slack
- bash completion file generation
- enable specifying a config file (allowing mulitple configs)
- initial support for decoding eth logs
- functions to efficiently find the closest block to a given date and vice versa

### Fixed
- delta updater fixed skipped blocks
- error when data is up to date
- getting highest block with exchange rates

## [22.11/1.2.0] 2022-11-23
### Added
- Delta updater v2 for utxo currencies
- Config flag to disable delta updater
- Simple monitoring of database state
- Colorized output
- More readable logger format

### Changed
- Changed schema files to reflect the current version of the graphsense db

## [1.1.0] 2022-10-11
### Changed
- Initial release
