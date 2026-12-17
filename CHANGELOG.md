# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](http://keepachangelog.com/)
and this project adheres to [Semantic Versioning](http://semver.org/).


## [UNRELEASED]

### Fixed
- Concurrent uses of the same registered search, such as tile requests for one mosaic or identical `search()` calls, no longer wait on each other to update the usage stats in `searches`. The stats update is skipped when another transaction holds the row ([stac-fastapi-pgstac#505](https://github.com/stac-utils/stac-fastapi-pgstac/issues/505)) (src/pgstac/sql/004_search.sql).
- `search_fromhash` passes the registered search's metadata to `search_query`. Before, uses of a search registered with metadata were counted on a second `searches` row that had no metadata ([stac-fastapi-pgstac#505](https://github.com/stac-utils/stac-fastapi-pgstac/issues/505)) (src/pgstac/sql/004_search.sql).

## [v0.10.3]

### Security
- pypgstac no longer uses orjson, which has unpatched security flaws ([#500](https://github.com/stac-utils/pgstac/issues/500)). It uses Python's built-in `json` module instead, so loading items is about 20% slower (src/pypgstac).

### Changed
- pypgstac now needs pydantic 2 (2.4 or newer) and the `pydantic-settings` package, version 2. It no longer works with pydantic 1 (src/pypgstac/pyproject.toml).
- If data that pypgstac writes contains a NaN or infinite number, pypgstac now stops with an error. Before, it quietly saved `null` (src/pypgstac/src/pypgstac/db.py).
- Development tools: ruff is updated to 0.17.6, and flake8 and black, which nothing used, are removed from the dev dependencies (src/pypgstac/pyproject.toml, .pre-commit-config.yaml).

### Fixed
- pypgstac reads its `DB_*` connection settings from a `.env` file in the current directory, as it was meant to. If you have such a file, its values now take effect (src/pypgstac/src/pypgstac/db.py).
- pypgstac can now be installed alongside cachetools 6.1 or newer ([#421](https://github.com/stac-utils/pgstac/pull/421)) (src/pypgstac/pyproject.toml).
- Whole numbers too large for 64 bits keep their exact value when pypgstac reads them from the database. Before, they were rounded (src/pypgstac/src/pypgstac/db.py).
- CI runs the tests for pull requests from forks. Fork pull requests build the test images without pushing them, and run the tests on the images built from `main` (.github/workflows/continuous-integration.yml).
- The ruff pre-commit hooks no longer fail on code the formatter rewrites: the COM812 lint rule, which conflicts with ruff's formatter, is turned off (src/pypgstac/pyproject.toml).

## [v0.10.2]

### Fixed
- Paging with a `next` or `prev` token could not prune partitions or use the id index since 0.10.0; it now reads only the token's collection, by the id index (src/pgstac/sql/004_search.sql).

## [v0.10.1]

### Upgrading
- From 0.9.x, `pypgstac migrate` goes straight to 0.10.1. Read the 0.10.0 upgrading notes first.
- An upgrade now stops before changing the schema if a partition has lost its unique id index. See
  [Unique id indexes](docs/src/pgstac.md).
- An upgrade from 0.9.x now stops if a queryable's `property_path` cannot be converted, or if
  merging duplicate queryables would leave a collection without one. The error names the rows.

### Fixed
- `maintain_partitions(dropindexes => true)` dropped a partition's unique id index when the `id`
  queryable did not cover its collection, letting in duplicate ids.
- `maintain_partitions(dropindexes => true, rebuildindexes => true)` failed on an index it keeps
  when that index's queryable was limited or deleted.
- The loader picked the wrong partition for a datetime whose UTC offset changed its month or
  year, and could fail on a batch mixing offsets. Datetimes without an offset are read as UTC.
- `search()` with `limit` 2147483647 failed with `integer out of range`. A `limit` or `offset` of
  2147483647 now raises the same error as a larger value.
- `collection_search()` with `offset + limit` above 2147483647 failed with `integer out of range`.
  It now returns the rows at that offset, if any.
- A plain `pg_dump` restore failed on `collection_geom` (#493).

## [v0.10.0]

### Upgrading
- 0.10.0 is a breaking release. Upgrade pypgstac and the database together: pypgstac 0.10.x
  refuses to load into a 0.9.x database, and vice versa.
- Deploy API instances that hydrate client-side (stac-fastapi-pgstac) onto a release that
  understands the `pgstac:base_item` tag before editing `item_assets` or `stac_version` on
  a collection that already has items.
- `queryables` rows are rewritten into one stored spelling: names lose the `properties.`
  prefix, an empty `collection_ids` becomes global, rows that now conflict are reduced to
  the oldest, and `property_path` is converted from a path expression to the keys it named.
  A queryable whose `property_wrapper` is not registered, or whose index PostgreSQL cannot
  build, halts the migration until it is fixed.
- Queryables scoped to collections that no longer exist are pruned, and one scoped only to
  such collections is removed. 0.9.12's collection delete did not touch `queryables`, so these
  are the ordinary state of a long-lived catalog.
- Where two rows now conflict the older survives, completed from the one being removed rather
  than replacing it: a bare stub is usually older than a hand-configured row.
- Indexes whose definition changed — dotted names, names read from the item root, and
  definitions with no explicit wrapper — are rebuilt correctly, and the old index is left
  as an orphan until `maintain_partitions(dropindexes => true)`. Every other index is left
  alone. See [Indexing](docs/src/pgstac.md).
- Paging tokens change format and a token issued by an earlier release is no longer
  accepted. Both halves are now hex-encoded, so a collection or item id containing a colon
  can no longer make a token ambiguous. A client holding a token across the upgrade has to
  start its paging again; tokens are cursors, not durable identifiers.
- Searches return different results where the fixes below change them.

### Fixed
- Filters and sorts on `start_datetime` work again; `cql2_query()` resolves every property
  through `queryable()`, which also fixes `properties.`-prefixed spellings and `geometry`
  outside spatial operators.
  ([#452](https://github.com/stac-utils/pgstac/issues/452))
- Temporal operators honour both operands. Every `t_*` operator hardcoded the item's
  datetime span as the left operand and ignored a literal in the first position, so a
  filter on any other property silently filtered on the item datetime, and `t_overlaps`
  failed outright. Intervals on either side, property-to-property comparisons and
  date-only operands all work; a non-temporal property now raises rather than producing a
  nonsense predicate.
  ([#281](https://github.com/stac-utils/pgstac/issues/281))
- Queryables whose name contains a dot, or that name `assets`, `links`, `bbox`,
  `stac_version` or `stac_extensions`, are indexed on the path the filter actually reads.
  Such an index previously matched nothing and was duplicated on every
  `maintain_partitions()` run. A queryable with no explicit wrapper is indexed through the
  wrapper its filter uses, not `to_text`.
  ([#483](https://github.com/stac-utils/pgstac/issues/483),
  [#465](https://github.com/stac-utils/pgstac/issues/465))
- Paging no longer truncates a result set when the same item id exists in more than one
  collection, and a token whose collection id prefixes another, or whose item id contains a
  colon, can be read back. `search()` emits no paging link for an empty page, and a
  `sortby` on `geometry` no longer fails.
  ([#392](https://github.com/stac-utils/pgstac/issues/392))
- Free text search treats `-` and `+` as prefix operators only at the start of a term, so
  `q=first-generation` and `q=landsat-8` match, and a term following `AND`, `OR` or a comma
  no longer fails with `syntax error in tsquery`.
  ([#459](https://github.com/stac-utils/pgstac/issues/459))
- Deleting a collection that has items works for `pgstac_ingest` again, including through a
  direct `DELETE FROM collections`.
  ([#475](https://github.com/stac-utils/pgstac/issues/475))
- `collection_search()` returns a `prev` link whenever `offset > 0`, not only when the
  result set is larger than `limit`.
  ([#338](https://github.com/stac-utils/pgstac/issues/338))
- `run_queued_queries()` no longer records a failed statement's error against every later
  statement in the run, and warns on failure as the in-transaction form already did.
  ([#487](https://github.com/stac-utils/pgstac/issues/487))
- A migration of a populated catalog no longer deadlocks against autovacuum. Partition
  statistics and constraints were rebuilt inside the migration's transaction, holding a
  `SHARE UPDATE EXCLUSIVE` lock on every partition until it committed -- the same lock
  `ANALYZE` takes. They are queued instead, and `pypgstac migrate` drains the queue once the
  schema change has committed, so each is its own short transaction.
- A queued statement that fails is retried rather than discarded. It used to be deleted from
  the queue before it ran, so a deadlock victim was lost and the queue reported itself
  drained while the work had not been done.
- `queryable()` ignored `collection_ids` entirely, so a per-collection queryable resolved to
  whichever row had the lowest id for *every* collection — reading the property through the
  wrong wrapper and path, and leaving that collection's own index unusable.
- `maintain_partitions(dropindexes => true)` dropped a partition's unique id index, which let
  duplicate item ids into that partition. The indexes `items` itself carries are structural and
  are no longer treated as orphans.
- The upgrade aborted on a queryable naming a deleted collection, an unregistered legacy
  `property_wrapper`, or an index type PostgreSQL cannot build — sometimes, depending on whether
  the row's name happened to need rewriting. The first is pruned, and the other two now halt
  deterministically with the offending queryable named and the remedy in the hint.
- `base_items` now has a foreign key to `collections`, and `current_base_item` returns a base
  item id only when that row really holds the collection's current base item. Rewriting a
  collection's id orphaned its base items, so an item could be dehydrated against one base item
  and tagged with another — silently, because the tag still existed.
- An item whose `pgstac:base_item` is not an integer degrades to the current base item with a
  warning instead of aborting the whole search page.
- Changing a collection's `stac_version` no longer changes the `stac_version` returned for its
  existing items: each returns the version it was loaded with, through every ingest path.
  Items loaded before upgrading are not rewritten.
- `collections_trigger_func` sets its `search_path`, so editing a collection's `item_assets` or
  `stac_version` works from any `search_path` again.
- A paging token encodes both the collection and the item id, so neither can contain the
  separator and a collection whose id holds a colon no longer makes the token ambiguous.
- `search()` with `limit: 0` reached by a `prev` token handed back the same token, so a client
  following the link never advanced.
- A `limit` of the right shape but too large reports the same error as any other invalid limit
  rather than a bare integer overflow.
- `sortby_with_tiebreakers` is `STABLE`; it was marked `IMMUTABLE` while calling `STABLE` jsonb
  functions.
- A new partition is bucketed in UTC, so which one an item belongs to no longer depends on the
  timezone of the session that loaded it. **No existing partition is changed or rewritten.** A
  partition that already covers an item's datetime receives it whatever alignment that partition
  was created with, so a catalog partitioned before this release from a session that was not in
  UTC keeps working exactly as it did. Changing a collection's `partition_trunc` rebuilds its
  partitions, and that rebuild aligns them to UTC.
- Partition CHECK constraints are written with an ISO `DateStyle`. They are read back by pattern,
  which only understands that form, so under a `SQL` or `German` DateStyle a partition's bounds
  parsed as NULL — silently widening its range to unbounded and losing both partition pruning and
  its statistics. Existing constraints are re-read correctly once a partition's statistics are
  next recalculated.
- A timestamp or date with no explicit offset is read as UTC everywhere, whatever the server or
  session is set to. A literal compared against `datetime` or `end_datetime` was emitted bare and
  cast at execution, so the same filter selected different rows in different sessions, and the
  day-end of a `format: date` property was 23 or 25 hours long across a DST change.
- A bare date on its own is the whole of that day, as it already was at either end of an interval
  and as a temporal operand. `datetime=2020-01-01` previously meant the instant of midnight, so
  the same string meant two things depending on where it appeared.
- Two queryables that resolve to the same index definition share one index instead of each
  building its own, which produced byte-identical duplicates that could never be reclaimed.
- Concurrent writes to different queryable names no longer deadlock on the shared index template.
- An invalid `sortby` direction raises rather than being read as ascending; `offset` is validated
  and parsed identically by `collection_search` and `collection_search_rows`.
- A migration file is wrapped in its own transaction, so applying one with `psql -f` cannot leave
  a half-migrated database.
- Free text search accepts a quoted phrase alongside anything else. `q=landsat "sea ice"` raised
  a tsquery syntax error, and two quoted phrases in one query failed outright.
- A CQL2 `in` whose second argument is not an array, and a `between` without three arguments,
  raise instead of emitting `IN ()` or `BETWEEN x AND NULL` — the latter silently matched
  nothing. An operator given more arguments than its template takes raises instead of dropping
  the extras, which silently widened the result.
- A property used as a temporal operand must be declared temporal. Only the numeric and array
  wrappers were rejected, so a queryable declared `{"type":"string"}` was forced through
  `to_tstz` and failed at execution, on whichever rows the plan happened to evaluate.
- A registered property's declared type decides how it is compared. A `{"type":"string"}`
  queryable with no explicit wrapper fell through to a numeric heuristic when the other operand
  was a number, while the same property with an explicit `to_text` compared as text.
- An inverted `datetime` range whose ends are one day apart raises instead of producing an empty
  range, which rendered as a comparison against NULL and returned nothing.
- `collection_search` steps `prev` back from the last offset that can hold rows, so an offset
  past the end no longer walks back one empty page at a time, and `limit: 0` no longer offers a
  link to the page that produced it.
- `get_queryables('{}')` means every collection again, as `upsert_queryable` and
  `delete_queryable` already read it; it had started returning NULL.
- `content_hydrate` no longer opens a subtransaction per item. Validating the base item tag
  instead of catching the cast restores hydration to its 0.9.12 cost.
- A queryable whose name holds `%` or a parenthesised word no longer breaks ingest or
  duplicates an index on every maintenance run.
- `get_queryables()` merges `maximum` across the rows of a name; a typo took the minimum.
- `search()` honours a per-request `conf.context` when deciding whether to count matches,
  and an unsupported CQL2 operator raises instead of matching an arbitrary one.
- A `sortby` direction is no longer spliced into the `ORDER BY` as given. `parse_sort_dir`
  returned the caller's string verbatim, so a crafted direction was an injection vector; only
  `ASC` and `DESC` can now reach the generated SQL.
- Ingest evaluates `content_dehydrate` once per row instead of once per output column, and
  tile search no longer hydrates every row twice.
- The default `geometry` queryable's `$ref` points at a GeoJSON geometry
  (`https://geojson.org/schema/Feature.json#/properties/geometry`) rather than a whole
  GeoJSON Feature. A database still holding the old default definition is updated; an
  edited one is left alone.

### Changed
- `pypgstac migrate` drains the query queue before and after migrating, so an operator
  running no queue runner of their own is not left with stale statistics and constraints.
  The drain that ran inside the migration is gone: it could not report a failure without
  rolling back the upgrade with it.
- The `datetime` argument of `search()` is a closed interval: an explicit end timestamp is
  included, and a bare date at the high end runs to the end of that day rather than
  stopping at its midnight.
- A date-time property used as a *direct* temporal operand — including
  `{"property":"datetime"}` — now means the instant at that column's value, not the item's
  span, so such a filter can return fewer rows than before. The `datetime=` argument is a
  separate path and still means the span.
- A search with no `sortby`, or an empty one, orders by `datetime DESC` with the relation's
  key appended in the same direction. `collection_search()` previously defaulted to
  `id ASC`, and an ascending item search previously ended `... ASC, id DESC`, so the order
  of tied rows and the paging tokens change.
- `limit` must be a non-negative integer and `sortby` an array of `{field, direction}`
  objects; anything else raises before any SQL is built. `limit: 0` returns an empty page
  with no `next` link.
- `search()` with `conf.nohydrate` now returns the base item each item was dehydrated against
  as its `pgstac:base_item`, instead of the internal row id. A client hydrating against the
  collection's *current* base item got different content than `search()` returned for the same
  item once the collection had been edited. Clients that hydrate their own items — notably
  stac-fastapi-pgstac — must use the base item carried on the item when it is present.
- A queryable resolves against the collections the search names. A global queryable still wins
  outright; where several collection-scoped rows apply and disagree, the property is read as
  `to_text` over the keys its name denotes rather than through one collection's wrapper.
- A CQL2 operator's `args` must be an array. 0.9.12 wrapped a bare object in one, so
  `{"op":"isNull","args":{"property":"id"}}` was accepted; it now raises. Pass
  `"args": [{"property":"id"}]`.
- Queryables are managed through functions rather than by writing to the table: names are
  stored without the `properties.` prefix, `collection_ids` sorted and deduplicated, and an
  empty `collection_ids` argument means every collection. `property_path` is now a `text[]`
  of the keys a queryable reads when its name does not match them.
- A queryable with no `property_wrapper` infers one from its definition (`integer` →
  `to_int`, `number` → `to_float`, `array` → `to_text_array`, a `date` or `date-time`
  format → `to_tstz`, otherwise `to_text`), and an index type is validated by PostgreSQL
  itself when the row is written. See [Indexing](docs/src/pgstac.md).
- Writing a per-collection queryable maintains only the partitions of the collections it
  names, and deleting a collection removes it from the scope of every queryable.
- Progress, timing and trace messages are emitted at `DEBUG` instead of `NOTICE`; set
  `client_min_messages = debug1` to see them. Messages that printed a whole item row or the
  full search request are gone.
- `pypgstac load_queryables` writes through `upsert_queryable`, leaving the wrapper for the
  database to infer, and `--delete_missing` matches its scope whatever the order of the
  collection ids. Concurrent loaders into different collections no longer deadlock.
- Docker images move from Debian bullseye to trixie; the pgstac image drops plrust. CI
  actions and pre-commit hooks updated, Python 3.12 and 3.13 classifiers added, ruff
  updated to 0.16.8. The `orjson` floor rises to 3.10.7 and `pydantic` to 2.8 on Python
  3.13, the oldest releases installable there; pydantic 1.x is still supported below 3.13.

### Added
- `queue_retries`, how many times a queued statement is run before it is given up on
  (default 3). Each attempt is counted on the queue row and recorded in
  `query_queue_history`; a statement that uses up its attempts is reported with the error
  that stopped it. `pypgstac runqueue` and `pypgstac migrate` now exit non-zero and name
  those statements, where `runqueue` previously reported every failure as success.
- Base item versioning. Editing a collection no longer changes how already loaded items
  hydrate: an item carries the base item it was dehydrated against, and every base item a
  collection has had is kept for the life of the collection. See
  [Base Item Versioning](docs/src/pgstac.md).
- `upsert_queryable()`, `delete_queryable()`, `add_collection_to_queryable()` and
  `remove_collection_from_queryable()` manage queryables through functions. Concurrent
  calls for one property are serialized, so two sessions cannot commit conflicting rows.
- `queryable_wrappers`, the table of accepted `property_wrapper` names. A custom wrapper is
  registered by adding its name; `pgstac.<name>(jsonb)` must exist.
- `canonicalize_queryables()` rewrites every row into the stored spelling — what the
  migration runs, and the repair for rows written directly to the table.
- `current_base_item(cid)` returns a collection's current base item and its id.

### Removed
- `content_hydrate(items, collections, jsonb)`; use `content_hydrate(items, jsonb)`.
- `sort_sqlorderby(jsonb, boolean)` and `collection_base_item(text)` gained a trailing
  argument; the old calls still work.
- Internal helpers with no callers, and the `idxconcurrently` parameter of
  `maintain_index()` and `maintain_partition_queries()`, which could never run.

## [v0.9.12]

### Fixed
- Ingest and search contending on the partition materialized views, which every write
  refreshed and every search read.
- Deadlocks between concurrent writers, and between writers and collection deletes.
- Searches serializing on the statistics cache whenever `context` is enabled.
- Privilege handling across the `SECURITY DEFINER` functions. Only the operations that
  need ownership of pgstac's own objects are still elevated; those are no longer
  executable by `PUBLIC`, no longer run SQL supplied by their caller, and act only on
  partitions of `items`.
- `delete_collection` failing for `pgstac_ingest`.
- Partitions widened through `items_staging` losing the CHECK constraints used for
  partition pruning.
- `update_collection_extents()` overwriting a valid extent, and deriving it from sampled
  statistics rather than from the data.

### Changed
- Partition metadata is tracked on `partition_stats` instead of being derived by walking
  the partition tree on the write path. `partition_steps` is removed and `partitions` is
  now a plain view.
- `update_partition_stats` does only the work its caller will read and no longer runs
  `ANALYZE`; planner statistics come from autovacuum or `analyze_items()`.
- `pypgstac` updates partition statistics after the load transaction commits rather than
  while it still holds the load's lock.
- `maintain_index()` takes the identity of the index to build rather than the statement
  to run.
- PostGIS must be installed in the `public` schema; the install now fails clearly if it
  is not.

### Added
- Concurrency tests covering both ingest paths — the SQL staging tables and the
  `pypgstac` loader — asserting on the server's deadlock counter rather than on raised
  exceptions, which the loader's retries would otherwise hide.
- Security tests asserting which functions are elevated, who may execute them, and that
  they act only on partitions of `items`.
- Tests for the partition metadata search relies on, and for the CHECK constraints that
  make partition pruning work.
- A migration test that populates a database on the previous release, migrates it, and
  verifies nothing was lost and that ingest and search still behave.

## [v0.9.11]

### Fixed
- Fix timestamp regex in partition constraint parsing to handle fractional seconds (microseconds), preventing incorrect `(-infinity, infinity)` constraint bounds.
- Add explicit ANALYZE before `st_estimatedextent()` in `update_partition_stats` for deterministic spatial extent calculation.
- Consolidate materialized view refreshes in `update_partition_stats` to a single unconditional refresh, reducing redundant operations.
- Use `partition_sys_meta` (live VIEW) instead of `partitions` (stale MATERIALIZED VIEW) in loader `_partition_update()` for real-time partition bounds.
- Expand loader retry to 10 attempts and add `SerializationFailure`, `LockNotAvailable`, `ObjectInUse` to retryable exceptions.
- Add `before_sleep` retry handler to force partition constraint refresh on `CheckViolation`.
- Materialize `itertools.groupby` generators with `list()` before `load_partition()` to prevent silent data loss on retry.
- Use safe `item.pop('partition', None)` to avoid `KeyError` on retry.
- Inline `search_tohash` into `search_hash` to eliminate cross-function dependency that broke pg_dump/pg_restore (pg_dump orders functions alphabetically).

### Added
- `pgstac_restore` script for restoring pg_dump backups — installs a temporary event trigger to fix search_path during restore.
- Race condition tests for sequential and concurrent loader operations with new-Loader-per-item pattern.
- Search path independence tests verifying `partition_sys_meta`, `partition_stats`, `partitions`, `partitions_view`, and `partition_steps` work identically with and without `pgstac` in `search_path`.
- pg_dump/pg_restore test (`--pgdump`) validating backup and restore of a pgstac database with sample data.
- Documentation for pg_dump/pg_restore best practices with PgSTAC.

## [v0.9.10]

### Fixed
- Improved performance and correctness of partition constraint parsing.

##[v0.9.9]

### Changed
* changed container images to use non-root `user`
* fix bug where closed and broken db connections are reused.

### Fixed
* replace space-separated terms with adjacency operator in free-text search (#387)

## [v0.9.8]

### Fixed
- Allow array as q parameter for full text search


## [v0.9.7]

### Fixed
- Fix bad handling of leading +/- terms in free-text search
- Use consistent tsquery config in free-text search

## [v0.9.6]

### Added

- Add `load_queryables` function to pypgstac for loading queryables from a JSON file
- Add support for specifying collection IDs when loading queryables

### Fixed
- Added missing 0.8.6-0.9.0 migration script

## [v0.9.5]

### Changed

 - Pin to `plpygic>=0.5.0` and use `geom.ewkb` instead of `geom.wkt` when formatting items in `Loader.format_item`. Fixes (#357)

## [v0.9.4]

### Changed
 - Relax pypgstac dependencies

## [v0.9.3]

### Fixed

- Fix CI issue with tests not running
- Fix for issue with nulls in title or keywords for free text search

### Changed

- Replace hardcoded org name in CI

## [v0.9.2]

### Added

- Add limited support for free-text search in the search functions. (Fixes #293)
  - the `q` parameter is converted from the
    [OGC API - Features syntax](https://docs.ogc.org/DRAFTS/24-031.html) into a `tsquery`
    statement which is used to compare to the description, title, and keywords fields in items or collection_search
  - the text search is un-indexed and will be very slow for item-level searches!
  - Add support for Postgres 17
  - Support for adding data to the private field using the pypgstac loader

### Fixed

- Add `open=True` in `psycopg.ConnectionPool` to avoid future behavior change
- Switch from postgres `server_version` to `server_version_num` to get PG version (Fixes #300)
- Allow read-only replicas work even when the context extension is enabled (Fixes #300)
- Consistently ensure use of instantiated postgres fields when addressing with 'properties.' prefix

### Changed
- Move rust hydration to a separate repo

## [v0.9.1]

### Fixed

- Fixed double nested extent when using trigger based update collection extent. (Fixes #274)
- Fix time formatting (Fixes #275)
- Relaxes smart-open dependency check (Fixes #273)
- Switch to uv for docker image

## [v0.9.0]

### Breaking Changes

- Context Extension has been deprecated. Context is now reported using OGC Features compliant numberMatched and numberReturned
- Paging return from search using prev/next properties has been deprecated. Paging is now available in the spec compliant Links

### Added

- Add support for Casei and Accenti (Fixes #237). (Also, requires the addition of the unaccent extension)
- Add numberReturned and numberMatched fields for ItemCollection. BREAKING CHANGE: As the context extension is deprecated, this also removes the "context" item from results.
- Updated docs on automated updates of collection extents. (CLOSES #247)
- stac search now returns paging information using standards compliant links rather than prev/next properties (Fixes #265)

### Fixed

- Fixes issue when there is a None rather than an empty dictionary in hydration.
- Use "debug" log level rather than "log" to prevent growth in log messages due to differences in how client_min_messages and log_min_messages treat log levels. (Fixes #242)
- Refactor search_query and search_where functions to eliminate race condition when running identical queries. (Fixes #233)
- Fixes CQL2 Parser for Between operator (Fixes #251)
- Update PyO3 for rust hydration performance improvements.

## [v0.8.6]

### Fixed

 - Relax version requirement for smart-open (Fixes #273)
 - Use uv pip in docker build

## [v0.8.5]

### Fixed

- Fix issue when installing or migrating pgstac using a non superuser (particularly when using the default role found on RDS). (FIXES #239). Backports fix into migrations for 0.8.2, 0.8.3, and 0.8.4.
- Adds fixes/updates to documentation
- Fixes issue when using geometry with the strict queryables setting set.

## [v0.8.4]

### Fixed

- Make release deployment use postgres images without plrust
- Update versions of plrust in dockerfile (used for development, there is no plrust code yet)
- Update incremental migration tests to start at v0.3.0 rather than v0.1.9 due to a breaking change in pg_partman at version 5 that has no ability to pin a version. Migrating from prior to v0.3.0 should still work fine as long as pg_partman has not been updated on the database.

## [v0.8.3]

### Added

- Add support for arm64 to Docker images

### Fixed

- Fixes a critical bug when using the ingest_staging_upsert table or the upsert_item/upsert_items functions to update records with existing data where the existing row would get deleted, but the new row would not get added.

## [v0.8.2]

### Added

- Add support functions and tests for Collection Search
- Add configuration parameter for base_url to be able to generate absolute links
- With this release, this is only used to create links for paging in collection_search
- Adds read only mode to allow use of pgstac on read replicas
- Note: Turning on romode disables any caching (particularly when context is turned on) and does not allow to store q query hash that can be used with geometry_search.
- Add option to pypgstac loader "--usequeue" that forces use of the query queue for the loading process
- Add "pypgstac runqueue" command to run any commands that are set in the query queue

### Fixed

- Fix bug with end_datetime constraint management leading to inability to add data outside of constraints
- Fix bugs dealing with table ownership to ensure that all pgstac tables are owned by the pgstac_admin role
- Fixes issues with errors/warnings caused when doing index maintenance
- Fixes issues with errors/warnings caused with partition management
- Make sure that pgstac_ingest role always has read/write permissions on all tables
- Remove call to create_table_constraints from check_partition function. create_table_constraints was being called twice as it also gets called from update_partition_stats
- Add NOT NULL constraint to collections table (FIXES #224)
- Fix issue with indexes not getting created as the pg_admin role using SECURITY DEFINER

### Changed

- Revert pydantic requirement back to '>=1.7' and use basesettings conditionally from pydantic or pydantic.v1 to allow compatibility with pydantic 2 as well as with stac-fastapi that requires pydantic <2

## [v0.8.1]

### Fixed

- Fix issue with CI building/pushing docker images

## [v0.8.0]

### Fixed

- Revert an optimisation which limited the number of results from a search query to the number of item IDs specified in the query.
This fixes an issue where items with the same ID that are in multiple collections could be left out of search results.

### Changed

- update `pydantic` requirement to `~=2.0`
- update docker and ci workflows to build binary wheels for rust additions to pypgstac
- split docker into database service and python/rust container
- Modify scripts to auto-generate unreleased migration
- Add pre commit tasks to generate migration and to rebuild and compile pypgstac with maturin for rust
- Add private jsonb column to items and collections table to hold private metadata that should not be returned as part of a stac item
- Add generated columns to collections with the bounding box as a geometry and the datetime and end_datetime from the extents (this is to help with forthcoming work on collections search)
- Add PLRust to the Docker postgres image for forthcoming work to add optional PLRust functions for expensive json manipulation (including hydration)
- Remove default queryable for eo:cloud_cover

## [v0.7.10]

### Fixed

- Return an empty jsonb array from all_collections() when the collections table is empty, instead of NULL. Fixes #186.
- Add delete trigger to collections to clean up partition_stats records and remove any partitions. Fixes #185
- Fixes boolean casting in get_setting_bool function

## [v0.7.9]

### Fixed

- Update docker image to use postgis 3.3.3

## [v0.7.8]

### Fixed

- Fix issue with search_query not returning all fields on first use of a query. Fixes #182

## [v0.7.7]

### Fixed

- Fix migrations for 0.7.4->0.7.5 and 0.7.5->0.7.6 to use the partition_view rather than the materialized view to avoid issue with refreshing the materialized view when run in the same statement that is accessing the view. Fixes #180.

### Added

- Add a short cirucit for id searches that sets the limit to be no more than the number of ids in the filter.
- Add 'timing' configuration variable that adds a "timing" element to the return object with the amount of time that it took to return a search.
- Reduce locking when updating statistics in the search table. Use skip locked to skip updating last_used and count when there is a lock being held.

## [v0.7.6]

### Fixed

- Fix issue with checking for existing collections in queryable trigger function that prevented adding scoped queryable entries.

## [v0.7.5]

### Fixed

- Default sort not getting set when sortby not included in query with token (Fixes [#177](https://github.com/stac-utils/pgstac/issues/177))
- Fixes regression in performance between with changes for partition structure at v0.7.0. Changes the normal view for partitions and partition_steps into indexed materialized views. Adds refreshing of the views to existing triggers to make sure they stay up to date.

## [v0.7.4]

### Added

- Add --v and --vv options to scripts/test to change logging to notice / log when running tests.
- Add framework for option to cache expensive item formatting/hydrating calls. Note: this only provides functionality to add and read from the cached calls, but does not have any wiring to remove any entries from the cache.
- Update the costs for json formatting functions to 5000 to help the query planner choose to prefer using indexes on json fields.

### Fixed

- Fix bug in foreign key and unique collection detection in queryables trigger function, update tests to catch.
- Add collection id to tokens to ensure uniqueness and improve speed when looking up token values. Update tests to use the new keys. Old item id only tokens are still valid, but new results will all contain the new keys.
- Improve performance when looking for whether next/prev links should be added.
- Update Search function to remove the use of cursors and temp tables.
- Update get_token_filter to remove the use of temp tables.

## [v0.7.3]

### Fixed

- Use IF EXISTS when dropping constraints to avoid race conditions
- Rework function that finds indexes that need to be added to be added and to find functionally identical indexes better.

## [v0.7.2]

### Fixed

- Use version_parser for parsing versions in pypgstac
- Fix issue with dropping functions/procedures in 0.6.13->0.7.0 migrations
- Fix issue with CREATE OR REPLACE TRIGGER on PG 13
- Fix issue identifying duplicate indexes in maintain_partition_queries function
- Ensure that pgstac_read role has read permissions to all partitions
- Fix issue (and add tests) caused by bug in psycopg datetime types not being able to translate 'infinity', '-infinity'

## [v0.7.1]

### Fixed

- Fix permission issue when running incremental migrations.
- Make sure that pypgstac migrate runs in a single transaction
- Don't try to use concurrently when building indexes by default (this was tripping things up when using with pg_cron)
- Don't short circuit search for requests with ids (Fixes #159)
- Fix for issue with pagination when sorting by columns with nulls (Fixes #161 Fixes #152)
- Fixes issue where duplicate datetime,end_datetime index was being built.
- Fix bug in pypgstac loader when using delsert option

### Added

- Add trigger to detect duplicate configurations for name/collection combination in queryables
- Add trigger to ensure collections added to queryables exist
- Add tests for queryables triggers
- Add more tests for different pagination scenarios

## [v0.7.0]

### Added

- Reorganize code base to create clearer separation between pgstac sql code and pypgstac.
- Move Python tooling to use hatch with all python project configuration in pyproject.toml
- Rework testing framework to not rely on pypgstac or migrations. This allows to run tests on any code updates without creating a version first. If a new version has been staged, the tests will still run through all incremental migrations to make sure they pass as well.
- Add pre-commit to run formatting as well as the tests appropriate for which files have changed.
- Add a query queue to allow for deferred processing of steps that do not change the ability to get results, but enhance performance. The query queue allows to use pg_cron or similar to run tasks that are placed in the queue.
- Modify triggers to allow the use of the query queue for building indexes, adding constraints that are used solely for constraint exclusion, and updating partition and collection spatial and temporal extents. The use of the queue is controlled by the new configuration parameter "use_queue" which can be set as the pgstac.use_queue GUC or by setting in the pgstac_settings table.
- Reorganize how partitions are created and updated to maintain more metadata about partition extents and better tie the constraints to the actual temporal extent of a partition.
- Add "partitions" view that shows stats about number of records, the partition range, constraint ranges, actual date range and spatial extent of each partition.
- Add ability to automatically update the extent object on a collection using the partition metadata via triggers. This is controlled by the new configuration parameter "update_collection_extent" which can be set as the pgstac.update_collection_extent GUC or by setting in the pgstac_settings table. This can be combined with "use_queue" to defer the processing.
- Add many new tests.
- Migrations now make sure that all objects in the pgstac schema are owned by the pgstac_admin role. Functions marked as "SECURITY DEFINER" have been moved to the lower level functions responsible for creating/altering partitions and adding records to the search/search_wheres tables. This should open the door for approaches to using Row Level Security.
- Allow pypgstac loader to load data on pgstac databases that have the same major version even if minor version differs. [162] (<https://github.com/stac-utils/pgstac/issues/162>) Cherry picked from <https://github.com/stac-utils/pgstac/pull/164>.

### Fixed

- Allow empty strings in datetime intervals
- Set search_path and application_name upon connection rather than as kwargs for compatibility with RDS [156] (<https://github.com/stac-utils/pgstac/issues/156>)

## [v0.6.13]

### Fixed

- Fix issue with sorting and paging where in some circumstances the aggregation of data changed the expected order

## [v0.6.12]

### Added

- Add ability to merge enum, min, and max from queryables where collections have different values.
- Add tooling in pypgstac and pgstac to add stac_extension definitions to the database.
- Modify missing_queryables function to try to use stac_extension definitions to populate queryable definitions from the stac_extension schemas.
- Add validate_constraints procedure
- Add analyze_items procedure
- Add check_pgstac_settings function to check system and pgstac settings.

### Fixed

- Fix issue with upserts in the trigger for using the items_staging tables
- Fix for generating token query for sorting. [152] (<https://github.com/stac-utils/pgstac/pull/152>)

## [v0.6.11]

### Fixed

- update pypgstac requirements to support python 3.11 [142](https://github.com/stac-utils/pgstac/pull/142)
- rename pgstac setting `default-filter-lang` to `default_filter_lang` to allow pgstac on postgresql>=14

## [v0.6.10]

### Fixed

- Makes sure that passing in a non-existing collection does not return a queryable object.

## [v0.6.9]

### Fixed

- Set cursor_tuple_fraction to 1 in search function to let query planner know to expect the entire table result within the search function to be returned. The default cursor_tuple_fraction of .1 within that function was at times creating bad query plans leading to slow queries.

## [v0.6.8]

### Added

- Add get_queryables function to return a composite queryables json for either a single collection (text), a list of collections(text[]), or for the full repository (null::text).
- Add missing_queryables(collection text, tablesample int) function to help identify if there are any properties in a collection without entries in the queryables table. The tablesample parameter is an int <=100 that is the approximate percentage of the collection to scan to look for missing queryables rather than reading every item.
- Add missing_queryables(tablesample int) function that scans all collections using a sample of records to identify missing queryables.

## [v0.6.7]

### Added

- Add get_queryables function to return a composite queryables json for either a single collection (text), a list of collections(text[]), or for the full repository (null::text).
- Add missing_queryables(collection text, tablesample int) function to help identify if there are any properties in a collection without entries in the queryables table. The tablesample parameter is an int <=100 that is the approximate percentage of the collection to scan to look for missing queryables rather than reading every item.
- Add missing_queryables(tablesample int) function that scans all collections using a sample of records to identify missing queryables.

## [v0.6.6]

### Added

- Add support for array operators in CQL2 (a_equals, a_contains, a_contained_by, a_overlaps).
- Add check in loader to make sure that pypgstac and pgstac versions match before loading data [#123](https://github.com/stac-utils/pgstac/issues/123)

## [v0.6.5]

### Fixed

- Fix for type casting when using the "in" operator [#122](https://github.com/stac-utils/pgstac/issues/122)
- Fix failure of pypgstac load for large items [#121](https://github.com/stac-utils/pgstac/pull/121)

## [v0.6.4]

### Fixed

- Fixed casts for numeric data when a property is not in the queryables table to use the type from the incoming json filter
- Fixed issue loader grouping an unordered iterable by partition, speeding up loads of items with mixed partitions [#116](https://github.com/stac-utils/pgstac/pull/116)

## [v0.6.3]

### Fixed

- Fixed content_hydrate argument ordering which caused incorrect behavior in database hydration [#115](https://github.com/stac-utils/pgstac/pull/115)

### Added

- Skip partition updates when unnecessary, which can drastically improve large ingest performance into existing partitions. [#114](https://github.com/stac-utils/pgstac/pull/114)

## [v0.6.2]

### Fixed

- Ensure special keys are not in content when loaded [#112](https://github.com/stac-utils/pgstac/pull/112/files)

## [v0.6.1]

### Fixed

- Fix issue where using equality operator against an array was only comparing the first element of the array

## [v0.6.0]

### Fixed

- Fix function signatures for transactional functions (delete_item etc) to make sure that they are marked as volatile
- Fix function for getting start/end dates from a stac item

### Changed

- Update hydration/dehydration logic to make sure that it matches hydration/dehydration in pypgstac
- Update fields logic in pgstac to only use full paths and to match logic in stac-fastapi
- Always include id and collection on features regardless of fields setting

### Added

- Add tests to ensure that pgstac and pypgstac hydration logic is equivalent
- Add conf item to search to allow returning results without hydrating. This allows an application using pgstac to shift the CPU load of rehydrating items from the database onto the application server.
- Add "--dehydrated" option to loader to be able to load a dehydrated file (or iterable) of items such as would be output using pg_dump or postgresql copy.
- Add "--chunksize" option to loader that can split the processing of an iterable or file into chunks of n records at a time

## [v0.5.1]

### Fixed

### Changed

### Added

- Add conf item to search to allow returning results without hydrating. This allows an application using pgstac to shift the CPU load of rehydrating items from the database onto the application server.

## [v0.5.0]

Version 0.5.0 is a major refactor of how data is stored. It is recommended to start a new database from scratch and to move data over rather than to use the inbuilt migration which will be very slow for larger amounts of data.

### Fixed

### Changed

- The partition layout has been changed from being hardcoded to a partition to week to using nested partitions. The first level is by collection, for each collection, there is an attribute partition_trunc which can be set to NULL (no temporal partitions), month, or year.

- CQL1 and Query Code have been refactored to translate to CQL2 to reduce duplicated code in query parsing.

- Unused functions have been stripped from the project.

- Pypgstac has been changed to use Fire rather than Typo.

- Pypgstac has been changed to use Psycopg3 rather than Asyncpg to enable easier use as both sync and async.

- Indexing has been reworked to eliminate indexes that from logs were not being used. The global json index on properties has been removed. Indexes on individual properties can be added either globally or per collection using the new queryables table.

- Triggers for maintaining partitions have been updated to reduce lock contention and to reflect the new data layout.

- The data pager which optimizes "order by datetime" searches has been updated to get time periods from the new partition layout and partition metadata.

- Tests have been updated to reflect the many changes.

### Added

- On ingest, the content in an item is compared to the metadata available at the collection level and duplicate information is stripped out (this is primarily data in the item_assets property). Logic is added in to merge this data back in on data usage.

## [v0.4.5]

### Fixed

- Fixes support for using the intersects parameter at the base of a search (regression from changes in 0.4.4)
- Fixes issue where results for a search on id returned [None] rather than [] (regression from changes in 0.4.4)

### Changed

- Changes requirement for PostgreSQL to 13+, the triggers used to main partitions are not available to be used on partitions prior to 13 ([#90](https://github.com/stac-utils/pgstac/pull/90))
- Bump requirement for asyncpg to 0.25.0 ([#82](https://github.com/stac-utils/pgstac/pull/82))

### Added

- Added more tests.

## [v0.4.4]

### Added

- Adds support for using ids, collections, datetime, bbox, and intersects parameters separated from the filter-lang (Fixes #85)
  - Previously use of these parameters was translated into cql-json and then to SQL, so was not available when using cql2-json
  - The deprecated query parameter is still only available when filter-lang is set to cql-json

### Changed

- Add PLPGSQL for item lookups by id so that the query plan for the simple query can be cached
  - Use item_by_id function when looking up records used for paging filters
  - Add a short circuit to search to use item_by_id lookup when using the ids parameter
    - This short circuit avoids using the query cache for this simple case
    - Ordering when using the ids parameter is hard coded to return results in the same order as the array passed in (this avoids the overhead of full parsing and additional overhead to sort)

### Fixed

- Fix to make sure that filtering on the search_wheres table leverages the functional index on the hash of the query rather than on the query itself.

## [v0.4.3]

### Fixed

- Fix for optimization when using equals with json properties. Allow optimization for both "eq" and "=" (was only previously enabled for "eq")

## [v0.4.2]

### Changed

- Add support for updated CQL2 spec to use timestamp or interval key

### Fixed

- Fix for 0.3.4 -> 0.3.5 migration making sure that partitions get renamed correctly

## [v0.4.1]

### Changed

- Update `typer` to 0.4.0 to avoid clashes with `click` ([#76](https://github.com/stac-utils/pgstac/pull/76))

### Fixed

- Fix logic in getting settings to make sure that filter-lang set on query is respected. ([#77](https://github.com/stac-utils/pgstac/pull/77))
- Fix for large queries in the query cache. ([#71](https://github.com/stac-utils/pgstac/pull/71))

## [v0.4.0]

### Fixed

- Fixes syntax for IN, BETWEEN, ISNULL, and NOT in CQL 1 ([#69](https://github.com/stac-utils/pgstac/pull/69))

### Added

- Adds support for modifying settings through pgstac_settings table and by passing in 'conf' object in search json to support AWS RDS where custom user configuration settings are not allowed and changing settings on the fly for a given query.
- Adds support for CQL2-JSON ([#67](https://github.com/stac-utils/pgstac/pull/67))
  - Adds tests for all examples in <https://github.com/radiantearth/stac-api-spec/blob/f5da775080ff3ff46d454c2888b6e796ee956faf/fragments/filter/README.md>
  - filter-lang parameter controls which dialect of CQL to use
    - Adds 'default-filter-lang' setting to control what dialect to use when 'filter-lang' is not present
    - old style stac 'query' object and top level ids, collections, datetime, bbox, and intersects parameters are only available with cql-json

## [v0.3.4]

### Added

- add `geometrysearch`, `geojsonsearch` and `xyzsearch` for optimized searches for tiled requets ([#39](https://github.com/stac-utils/pgstac/pull/39))
- add `create_items` and `upsert_items` methods for bulk insert ([#39](https://github.com/stac-utils/pgstac/pull/39))

## [v0.3.3]

### Fixed

- Fixed CQL term to be "id", not "ids" ([#46](https://github.com/stac-utils/pgstac/pull/46))
- Make sure featureCollection response has empty features `[]` not `null` ([#46](https://github.com/stac-utils/pgstac/pull/46))
- Fixed bugs for `sortby` and `pagination` ([#46](https://github.com/stac-utils/pgstac/pull/46))
- Make sure pgtap errors get caught in CI ([#46](https://github.com/stac-utils/pgstac/pull/46))

## [v0.3.2]

## Fixed

- Fixed CQL term to be "collections", not "collection" ([#43](https://github.com/stac-utils/pgstac/pull/43))

## [v0.3.1]

_TODO_

## [v0.2.8]

### Added

- Type hints to pypgstac that pass mypy checks ([#18](https://github.com/stac-utils/pgstac/pull/18))

### Fixed

- Fixed issue with pypgstac loads which caused some writes to fail ([#18](https://github.com/stac-utils/pgstac/pull/18))

[v0.10.3]: https://github.com/stac-utils/pgstac/compare/v0.10.2...v0.10.3
[v0.10.2]: https://github.com/stac-utils/pgstac/compare/v0.10.1...v0.10.2
[v0.10.1]: https://github.com/stac-utils/pgstac/compare/v0.10.0...v0.10.1
[v0.10.0]: https://github.com/stac-utils/pgstac/compare/v0.9.12...v0.10.0
[v0.9.12]: https://github.com/stac-utils/pgstac/compare/v0.9.11...v0.9.12
[v0.9.11]: https://github.com/stac-utils/pgstac/compare/v0.9.10...v0.9.11
[v0.9.10]: https://github.com/stac-utils/pgstac/compare/v0.9.9...v0.9.10
[v0.9.9]: https://github.com/stac-utils/pgstac/compare/v0.9.8...v0.9.9
[v0.9.8]: https://github.com/stac-utils/pgstac/compare/v0.9.7...v0.9.8
[v0.9.7]: https://github.com/stac-utils/pgstac/compare/v0.9.6...v0.9.7
[v0.9.6]: https://github.com/stac-utils/pgstac/compare/v0.9.5...v0.9.6
[v0.9.5]: https://github.com/stac-utils/pgstac/compare/v0.9.4...v0.9.5
[v0.9.4]: https://github.com/stac-utils/pgstac/compare/v0.9.3...v0.9.4
[v0.9.3]: https://github.com/stac-utils/pgstac/compare/v0.9.2...v0.9.3
[v0.9.2]: https://github.com/stac-utils/pgstac/compare/v0.9.1...v0.9.2
[v0.9.1]: https://github.com/stac-utils/pgstac/compare/v0.9.0...v0.9.1
[v0.9.0]: https://github.com/stac-utils/pgstac/compare/v0.8.5...v0.9.0
[v0.8.5]: https://github.com/stac-utils/pgstac/compare/v0.8.4...v0.8.5
[v0.8.4]: https://github.com/stac-utils/pgstac/compare/v0.8.3...v0.8.4
[v0.8.3]: https://github.com/stac-utils/pgstac/compare/v0.8.2...v0.8.3
[v0.8.2]: https://github.com/stac-utils/pgstac/compare/v0.8.1...v0.8.2
[v0.8.1]: https://github.com/stac-utils/pgstac/compare/v0.8.0...v0.8.1
[v0.8.0]: https://github.com/stac-utils/pgstac/compare/v0.7.10...v0.8.0
[v0.7.10]: https://github.com/stac-utils/pgstac/compare/v0.7.9...v0.7.10
[v0.7.9]: https://github.com/stac-utils/pgstac/compare/v0.7.8...v0.7.9
[v0.7.8]: https://github.com/stac-utils/pgstac/compare/v0.7.7...v0.7.8
[v0.7.7]: https://github.com/stac-utils/pgstac/compare/v0.7.6...v0.7.7
[v0.7.6]: https://github.com/stac-utils/pgstac/compare/v0.7.5...v0.7.6
[v0.7.5]: https://github.com/stac-utils/pgstac/compare/v0.7.4...v0.7.5
[v0.7.4]: https://github.com/stac-utils/pgstac/compare/v0.7.3...v0.7.4
[v0.7.3]: https://github.com/stac-utils/pgstac/compare/v0.7.2...v0.7.3
[v0.7.2]: https://github.com/stac-utils/pgstac/compare/v0.7.1...v0.7.2
[v0.7.1]: https://github.com/stac-utils/pgstac/compare/v0.7.0...v0.7.1
[v0.7.0]: https://github.com/stac-utils/pgstac/compare/v0.6.13...v0.7.0
[v0.6.13]: https://github.com/stac-utils/pgstac/compare/v0.6.12...v0.6.13
[v0.6.12]: https://github.com/stac-utils/pgstac/compare/v0.6.11...v0.6.12
[v0.6.11]: https://github.com/stac-utils/pgstac/compare/v0.6.10...v0.6.11
[v0.6.10]: https://github.com/stac-utils/pgstac/compare/v0.6.9...v0.6.10
[v0.6.9]: https://github.com/stac-utils/pgstac/compare/v0.6.8...v0.6.9
[v0.6.8]: https://github.com/stac-utils/pgstac/compare/v0.6.7...v0.6.8
[v0.6.7]: https://github.com/stac-utils/pgstac/compare/v0.6.6...v0.6.7
[v0.6.6]: https://github.com/stac-utils/pgstac/compare/v0.6.5...v0.6.6
[v0.6.5]: https://github.com/stac-utils/pgstac/compare/v0.6.4...v0.6.5
[v0.6.4]: https://github.com/stac-utils/pgstac/compare/v0.6.3...v0.6.4
[v0.6.3]: https://github.com/stac-utils/pgstac/compare/v0.6.2...v0.6.3
[v0.6.2]: https://github.com/stac-utils/pgstac/compare/v0.6.1...v0.6.2
[v0.6.1]: https://github.com/stac-utils/pgstac/compare/v0.6.0...v0.6.1
[v0.6.0]: https://github.com/stac-utils/pgstac/compare/v0.5.1...v0.6.0
[v0.5.1]: https://github.com/stac-utils/pgstac/compare/v0.5.0...v0.5.1
[v0.5.0]: https://github.com/stac-utils/pgstac/compare/v0.4.5...v0.5.0
[v0.4.5]: https://github.com/stac-utils/pgstac/compare/v0.4.4...v0.4.5
[v0.4.4]: https://github.com/stac-utils/pgstac/compare/v0.4.3...v0.4.4
[v0.4.3]: https://github.com/stac-utils/pgstac/compare/v0.4.2...v0.4.3
[v0.4.2]: https://github.com/stac-utils/pgstac/compare/v0.4.1...v0.4.2
[v0.4.1]: https://github.com/stac-utils/pgstac/compare/v0.4.0...v0.4.1
[v0.4.0]: https://github.com/stac-utils/pgstac/compare/v0.3.4...v0.4.0
[v0.3.4]: https://github.com/stac-utils/pgstac/compare/v0.3.3...v0.3.4
[v0.3.3]: https://github.com/stac-utils/pgstac/compare/v0.3.2...v0.3.3
[v0.3.2]: https://github.com/stac-utils/pgstac/compare/v0.3.1...v0.3.2
[v0.3.1]: https://github.com/stac-utils/pgstac/compare/v0.3.0...v0.3.1
[v0.2.8]: https://github.com/stac-utils/pgstac/compare/ff02c9cee7bbb0a2de21530b0aeb34e823f2e95c...v0.2.8
