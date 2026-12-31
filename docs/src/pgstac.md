
PGDatabase Schema and Functions for Storing and Accessing STAC collections and items in PostgreSQL

STAC Client that uses PgSTAC available in [STAC-FastAPI](https://github.com/stac-utils/stac-fastapi)

PgSTAC requires **Postgresql>=13**, **PostGIS>=3** and **btree_gist**. Best performance will be had using PostGIS>=3.1.

### PgSTAC Settings
PgSTAC installs everything into the pgstac schema in the database. This schema must be in the search_path in the postgresql session while using pgstac.


#### PgSTAC Users
The `pgstac_admin` role is the owner of all the objects within pgstac and should be used when running things such as migrations.

The `pgstac_ingest` role has read/write privileges on all tables and should be used for data ingest or if using the transactions extension with stac-fastapi-pgstac.

The `pgstac_read` role has read only access to the items and collections, but will still be able to write to the logging tables.

You can use the roles either directly and adding a password to them or by granting them to a role you are already using.

To use directly:
```sql
ALTER ROLE pgstac_read LOGIN PASSWORD '<password>';
```

To grant pgstac permissions to a current postgresql user:
```sql
GRANT pgstac_read TO <user>;
```

#### PostGIS must be installed in `public`

PgSTAC references PostGIS functions without schema qualification and pins its own
`search_path` to `pgstac, public`, so the postgis extension has to be reachable from
there. Installing PostGIS into its own schema (`CREATE EXTENSION postgis SCHEMA postgis`)
is not supported. Installing PgSTAC against such a database now fails immediately with
a clear error rather than producing a partially created schema.

#### PgSTAC Search Path
The search_path can be set at the database level or role level or by setting within the current session. The search_path is already set if you are directly using one of the pgstac users. If you are not logging in directly as one of the pgstac users, you will need to set the search_path by adding it to the search_path of the user you are using:
```sql
ALTER ROLE <user> SET SEARCH_PATH TO pgstac, public;
```
setting the search_path on the database:
```sql
ALTER DATABASE <database> set search_path to pgstac, public;
```

In psycopg the search_path can be set by passing it as a configuration when creating your connection:
```python
kwargs={
    "options": "-c search_path=pgstac,public"
}
```

#### PgSTAC Settings Variables
There are additional variables that control the settings used for calculating and displaying context (total row count) for a search, as well as a variable to set the filter language (cql-json or cql2-json).
The context is "off" by default, and the default filter language is set to "cql2-json".

Variables can be set either by passing them in via the connection options using your connection library, setting them in the pgstac_settings table or by setting them on the Role that is used to log in to the database.

Turning "context" on can be **very** expensive on larger databases. Much of what PgSTAC does is to optimize the search of items sorted by time where only fewer than 10,000 records are returned at a time. It does this by searching for the data in chunks and is able to "short circuit" and return as soon as it has the number of records requested. Calculating the context (the total count for a query) requires a scan of all records that match the query parameters and can take a very long time. Setting "context" to auto will use database statistics to estimate the number of rows much more quickly, but for some queries, the estimate may be quite a bit off.

Example for updating the pgstac_settings table with a new value:
```sql
INSERT INTO pgstac_settings (name, value)
VALUES
    ('default_filter_lang', 'cql-json'),
    ('context', 'on')

ON CONFLICT ON CONSTRAINT pgstac_settings_pkey DO UPDATE SET value = excluded.value;
```

Alternatively, update the role:
```sql
ALTER ROLE <username> SET SEARCH_PATH to pgstac, public;
ALTER ROLE <username> SET pgstac.context TO <'on','off','auto'>;
ALTER ROLE <username> SET pgstac.context_estimated_count TO '<number of estimated rows when in auto mode that when an estimated count is less than will trigger a full count>';
ALTER ROLE <username> SET pgstac.context_estimated_cost TO '<estimated query cost from explain when in auto mode that when an estimated cost is less than will trigger a full count>';
ALTER ROLE <username> SET pgstac.context_stats_ttl TO '<an interval string ie "1 day" after which pgstac search will force recalculation of it's estimates>>';
```

The check_pgstac_settings function can be used to check what pgstac settings are being used and to check recommendations for system settings. It takes a single parameter which should be the amount of memory available on the database system.
```sql
SELECT check_pgstac_settings('16GB');
```

##### Read Only Mode
The pgstac.readonly setting can be used when using pgstac with a read replica.
Note that when pgstac.readonly is set to TRUE that pgstac is unable to use a cache for calculating the total count for context which can make use of the context extension very expensive (see notes above). In readonly mode, pgstac is also unable to register the hash that is used to store queries that can be used with geometry_search (used by titiler-pgstac). A registered hash will still be readable, but new hashes cannot be created on the read only replica, they must be registered on the main database.

#### Runtime Configurations

Runtime configuration of variables can be made with search by passing in configuration in the search json "conf" item.

Runtime configuration is available for **context**, **context_estimated_count**, **context_estimated_cost**, **context_stats_ttl**, and **nohydrate**.

The nohydrate conf item returns an unhydrated item bypassing the CPU intensive step of rehydrating data with data from the collection metadata. When using the nohydrate conf, the only fields that are respected in the fields extension are geometry and bbox.
```sql
SELECT search('{"conf":{"nohydrate":true}}');
```

#### Base Item Versioning

Items are stored dehydrated: any value that matches the collection's base item (`type`, `stac_version`, `collection` and the assets built from the collection's `item_assets`) is stripped on write and merged back on read. Every base item a collection has had is kept in the `base_items` table, and each item records which one it was dehydrated against, so editing a collection's `item_assets` or `stac_version` is safe — items already loaded still read back the way they were loaded.

- An item is dehydrated against the collection's base item as it stands at load time and tagged with the reserved top-level key `pgstac:base_item`, whose value is that base item's `base_items` id. Any `pgstac:base_item` key on an incoming item is discarded, and the tag is removed again on read, so it never appears in hydrated output.
- A collection whose base item has never changed has no `base_items` rows and its items carry no tag. The first edit to a collection's base item records both the base item the untagged items were dehydrated against and the new one; from then on the lowest id for the collection is its original base item and the highest is the current `collections.base_item`. Rows are kept for the life of the collection, so a frequently edited collection accumulates one row per edit.
- With `conf.nohydrate` the tag is part of the returned content and appears as a top-level key on exactly those features that have one. An API that hydrates client-side must fetch the base item with `collection_base_item(collection_id, base_item_id)` when the key is present and `collection_base_item(collection_id)` when it is not, and must remove the key before returning the feature.
- Deleting a collection deletes its `base_items` rows, so a collection id that is created again does not inherit them.

A dehydrated export, such as one produced by `pg_dump` or `COPY` and reloaded with `pypgstac load items --dehydrated`, is only loadable into a database that also has the source's `base_items` rows — normally the same database. Item content in such an export is specific to the base items it was stripped against, and a tag that resolves to no row is hydrated against the collection's current base item with a `WARNING`.

#### PgSTAC Partitioning
By default PgSTAC partitions data by collection (note: this is a change starting with version 0.5.0). Each collection can further be partitioned by either year or month. **Partitioning must be set up prior to loading any data!** Partitioning can be configured by setting the partition_trunc flag on a collection in the database.
```sql
UPDATE collections set partition_trunc='month' WHERE id='<collection id>';
```

In general, you should aim to keep each partition less than a few hundred thousand rows. Further partitioning (ie setting everything to 'month' when not needed to keep the partitions below a few hundred thousand rows) can be detrimental.

#### PgSTAC Indexes / Queryables

Items with a `null` geometry, which the STAC spec allows, are stored with a NULL geometry. They are returned by searches without a spatial filter, never by a spatial one (`bbox`, `intersects` or a CQL2 spatial operator), and can be found with the CQL2 filter `{"op": "isNull", "args": [{"property": "geometry"}]}`. They add nothing to partition or collection spatial extents.

By default, PgSTAC includes indexes on the id, datetime, collection, and geometry. Further indexing can be added for additional properties globally or only on particular collections by modifications to the queryables table.

The `queryables` table controls the indexes that PgSTAC will build as well as the metadata that is returned from a [STAC Queryables endpoint](https://github.com/stac-api-extensions/filter#queryables).

| Column                | Description                                                              | Type       | Example                                                                                                            |
|-----------------------|--------------------------------------------------------------------------|------------|--------------------------------------------------------------------------------------------------------------------|
| `id`                  | The id of the queryable                                                  | bigint[pk] | -                                                                                                                  |
| `name`                | The name of the property                                                 | text       | `eo:cloud_cover`                                                                                                   |
| `collection_ids`      | The collection ids that this queryable applies to                        | text[]     | `{sentinel-2-l2a,landsat-c2-l2,aster-l1t}` or `NULL`                                                               |
| `definition`          | The queryable definition of the property                                 | jsonb      | `{"title": "Cloud Cover", "type": "number", "minimum": 0, "maximum": 100}`                                         |
| `property_path`       | The keys under `content` to read, when they are not those of the name    | text[]     | `{properties,"eo:cloud cover"}` or `NULL`                                                                          |
| `property_wrapper`    | The wrapper function to use to convert the property to a searchable type | text       | A name registered in `queryable_wrappers`, or `NULL` to infer one from `definition`                                |
| `property_index_type` | The index type to use for the property                                   | text       | `BTREE`, `NULL` or other valid [PostgreSQL index type](https://www.postgresql.org/docs/current/indexes-types.html) |

Each record in the queryables table references a single property but can apply to any number of collections. If the `collection_ids` field is left as NULL, then that queryable will apply to all collections. There are constraints that allow only a single queryable record to be active per collection. If there is a queryable already set for a property field with collection_ids set to NULL, you will not be able to create a separate queryable entry that applies to that property with a specific collection as pgstac would not then be able to determine which queryable entry to use.

By default, any property may be used in filter expressions. If you wish to restrict it and only allow the queryables, you should either set the additional_properties setting variable to False or make the corresponding adjustment in the pgstac_settings table.

##### Queryable Metadata

When used with [stac-fastapi](https://stac-utils.github.io/stac-fastapi/), the metadata returned in the queryables endpoint is determined using the definition field on the `queryables` table. This is a jsonb field that will be returned as-is in the queryables response. The full queryable response for a collection will be determined by all the `queryables` records that have a match in `collection_ids` or have a NULL `collection_ids`.

If two or more collections in your catalog share a property name, but have different definitions (e.g., `platform` with different enum values), be sure to repeat the property for each collection id, each with a unique `definition`.

There is a utility SQL function that can be used to help populate the `queryables` table by looking at a sample of data for each collection. This utility can also look to the json schema for STAC extensions defined in the `stac_extensions` table.

The `stac_extensions` table contains a `url` field and a `content` field for each extension that should be introspected to compare for fields. This can either be filled in manually or by using the `pypgstac loadextensions` command included with pypgstac. This command will look at the `stac_extensions` attribute in all collections to populate the `stac_extensions` table, fetching the json content of each extension. If any urls were added manually to the stac_extensions table, it will also populate any records where the content is NULL.

Once the `stac_extensions` table has been filled in, you can run the `missing_queryables` function either for a single collection:

```sql
SELECT * FROM missing_queryables('mycollection', 5);
```

or for all collections:

```sql
SELECT * FROM missing_queryables(5);
```

The numeric argument is the approximate percent of items that should be sampled to look for fields to include. This function will look for fields in the properties of items that do not already exist in the queryables table for each collection. It will then look to see if there is a field in any definition in the stac_extensions table to populate the definition for the queryable. If no definition was found, it will use the data type of the values for that field in the sample of items to fill in a generic definition with just the field type.

In order to populate the queryables table, you can then run the following query. Note we're casting the collection id to a text array:

```sql
INSERT INTO queryables (collection_ids, name, definition, property_wrapper)
    SELECT array[collection]::text[] as collection_ids, name, definition, property_wrapper
        FROM missing_queryables('mycollection', 5)
```

If you run into conflicts due to the unique constraints on collection/name, you may need to create a temp table, make any changes to remove the conflicts, and then INSERT.

```sql
CREATE TEMP TABLE draft_queryables AS SELECT * FROM missing_queryables(5);
```

Make any edits to that table or the existing queryables, then:

```sql
INSERT INTO queryables (collection_ids, name, definition, property_wrapper) SELECT * FROM draft_queryables;
```

##### Indexing

The `queryables` table is also used to specify which item `properties` attributes to add indexes on.

To add a new global index across all collection partitions:

```sql
SELECT upsert_queryable(
    name => '<property name>',
    property_wrapper => '<property wrapper>',
    property_index_type => '<index type>'
);
```

`upsert_queryable` replaces every queryable of the same name the row passed would conflict with — a global one, or one whose `collection_ids` overlap the ones passed — and `delete_queryable(name, collection_ids)` removes one. `add_collection_to_queryable(name, collection_id)` adds a collection to an existing per-collection queryable without restating the full list, and `remove_collection_from_queryable(name, collection_id)` removes one, dropping the queryable when no collection is left, and raises if the queryable is global (use `delete_queryable`). A name and its `properties.`-prefixed spelling are one queryable for these functions and for the uniqueness check. `collection_ids` is stored sorted and deduplicated; an empty `collection_ids` argument means every collection, and `property_path`, the last argument, names the keys under `content` to read when they are not those of the name.

Property wrapper should be one of `to_int`, `to_float`, `to_tstz`, `to_text` or `to_text_array`; any other value is rejected unless it has been registered in `queryable_wrappers`, which is an admin action and requires that the function `pgstac.<name>(jsonb)` exist. A wrapper written in SQL must schema-qualify the functions it calls, because index builds run with a restricted `search_path`. If `property_wrapper` is left NULL, it is inferred from `definition`: `integer` -> `to_int`, `number` -> `to_float`, `array` -> `to_text_array`, a `format` of `date` or `date-time` -> `to_tstz`, otherwise `to_text`. A name whose first element is `assets`, `links`, `bbox`, `stac_version` or `stac_extensions` is read and indexed from the item root rather than from `properties`. The index type should almost always be `BTREE`, but can be any PostgreSQL index access method that has a default operator class for the type the wrapper returns — `GIN` for an array property read through `to_text_array`, `BRIN` for a value that correlates with physical row order. Writing the row builds the queryable's index, so an index type PostgreSQL cannot build with is rejected at that point, with PostgreSQL's own message.

**More indexes is not necessarily better.** You should only index the primary fields that are actively being used to search. Adding too many indexes can be very detrimental to performance and ingest speed. If your primary use case is delivering items sorted by datetime and you do not use the context extension, you likely will not need any further indexes.

Leave `property_index_type` set to NULL if you do not want an index set for a property.

### Search

#### Temporal Predicates

See the [OGC CQL2 standard](https://docs.ogc.org/is/21-065r2/21-065r2.html) for the temporal operators themselves and how they compare intervals. Beyond the spec, pgstac treats a timestamp (a date-time property or an instant literal) used directly as a temporal operand as that instant, and a date (a date-only literal or a property with `"format": "date"`) as the whole UTC day; used as an end of an interval, in any of its spellings (`{"interval": [a, b]}`, `"a/b"` or `[a, b]`), a timestamp is that instant and a date runs to the end of its day; `..` or an empty string leaves an end open, and a duration such as `P1D` may stand in for one end of a slash or array interval. Literals without a UTC offset are read as UTC.

The `datetime` argument of `search()` is separate from CQL2: it means the item's span, and matches every item whose `datetime`/`end_datetime` interval intersects the requested one.

### Maintenance Procedures

These are procedures that should be run periodically to make sure that statistics and constraints are kept up-to-date and validated. These can be made to run regularly using the pg_cron extension if available.
```sql
SELECT cron.schedule('0 * * * *', 'CALL validate_constraints();');
SELECT cron.schedule('10 * * * *', 'CALL analyze_items();');
```

#### Migrating a large catalog

The last step of every install and migration recalculates statistics and CHECK
constraints for every partition. On a catalog with many partitions this is the most
expensive part of the migration and it holds locks while it runs.

That work is queued rather than run inside the migration, and `pypgstac migrate` drains
the queue once the schema change has committed. Run inline it would hold a `SHARE UPDATE
EXCLUSIVE` lock on every partition until the migration committed — the same lock `ANALYZE`
takes — and deadlock against autovacuum on a busy catalog.

Search is correct as soon as the migration commits, because partition visibility is always
written synchronously; until the queue drains, the observed datetime ranges and the CHECK
constraints used for partition pruning are stale. `check_pgstac_settings()` warns while
anything is still queued.

A queued statement that fails is retried `pgstac.queue_retries` times (default 3) before it
is given up on, so a statement that lost a deadlock is not lost with it. Every attempt is
recorded in `query_queue_history` with the error that stopped it. `pypgstac migrate` reports
statements it could not run; `pypgstac runqueue` exits non-zero and names them:

```bash
pypgstac runqueue   # as a role with pgstac_admin
```

### System Checks

#### System and pgSTAC Settings
PgSTAC includes a function for checking common Postgres settings. You must pass in the amount of total memory available to get appropriate memory settings. Do note that these suggestions are merely a good first pass and figuring out the ideal parameters requires further analysis of a system and logs.
```sql
SELECT * FROM check_pgstac_settings('32GB');
```

#### Unused Indexes
Having too many indexes that do not get used can drastically hurt the performance of the database. The following query can be used to show indexes that are not getting used and should be considered for removal.
```sql
SELECT
    relname, indexrelname, idx_scan, last_idx_scan,idx_tup_read, idx_tup_fetch,
    pg_relation_size(relid) as index_bytes,
    pg_size_pretty(pg_relation_size(relid)) as index_size
FROM pg_stat_user_indexes
WHERE schemaname = 'pgstac'
ORDER BY idx_scan ASC
;
```

#### Unique id indexes

Each item partition has a unique index on `id`, which is what stops duplicate item ids. `pypgstac migrate` stops before changing the schema if a partition has lost it, and names the partition. Remove any duplicate ids from that partition, then build the index without blocking writes:

```sql
CREATE UNIQUE INDEX CONCURRENTLY <partition>_pk ON pgstac.<partition> (id);
```

If the build fails it leaves an invalid index. Drop that before trying again.

### Backup and Restore (pg_dump / pg_restore)

PgSTAC databases can be backed up and restored using standard PostgreSQL `pg_dump` and `pg_restore` tools. The custom format (`-Fc`) is recommended for flexibility and compression.

#### Dumping

Since PgSTAC installs everything into the `pgstac` schema, dump only that schema:

```bash
pg_dump -Fc --schema=pgstac -f pgstac_backup.dump mydatabase
```

This captures all tables, functions, views, indexes, and data within the `pgstac` schema.

#### Restoring with `pgstac_restore`

**Important:** `pg_restore` cannot be used directly with PgSTAC dumps. `pg_dump` sets `search_path` to empty during restore for safety, but PgSTAC SQL functions reference PostGIS functions (e.g. `st_makeenvelope`, `st_geomfromgeojson`) without schema qualification. Since PostGIS may be installed in either the `public` or `postgis` schema depending on the deployment, PgSTAC does not schema-qualify these calls. This means a raw `pg_restore` will fail when creating functions and tables that depend on PostGIS.

PgSTAC provides the `pgstac_restore` script to handle this. It installs a temporary event trigger on the target database that sets the correct `search_path` (including the detected PostGIS schema) before each DDL command, then runs `pg_restore` directly:

```bash
pgstac_restore -d target_database pgstac_backup.dump
```

The script accepts several options:

- `--create-extensions` — Create PostGIS, btree_gist, and unaccent on the target if they don't exist
- `--no-roles` — Skip ownership and privilege restoration (use when the target doesn't have `pgstac_admin`/`pgstac_read`/`pgstac_ingest` roles)
- `-d, --dbname` — Target database name (also reads `PGDATABASE`)

Common restore patterns:

```bash
# Restore into a fresh database, creating extensions, without requiring pgstac roles
pgstac_restore -d target_db --create-extensions --no-roles pgstac_backup.dump

# Restore into a database that already has extensions and pgstac roles
pgstac_restore -d target_db pgstac_backup.dump
```

After restoring, ensure the `search_path` is set on the target database or role:

```sql
ALTER DATABASE target_database SET search_path TO pgstac, public;
```

#### Notes

- Always use `--schema=pgstac` on `pg_dump` to capture only the pgstac schema.
- Do **not** use `pg_restore` directly — use `pgstac_restore` instead to handle the search_path issue.
- After restoring, you may want to run `ANALYZE` on the restored database to update planner statistics.
- Partition metadata lives in the `partition_stats` table and is included in the dump. If partitions and `partition_stats` ever get out of sync, `SELECT pgstac.sync_partition_stats();` reconciles them against the partition tree.

### Notification Triggers

You can add notification triggers alongside pgstac to get notified when items are inserted, updated, or deleted.

**Important:** Do NOT create these in the `pgstac` schema as they could be removed in future migrations.

**Note on pgSTAC's UPDATE behavior:** For performance and consistency, `update_item()` in pgSTAC uses a **DELETE+INSERT** pattern instead of a direct SQL `UPDATE`. As a result, standard `UPDATE` triggers will not fire during these operations. Applications that rely on change notifications should implement logic that accounts for this behavior.

#### Example Notification Setup

Here's an example of how to set up notification triggers for item changes:

```sql
-- Create the notification function
CREATE OR REPLACE FUNCTION notify_items_change_func()
RETURNS TRIGGER AS $$
DECLARE

BEGIN
    PERFORM pg_notify('pgstac_items_change'::text, json_build_object(
            'operation', TG_OP,
            'items', jsonb_agg(
                jsonb_build_object(
                    'collection', data.collection,
                    'id', data.id
                )
            )
        )::text
        )
        FROM data
    ;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

-- Create triggers for INSERT operations
CREATE OR REPLACE TRIGGER notify_items_change_insert
    AFTER INSERT ON pgstac.items
    REFERENCING NEW TABLE AS data
    FOR EACH STATEMENT EXECUTE FUNCTION notify_items_change_func()
;

-- Create triggers for UPDATE operations
CREATE OR REPLACE TRIGGER notify_items_change_update
    AFTER UPDATE ON pgstac.items
    REFERENCING NEW TABLE AS data
    FOR EACH STATEMENT EXECUTE FUNCTION notify_items_change_func()
;

-- Create triggers for DELETE operations
CREATE OR REPLACE TRIGGER notify_items_change_delete
    AFTER DELETE ON pgstac.items
    REFERENCING OLD TABLE AS data
    FOR EACH STATEMENT EXECUTE FUNCTION notify_items_change_func()
;
```

#### Usage

Listen for notifications:
```sql
LISTEN pgstac_items_change;
```

Payload structure:

```json
{
  "operation": "INSERT",
  "items": [
    {
      "collection": "sentinel-2-l2a",
      "id": "item-1"
    },
    {
      "collection": "sentinel-2-l2a",
      "id": "item-2"
    }
  ]
}
```

#### Customization

You may modify the function to include additional metadata, filter by collection, or use different channels. Only trigger on the `items` table, not `items_staging`.
