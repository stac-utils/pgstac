"""Tests for pypgstac."""

import json
import re
import threading
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict
from unittest import mock

import pytest
from psycopg.errors import UniqueViolation
from version_parser import Version as V

from pypgstac.db import PgstacDB, dumps, loads
from pypgstac.load import Loader, Methods, __version__, read_json

HERE = Path(__file__).parent
TEST_DATA_DIR = HERE.parent.parent / "pgstac" / "tests" / "testdata"
TEST_COLLECTIONS_JSON = TEST_DATA_DIR / "collections.json"
TEST_COLLECTIONS = TEST_DATA_DIR / "collections.ndjson"
TEST_ITEMS = TEST_DATA_DIR / "items_private.ndjson"
TEST_DEHYDRATED_ITEMS = TEST_DATA_DIR / "items.pgcopy"

S1_GRD_COLLECTION = (
    HERE / "data-files" / "hydration" / "collections" / "sentinel-1-grd.json"
)

S1_GRD_ITEM = (
    HERE
    / "data-files"
    / "hydration"
    / "raw-items"
    / "sentinel-1-grd"
    / "S1A_IW_GRDH_1SDV_20220428T034417_20220428T034442_042968_05213C.json"
)


def version_increment(source_version: str) -> str:
    source_version = re.sub("-dev$", "", source_version)
    version = V(source_version)
    return ".".join(
        map(
            str,
            [
                version.get_major_version(),
                version.get_minor_version(),
                version.get_patch_version() + 1,
            ],
        ),
    )


def test_load_collections_succeeds(loader: Loader) -> None:
    """Test pypgstac collections loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS),
        insert_mode=Methods.insert,
    )


def test_load_collections_json_succeeds(loader: Loader) -> None:
    """Test pypgstac collections loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.insert,
    )


def test_load_collections_json_duplicates_fails(loader: Loader) -> None:
    """Test pypgstac collections loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.insert,
    )
    with pytest.raises(UniqueViolation):
        loader.load_collections(
            str(TEST_COLLECTIONS_JSON),
            insert_mode=Methods.insert,
        )


def test_load_collections_json_duplicates_with_upsert(loader: Loader) -> None:
    """Test pypgstac collections loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.insert,
    )
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.upsert,
    )


def test_load_collections_json_duplicates_with_ignore(loader: Loader) -> None:
    """Test pypgstac collections loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.insert,
    )
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.ignore,
    )


def test_load_items_duplicates_fails(loader: Loader) -> None:
    """Test pypgstac collections loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS),
        insert_mode=Methods.insert,
    )
    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.insert,
    )

    with pytest.raises(UniqueViolation):
        loader.load_items(
            str(TEST_ITEMS),
            insert_mode=Methods.insert,
        )


def test_load_items_succeeds(loader: Loader) -> None:
    """Test pypgstac items loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS),
        insert_mode=Methods.upsert,
    )

    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.insert,
    )


def test_load_items_ignore_succeeds(loader: Loader) -> None:
    """Test pypgstac items ignore loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS),
        insert_mode=Methods.ignore,
    )

    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.insert,
    )

    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.ignore,
    )


def test_load_items_upsert_succeeds(loader: Loader) -> None:
    """Test pypgstac items ignore loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS),
        insert_mode=Methods.ignore,
    )

    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.insert,
    )

    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.upsert,
    )


def test_load_items_delsert_succeeds(loader: Loader) -> None:
    """Test pypgstac items ignore loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS),
        insert_mode=Methods.ignore,
    )

    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.insert,
    )

    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.delsert,
    )


def test_format_item_refuses_an_inverted_datetime_range(loader: Loader) -> None:
    """An item whose start_datetime is after its end_datetime is refused.

    create_item refuses it through stac_daterange; the loader writes the columns
    directly and so has to apply the same rule, or the item loads and no
    temporal search can ever match it.
    """
    loader.load_collections(str(TEST_COLLECTIONS), insert_mode=Methods.insert)
    item = {
        "id": "pgstac-test-inverted",
        "type": "Feature",
        "collection": "pgstac-test-collection",
        "stac_version": "1.0.0",
        "geometry": {"type": "Point", "coordinates": [0, 0]},
        "bbox": [0, 0, 0, 0],
        "links": [],
        "assets": {},
        "properties": {
            "start_datetime": "2020-06-01T00:00:00Z",
            "end_datetime": "2020-01-01T00:00:00Z",
        },
    }
    with pytest.raises(Exception, match="start_datetime must be < end_datetime"):
        loader.format_item(item)


def test_format_item_accepts_an_ordinary_range(loader: Loader) -> None:
    """The ordinary case is untouched, including a range whose ends are equal."""
    loader.load_collections(str(TEST_COLLECTIONS), insert_mode=Methods.insert)
    base = {
        "id": "pgstac-test-ordinary",
        "type": "Feature",
        "collection": "pgstac-test-collection",
        "stac_version": "1.0.0",
        "geometry": {"type": "Point", "coordinates": [0, 0]},
        "bbox": [0, 0, 0, 0],
        "links": [],
        "assets": {},
        "properties": {
            "start_datetime": "2020-01-01T00:00:00Z",
            "end_datetime": "2020-06-01T00:00:00Z",
        },
    }
    assert loader.format_item(base)["datetime"] == "2020-01-01T00:00:00.000000+00:00"
    same = dict(base)
    same["properties"] = {
        "start_datetime": "2020-01-01T00:00:00Z",
        "end_datetime": "2020-01-01T00:00:00Z",
    }
    end = loader.format_item(same)["end_datetime"]
    assert end == "2020-01-01T00:00:00.000000+00:00"


def test_partition_loads_default(loader: Loader) -> None:
    """Test pypgstac items ignore loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.ignore,
    )

    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.insert,
    )

    partitions = loader.db.query_one(
        """
        SELECT count(*) from partitions;
    """,
    )

    assert partitions == 1


def test_partition_loads_month(loader: Loader) -> None:
    """Test pypgstac items ignore loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.ignore,
    )
    if loader.db.connection is not None:
        loader.db.connection.execute(
            """
            UPDATE collections SET partition_trunc='month';
        """,
        )

    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.insert,
    )

    partitions = loader.db.query_one(
        """
        SELECT count(*) from partitions;
    """,
    )

    assert partitions == 2


def test_partition_loads_year(loader: Loader) -> None:
    """Test pypgstac items ignore loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.ignore,
    )
    if loader.db.connection is not None:
        loader.db.connection.execute(
            """
            UPDATE collections SET partition_trunc='year';
        """,
        )

    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.insert,
    )

    partitions = loader.db.query_one(
        """
        SELECT count(*) from partitions;
    """,
    )

    assert partitions == 1


def _month_partitioned(loader: Loader) -> str:
    """Load the test collections partitioned by month; return the first one's key."""
    loader.load_collections(str(TEST_COLLECTIONS_JSON), insert_mode=Methods.ignore)
    loader.db.connect().execute("UPDATE collections SET partition_trunc='month';")
    return str(loader.db.query_one("SELECT key FROM collections ORDER BY key LIMIT 1;"))


def _item(loader: Loader, id: str, dt: str) -> Dict[str, Any]:
    """A test item of the first collection with only a datetime."""
    with open(TEST_ITEMS) as f:
        item = json.loads(f.readline())
    item["id"] = id
    item["collection"] = loader.db.query_one(
        "SELECT id FROM collections ORDER BY key LIMIT 1;",
    )
    for k in ("start_datetime", "end_datetime"):
        item["properties"].pop(k, None)
    item["properties"]["datetime"] = dt
    return item


def _partition_of(loader: Loader, id: str) -> str:
    return str(
        loader.db.query_one(
            "SELECT tableoid::regclass::text FROM items WHERE id = %s;",
            [id],
        ),
    )


@pytest.mark.parametrize(
    ("trunc", "dt", "suffix"),
    [
        ("month", "2020-01-31T23:30:00-02:00", "202002"),
        ("year", "2019-12-31T23:30:00-02:00", "2020"),
    ],
)
def test_partition_follows_utc(
    loader: Loader,
    trunc: str,
    dt: str,
    suffix: str,
) -> None:
    """An offset that moves a datetime into the next UTC period files it there."""
    key = _month_partitioned(loader)
    loader.db.connect().execute(
        "UPDATE collections SET partition_trunc = %s;",
        [trunc],
    )
    loader.load_items(iter([_item(loader, "utc", dt)]), insert_mode=Methods.insert)
    assert _partition_of(loader, "utc") == f"_items_{key}_{suffix}"


def test_no_offset_is_read_as_utc(
    loader: Loader,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A datetime with no offset is UTC, whatever zone the machine is in."""
    key = _month_partitioned(loader)
    monkeypatch.setenv("TZ", "America/New_York")
    time.tzset()
    try:
        loader.load_items(
            iter([_item(loader, "no-offset", "2020-05-31T23:30:00")]),
            insert_mode=Methods.insert,
        )
    finally:
        monkeypatch.delenv("TZ")
        time.tzset()
    assert _partition_of(loader, "no-offset") == f"_items_{key}_202005"


def test_partition_bounds_past_python_range(loader: Loader) -> None:
    """A partition whose upper bound Python cannot hold still takes its items."""
    key = _month_partitioned(loader)
    loader.load_items(
        iter([_item(loader, "far-future", "9999-12-15T00:00:00Z")]),
        insert_mode=Methods.insert,
    )
    assert _partition_of(loader, "far-future") == f"_items_{key}_999912"


def test_partition_bounds_compare_across_offsets(loader: Loader) -> None:
    """Items whose text order is not their time order load into one partition."""
    key = _month_partitioned(loader)
    loader.load_items(
        iter(
            [
                _item(loader, "offset-utc", "2020-02-10T10:00:00Z"),
                _item(loader, "offset-minus2", "2020-02-10T09:30:00-02:00"),
            ],
        ),
        insert_mode=Methods.insert,
    )
    assert _partition_of(loader, "offset-utc") == f"_items_{key}_202002"
    assert _partition_of(loader, "offset-minus2") == f"_items_{key}_202002"


def test_partition_existing_non_utc_bounds(loader: Loader) -> None:
    """A partition made on non-UTC month bounds takes the items it covers."""
    key = _month_partitioned(loader)
    collection = loader.db.query_one(
        "SELECT id FROM collections WHERE key = %s;",
        [key],
    )
    # The bounds an America/New_York session gave January 2020, built by hand because
    # check_partition buckets in UTC.
    loader.db.connect().execute(
        f"""
        CREATE TABLE IF NOT EXISTS _items_{key} PARTITION OF items
            FOR VALUES IN ('{collection}') PARTITION BY RANGE (datetime);
        CREATE TABLE _items_{key}_202001 PARTITION OF _items_{key}
            FOR VALUES FROM ('2020-01-01 05:00:00+00') TO ('2020-02-01 05:00:00+00');
        CREATE UNIQUE INDEX ON _items_{key}_202001 (id);
        INSERT INTO partition_stats (partition, collection, partition_dtrange)
        VALUES ('_items_{key}_202001', '{collection}',
            '[2020-01-01 05:00:00+00, 2020-02-01 05:00:00+00)');
        """,
    )
    loader.load_items(
        iter([_item(loader, "legacy-bounds", "2020-02-01T02:00:00Z")]),
        insert_mode=Methods.insert,
    )
    assert _partition_of(loader, "legacy-bounds") == f"_items_{key}_202001"


def test_datetimes_only_postgres_reads_load(loader: Loader, tmp_path: Path) -> None:
    """A datetime Python cannot read is left to the database, hydrated or dehydrated."""
    key = _month_partitioned(loader)
    leap = _item(loader, "leap-second", "2016-12-31T23:59:60Z")
    endless = _item(loader, "endless", "2020-01-01T00:00:00Z")
    del endless["properties"]["datetime"]
    endless["properties"]["start_datetime"] = "2020-01-01T00:00:00Z"
    endless["properties"]["end_datetime"] = "infinity"
    loose = _item(loader, "loose-range", "2020-01-01T00:00:00Z")
    del loose["properties"]["datetime"]
    loose["properties"]["start_datetime"] = "2020-1-5T00:00:00Z"
    loose["properties"]["end_datetime"] = "2020-1-12T00:00:00Z"
    loader.load_items(iter([leap, endless, loose]), insert_mode=Methods.insert)
    assert _partition_of(loader, "leap-second") == f"_items_{key}_201701"

    with open(TEST_DEHYDRATED_ITEMS) as f:
        fields = f.readline().split("\t")
    fields[0] = "endless-dehydrated"
    fields[2] = endless["collection"]
    fields[3] = "2020-01-02 00:00:00+00"
    fields[4] = "infinity"
    file = tmp_path / "endless.pgcopy"
    file.write_text("\t".join(fields))
    loader.load_items(str(file), insert_mode=Methods.insert, dehydrated=True)

    for id in ("endless", "endless-dehydrated"):
        end = loader.db.query_one(
            "SELECT end_datetime::text FROM items WHERE id = %s;",
            [id],
        )
        assert end == "infinity"


def test_load_items_dehydrated_ignore_succeeds(loader: Loader) -> None:
    """Test pypgstac items ignore loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS),
        insert_mode=Methods.ignore,
    )

    loader.load_items(
        str(TEST_DEHYDRATED_ITEMS),
        insert_mode=Methods.insert,
        dehydrated=True,
    )

    loader.load_items(
        str(TEST_DEHYDRATED_ITEMS),
        insert_mode=Methods.ignore,
        dehydrated=True,
    )


def test_format_items_keys(loader: Loader) -> None:
    """Test pypgstac items ignore loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.ignore,
    )

    items_iter = read_json(str(TEST_ITEMS))
    item_json = next(iter(items_iter))
    out = loader.format_item(item_json)

    # Top level keys expected after format
    assert "id" in out
    assert "collection" in out
    assert "geometry" in out
    assert "content" in out
    assert "private" in out

    # Special keys expected not to be in the item content
    content_json = json.loads(out["content"])
    assert "id" not in content_json
    assert "collection" not in content_json
    assert "geometry" not in content_json
    assert "private" not in content_json

    # Ensure bbox is included in content
    assert "bbox" in content_json


def test_s1_grd_load_and_query(loader: Loader) -> None:
    """Test pypgstac items ignore loader."""
    loader.load_collections(
        str(S1_GRD_COLLECTION),
        insert_mode=Methods.ignore,
    )

    loader.load_items(str(S1_GRD_ITEM), insert_mode=Methods.insert)

    search_body = {
        "filter-lang": "cql2-json",
        "filter": {
            "op": "and",
            "args": [
                {
                    "op": "=",
                    "args": [{"property": "collection"}, "sentinel-1-grd"],
                },
                {
                    "op": "=",
                    "args": [
                        {"property": "id"},
                        "S1A_IW_GRDH_1SDV_20220428T034417_20220428T034442_042968_05213C",  # noqa: E501
                    ],
                },
            ],
        },
    }

    res = next(
        loader.db.func(
            "search",
            search_body,
        ),
    )[0]
    res["features"][0]


def test_load_dehydrated(loader: Loader) -> None:
    """Test loader for items dumped directly out of item table."""
    collections = [
        HERE / "data-files" / "hydration" / "collections" / "chloris-biomass.json",
    ]

    for collection in collections:
        loader.load_collections(
            str(collection),
            insert_mode=Methods.ignore,
        )

    dehydrated_items = HERE / "data-files" / "load" / "dehydrated.txt"

    loader.load_items(
        str(dehydrated_items),
        insert_mode=Methods.insert,
        dehydrated=True,
    )


def test_load_collections_incompatible_version(loader: Loader) -> None:
    """Test pypgstac collections loader raises an exception for incompatible version."""
    with mock.patch(
        "pypgstac.db.PgstacDB.version",
        new_callable=mock.PropertyMock,
    ) as mock_version:
        mock_version.return_value = "dummy"
        with pytest.raises(ValueError):
            loader.load_collections(
                str(TEST_COLLECTIONS_JSON),
                insert_mode=Methods.insert,
            )


def test_load_items_incompatible_version(loader: Loader) -> None:
    """Test pypgstac items loader raises an exception for incompatible version."""
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.insert,
    )
    with mock.patch(
        "pypgstac.db.PgstacDB.version",
        new_callable=mock.PropertyMock,
    ) as mock_version:
        mock_version.return_value = "dummy"
        with pytest.raises(ValueError):
            loader.load_items(
                str(TEST_ITEMS),
                insert_mode=Methods.insert,
            )


def test_load_compatible_major_minor_version(loader: Loader) -> None:
    """Test pypgstac loader doesn't raise an exception."""
    with mock.patch(
        "pypgstac.load.__version__",
        version_increment(__version__),
    ) as mock_version:
        loader.load_collections(
            str(TEST_COLLECTIONS_JSON),
            insert_mode=Methods.insert,
        )
        loader.load_items(
            str(TEST_ITEMS),
            insert_mode=Methods.insert,
        )
        assert mock_version != loader.db.version


def test_load_compatible_major_minor_version_with_dev_suffix(loader: Loader) -> None:
    """Test pypgstac loader accepts dev-suffixed library versions."""
    with mock.patch(
        "pypgstac.load.__version__",
        f"{version_increment(__version__)}-dev",
    ):
        loader.load_collections(
            str(TEST_COLLECTIONS_JSON),
            insert_mode=Methods.insert,
        )


def test_load_items_nopartitionconstraint_succeeds(loader: Loader) -> None:
    """Test pypgstac items loader."""
    loader.load_collections(
        str(TEST_COLLECTIONS),
        insert_mode=Methods.upsert,
    )
    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.insert,
    )

    cdtmin = loader.db.query_one(
        """
        SELECT lower(constraint_dtrange)::text
        FROM partition_sys_meta WHERE partition = '_items_1';
        """,
    )

    assert cdtmin == "2011-07-31 00:00:00+00"
    with loader.db.connect() as conn:
        conn.execute(
            """
            ALTER TABLE _items_1 DROP CONSTRAINT _items_1_dt;
            """,
        )
    cdtmin = loader.db.query_one(
        """
        SELECT lower(constraint_dtrange)::text
        FROM partition_sys_meta WHERE partition = '_items_1';
        """,
    )
    assert cdtmin == "-infinity"

    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.upsert,
    )
    cdtmin = loader.db.query_one(
        """
        SELECT lower(constraint_dtrange)::text
        FROM partition_sys_meta WHERE partition = '_items_1';
        """,
    )
    assert cdtmin == "2011-07-31 00:00:00+00"


def test_valid_srid(loader: Loader) -> None:
    """Test pypgstac items have a valid srid.

    https://github.com/stac-utils/pgstac/issues/357
    """
    loader.load_collections(
        str(TEST_COLLECTIONS_JSON),
        insert_mode=Methods.ignore,
    )
    loader.load_items(
        str(TEST_ITEMS),
        insert_mode=Methods.insert,
    )
    srid = loader.db.query_one(
        """
        SELECT st_srid(geometry) from items LIMIT 1;
    """,
    )
    assert srid > 0


def _make_item(item_id: str, collection: str, dt: str) -> dict:
    """Create a minimal STAC item with the given id, collection, and datetime."""
    return {
        "id": item_id,
        "type": "Feature",
        "collection": collection,
        "geometry": {
            "type": "Polygon",
            "coordinates": [
                [
                    [-85.31, 30.93],
                    [-85.31, 31.00],
                    [-85.38, 31.00],
                    [-85.38, 30.93],
                    [-85.31, 30.93],
                ],
            ],
        },
        "bbox": [-85.38, 30.93, -85.31, 31.00],
        "links": [],
        "assets": {},
        "properties": {
            "datetime": dt,
        },
        "stac_version": "1.0.0",
        "stac_extensions": [],
    }


def test_load_items_sequential_new_loader_per_item(db: PgstacDB) -> None:
    """Test that creating a new Loader per iteration with now() datetimes works.

    Reproduces a pattern where a for loop creates a fresh Loader for each
    iteration and loads a single item with datetime=now(). Each Loader has
    an empty _partition_cache, so it queries partition bounds from the DB
    each time. With slightly different datetimes, each iteration may trigger
    check_partition to drop and recreate constraints unnecessarily.
    """
    # Load the collection once
    loader = Loader(db)
    loader.load_collections(str(TEST_COLLECTIONS), insert_mode=Methods.upsert)

    num_items = 10
    collection_id = "pgstac-test-collection"

    for i in range(num_items):
        # Fresh loader each iteration — empty _partition_cache
        ldr = Loader(db)
        dt = datetime.now(timezone.utc).isoformat()
        item = _make_item(f"race-seq-{i}", collection_id, dt)
        ldr.load_items(iter([item]), insert_mode=Methods.upsert)

    count = db.query_one("SELECT count(*) FROM items;")
    assert count == num_items, (
        f"Expected {num_items} items but found {count}. "
        "Sequential new-Loader-per-item with now() datetimes failed."
    )


def test_load_items_concurrent_new_loader_per_item(db: PgstacDB) -> None:
    """Test race condition with concurrent Loaders each loading one item.

    This replicates the scenario where multiple threads each instantiate a
    separate Loader and call load_items with a single item whose datetime
    is set to now(). Each Loader has its own _partition_cache, and the
    slightly different datetimes cause each to call check_partition, which
    drops and recreates partition constraints and refreshes materialized
    views. Concurrent execution triggers deadlocks, lock contention, and
    constraint violations.
    """
    # Load the collection once
    loader = Loader(db)
    loader.load_collections(str(TEST_COLLECTIONS), insert_mode=Methods.upsert)

    num_items = 10
    collection_id = "pgstac-test-collection"
    errors: list = []

    def load_one_item(item_idx: int) -> None:
        try:
            ldr = Loader(PgstacDB())
            dt = datetime.now(timezone.utc).isoformat()
            item = _make_item(f"race-concurrent-{item_idx}", collection_id, dt)
            ldr.load_items(iter([item]), insert_mode=Methods.upsert)
        except Exception as e:
            errors.append((item_idx, e))

    threads = []
    for i in range(num_items):
        t = threading.Thread(target=load_one_item, args=(i,))
        threads.append(t)

    # Start all threads to maximize contention
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    # Report any errors from threads
    if errors:
        error_msgs = [f"Item {idx}: {type(e).__name__}: {e}" for idx, e in errors]
        pytest.fail(
            f"{len(errors)}/{num_items} concurrent loads failed:\n"
            + "\n".join(error_msgs),
        )

    count = db.query_one("SELECT count(*) FROM items;")
    assert count == num_items, (
        f"Expected {num_items} items but found {count}. "
        "Concurrent new-Loader-per-item with now() datetimes lost items."
    )


def test_json_writes_dates_and_refuses_non_finite_numbers() -> None:
    # https://github.com/stac-utils/pgstac/issues/500
    moment = datetime(2020, 1, 2, 3, 4, 5, 678000, tzinfo=timezone.utc)
    assert dumps({"t": moment}) == '{"t":"2020-01-02T03:04:05.678000+00:00"}'
    assert dumps({"d": date(2020, 1, 2)}) == '{"d":"2020-01-02"}'
    with pytest.raises(ValueError):
        dumps({"x": float("inf")})
    with pytest.raises(ValueError):
        loads('{"x": NaN}')
