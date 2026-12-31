"""Items whose geometry is null (allowed by the STAC spec, issue #325)."""

import json
from pathlib import Path
from typing import Any, Dict, List

import pytest
from psycopg.types.json import Jsonb

from pypgstac.db import PgstacDB
from pypgstac.load import Loader, Methods

HERE = Path(__file__).parent
TEST_DATA_DIR = HERE.parent.parent / "pgstac" / "tests" / "testdata"
TEST_COLLECTIONS = TEST_DATA_DIR / "collections.ndjson"
TEST_ITEMS = TEST_DATA_DIR / "items.ndjson"
COLLECTION = "pgstac-test-collection"


def _item(item_id: str) -> Dict[str, Any]:
    with open(TEST_ITEMS) as f:
        for line in f:
            item = json.loads(line)
            if item["id"] == item_id:
                return item
    raise KeyError(item_id)


def _null_geometry_item(new_id: str) -> Dict[str, Any]:
    # The STAC spec requires bbox to be left out when geometry is null.
    item = _item("pgstac-test-item-0003")
    item["id"] = new_id
    item["geometry"] = None
    item.pop("bbox")
    return item


def _search(db: PgstacDB, body: Dict[str, Any]) -> List[Dict[str, Any]]:
    res = db.query_one("SELECT search(%s);", [Jsonb(body)])
    assert isinstance(res, dict)
    return res["features"]


@pytest.fixture
def loaded(loader: Loader) -> PgstacDB:
    """One item with a geometry, one null-geometry item from each load path."""
    loader.load_collections(str(TEST_COLLECTIONS), insert_mode=Methods.upsert)
    loader.load_items(
        iter([_item("pgstac-test-item-0003"), _null_geometry_item("null-loader")]),
        insert_mode=Methods.insert,
    )
    db = loader.db
    db.query_one(
        "SELECT create_item(%s);", [Jsonb(_null_geometry_item("null-create-item"))]
    )
    db.query_one(
        "SELECT create_items(%s);", [Jsonb([_null_geometry_item("null-create-items")])]
    )
    return db


def test_null_geometry_items_load(loaded: PgstacDB) -> None:
    """The loader, create_item and create_items all store a NULL geometry."""
    ids = [
        r[0]
        for r in loaded.query(
            "SELECT id FROM items WHERE geometry IS NULL ORDER BY id;"
        )
    ]
    assert ids == ["null-create-item", "null-create-items", "null-loader"]


@pytest.mark.parametrize(
    "item_id", ["null-loader", "null-create-item", "null-create-items"]
)
def test_null_geometry_round_trip(loaded: PgstacDB, item_id: str) -> None:
    """get_item returns the item as loaded, with "geometry": null."""
    out = loaded.query_one("SELECT get_item(%s, %s);", [item_id, COLLECTION])
    assert isinstance(out, dict)
    assert "geometry" in out
    assert out["geometry"] is None
    out.pop("pgstac:base_item", None)
    assert out == _null_geometry_item(item_id)


def test_null_geometry_search(loaded: PgstacDB) -> None:
    """Searches without a spatial filter return the items, spatial ones skip them."""
    feats = _search(loaded, {"collections": [COLLECTION], "limit": 10})
    assert len(feats) == 4
    for f in feats:
        assert "geometry" in f
        if f["id"].startswith("null-"):
            assert f["geometry"] is None

    for body in (
        {"bbox": [-86, 30, -85, 32]},
        {"intersects": _item("pgstac-test-item-0003")["geometry"]},
        {
            "filter-lang": "cql2-json",
            "filter": {
                "op": "s_intersects",
                "args": [
                    {"property": "geometry"},
                    {"type": "Point", "coordinates": [-85.34, 30.97]},
                ],
            },
        },
    ):
        ids = [f["id"] for f in _search(loaded, body)]
        assert ids == ["pgstac-test-item-0003"], body

    body = {
        "filter-lang": "cql2-json",
        "filter": {"op": "isNull", "args": [{"property": "geometry"}]},
    }
    ids = sorted(f["id"] for f in _search(loaded, body))
    assert ids == ["null-create-item", "null-create-items", "null-loader"]


def test_null_geometry_fields_and_nohydrate(loaded: PgstacDB) -> None:
    """The fields extension and nohydrate output keep or drop geometry as asked."""
    (f,) = _search(
        loaded, {"ids": ["null-loader"], "fields": {"exclude": ["geometry"]}}
    )
    assert "geometry" not in f
    (f,) = _search(
        loaded, {"ids": ["null-loader"], "fields": {"include": ["id", "geometry"]}}
    )
    assert "geometry" in f and f["geometry"] is None
    (f,) = _search(loaded, {"ids": ["null-loader"], "conf": {"nohydrate": True}})
    assert "geometry" in f and f["geometry"] is None


def test_null_geometry_update_and_delete(loaded: PgstacDB) -> None:
    """An item can gain and lose a geometry, and can be deleted."""
    item = _null_geometry_item("null-create-item")
    with_geom = _item("pgstac-test-item-0003")
    item["geometry"] = with_geom["geometry"]
    item["bbox"] = with_geom["bbox"]
    loaded.query_one("SELECT update_item(%s);", [Jsonb(item)])
    assert (
        loaded.query_one(
            "SELECT geometry IS NULL FROM items WHERE id='null-create-item';"
        )
        is False
    )
    loaded.query_one(
        "SELECT upsert_item(%s);", [Jsonb(_null_geometry_item("null-create-item"))]
    )
    assert (
        loaded.query_one(
            "SELECT geometry IS NULL FROM items WHERE id='null-create-item';"
        )
        is True
    )
    loaded.query_one("SELECT delete_item('null-create-item', %s);", [COLLECTION])
    assert (
        loaded.query_one("SELECT count(*) FROM items WHERE id='null-create-item';") == 0
    )


def test_null_geometry_collection_extent(loaded: PgstacDB) -> None:
    """Partition stats and the collection extent use only items with a geometry."""
    extent = loaded.query_one("SELECT collection_extent(%s, true);", [COLLECTION])
    assert isinstance(extent, dict)
    assert extent["spatial"]["bbox"][0] == pytest.approx(
        _item("pgstac-test-item-0003")["bbox"]
    )
