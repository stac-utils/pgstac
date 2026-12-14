"""Utilities to bulk load data into pgstac from json/ndjson."""

import contextlib
import itertools
import logging
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import (
    IO,
    Any,
    Dict,
    Generator,
    Iterable,
    Iterator,
    List,
    Optional,
    Tuple,
    Union,
)

import orjson
import psycopg
from cachetools.func import lru_cache
from dateutil.parser import isoparse  # type: ignore[import-untyped]
from orjson import JSONDecodeError
from plpygis.geometry import Geometry
from psycopg import sql
from smart_open import open
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_random_exponential,
)
from version_parser import Version as V

from .db import PgstacDB
from .hydration import dehydrate
from .version import __version__

logger = logging.getLogger(__name__)

DT_MIN = datetime.min.replace(tzinfo=timezone.utc)
DT_MAX = datetime.max.replace(tzinfo=timezone.utc)

# A partition's lower and upper datetime bounds, and its name.
PartitionBounds = Tuple[datetime, datetime, str]


def as_utc(value: Union[str, datetime]) -> Optional[datetime]:
    """Convert a timestamp or ISO 8601 text to UTC, reading no offset as UTC.

    Return None for what Python cannot parse, such as a leap second or infinity.
    """
    try:
        dt = isoparse(value) if isinstance(value, str) else value
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


def utc_text(value: Union[str, datetime]) -> str:
    """Format a timestamp as fixed-width UTC ISO text, or as given if unreadable."""
    dt = as_utc(value)
    return dt.isoformat(timespec="microseconds") if dt else str(value)


def _normalize_version_for_parse(version: str) -> str:
    """Extract the numeric semver prefix for version_parser compatibility."""
    match = re.match(r"^(\d+\.\d+\.\d+)", str(version))
    if match is not None:
        return match.group(1)
    return str(version)


@dataclass
class Partition:
    name: str
    collection: str
    datetime_range_min: str
    datetime_range_max: str
    end_datetime_range_min: str
    end_datetime_range_max: str
    requires_update: bool


def chunked_iterable(iterable: Iterable, size: Optional[int] = 10000) -> Iterable:
    """Chunk an iterable."""
    it = iter(iterable)
    while True:
        chunk = tuple(itertools.islice(it, size))
        if not chunk:
            break
        yield chunk


class Tables(str, Enum):
    """Available tables for loading."""

    items = "items"
    collections = "collections"


class Methods(str, Enum):
    """Available methods for loading data."""

    insert = "insert"
    ignore = "ignore"
    upsert = "upsert"
    delsert = "delsert"
    insert_ignore = "insert_ignore"


@contextlib.contextmanager
def open_std(
    filename: str,
    mode: str = "r",
    *args: Any,
    **kwargs: Any,
) -> Generator[Any, None, None]:
    """Open files and i/o streams transparently."""
    fh: IO[Any]
    if (
        filename is None
        or filename == "-"
        or filename == "stdin"
        or filename == "stdout"
    ):
        stream = sys.stdin if "r" in mode else sys.stdout
        fh = stream.buffer if "b" in mode else stream
        close = False
    else:
        fh = open(filename, mode, *args, **kwargs)
        close = True

    try:
        yield fh
    finally:
        if close:
            try:
                fh.close()
            except AttributeError:
                pass


def read_json(file: Union[Path, str, Iterator[Any]] = "stdin") -> Iterable:
    """Load data from an ndjson or json file."""
    if file is None:
        file = "stdin"
    if isinstance(file, str):
        open_file: Any = open_std(file, "r")
        with open_file as f:
            # Try reading line by line as ndjson
            try:
                for line in f:
                    lineout = line.strip().replace("\\\\", "\\").replace("\\\\", "\\")
                    yield orjson.loads(lineout)
            except JSONDecodeError:
                # If reading first line as json fails, try reading entire file
                logger.info("First line could not be parsed as json, trying full file.")
                try:
                    f.seek(0)
                    json = orjson.loads(f.read())
                    if isinstance(json, list):
                        for record in json:
                            yield record
                    else:
                        yield json
                except JSONDecodeError:
                    logger.info("File cannot be read as json")
                    raise
    elif isinstance(file, Iterable):
        for line in file:
            if isinstance(line, Dict):
                yield line
            else:
                yield orjson.loads(line)


class Loader:
    """Utilities for loading data."""

    db: PgstacDB
    _partition_cache: Dict[str, Partition]
    _partition_ranges: Dict[str, List[PartitionBounds]]

    def __init__(self, db: PgstacDB):
        self.db = db
        self._partition_cache: Dict[str, Partition] = {}
        self._partition_ranges: Dict[str, List[PartitionBounds]] = {}

    def partition_for(self, collection: str, dt: str) -> str:
        """Return the partition_name() partition for a datetime, caching its range."""
        ranges = self._partition_ranges.setdefault(collection, [])
        utc = as_utc(dt)
        if utc:
            for low, high, name in ranges:
                if low <= utc < high:
                    return name
        # Unbounded, or past what Python's datetime can hold, is NULL.
        low, high, name = next(
            self.db.query(
                """
            SELECT
                CASE WHEN lower(partition_range) > '0001-01-02'
                    THEN lower(partition_range) END,
                CASE WHEN upper(partition_range) < '9999-12-30'
                    THEN upper(partition_range) END,
                partition_name
            FROM partition_name(%s, %s);
            """,
                [collection, dt],
            )
        )
        ranges.append((low or DT_MIN, high or DT_MAX, name))
        return name

    def check_version(self) -> None:
        db_version = self.db.version
        if db_version is None:
            raise Exception("Failed to detect the target database version.")

        if db_version != "unreleased":
            v1 = V(_normalize_version_for_parse(db_version))
            v2 = V(_normalize_version_for_parse(__version__))
            if (v1.get_major_version(), v1.get_minor_version()) != (
                v2.get_major_version(),
                v2.get_minor_version(),
            ):
                raise Exception(
                    f"pypgstac version {__version__}"
                    " is not compatible with the target"
                    f" database version {self.db.version}."
                    f" database version {db_version}.",
                )

    @lru_cache(maxsize=128)
    def collection_json(
        self,
        collection_id: str,
    ) -> Tuple[Dict[str, Any], int, str, Optional[int]]:
        """Get collection, base item, and base item row id (None if never edited)."""
        res = self.db.query_one(
            """
            SELECT b.base_item, c.key, c.partition_trunc, b.base_item_id
            FROM collections c, current_base_item(c.id) b WHERE c.id=%s
            """,
            (collection_id,),
        )
        if isinstance(res, tuple):
            base_item, key, partition_trunc, base_item_id = res
        else:
            raise Exception(f"Error getting info for {collection_id}.")
        if key is None:
            raise Exception(
                f"Collection {collection_id} is not present in the database",
            )
        logger.debug(f"Found {collection_id} with base_item {base_item}")
        return base_item, key, partition_trunc, base_item_id

    def load_collections(
        self,
        file: Union[Path, str, Iterator[Any]] = "stdin",
        insert_mode: Optional[Methods] = Methods.insert,
    ) -> None:
        """Load a collections json or ndjson file."""
        self.check_version()

        if file is None:
            file = "stdin"
        conn = self.db.connect()
        with conn.cursor() as cur:
            with conn.transaction():
                cur.execute(
                    """
                    DROP TABLE IF EXISTS tmp_collections;
                    CREATE TEMP TABLE tmp_collections
                    (content jsonb) ON COMMIT DROP;
                    """,
                )
                with cur.copy("COPY tmp_collections (content) FROM stdin;") as copy:
                    for collection in read_json(file):
                        copy.write_row((orjson.dumps(collection).decode(),))
                if insert_mode in (
                    None,
                    Methods.insert,
                ):
                    cur.execute(
                        """
                        INSERT INTO collections (content)
                        SELECT content FROM tmp_collections;
                        """,
                    )
                    logger.debug(cur.statusmessage)
                    logger.debug(f"Rows affected: {cur.rowcount}")
                elif insert_mode in (
                    Methods.insert_ignore,
                    Methods.ignore,
                ):
                    cur.execute(
                        """
                        INSERT INTO collections (content)
                        SELECT content FROM tmp_collections
                        ON CONFLICT DO NOTHING;
                        """,
                    )
                    logger.debug(cur.statusmessage)
                    logger.debug(f"Rows affected: {cur.rowcount}")
                elif insert_mode == Methods.upsert:
                    cur.execute(
                        """
                        INSERT INTO collections (content)
                        SELECT content FROM tmp_collections
                        ON CONFLICT (id) DO
                        UPDATE SET content=EXCLUDED.content;
                        """,
                    )
                    logger.debug(cur.statusmessage)
                    logger.debug(f"Rows affected: {cur.rowcount}")
                else:
                    raise Exception(
                        "Available modes are insert, ignore, and upsert."
                        f"You entered {insert_mode}.",
                    )

        # Cached collection info may now be stale.
        self.collection_json.cache_clear()  # type: ignore[attr-defined]
        self._partition_ranges = {}

    @retry(
        stop=stop_after_attempt(10),
        wait=wait_random_exponential(multiplier=1, max=120),
        retry=(
            retry_if_exception_type(psycopg.errors.CheckViolation)
            | retry_if_exception_type(psycopg.errors.DeadlockDetected)
            | retry_if_exception_type(psycopg.errors.SerializationFailure)
            | retry_if_exception_type(psycopg.errors.LockNotAvailable)
            | retry_if_exception_type(psycopg.errors.ObjectInUse)
        ),
        reraise=True,
        before_sleep=lambda retry_state: (
            setattr(
                retry_state.args[1],
                "requires_update",
                True,
            )
            if retry_state.outcome is not None
            and isinstance(
                retry_state.outcome.exception(),
                psycopg.errors.CheckViolation,
            )
            else None
        ),
    )
    def load_partition(
        self,
        partition: Partition,
        items: Iterable[Dict[str, Any]],
        insert_mode: Optional[Methods] = Methods.insert,
    ) -> None:
        """Load items data for a single partition."""
        conn = self.db.connect()
        t = time.perf_counter()

        logger.debug(f"Loading data for partition: {partition}.")
        with conn.cursor() as cur:
            if partition.requires_update:
                with conn.transaction():
                    cur.execute(
                        """
                        SELECT check_partition(
                            %s,
                            tstzrange(%s, %s, '[]'),
                            tstzrange(%s, %s, '[]')
                        );
                    """,
                        (
                            partition.collection,
                            partition.datetime_range_min,
                            partition.datetime_range_max,
                            partition.end_datetime_range_min,
                            partition.end_datetime_range_max,
                        ),
                    )

                    logger.debug(
                        f"Adding or updating partition {partition.name} "
                        f"took {time.perf_counter() - t}s",
                    )
                partition.requires_update = False
            else:
                logger.debug(
                    f"Partition {partition.name} does not require an update.",
                )

            with conn.transaction():
                t = time.perf_counter()
                if insert_mode in (
                    None,
                    Methods.insert,
                ):
                    with cur.copy(
                        sql.SQL(
                            """
                            COPY {}
                            (id, collection, datetime,
                            end_datetime, geometry,
                            content, private)
                            FROM stdin;
                            """,
                        ).format(sql.Identifier(partition.name)),
                    ) as copy:
                        for item in items:
                            item.pop("partition", None)
                            copy.write_row(
                                (
                                    item["id"],
                                    item["collection"],
                                    item["datetime"],
                                    item["end_datetime"],
                                    item["geometry"],
                                    item["content"],
                                    item.get("private", None),
                                ),
                            )
                    logger.debug(cur.statusmessage)
                    logger.debug(f"Rows affected: {cur.rowcount}")
                elif insert_mode in (
                    Methods.insert_ignore,
                    Methods.upsert,
                    Methods.delsert,
                    Methods.ignore,
                ):
                    cur.execute(
                        """
                        DROP TABLE IF EXISTS items_ingest_temp;
                        CREATE TEMP TABLE items_ingest_temp (LIKE items)
                        ON COMMIT DROP;
                        """,
                    )
                    with cur.copy(
                        """
                        COPY items_ingest_temp
                        (id, collection, datetime,
                        end_datetime, geometry,
                        content, private)
                        FROM stdin;
                        """,
                    ) as copy:
                        for item in items:
                            item.pop("partition", None)
                            copy.write_row(
                                (
                                    item["id"],
                                    item["collection"],
                                    item["datetime"],
                                    item["end_datetime"],
                                    item["geometry"],
                                    item["content"],
                                    item.get("private", None),
                                ),
                            )
                    logger.debug(cur.statusmessage)
                    logger.debug(f"Copied rows: {cur.rowcount}")

                    cur.execute(
                        sql.SQL(
                            """
                                LOCK TABLE ONLY {} IN EXCLUSIVE MODE;
                            """,
                        ).format(sql.Identifier(partition.name)),
                    )
                    if insert_mode in (
                        Methods.ignore,
                        Methods.insert_ignore,
                    ):
                        cur.execute(
                            sql.SQL(
                                """
                                INSERT INTO {}
                                SELECT *
                                FROM items_ingest_temp ON CONFLICT DO NOTHING;
                                """,
                            ).format(sql.Identifier(partition.name)),
                        )
                        logger.debug(cur.statusmessage)
                        logger.debug(f"Rows affected: {cur.rowcount}")
                    elif insert_mode == Methods.upsert:
                        cur.execute(
                            sql.SQL(
                                """
                                INSERT INTO {} AS t SELECT * FROM items_ingest_temp
                                ON CONFLICT (id) DO UPDATE
                                SET
                                    datetime = EXCLUDED.datetime,
                                    end_datetime = EXCLUDED.end_datetime,
                                    geometry = EXCLUDED.geometry,
                                    collection = EXCLUDED.collection,
                                    content = EXCLUDED.content
                                WHERE t IS DISTINCT FROM EXCLUDED
                                ;
                            """,
                            ).format(sql.Identifier(partition.name)),
                        )
                        logger.debug(cur.statusmessage)
                        logger.debug(f"Rows affected: {cur.rowcount}")
                    elif insert_mode == Methods.delsert:
                        # Deleting from the parent removes an item that moved to
                        # another date sub-partition. The collection bound prunes
                        # the scan to one collection's sub-tree, which is wider
                        # than the single partition locked above: two loaders on
                        # different months of one collection can still deadlock
                        # here, which the retry decorator absorbs.
                        cur.execute(
                            """
                            DELETE FROM items i USING items_ingest_temp s
                            WHERE i.collection = %s
                                AND i.id = s.id AND i.collection = s.collection;
                            """,
                            (partition.collection,),
                        )
                        cur.execute(
                            sql.SQL(
                                "INSERT INTO {} SELECT * FROM items_ingest_temp;",
                            ).format(sql.Identifier(partition.name)),
                        )
                        logger.debug(cur.statusmessage)
                        logger.debug(f"Rows affected: {cur.rowcount}")
                else:
                    raise Exception(
                        "Available modes are insert, ignore, upsert, and delsert."
                        f"You entered {insert_mode}.",
                    )

            # Outside the transaction above: this takes ACCESS EXCLUSIVE, and
            # holding that alongside the load's EXCLUSIVE lock blocks readers
            # for the combined window. Logged, not raised: the rows are
            # committed and the retry wrapping this would re-COPY them. Only
            # the observed ranges lag, not the identity columns search uses.
            logger.debug("Updating Partition Stats")
            try:
                cur.execute("SELECT update_partition_stats_q(%s);", (partition.name,))
                logger.debug(cur.statusmessage)
            except psycopg.Error as e:
                logger.warning(
                    f"Could not update partition stats for {partition.name}: {e}. "
                    "Data was loaded; run update_partition_stats to refresh.",
                )
        logger.debug(
            f"Copying data for {partition} took {time.perf_counter() - t} seconds",
        )

    def _partition_update(self, item: Dict[str, Any]) -> str:
        """Update the cached partition with the item information and return the name.

        This method will mark the partition as dirty if the bounds of the partition
        need to be updated based on this item.
        """
        p = item.get("partition", None)
        if p is None:
            p = self.partition_for(item["collection"], item["datetime"])
            item["partition"] = p

        partition_name: str = p

        partition: Optional[Partition] = None

        if partition_name not in self._partition_cache:
            # Read the partition information from the database if it exists
            db_rows = list(
                self.db.query(
                    """
                    SELECT
                        nullif(lower(constraint_dtrange),'-infinity')
                            as datetime_range_min,
                        nullif(upper(constraint_dtrange),'infinity')
                            as datetime_range_max,
                        nullif(lower(constraint_edtrange),'-infinity')
                            as end_datetime_range_min,
                        nullif(upper(constraint_edtrange),'infinity')
                            as end_datetime_range_max
                    FROM partition_catalog_meta(%s);
                    """,
                    [partition_name],
                ),
            )
            if db_rows:
                datetime_range_min: datetime = db_rows[0][0] or DT_MIN
                datetime_range_max: datetime = db_rows[0][1] or DT_MAX
                end_datetime_range_min: datetime = db_rows[0][2] or DT_MIN
                end_datetime_range_max: datetime = db_rows[0][3] or DT_MAX

                partition = Partition(
                    name=partition_name,
                    collection=item["collection"],
                    datetime_range_min=utc_text(datetime_range_min),
                    datetime_range_max=utc_text(datetime_range_max),
                    end_datetime_range_min=utc_text(end_datetime_range_min),
                    end_datetime_range_max=utc_text(end_datetime_range_max),
                    requires_update=False,
                )

        else:
            partition = self._partition_cache[partition_name]

        if partition:
            # Only update the partition if the item is outside the current bounds
            if item["datetime"] < partition.datetime_range_min:
                partition.datetime_range_min = item["datetime"]
                partition.requires_update = True
            if item["datetime"] > partition.datetime_range_max:
                partition.datetime_range_max = item["datetime"]
                partition.requires_update = True
            if item["end_datetime"] < partition.end_datetime_range_min:
                partition.end_datetime_range_min = item["end_datetime"]
                partition.requires_update = True
            if item["end_datetime"] > partition.end_datetime_range_max:
                partition.end_datetime_range_max = item["end_datetime"]
                partition.requires_update = True
        else:
            # No partition exists yet; create a new one from item
            partition = Partition(
                name=partition_name,
                collection=item["collection"],
                datetime_range_min=item["datetime"],
                datetime_range_max=item["datetime"],
                end_datetime_range_min=item["end_datetime"],
                end_datetime_range_max=item["end_datetime"],
                requires_update=True,
            )

        self._partition_cache[partition_name] = partition

        return partition_name

    def read_dehydrated(self, file: Union[Path, str] = "stdin") -> Generator:
        if file is None:
            file = "stdin"
        if isinstance(file, str):
            open_file: Any = open_std(file, "r")
            with open_file as f:
                # Note: if 'content' is changed to be anything
                # but the last field, the logic below will break.
                fields = [
                    "id",
                    "geometry",
                    "collection",
                    "datetime",
                    "end_datetime",
                    "content",
                ]

                for line in f:
                    tab_split = line.split("\t")
                    item = {}
                    for i, field in enumerate(fields):
                        if field == "content":
                            # Join the remaining splits in case
                            # there were any tabs in the JSON content.
                            content_value = "\t".join(tab_split[i:])
                            # Replace quote characters that can be
                            # written on export and causes failures.
                            content_value = content_value.replace(r'\\"', r"\"")
                            item[field] = content_value
                        elif field in ("datetime", "end_datetime"):
                            item[field] = utc_text(tab_split[i])
                        else:
                            item[field] = tab_split[i]
                    item["partition"] = self._partition_update(item)
                    yield item

    def read_hydrated(
        self,
        file: Union[Path, str, Iterator[Any]] = "stdin",
    ) -> Generator:
        for line in read_json(file):
            item = self.format_item(line)
            item["partition"] = self._partition_update(item)
            yield item

    def load_items(
        self,
        file: Union[Path, str, Iterator[Any]] = "stdin",
        insert_mode: Optional[Methods] = Methods.insert,
        dehydrated: Optional[bool] = False,
        chunksize: Optional[int] = 10000,
    ) -> None:
        """Load items json records."""
        self.check_version()

        if file is None:
            file = "stdin"
        t = time.perf_counter()
        self._partition_cache = {}
        self._partition_ranges = {}

        if dehydrated and isinstance(file, str):
            items = self.read_dehydrated(file)
        else:
            items = self.read_hydrated(file)

        for chunkin in chunked_iterable(items, chunksize):
            chunk = list(chunkin)
            chunk.sort(key=lambda x: x["partition"])
            for k, g in itertools.groupby(chunk, lambda x: x["partition"]):
                self.load_partition(self._partition_cache[k], list(g), insert_mode)

        logger.debug(f"Adding data to database took {time.perf_counter() - t} seconds.")

    def format_item(self, _item: Union[Path, str, Dict[str, Any]]) -> Dict[str, Any]:
        """Format an item to insert into a record."""
        out: Dict[str, Any] = {}
        item: Dict[str, Any]
        if not isinstance(_item, dict):
            try:
                item = orjson.loads(str(_item).replace("\\\\", "\\"))
            except Exception:
                raise
        else:
            item = _item

        base_item, _, _, base_item_id = self.collection_json(
            item["collection"],
        )

        out["id"] = item.get("id")
        out["collection"] = item.get("collection")
        properties: Dict[str, Any] = item.get("properties", {})

        dt: Optional[str] = properties.get("datetime")
        edt: Optional[str] = properties.get("end_datetime")
        sdt: Optional[str] = properties.get("start_datetime")

        if edt is not None and sdt is not None:
            out["datetime"] = utc_text(sdt)
            out["end_datetime"] = utc_text(edt)
            # The rule stac_daterange enforces on the create_item path, which
            # this path does not take: it writes items.datetime and
            # items.end_datetime directly. A range that runs backwards can never
            # match a temporal search, because every temporal predicate needs
            # datetime <= high AND end_datetime >= low, so such an item would
            # load and then be unfindable.
            start, end = as_utc(sdt), as_utc(edt)
            if start is not None and end is not None and start > end:
                raise Exception("start_datetime must be < end_datetime")
        elif dt is not None:
            out["datetime"] = utc_text(dt)
            out["end_datetime"] = out["datetime"]
        else:
            raise Exception("Invalid datetime encountered")

        if out["datetime"] is None or out["end_datetime"] is None:
            raise Exception(
                f"Datetime must be set. OUT: {out} Properties: {properties}",
            )

        out["partition"] = self.partition_for(out["collection"], out["datetime"])

        geojson = item.get("geometry")
        if geojson is None:
            geometry = None
        else:
            geom = Geometry.from_geojson(geojson)
            if geom is None:
                raise Exception(f"Invalid geometry encountered: {geojson}")
            geometry = str(geom.ewkb)
        out["geometry"] = geometry

        content = dehydrate(base_item, item)

        # Remove keys from the dehydrated item content which are stored directly
        # on the table row.
        content.pop("id", None)
        content.pop("collection", None)
        content.pop("geometry", None)

        content.pop("pgstac:base_item", None)
        if base_item_id is not None:
            content["pgstac:base_item"] = base_item_id

        if (private := content.pop("private", None)) is not None:
            out["private"] = orjson.dumps(private).decode()
        else:
            out["private"] = None

        out["content"] = orjson.dumps(content).decode()

        return out

    def __hash__(self) -> int:
        """Return hash so that the LRU deocrator can cache without the class."""
        return 0
