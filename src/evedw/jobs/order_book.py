"""Market order snapshots into day partitions of books and changes (design §7.4).

A day partition holds the day's first snapshot in full (``book``) and, for each later
snapshot, the orders that are ``new``, ``gone`` or ``changed`` since the one before. The
book at any snapshot time is the last row per order up to that time, unless it is
``gone``. ``merge_snapshot`` slots one snapshot into a day anywhere in its sequence.
"""

import logging
from collections.abc import Collection
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

import duckdb
import pyarrow as pa

from evedw.domain.schemas import MARKET_ORDERS as SCHEMA

log = logging.getLogger(__name__)

CSV_TYPES = {
    "duration": "BIGINT",
    "is_buy_order": "BOOLEAN",
    "issued": "VARCHAR",
    "location_id": "BIGINT",
    "min_volume": "BIGINT",
    "order_id": "BIGINT",
    "price": "DOUBLE",
    "range": "VARCHAR",
    "system_id": "BIGINT",
    "type_id": "BIGINT",
    "volume_remain": "BIGINT",
    "volume_total": "BIGINT",
    "http_last_modified": "VARCHAR",
    "station_id": "BIGINT",
    "region_id": "BIGINT",
    "constellation_id": "BIGINT",
}

UNIVERSE_COLUMNS = frozenset(CSV_TYPES) | {"universe_id"}
"""Snapshots up to at least 2023-05 add ``universe_id``, the kind of space of the order's
region (``eve``, ``wormhole`` for Thera and other wormhole regions), and order the
columns differently, so
columns are always read by name."""

ORDER_FIELDS: tuple[str, ...] = (
    "type_id",
    "region_id",
    "constellation_id",
    "system_id",
    "station_id",
    "location_id",
    "is_buy_order",
    "price",
    "volume_remain",
    "volume_total",
    "min_volume",
    "duration",
    "issued",
    "range",
)
"""Columns compared between snapshots; ``http_last_modified`` moves on every scrape."""

_COLUMNS = ", ".join(SCHEMA.names)


class SnapshotContentError(ValueError):
    """The snapshot's content does not fit the format of design §2.5."""


class EmptySnapshotError(SnapshotContentError):
    """The file holds no orders: a scrape that produced nothing (2026-02-19 00:15 is a
    37-byte bz2 of no bytes). Not a market with no orders, so it is not imported."""


@dataclass(frozen=True, slots=True)
class Snapshot:
    at: datetime
    orders: pa.Table
    """One row per order, in the lake schema without ``date``, ``snapshot_time`` and
    ``change``."""
    duplicates: int
    """Rows dropped because their order was listed twice."""


def read_snapshot_csv(path: Path, at: datetime) -> Snapshot:
    with path.open(encoding="utf-8") as fh:
        first = fh.readline()
    if not first.strip():
        raise EmptySnapshotError(f"{path.name}: no content")
    header = first.strip().split(",")
    columns = frozenset(header)
    if len(columns) != len(header) or columns not in (frozenset(CSV_TYPES), UNIVERSE_COLUMNS):
        raise SnapshotContentError(f"{path.name}: unexpected CSV header {header}")
    types = dict(CSV_TYPES)
    if "universe_id" in columns:
        types["universe_id"] = "VARCHAR"
    spec = "{" + ", ".join(f"'{k}': '{v}'" for k, v in types.items()) + "}"
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute(
            f"CREATE TEMP TABLE raw AS SELECT * FROM read_csv(?, header = true, types = {spec})",
            [str(path)],
        )
        if "universe_id" in columns:
            # Derived from the region, so dropping it loses nothing (design §7.4).
            others = con.execute(
                "SELECT universe_id, count(*) FROM raw WHERE universe_id IS DISTINCT FROM 'eve' "
                "GROUP BY 1 ORDER BY 1"
            ).fetchall()
            if others:
                log.info(
                    "%s: universe_id other than eve: %s",
                    path.name,
                    ", ".join(f"{r[0]} {r[1]}" for r in others),
                )
        total = _count(con, "SELECT count(*) FROM raw")
        orders = con.execute(
            """
SELECT order_id, type_id, region_id, constellation_id, system_id, station_id, location_id,
       is_buy_order, price, volume_remain, volume_total, min_volume, duration,
       strptime(issued, '%Y-%m-%dT%H:%M:%SZ')::TIMESTAMPTZ AS issued,
       "range",
       strptime(http_last_modified, '%Y-%m-%dT%H:%M:%SZ')::TIMESTAMPTZ AS http_last_modified
FROM raw
QUALIFY row_number() OVER (
    PARTITION BY order_id ORDER BY http_last_modified DESC NULLS LAST, price, volume_remain
) = 1
ORDER BY order_id
"""
        ).to_arrow_table()
    finally:
        con.close()
    if orders.num_rows == 0:
        raise EmptySnapshotError(f"{path.name}: a header and no orders")
    if orders.column("order_id").null_count:
        raise SnapshotContentError(f"{path.name}: orders without an order_id")
    return Snapshot(at=at, orders=orders, duplicates=total - orders.num_rows)


def _count(con: duckdb.DuckDBPyConnection, sql: str) -> int:
    row = con.execute(sql).fetchone()
    return 0 if row is None else int(row[0])


def _state_sql(at_param: str) -> str:
    """The book at ``$<at_param>``: per order the last row up to that time, unless gone."""
    return f"""
SELECT * EXCLUDE (change, snapshot_time, date) FROM day
WHERE snapshot_time <= ${at_param}
QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY snapshot_time DESC) = 1
    AND change <> 'gone'
"""


def _diff_sql(before: str, after: str, at_param: str) -> str:
    """Rows of the snapshot at ``$<at_param>`` relative to the book before it: ``before``
    and ``after`` name relations holding one row per order."""
    differs = " OR ".join(f'a."{c}" IS DISTINCT FROM b."{c}"' for c in ORDER_FIELDS)
    fields = ", ".join(f'a."{c}"' for c in ORDER_FIELDS)
    old_fields = ", ".join(f'b."{c}"' for c in ORDER_FIELDS)
    return f"""
SELECT $day AS date, ${at_param} AS snapshot_time, 'new' AS change, a.order_id, {fields},
       a.http_last_modified
FROM {after} a ANTI JOIN {before} b ON a.order_id = b.order_id
UNION ALL
SELECT $day, ${at_param}, 'changed', a.order_id, {fields}, a.http_last_modified
FROM {after} a JOIN {before} b ON a.order_id = b.order_id
WHERE {differs}
UNION ALL
SELECT $day, ${at_param}, 'gone', b.order_id, {old_fields}, b.http_last_modified
FROM {before} b ANTI JOIN {after} a ON a.order_id = b.order_id
"""


def _book_sql(relation: str, at_param: str) -> str:
    fields = ", ".join(f'"{c}"' for c in ORDER_FIELDS)
    return (
        f"SELECT $day AS date, ${at_param} AS snapshot_time, 'book' AS change, order_id, "
        f"{fields}, http_last_modified FROM {relation}"
    )


def merge_snapshot(
    day: date, existing: pa.Table, snapshot: Snapshot, *, merged: Collection[datetime] = ()
) -> pa.Table:
    """``existing`` (the day partition, possibly empty) with ``snapshot`` slotted in at its
    time: the rows of its own time and of the next snapshot's are recomputed from the
    books around it, every other row is kept.

    ``merged`` names the snapshot times merged into the day before. A snapshot whose book
    equals the one before it has no rows, so only this says it is there: without it a
    snapshot slotted in before such a one would leave its book as the new one's."""
    at = snapshot.at
    times = sorted(
        {t for t in existing.column("snapshot_time").to_pylist() if t is not None} | set(merged)
    )
    previous = max((t for t in times if t < at), default=None)
    following = min((t for t in times if t > at), default=None)
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.register("day", existing.cast(SCHEMA))
        con.register("incoming", snapshot.orders)
        params: dict[str, object] = {"day": day, "at": at}
        parts = ["SELECT * FROM day WHERE snapshot_time <> $at"]
        if previous is None:
            parts.append(_book_sql("incoming", "at"))
        else:
            con.execute(
                f"CREATE TEMP TABLE before_book AS {_state_sql('prev')}", {"prev": previous}
            )
            parts.append(_diff_sql("before_book", "incoming", "at"))
        if following is not None:
            params["next"] = following
            con.execute(
                f"CREATE TEMP TABLE after_book AS {_state_sql('next')}", {"next": following}
            )
            parts[0] += " AND snapshot_time <> $next"
            parts.append(_diff_sql("incoming", "after_book", "next"))
        sql = " UNION ALL ".join(f"({p})" for p in parts)
        result = con.execute(
            f"SELECT {_COLUMNS} FROM ({sql}) ORDER BY snapshot_time, region_id, type_id, order_id",
            params,
        ).to_arrow_table()
    finally:
        con.close()
    return result.cast(SCHEMA)


def snapshot_counts(day_rows: pa.Table) -> dict[datetime, int]:
    """Orders in the book at each snapshot time of a day partition: ``book`` and ``new``
    rows add an order, ``gone`` rows remove one."""
    if day_rows.num_rows == 0:
        return {}
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.register("day", day_rows.select(["snapshot_time", "change"]))
        rows = con.execute(
            """
SELECT snapshot_time, sum(delta) OVER (ORDER BY snapshot_time) AS orders
FROM (
    SELECT snapshot_time,
           sum(CASE change WHEN 'gone' THEN -1 WHEN 'changed' THEN 0 ELSE 1 END) AS delta
    FROM day GROUP BY snapshot_time
)
ORDER BY snapshot_time
"""
        ).to_arrow_table()
    finally:
        con.close()
    # Through Arrow: DuckDB's own conversion of TIMESTAMPTZ needs pytz.
    counts: dict[datetime, int] = {}
    for at, orders in zip(
        rows.column("snapshot_time").to_pylist(), rows.column("orders").to_pylist(), strict=True
    ):
        if isinstance(at, datetime) and orders is not None:
            counts[at] = int(orders)
    return counts


def book_at(day_rows: pa.Table, at: datetime) -> pa.Table:
    """The order book of the snapshot at ``at``, rebuilt from a day partition."""
    con = duckdb.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.register("day", day_rows.cast(SCHEMA))
        return con.execute(
            f"SELECT * FROM ({_state_sql('at')}) ORDER BY order_id", {"at": at}
        ).to_arrow_table()
    finally:
        con.close()
