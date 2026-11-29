"""The market order normaliser: snapshots into a day of books and changes (design §7.4)."""

import bz2
from collections import Counter
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
import pytest

from evedw.domain.schemas import MARKET_ORDERS
from evedw.jobs.order_book import (
    EmptySnapshotError,
    Snapshot,
    SnapshotContentError,
    book_at,
    merge_snapshot,
    read_snapshot_csv,
    snapshot_counts,
)
from tests.helpers import FIXTURES

ORDERS = FIXTURES / "market_orders"
DAY = date(2026, 11, 3)
T1 = datetime(2026, 11, 3, 12, 15, 6, tzinfo=UTC)
T2 = datetime(2026, 11, 3, 12, 45, 6, tzinfo=UTC)
EMPTY = MARKET_ORDERS.empty_table()


def snapshot(tmp_path: Path, name: str, at: datetime) -> Snapshot:
    csv = tmp_path / name.removesuffix(".bz2")
    csv.write_bytes(bz2.decompress((ORDERS / name).read_bytes()))
    return read_snapshot_csv(csv, at)


@pytest.fixture
def first(tmp_path: Path) -> Snapshot:
    return snapshot(tmp_path, "market-orders-2026-11-03_12-15-06.v3.csv.bz2", T1)


@pytest.fixture
def second(tmp_path: Path) -> Snapshot:
    return snapshot(tmp_path, "market-orders-2026-11-03_12-45-06.v3.csv.bz2", T2)


def without_page_time(table: pa.Table) -> pa.Table:
    return table.drop_columns(["http_last_modified"])


def test_reads_the_current_format(first: Snapshot) -> None:
    assert first.orders.num_rows == 41 and first.duplicates == 0
    row = first.orders.to_pylist()[0]
    assert set(row) == {
        "order_id",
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
        "http_last_modified",
    }
    assert row["region_id"] == 10000002 and row["type_id"] in (22113, 56710)
    assert row["issued"].tzinfo is not None


def test_reads_the_2021_format_with_universe_id(tmp_path: Path) -> None:
    at = datetime(2021, 6, 19, 16, 50, 12, tzinfo=UTC)
    old = snapshot(tmp_path, "market-orders-2021-06-19_16-50-12.v3.csv.bz2", at)
    assert old.orders.num_rows == 2
    assert old.orders.column("order_id").to_pylist() == [5884280397, 5980151223]
    assert old.orders.column("http_last_modified")[0].as_py() == datetime(
        2021, 6, 19, 16, 45, 32, tzinfo=UTC
    )


def test_rejects_an_unknown_header_and_reads_any_universe(tmp_path: Path) -> None:
    odd = tmp_path / "odd.csv"
    odd.write_text("order_id,price\n1,2.0\n", encoding="utf-8")
    with pytest.raises(SnapshotContentError, match="unexpected CSV header"):
        read_snapshot_csv(odd, T1)
    old = bz2.decompress(
        (ORDERS / "market-orders-2021-06-19_16-50-12.v3.csv.bz2").read_bytes()
    ).decode()
    other = tmp_path / "wormhole.csv"
    other.write_text(old.replace(",eve\n", ",wormhole\n", 1), encoding="utf-8")
    assert read_snapshot_csv(other, T1).orders.num_rows == 2


def test_an_order_listed_twice_keeps_the_latest_row(tmp_path: Path) -> None:
    text = bz2.decompress(
        (ORDERS / "market-orders-2026-11-03_12-15-06.v3.csv.bz2").read_bytes()
    ).decode()
    header, row = text.splitlines()[:2]
    columns = header.split(",")
    later = row.split(",")
    later[columns.index("http_last_modified")] = "2026-11-03T13:00:00Z"
    later[columns.index("price")] = "123.0"
    dup = tmp_path / "dup.csv"
    dup.write_text("\n".join([header, row, ",".join(later)]) + "\n", encoding="utf-8")
    snap = read_snapshot_csv(dup, T1)
    assert snap.orders.num_rows == 1 and snap.duplicates == 1
    assert snap.orders.column("price").to_pylist() == [123.0]


def test_first_snapshot_is_the_book_and_later_ones_are_changes(
    first: Snapshot, second: Snapshot
) -> None:
    day = merge_snapshot(DAY, merge_snapshot(DAY, EMPTY, first), second)
    assert day.schema.equals(MARKET_ORDERS)
    times, changes = day.column("snapshot_time").to_pylist(), day.column("change").to_pylist()
    kinds = Counter(zip(times, changes, strict=True))
    assert kinds[(T1, "book")] == 41
    assert {k for t, k in kinds if t == T2} == {"new", "gone", "changed"}
    assert set(day.column("date").to_pylist()) == {DAY}

    assert snapshot_counts(day) == {T1: 41, T2: second.orders.num_rows}
    assert without_page_time(book_at(day, T1)).equals(
        without_page_time(first.orders.cast(book_at(day, T1).schema))
    )
    rebuilt = book_at(day, T2)
    assert without_page_time(rebuilt).equals(without_page_time(second.orders.cast(rebuilt.schema)))
    gone = day.filter(pa.compute.equal(day.column("change"), "gone"))  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownArgumentType]
    assert set(gone.column("order_id").to_pylist()).isdisjoint(
        second.orders.column("order_id").to_pylist()
    )


def test_a_late_snapshot_slots_in_and_a_rewrite_replaces_its_rows(
    first: Snapshot, second: Snapshot
) -> None:
    forward = merge_snapshot(DAY, merge_snapshot(DAY, EMPTY, first), second)
    backward = merge_snapshot(DAY, merge_snapshot(DAY, EMPTY, second), first)
    assert forward.equals(backward)
    assert merge_snapshot(DAY, forward, second).equals(forward)
    assert merge_snapshot(DAY, forward, first).equals(forward)


def test_a_snapshot_that_changed_nothing_keeps_its_book_when_one_slots_in_before_it(
    first: Snapshot, second: Snapshot
) -> None:
    # Upstream serves the same book twice (T1 and T3); the copy at T3 adds no row.
    t3 = datetime(2026, 11, 3, 13, 15, 6, tzinfo=UTC)
    day = merge_snapshot(DAY, EMPTY, first)
    day = merge_snapshot(DAY, day, replace(first, at=t3), merged={T1})
    assert set(day.column("snapshot_time").to_pylist()) == {T1}
    # A backfill brings the snapshot between them.
    day = merge_snapshot(DAY, day, second, merged={T1, t3})
    rebuilt = book_at(day, t3)
    assert without_page_time(rebuilt).equals(without_page_time(first.orders.cast(rebuilt.schema)))
    assert snapshot_counts(day)[t3] == first.orders.num_rows


def test_counts_of_an_empty_day() -> None:
    assert snapshot_counts(EMPTY) == {}


def test_an_empty_file_or_header_only_is_an_empty_snapshot(tmp_path: Path) -> None:
    empty = tmp_path / "empty.csv"
    empty.write_text("", encoding="utf-8")
    with pytest.raises(EmptySnapshotError, match="no content"):
        read_snapshot_csv(empty, T1)
    text = bz2.decompress(
        (ORDERS / "market-orders-2026-11-03_12-15-06.v3.csv.bz2").read_bytes()
    ).decode()
    header_only = tmp_path / "header.csv"
    header_only.write_text(text.splitlines()[0] + "\n", encoding="utf-8")
    with pytest.raises(EmptySnapshotError, match="no orders"):
        read_snapshot_csv(header_only, T1)
