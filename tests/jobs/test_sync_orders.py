"""End-to-end ``sync:market_orders`` against a fake EVE Ref (design §7.4)."""

import bz2
import json
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any

import httpx
import pytest
import respx

from evedw.config import Settings
from evedw.domain.datasets import MARKET_ORDERS
from evedw.domain.registry import (
    DiscoveredObject,
    NewRevision,
    ObjectStatus,
    RunStatus,
    Trigger,
)
from evedw.domain.schemas import partition_name
from evedw.jobs.order_book import book_at, snapshot_counts
from evedw.jobs.order_sync import OrderSyncJob, load_listed
from evedw.jobs.runner import JobRunner, WriterLock
from evedw.jobs.verify import verify_dataset
from evedw.sources.everef import EveRefClient
from evedw.store import open_lake
from evedw.store.base import Lake, Registry
from tests.helpers import BASE_URL, FIXTURES, md5

ORDERS = FIXTURES / "market_orders"
A = (ORDERS / "market-orders-2026-11-03_12-15-06.v3.csv.bz2").read_bytes()
B = (ORDERS / "market-orders-2026-11-03_12-45-06.v3.csv.bz2").read_bytes()
TODAY = date(2026, 11, 4)
FULL_FROM = date(2026, 11, 3)
OLD, FULL = date(2026, 11, 2), date(2026, 11, 3)
PREFIX = f"{BASE_URL}/market-orders/history"


def name(day: date, hhmmss: str) -> str:
    return f"market-orders-{day.isoformat()}_{hhmmss}.v3.csv.bz2"


class FakeOrders:
    """Year indexes of day directories, day indexes of snapshot files, the files."""

    def __init__(self, router: respx.Router) -> None:
        self.days: dict[date, dict[str, bytes]] = {}
        self.served: dict[str, bytes] = {}
        """File bodies a download gets instead of the listed one: rewritten meanwhile."""
        self.hits: Counter[str] = Counter()
        router.route(method__in=["GET", "HEAD"], url__startswith=PREFIX).mock(
            side_effect=self._handle
        )

    def put(self, day: date, hhmmss: str, data: bytes) -> None:
        self.days.setdefault(day, {})[name(day, hhmmss)] = data

    def drop(self, day: date, hhmmss: str) -> None:
        del self.days[day][name(day, hhmmss)]

    def count(self, suffix: str) -> int:
        return sum(n for key, n in self.hits.items() if key.endswith(suffix))

    def day_listings(self) -> int:
        return sum(
            n for key, n in self.hits.items() if key.endswith("/index.json") and key.count("-") >= 2
        )

    def _handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        self.hits[path] += 1
        parts = path.strip("/").split("/")
        if parts[-1] == "index.json" and len(parts[-2]) == 4:
            year = int(parts[-2])
            dirs = [
                {"name": d.isoformat(), "index_url": f"{PREFIX}/{year}/{d.isoformat()}/index.json"}
                for d in sorted(self.days)
                if d.year == year
            ]
            return httpx.Response(200, json={"directories": dirs, "path": f"x/{year}"})
        if parts[-1] == "index.json":
            day = date.fromisoformat(parts[-2])
            files = [
                {
                    "name": n,
                    "size": len(data),
                    "etag": md5(data),
                    "last_modified": f"{day.isoformat()}T23:00:00Z",
                    "type": "market-orders",
                    "url": f"{PREFIX}/{day.year}/{day.isoformat()}/{n}",
                }
                for n, data in sorted(self.days.get(day, {}).items())
            ]
            return httpx.Response(200, json={"files": files, "path": "x"})
        day = date.fromisoformat(parts[-2])
        data = self.served.get(parts[-1], self.days.get(day, {}).get(parts[-1]))
        if data is None:
            return httpx.Response(404)
        headers = {"ETag": f'"{md5(data)}"', "Content-Length": str(len(data))}
        return httpx.Response(200, content=data, headers=headers)


@dataclass
class Env:
    settings: Settings
    registry: Registry
    lake: Lake
    lock: WriterLock
    client: EveRefClient
    fake: FakeOrders

    def sync(self, **kwargs: Any) -> Any:
        job = OrderSyncJob(
            client=self.client, lake=self.lake, full_from=FULL_FROM, today=TODAY, **kwargs
        )
        runner = JobRunner(self.settings, self.registry, self.lock)
        return runner.run("sync:market_orders", job, trigger=Trigger.MANUAL, params={})

    def status(self, day: date, hhmmss: str) -> ObjectStatus:
        obj = self.registry.get_object("market_orders", f"{day.year}/{name(day, hhmmss)}")
        assert obj is not None
        return obj.status

    def counts(self, day: date) -> dict[datetime, int]:
        rows = self.lake.read_partition("market_orders", partition_name("market_orders", day))
        assert rows is not None
        return snapshot_counts(rows)

    def verify(self) -> Any:
        return verify_dataset(self.settings, self.registry, self.lake, MARKET_ORDERS)


@pytest.fixture
def env(settings: Settings, registry: Registry) -> Iterator[Env]:
    with respx.mock(assert_all_called=False) as router:
        fake = FakeOrders(router)
        client = EveRefClient(
            BASE_URL, client=httpx.Client(), backoff_seconds=0.0, sleep=lambda _: None, spacing=0.0
        )
        with WriterLock(settings.lock_path) as lock:
            yield Env(settings, registry, open_lake(settings), lock, client, fake)
        client.close()


def at(day: date, hhmmss: str) -> datetime:
    h, m, s = (int(x) for x in hhmmss.split("-"))
    return datetime(day.year, day.month, day.day, h, m, s, tzinfo=UTC)


def test_full_days_get_every_snapshot_and_older_days_one_book(env: Env) -> None:
    env.fake.put(OLD, "00-15-06", A)
    env.fake.put(OLD, "00-45-06", B)
    env.fake.put(FULL, "00-15-06", A)
    env.fake.put(FULL, "00-45-06", B)
    run = env.sync()
    assert run.status is RunStatus.SUCCEEDED and run.objects_changed == 3
    assert env.status(OLD, "00-15-06") is ObjectStatus.IMPORTED
    assert env.status(OLD, "00-45-06") is ObjectStatus.SKIPPED
    assert env.status(FULL, "00-15-06") is ObjectStatus.IMPORTED
    assert env.status(FULL, "00-45-06") is ObjectStatus.IMPORTED

    assert env.counts(OLD) == {at(OLD, "00-15-06"): 41}
    assert env.counts(FULL) == {at(FULL, "00-15-06"): 41, at(FULL, "00-45-06"): 41}
    info = env.lake.partition("market_orders", partition_name("market_orders", FULL))
    assert info is not None
    assert json.loads(info.metadata["evedw.snapshots"]) == {
        f"2026/{name(FULL, '00-15-06')}": 1,
        f"2026/{name(FULL, '00-45-06')}": 1,
    }
    revision = env.registry.current_revision("market_orders", f"2026/{name(FULL, '00-15-06')}")
    assert revision is not None and revision.raw_path == "" and revision.observed_count == 41
    assert not (env.settings.raw_dir / "market_orders").exists()
    assert not list(env.settings.scratch_dir.iterdir())
    assert env.fake.count(".csv.bz2") == 3

    report = env.verify()
    assert report.ok, report.to_text()
    assert report.objects_checked == 3 and report.raw_files_hashed == 0


def test_a_quiet_sync_reads_recent_days_and_the_rotation_only(env: Env) -> None:
    for d in range(1, 31):
        env.fake.put(date(2026, 10, d), "00-15-06", A)
    env.fake.put(FULL, "00-15-06", A)
    env.sync(recheck=2)
    assert env.fake.day_listings() == 31
    first = load_listed(env.registry)
    assert len(first) == 31

    before = env.fake.day_listings()
    run = env.sync(recheck=2)
    assert run.objects_changed == 0 and env.fake.count(".csv.bz2") == 31
    # Today and yesterday are not listed upstream here; FULL (11-03) is yesterday.
    assert env.fake.day_listings() - before == 3
    again = load_listed(env.registry)
    reread = {d for d in again if again[d] != first[d]}
    assert FULL in reread and len(reread) == 3


def test_a_snapshot_rewritten_during_the_sync_has_its_day_read_again(env: Env) -> None:
    for d in range(1, 6):
        env.fake.put(date(2026, 10, d), "00-15-06", A)
    day = date(2026, 10, 2)
    env.fake.served[name(day, "00-15-06")] = B  # rewritten between listing and download
    env.sync(recheck=0)
    assert env.status(day, "00-15-06") is ObjectStatus.CHANGED

    env.fake.put(day, "00-15-06", B)
    del env.fake.served[name(day, "00-15-06")]
    run = env.sync(recheck=0)
    assert run.objects_changed == 1
    assert env.status(day, "00-15-06") is ObjectStatus.IMPORTED


def test_never_listed_days_are_read_in_slices_newest_first(env: Env) -> None:
    for d in range(1, 11):
        env.fake.put(date(2026, 10, d), "00-15-06", A)
    run = env.sync(max_objects=4, recheck=0)
    assert run.objects_changed == 4
    assert set(load_listed(env.registry)) == {date(2026, 10, d) for d in (7, 8, 9, 10)}
    env.sync(max_objects=4, recheck=0)
    env.sync(max_objects=4, recheck=0)
    assert len(load_listed(env.registry)) == 10
    assert env.verify().ok


def test_a_late_snapshot_slots_into_its_day(env: Env) -> None:
    env.fake.put(FULL, "00-45-06", B)
    env.sync()
    assert env.counts(FULL) == {at(FULL, "00-45-06"): 41}
    env.fake.put(FULL, "00-15-06", A)
    env.fake.put(FULL, "01-15-06", A)
    run = env.sync()
    assert run.objects_changed == 2
    assert env.counts(FULL) == {
        at(FULL, "00-15-06"): 41,
        at(FULL, "00-45-06"): 41,
        at(FULL, "01-15-06"): 41,
    }
    report = env.verify()
    assert report.ok, report.to_text()


def test_a_repeated_book_verifies_and_survives_a_snapshot_slotted_in_before_it(
    env: Env,
) -> None:
    env.fake.put(FULL, "00-15-06", A)
    env.fake.put(FULL, "01-15-06", A)  # served again unchanged: no rows of its own
    env.sync()
    assert env.counts(FULL) == {at(FULL, "00-15-06"): 41}
    report = env.verify()
    assert report.ok, report.to_text()

    env.fake.put(FULL, "00-45-06", B)
    env.sync()
    rows = env.lake.read_partition("market_orders", partition_name("market_orders", FULL))
    assert rows is not None

    def ids(hhmmss: str) -> list[int | None]:
        return book_at(rows, at(FULL, hhmmss)).column("order_id").to_pylist()

    assert ids("01-15-06") == ids("00-15-06") != ids("00-45-06")
    report = env.verify()
    assert report.ok, report.to_text()


def test_a_snapshot_never_merged_is_missing_even_when_its_count_matches(env: Env) -> None:
    env.fake.put(FULL, "00-15-06", A)
    env.sync()
    # Recorded imported with the day's count, but its rows never reached the partition.
    key = f"{FULL.year}/{name(FULL, '01-15-06')}"
    now = datetime.now(UTC)
    env.registry.upsert_objects(
        [
            DiscoveredObject(
                dataset="market_orders",
                object_key=key,
                url=f"{PREFIX}/{key}",
                logical_date=FULL,
                etag="e",
                size=1,
                last_modified=None,
                expected_count=None,
            )
        ],
        now=now,
    )
    revision = env.registry.add_revision(
        NewRevision(
            dataset="market_orders",
            object_key=key,
            sha256="b" * 64,
            size=1,
            raw_path="none",
            upstream_etag="e",
            upstream_last_modified=None,
            parser_version=MARKET_ORDERS.parser_version,
            fetched_at=now,
        )
    )
    env.registry.promote(
        "market_orders", key, revision.revision, observed_count=41, verified=None, imported_at=now
    )
    report = env.verify()
    assert [(i.kind, i.object_key) for i in report.issues] == [("missing_snapshot", key)]


def test_a_vanished_snapshot_is_gone_and_its_rows_stay(env: Env) -> None:
    env.fake.put(FULL, "00-15-06", A)
    env.fake.put(FULL, "00-45-06", B)
    env.sync()
    env.fake.drop(FULL, "00-45-06")
    env.sync()
    assert env.status(FULL, "00-45-06") is ObjectStatus.GONE
    assert len(env.counts(FULL)) == 2
    report = env.verify()
    assert report.ok, report.to_text()
    assert [n.kind for n in report.notes] == ["upstream_gone"]


def test_offline_is_refused(env: Env) -> None:
    with pytest.raises(Exception, match="no raw files"):
        env.sync(offline=True)


EMPTY_FILE = bz2.compress(b"")


def test_an_empty_earliest_snapshot_hands_the_book_to_the_next(env: Env) -> None:
    env.fake.put(OLD, "00-15-06", EMPTY_FILE)
    env.fake.put(OLD, "00-45-06", A)
    env.fake.put(OLD, "01-15-06", B)
    run = env.sync()
    assert run.status is RunStatus.SUCCEEDED and run.objects_changed == 0
    assert env.status(OLD, "00-15-06") is ObjectStatus.SKIPPED
    assert env.status(OLD, "00-45-06") is ObjectStatus.CHANGED
    assert env.status(OLD, "01-15-06") is ObjectStatus.SKIPPED

    run = env.sync(sweep=True)
    assert run.status is RunStatus.SUCCEEDED and run.objects_changed == 1
    assert env.counts(OLD) == {at(OLD, "00-45-06"): 41}
    # Listing the day again keeps the empty file skipped and the book in place.
    env.sync(sweep=True)
    assert env.status(OLD, "00-15-06") is ObjectStatus.SKIPPED
    assert env.status(OLD, "00-45-06") is ObjectStatus.IMPORTED
    report = env.verify()
    assert report.ok, report.to_text()


def test_an_empty_snapshot_inside_a_full_day_is_passed_over(env: Env) -> None:
    env.fake.put(FULL, "00-15-06", A)
    env.fake.put(FULL, "00-45-06", EMPTY_FILE)
    env.fake.put(FULL, "01-15-06", B)
    run = env.sync()
    assert run.status is RunStatus.SUCCEEDED and run.objects_changed == 2
    assert env.status(FULL, "00-45-06") is ObjectStatus.SKIPPED
    assert env.counts(FULL) == {at(FULL, "00-15-06"): 41, at(FULL, "01-15-06"): 41}
    assert env.verify().ok
