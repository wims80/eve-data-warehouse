"""``sync:market_orders``: EVE Ref's market order snapshots into day partitions (design §7.4).

Discovery reads every year's index, then the day indexes due this run: days never listed,
today and yesterday, and the days listed longest ago. Snapshots are downloaded to scratch,
merged into their day and deleted; no raw file is kept (design §4).
"""

import json
import logging
import shutil
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from evedw.domain.datasets import MARKET_ORDERS, snapshot_time
from evedw.domain.registry import (
    PENDING_STATUSES,
    DiscoveredObject,
    NewRevision,
    ObjectStatus,
    RevisionStatus,
    SourceObject,
    SourceRevision,
)
from evedw.domain.schemas import MARKET_ORDERS as SCHEMA
from evedw.domain.schemas import partition_name
from evedw.jobs.order_book import (
    EmptySnapshotError,
    Snapshot,
    merge_snapshot,
    read_snapshot_csv,
)
from evedw.jobs.runner import JobCancelled, JobOutcome, RunContext
from evedw.jobs.sync import SyncError, ensure_free_space
from evedw.logs import log_context
from evedw.sources.archives import decompress_bz2
from evedw.sources.everef import EveRefClient, UpstreamChangedError
from evedw.store.base import Lake, Registry

log = logging.getLogger(__name__)

TABLE = "market_orders"
LISTED_KEY = "market_orders:listed"
"""Registry state: day -> when its index was last read, as ISO strings."""
SNAPSHOTS_META = "evedw.snapshots"
"""Partition metadata: JSON object of the day's snapshot object keys and their revisions."""
EMPTY = SCHEMA.empty_table()
EMPTY_UPSTREAM = "empty upstream: a scrape with no orders, not imported (design §7.4)"
DAILY_BOOK = "daily book only: before EVEDW_MARKET_ORDERS_FULL_FROM (design §7.4)"


def _found_empty(obj: SourceObject) -> bool:
    return obj.status is ObjectStatus.SKIPPED and (obj.last_error or "").startswith(EMPTY_UPSTREAM)


def load_listed(registry: Registry) -> dict[date, datetime]:
    raw = registry.state_get(LISTED_KEY)
    if not raw:
        return {}
    payload: dict[str, str] = json.loads(raw)
    return {date.fromisoformat(k): datetime.fromisoformat(v) for k, v in payload.items()}


def save_listed(registry: Registry, listed: Mapping[date, datetime], *, now: datetime) -> None:
    payload = {d.isoformat(): t.isoformat() for d, t in sorted(listed.items())}
    registry.state_put(LISTED_KEY, json.dumps(payload, separators=(",", ":")), now=now)


def forget_listing(registry: Registry, day: date) -> None:
    """Make ``day`` read again on the next sync, as if never listed. For a snapshot found
    rewritten during the download: retried against the listing's stale ETag it fails the
    same way, every run, until the recheck rotation reached its day again."""
    listed = load_listed(registry)
    if listed.pop(day, None) is not None:
        save_listed(registry, listed, now=datetime.now(UTC))


@dataclass(slots=True)
class OrderSyncJob:
    client: EveRefClient
    lake: Lake
    full_from: date
    """Every snapshot from this day on; before it only the day's earliest one."""
    date_from: date | None = None
    date_to: date | None = None
    force: bool = False
    sweep: bool = False
    """List every day's index, not only the ones due."""
    offline: bool = False
    max_objects: int | None = 200
    """Day indexes never listed, and snapshots imported, at most this many per run."""
    recheck: int = 10
    """Past days whose index is read again each run, longest unlisted first."""
    today: date | None = None
    clock: Callable[[], float] = time.monotonic

    def __call__(self, ctx: RunContext) -> JobOutcome:
        with log_context(dataset=MARKET_ORDERS.name):
            before = self.client.traffic
            try:
                return self._run(ctx)
            finally:
                traffic = self.client.traffic.since(before).describe()
                log.info("%s traffic: %s", self.client.source_name, traffic)

    def _today(self) -> date:
        return self.today or datetime.now(UTC).date()

    def _ranged(self) -> bool:
        return self.date_from is not None or self.date_to is not None

    def _in_range(self, day: date) -> bool:
        if self.date_from is not None and day < self.date_from:
            return False
        return not (self.date_to is not None and day > self.date_to)

    # -- discovery -----------------------------------------------------------------------

    def discover(self, ctx: RunContext) -> int:
        """List the years and the day indexes due; returns how many days were listed."""
        registry = ctx.registry
        days: dict[date, str] = {}
        today = self._today()
        for year in MARKET_ORDERS.years(today):
            if self.date_from is not None and year < self.date_from.year:
                continue
            if self.date_to is not None and year > self.date_to.year:
                continue
            index = self.client.directory_index(MARKET_ORDERS.index_url(self.client.base_url, year))
            if index is None:
                log.info("no index for year %d", year)
                continue
            for name, url in index.directories:
                try:
                    day = date.fromisoformat(name)
                except ValueError:
                    continue
                if self._in_range(day):
                    days[day] = url
        listed = load_listed(registry)
        chosen = self._choose(days, listed, today)
        log.info(
            "%d days listed upstream, %d never read; reading %d day indexes",
            len(days),
            sum(1 for d in days if d not in listed),
            len(chosen),
        )
        read = 0
        for day in chosen:
            ctx.check_cancelled()
            if self._list_day(ctx, day, days[day]):
                read += 1
            listed[day] = datetime.now(UTC)
            save_listed(registry, listed, now=datetime.now(UTC))
        return read

    def _choose(
        self, days: Mapping[date, str], listed: Mapping[date, datetime], today: date
    ) -> list[date]:
        """Newest first: every day when ranged or sweeping; otherwise the never-listed
        days up to ``max_objects``, today and yesterday, and ``recheck`` days listed
        longest ago."""
        if self._ranged() or self.sweep:
            return sorted(days, reverse=True)
        never = sorted((d for d in days if d not in listed), reverse=True)
        if self.max_objects is not None:
            never = never[: self.max_objects]
        recent = [d for d in days if d >= today - timedelta(days=1)]
        picked = set(never) | set(recent)
        oldest = sorted(
            (d for d in days if d in listed and d not in picked), key=lambda d: listed[d]
        )
        picked |= set(oldest[: self.recheck])
        return sorted(picked, reverse=True)

    def _list_day(self, ctx: RunContext, day: date, url: str) -> bool:
        registry = ctx.registry
        index = self.client.directory_index(url)
        if index is None:
            log.info("no index for %s", day)
            return False
        found: list[DiscoveredObject] = []
        for entry in index.files:
            if MARKET_ORDERS.logical_date(entry.name) != day:
                continue
            found.append(
                DiscoveredObject(
                    dataset=MARKET_ORDERS.name,
                    object_key=MARKET_ORDERS.object_key(day.year, entry.name),
                    url=entry.url,
                    logical_date=day,
                    etag=entry.etag,
                    size=entry.size,
                    last_modified=entry.last_modified,
                    expected_count=None,
                    listing_unchanged=index.unchanged,
                )
            )
        now = datetime.now(UTC)
        summary = registry.upsert_objects(found, now=now)
        seen = {o.object_key for o in found}
        known = registry.objects(dataset=MARKET_ORDERS.name, date_from=day, date_to=day)
        gone = 0
        for obj in known:
            if obj.object_key not in seen and obj.status is not ObjectStatus.GONE:
                registry.mark(MARKET_ORDERS.name, obj.object_key, ObjectStatus.GONE)
                gone += 1
        if day < self.full_from and seen:
            self._daily_book(registry, day)
        if summary.new or summary.changed or gone:
            log.info(
                "%s: %d snapshots listed, %d new, %d changed, %d gone",
                day,
                len(found),
                summary.new,
                summary.changed,
                gone,
            )
        return True

    def _daily_book(self, registry: Registry, day: date) -> None:
        """Before ``full_from`` only the day's earliest snapshot is imported, passing over
        snapshots found empty and ones no longer listed."""
        objects = registry.objects(dataset=MARKET_ORDERS.name, date_from=day, date_to=day)
        candidates = [
            o.object_key
            for o in objects
            if o.status is not ObjectStatus.GONE and not _found_empty(o)
        ]
        if not candidates:
            return
        earliest = min(candidates)
        for obj in objects:
            if obj.status is ObjectStatus.GONE or _found_empty(obj):
                continue
            if obj.object_key == earliest:
                if obj.status is ObjectStatus.SKIPPED:
                    registry.mark(MARKET_ORDERS.name, obj.object_key, ObjectStatus.CHANGED)
            elif obj.status in PENDING_STATUSES and obj.current_revision is None:
                registry.mark(
                    MARKET_ORDERS.name, obj.object_key, ObjectStatus.SKIPPED, error=DAILY_BOOK
                )

    # -- import --------------------------------------------------------------------------

    def _run(self, ctx: RunContext) -> JobOutcome:
        registry = ctx.registry
        if self.offline:
            raise SyncError("market_orders keeps no raw files, so it cannot import offline")
        listed = self.discover(ctx)
        outdated = registry.mark_parser_outdated(MARKET_ORDERS.name, MARKET_ORDERS.parser_version)
        forced = 0
        if self.force:
            for obj in registry.objects(
                dataset=MARKET_ORDERS.name,
                status=ObjectStatus.IMPORTED,
                date_from=self.date_from,
                date_to=self.date_to,
            ):
                registry.mark(MARKET_ORDERS.name, obj.object_key, ObjectStatus.CHANGED)
                forced += 1
        pending = registry.objects(
            dataset=MARKET_ORDERS.name,
            status=PENDING_STATUSES,
            date_from=self.date_from,
            date_to=self.date_to,
        )
        # Newest day first; oldest snapshot first within a day, so a day grows by appending.
        pending.sort(key=lambda o: o.object_key)
        pending.sort(key=lambda o: o.logical_date or date.min, reverse=True)
        if self.max_objects is not None and len(pending) > self.max_objects:
            log.info(
                "%d day indexes read, %d snapshots pending, importing %d (%d parser-outdated, "
                "%d forced)",
                listed,
                len(pending),
                self.max_objects,
                outdated,
                forced,
            )
            pending = pending[: self.max_objects]
        else:
            log.info(
                "%d day indexes read, %d snapshots pending (%d parser-outdated, %d forced)",
                listed,
                len(pending),
                outdated,
                forced,
            )
        scratch = ctx.settings.scratch_dir / ctx.run_id
        scratch.mkdir(parents=True, exist_ok=True)
        imported = rows = deferred = 0
        failures: list[str] = []
        try:
            for obj in pending:
                ctx.check_cancelled()
                with log_context(object_key=obj.object_key):
                    try:
                        orders = self._import(ctx, obj, scratch)
                        if orders is None:
                            continue
                        rows += orders
                        imported += 1
                    except (KeyboardInterrupt, JobCancelled):
                        raise
                    except UpstreamChangedError as exc:
                        deferred += 1
                        if obj.logical_date is not None:
                            forget_listing(ctx.registry, obj.logical_date)
                        log.info("rewritten upstream during the sync, retried next sync: %s", exc)
                    except Exception as exc:
                        log.exception("object failed")
                        failures.append(f"{obj.object_key}: {type(exc).__name__}: {exc}")
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
        if deferred:
            log.info("%d snapshots were rewritten upstream during the sync; next sync", deferred)
        if failures:
            raise SyncError(
                f"{len(failures)} of {len(pending)} snapshots failed "
                f"({imported} imported): " + "; ".join(failures[:5])
            )
        return JobOutcome(objects_changed=imported, rows_written=rows)

    def _import(self, ctx: RunContext, obj: SourceObject, scratch: Path) -> int | None:
        """Download one snapshot, merge it into its day and promote it; returns its orders,
        or None for an empty file, which is skipped."""
        registry = ctx.registry
        name = obj.object_key.rpartition("/")[2]
        at = snapshot_time(name)
        if at is None or obj.logical_date is None:
            raise SyncError(f"{obj.object_key} is not a market order snapshot name")
        revision: SourceRevision | None = None
        try:
            ensure_free_space(ctx.settings)
            registry.mark(MARKET_ORDERS.name, obj.object_key, ObjectStatus.FETCHING)
            download = self.client.download(
                obj.url,
                into_dir=scratch,
                suffix=".csv.bz2",
                expected_size=obj.upstream_size,
                expected_etag=obj.upstream_etag,
            )
            revision = registry.add_revision(
                NewRevision(
                    dataset=MARKET_ORDERS.name,
                    object_key=obj.object_key,
                    sha256=download.sha256,
                    size=download.size,
                    raw_path="",
                    upstream_etag=download.etag or obj.upstream_etag,
                    upstream_last_modified=download.last_modified or obj.upstream_last_modified,
                    parser_version=MARKET_ORDERS.parser_version,
                    fetched_at=datetime.now(UTC),
                )
            )
            registry.mark(MARKET_ORDERS.name, obj.object_key, ObjectStatus.IMPORTING)
            csv_path = scratch / f"{download.sha256}.csv"
            try:
                decompress_bz2(download.path, csv_path)
                download.path.unlink()
                snapshot = read_snapshot_csv(csv_path, at)
            except EmptySnapshotError as exc:
                registry.set_revision_status(
                    MARKET_ORDERS.name, obj.object_key, revision.revision, RevisionStatus.FAILED
                )
                registry.mark(
                    MARKET_ORDERS.name,
                    obj.object_key,
                    ObjectStatus.SKIPPED,
                    error=f"{EMPTY_UPSTREAM}; {download.size} bytes",
                )
                log.warning("empty snapshot upstream (%d bytes), skipped: %s", download.size, exc)
                if obj.logical_date < self.full_from:
                    self._daily_book(registry, obj.logical_date)
                return None
            finally:
                download.path.unlink(missing_ok=True)
                csv_path.unlink(missing_ok=True)
            if snapshot.duplicates:
                log.warning("%d orders listed twice; kept the latest of each", snapshot.duplicates)
            self._write_day(obj.logical_date, obj.object_key, revision, snapshot)
            orders = snapshot.orders.num_rows
            registry.promote(
                MARKET_ORDERS.name,
                obj.object_key,
                revision.revision,
                observed_count=orders,
                verified=None,
                imported_at=datetime.now(UTC),
            )
            log.info("imported revision %d: %d orders", revision.revision, orders)
            return orders
        except (KeyboardInterrupt, JobCancelled):
            registry.mark(
                MARKET_ORDERS.name, obj.object_key, ObjectStatus.FAILED, error="interrupted"
            )
            raise
        except UpstreamChangedError as exc:
            registry.mark(
                MARKET_ORDERS.name,
                obj.object_key,
                ObjectStatus.CHANGED,
                error=f"rewritten upstream during the sync: {exc}",
            )
            raise
        except Exception as exc:
            if revision is not None:
                registry.set_revision_status(
                    MARKET_ORDERS.name, obj.object_key, revision.revision, RevisionStatus.FAILED
                )
            registry.mark(
                MARKET_ORDERS.name,
                obj.object_key,
                ObjectStatus.FAILED,
                error=f"{type(exc).__name__}: {exc}",
            )
            raise

    def _write_day(
        self, day: date, object_key: str, revision: SourceRevision, snapshot: Snapshot
    ) -> None:
        """Merge ``snapshot`` into its day partition and replace the partition atomically;
        the metadata lists every snapshot in it with its revision."""
        partition = partition_name(TABLE, day)
        existing = self.lake.read_partition(TABLE, partition)
        info = self.lake.partition(TABLE, partition)
        snapshots: dict[str, int] = {}
        if info is not None and info.metadata.get(SNAPSHOTS_META):
            snapshots = json.loads(info.metadata[SNAPSHOTS_META])
        times = {at for key in snapshots if (at := snapshot_time(key.rpartition("/")[2]))}
        snapshots[object_key] = revision.revision
        merged = merge_snapshot(
            day, existing if existing is not None else EMPTY, snapshot, merged=times
        )
        self.lake.write_partition(
            TABLE,
            partition,
            merged,
            metadata={
                "evedw.dataset": MARKET_ORDERS.name,
                "evedw.parser_version": str(MARKET_ORDERS.parser_version),
                "evedw.written_at": datetime.now(UTC).isoformat(),
                SNAPSHOTS_META: json.dumps(dict(sorted(snapshots.items())), separators=(",", ":")),
            },
        )
