"""Generic dataset sync: discover, fetch, import, newest first.

The loop is the same for every index-driven dataset. What differs per dataset is the
``Importer`` that turns a retained raw file into lake partitions.
"""

import logging
import shutil
import time
from collections.abc import Callable, Collection, Iterable
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Protocol

from evedw.config import Settings
from evedw.domain.datasets import Dataset
from evedw.domain.registry import (
    PENDING_STATUSES,
    DiscoveredObject,
    NewRevision,
    ObjectStatus,
    RevisionStatus,
    SourceObject,
    SourceRevision,
    UpsertSummary,
)
from evedw.jobs import sweep as sweeps
from evedw.jobs.runner import JobCancelled, JobOutcome, RunContext
from evedw.logs import log_context
from evedw.sources.everef import CONCURRENCY, EveRefClient, UpstreamChangedError
from evedw.sources.zkillboard import ZKillboardRefused
from evedw.store.base import PartitionInfo

log = logging.getLogger(__name__)

SWEEP_CHUNK = 10
"""Objects a sweep slice HEADs between checks of its time budget and saves of its cursor."""

STALE_RUNS = 3
"""Consecutive syncs whose download serves the same other etag than discovery recorded,
after which that copy is imported as provisional (design §6)."""


class DiskSpaceError(RuntimeError):
    pass


class SyncError(RuntimeError):
    """One or more objects failed; the successful ones stay promoted."""


@dataclass(frozen=True, slots=True)
class ImportResult:
    rows: int
    partitions: list[PartitionInfo] = field(default_factory=lambda: [])


class Importer(Protocol):
    @property
    def dataset(self) -> Dataset: ...

    def import_revision(
        self,
        ctx: RunContext,
        obj: SourceObject,
        revision: SourceRevision,
        *,
        raw_file: Path,
        scratch_dir: Path,
    ) -> ImportResult:
        """Normalise ``raw_file`` into the lake. Must not touch the registry."""
        ...

    def before_import(self, ctx: RunContext, obj: SourceObject) -> None:
        """Before ``import_revision`` changes the lake: killmails record the merged days the
        object can reach as awaiting a merge, so a run that stops before ``finish`` leaves
        them for the next one; other datasets do nothing."""
        ...

    def finish(self, ctx: RunContext, days: Collection[date]) -> None:
        """After the run's imports, with the logical days it imported: killmails merge
        them, and any an earlier run left, into the merged layer; other datasets do
        nothing."""
        ...


def ensure_free_space(settings: Settings) -> None:
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    free_gb = shutil.disk_usage(settings.data_dir).free / 1e9
    if free_gb < settings.min_free_gb:
        raise DiskSpaceError(
            f"{free_gb:.1f} GB free under {settings.data_dir}, floor is {settings.min_free_gb} GB"
        )


def split_object_name(object_key: str) -> tuple[str, str, str]:
    """``2026/market-history-2026-10-01.csv.bz2`` -> (``2026``, ``market-history-2026-10-01``,
    ``.csv.bz2``)."""
    year, _, name = object_key.partition("/")
    suffix = "".join(Path(name).suffixes)
    stem = name[: -len(suffix)] if suffix else name
    return year, stem, suffix


def raw_dir_for(settings: Settings, dataset: Dataset, object_key: str) -> Path:
    year, stem, _ = split_object_name(object_key)
    return settings.raw_dir / dataset.name / year / stem


@dataclass(slots=True)
class SyncJob:
    """Callable job: ``runner.run("sync:<dataset>", SyncJob(...), ...)``."""

    dataset: Dataset
    client: EveRefClient
    importer: Importer
    date_from: date | None = None
    date_to: date | None = None
    force: bool = False
    today: date | None = None
    head_days: int = 30
    """Objects younger than this always get their file headers refreshed."""
    sweep: bool = False
    """Refresh headers of every object, catching rewrites of old days."""
    sweep_slice: timedelta | None = None
    """With ``sweep``, check headers for at most this long, oldest objects first, and keep
    the cursor in registry state so the next sweep run continues the pass (design §6).
    None sweeps every object in one run."""
    clock: Callable[[], float] = time.monotonic
    head_workers: int = CONCURRENCY
    max_objects: int | None = None
    """Import at most this many objects, newest first, and leave the rest for the next run:
    the first zKillboard history import runs in slices (design §7.1)."""
    offline: bool = False
    """Send no requests: skip discovery and import only objects whose current upstream
    etag has a retained raw file. With ``force`` this rebuilds the lake from ``raw/``."""

    def __call__(self, ctx: RunContext) -> JobOutcome:
        with log_context(dataset=self.dataset.name):
            before = self.client.traffic
            try:
                return self._run(ctx)
            finally:
                traffic = self.client.traffic.since(before).describe()
                log.info("%s traffic: %s", self.client.source_name, traffic)

    # -- discovery -----------------------------------------------------------------------

    def _years(self) -> list[int]:
        today = self.today or datetime.now(UTC).date()
        years = list(self.dataset.years(today))
        if self.date_from is not None:
            years = [y for y in years if y >= self.date_from.year]
        if self.date_to is not None:
            years = [y for y in years if y <= self.date_to.year]
        return years

    def discover(self, ctx: RunContext) -> int:
        registry = ctx.registry
        now = datetime.now(UTC)
        summary = UpsertSummary()
        gone = 0
        if self.offline:
            log.info("offline: no discovery, the registry is taken as it stands")
        else:
            found = self.client.discover(self.dataset, self._years())
            found, swept = self._refresh_headers(ctx, found)
            summary = registry.upsert_objects(found, now=now)
            # Sweep chunks were upserted as they went, so here they count as unchanged.
            summary = UpsertSummary(
                new=summary.new + swept.new,
                changed=summary.changed + swept.changed,
                unchanged=summary.unchanged - swept.new - swept.changed,
            )
            if self.date_from is None and self.date_to is None:
                gone = registry.mark_missing(
                    self.dataset.name, {o.object_key for o in found}, now=now
                )
        outdated = registry.mark_parser_outdated(self.dataset.name, self.dataset.parser_version)
        forced = 0
        if self.force:
            for obj in registry.objects(
                dataset=self.dataset.name,
                status=ObjectStatus.IMPORTED,
                date_from=self.date_from,
                date_to=self.date_to,
            ):
                registry.mark(self.dataset.name, obj.object_key, ObjectStatus.CHANGED)
                forced += 1
        log.info(
            "discovered %d objects: %d new, %d changed, %d unchanged, %d gone, "
            "%d parser-outdated, %d forced",
            summary.total,
            summary.new,
            summary.changed,
            summary.unchanged,
            gone,
            outdated,
            forced,
        )
        return summary.new + summary.changed + outdated + forced

    def _refresh_headers(
        self, ctx: RunContext, found: list[DiscoveredObject]
    ) -> tuple[list[DiscoveredObject], UpsertSummary]:
        """HEAD the files whose index metadata cannot be trusted; returns them with what
        a sweep slice already upserted.

        See ``EveRefClient.refresh_headers`` for why the index is not enough.
        """
        today = self.today or datetime.now(UTC).date()
        tail_start = today - timedelta(days=self.head_days)
        ranged = self.date_from is not None or self.date_to is not None
        existing = {o.object_key: o for o in ctx.registry.objects(dataset=self.dataset.name)}
        found = list(found)
        selected: list[int] = []
        for index, obj in enumerate(found):
            known = existing.get(obj.object_key)
            if ranged:
                # A targeted run touches only its range, and all of it. Outside it, a known
                # object keeps what the registry holds: its headers were not checked, and
                # index metadata (lagging, or absent for HTML listings) would mark it changed.
                if self._in_range(obj.logical_date):
                    selected.append(index)
                elif known is not None:
                    found[index] = _with_known_headers(obj, known)
                continue
            if (
                (self.sweep and self.sweep_slice is None)
                or known is None
                # A pending object is about to be downloaded, so its headers must be fresh;
                # from an unchanged listing they were checked when it last changed, unless
                # the last attempt failed (design §6).
                or (
                    known.status in PENDING_STATUSES
                    and (
                        not obj.listing_unchanged
                        or known.status is ObjectStatus.FAILED
                        or known.last_error is not None
                    )
                )
                # A provisional object waits for upstream to serve the newer copy.
                or known.status is ObjectStatus.PROVISIONAL
                or (known.differs_from(obj) and not obj.listing_unchanged)
                or (obj.logical_date is not None and obj.logical_date >= tail_start)
            ):
                selected.append(index)
            elif known.differs_from(obj):
                # The listing is unchanged, so this lagging entry is the one the last
                # changed listing showed, and HEAD checked the file then: the registry holds
                # what the file said, which is what a HEAD would say now.
                found[index] = _with_known_headers(obj, known)
        result = list(found)
        if selected:
            log.info("refreshing headers of %d of %d objects", len(selected), len(found))
            refreshed = self.client.refresh_headers(
                (found[i] for i in selected), workers=self.head_workers, cancel=ctx.check_cancelled
            )
            for index, obj in zip(selected, refreshed, strict=True):
                result[index] = obj
        swept = UpsertSummary()
        if self.sweep and self.sweep_slice is not None and not ranged:
            swept = self._sweep_slice(ctx, result, self.sweep_slice, checked=set(selected))
        return result, swept

    def _sweep_slice(
        self,
        ctx: RunContext,
        found: list[DiscoveredObject],
        budget: timedelta,
        *,
        checked: set[int],
    ) -> UpsertSummary:
        """HEAD the objects after the sweep cursor, oldest first, until ``budget`` is spent,
        replacing them in ``found``. Each chunk is upserted and then the cursor saved, so
        a cancelled or killed slice keeps its progress and the headers behind the cursor;
        saved before them, a stop lost the chunks the cursor had passed for the whole
        pass. The pass is complete once no object is left after the cursor."""
        registry = ctx.registry
        progress = sweeps.load(registry, self.dataset.name)
        if not progress.in_progress:
            progress = replace(progress, started_at=datetime.now(UTC))
        after = progress.cursor or ""
        order = sorted(
            (i for i, obj in enumerate(found) if i not in checked and obj.object_key > after),
            key=lambda i: found[i].object_key,
        )
        deadline = self.clock() + budget.total_seconds()
        done = 0
        swept = UpsertSummary()
        for start in range(0, len(order), SWEEP_CHUNK):
            if self.clock() >= deadline:
                break
            chunk = order[start : start + SWEEP_CHUNK]
            refreshed = self.client.refresh_headers(
                (found[i] for i in chunk), workers=self.head_workers, cancel=ctx.check_cancelled
            )
            for index, obj in zip(chunk, refreshed, strict=True):
                found[index] = obj
            upserted = registry.upsert_objects([found[i] for i in chunk], now=datetime.now(UTC))
            swept = UpsertSummary(
                new=swept.new + upserted.new, changed=swept.changed + upserted.changed
            )
            done += len(chunk)
            progress = replace(progress, cursor=found[chunk[-1]].object_key)
            sweeps.save(registry, self.dataset.name, progress, now=datetime.now(UTC))
        else:
            progress = replace(progress, cursor=None, finished_at=datetime.now(UTC))
            sweeps.save(registry, self.dataset.name, progress, now=datetime.now(UTC))
            log.info("sweep: checked %d headers, pass complete", done)
            return swept
        log.info(
            "sweep: checked %d headers this slice, %d left in the pass, up to %s",
            done,
            len(order) - done,
            progress.cursor,
        )
        return swept

    def _in_range(self, day: date | None) -> bool:
        """True when an explicit range was given and ``day`` falls inside it."""
        if self.date_from is None and self.date_to is None:
            return False
        if day is None:
            return False
        if self.date_from is not None and day < self.date_from:
            return False
        return not (self.date_to is not None and day > self.date_to)

    # -- fetch and import ----------------------------------------------------------------

    def _run(self, ctx: RunContext) -> JobOutcome:
        self.discover(ctx)
        pending = ctx.registry.objects(
            dataset=self.dataset.name,
            status=PENDING_STATUSES,
            date_from=self.date_from,
            date_to=self.date_to,
            newest_first=True,
        )
        supported: list[SourceObject] = []
        for obj in pending:
            reason = self.dataset.unsupported_reason(obj.object_key)
            if reason is None:
                supported.append(obj)
            else:
                ctx.registry.mark(
                    self.dataset.name, obj.object_key, ObjectStatus.SKIPPED, error=reason
                )
                log.info("skipping unsupported %s: %s", obj.object_key, reason)
        pending = supported
        if self.offline:
            retained = [o for o in pending if self._has_raw(ctx, o)]
            if len(retained) < len(pending):
                log.info(
                    "offline: skipping %d objects with no retained raw file",
                    len(pending) - len(retained),
                )
            pending = retained
        if self.max_objects is not None and len(pending) > self.max_objects:
            log.info("%d objects pending, importing the newest %d", len(pending), self.max_objects)
            pending = pending[: self.max_objects]
        else:
            log.info("%d objects pending", len(pending))
        scratch = ctx.settings.scratch_dir / ctx.run_id
        scratch.mkdir(parents=True, exist_ok=True)
        imported = 0
        rows = 0
        failures: list[str] = []
        deferred = 0
        days: set[date] = set()
        try:
            for obj in pending:
                ctx.check_cancelled()
                with log_context(object_key=obj.object_key):
                    try:
                        written = self._process(ctx, obj, scratch)
                        if written is None:
                            continue
                        rows += written
                        imported += 1
                        if obj.logical_date is not None:
                            days.add(obj.logical_date)
                    except (KeyboardInterrupt, JobCancelled):
                        raise
                    except UpstreamChangedError as exc:
                        deferred += 1
                        log.info("rewritten upstream during the sync, retried next sync: %s", exc)
                    except ZKillboardRefused as exc:
                        # Paused or stopped: every later object would be refused without a
                        # request and marked failed. Left as they are for the next sync.
                        failures.append(f"{obj.object_key}: {type(exc).__name__}: {exc}")
                        log.warning(
                            "zKillboard refused (%s); the remaining objects wait for the next sync",
                            exc,
                        )
                        break
                    except Exception as exc:
                        log.exception("object failed")
                        failures.append(f"{obj.object_key}: {type(exc).__name__}: {exc}")
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
        self.importer.finish(ctx, days)
        if deferred:
            log.info("%d objects were rewritten upstream during the sync; next sync", deferred)
        if failures:
            raise SyncError(
                f"{len(failures)} of {len(pending)} objects failed "
                f"({imported} imported): " + "; ".join(failures[:5])
            )
        return JobOutcome(objects_changed=imported, rows_written=rows)

    def _process(self, ctx: RunContext, obj: SourceObject, scratch: Path) -> int | None:
        """Rows written, or ``None`` when the live revision already holds what is served."""
        try:
            return self._process_copy(ctx, obj, obj, scratch)
        except UpstreamChangedError as exc:
            served = exc.served_etag
            if served is None:
                raise
            runs = ctx.registry.note_stale(self.dataset.name, obj.object_key, served)
            if runs < STALE_RUNS:
                raise
            # zKillboard's CDN keeps serving an older copy for hours after the headers
            # announce a newer one (2026-10-12): take the copy it serves, keep checking.
            log.info(
                "download served etag %s for %d syncs in a row; taking it as provisional",
                served,
                runs,
            )
            stale = replace(
                obj, upstream_etag=served, upstream_size=None, upstream_last_modified=None
            )
            return self._process_copy(ctx, obj, stale, scratch)

    def _process_copy(
        self, ctx: RunContext, obj: SourceObject, copy: SourceObject, scratch: Path
    ) -> int | None:
        """Import the upstream file whose headers ``copy`` describes: ``obj`` itself, or
        the older copy a download keeps serving, which is promoted as provisional."""
        registry = ctx.registry
        settings = ctx.settings
        provisional = copy is not obj
        revision: SourceRevision | None = None
        try:
            live = self._live_revision(ctx, copy)
            if live is not None:
                status = ObjectStatus.PROVISIONAL if provisional else ObjectStatus.IMPORTED
                registry.mark(self.dataset.name, obj.object_key, status)
                log.info("content unchanged, revision %d stays live (%s)", live.revision, status)
                return None
            revision = self._reusable_revision(ctx, copy)
            if revision is None:
                ensure_free_space(settings)
                registry.mark(self.dataset.name, obj.object_key, ObjectStatus.FETCHING)
                revision = self._fetch(ctx, copy)
            registry.mark(self.dataset.name, obj.object_key, ObjectStatus.IMPORTING)
            raw_file = settings.data_dir / revision.raw_path
            self.importer.before_import(ctx, obj)
            result = self.importer.import_revision(
                ctx, obj, revision, raw_file=raw_file, scratch_dir=scratch
            )
            verified = None if obj.expected_count is None else result.rows == obj.expected_count
            registry.promote(
                self.dataset.name,
                obj.object_key,
                revision.revision,
                observed_count=result.rows,
                verified=verified,
                imported_at=datetime.now(UTC),
                provisional=provisional,
            )
            if verified is False:
                log.warning(
                    "imported revision %d: %d rows, totals.json expected %d",
                    revision.revision,
                    result.rows,
                    obj.expected_count,
                )
            else:
                log.info("imported revision %d: %d rows", revision.revision, result.rows)
            if provisional:
                log.info("revision %d is provisional: a newer copy is announced", revision.revision)
            return result.rows
        except (KeyboardInterrupt, JobCancelled):
            registry.mark(
                self.dataset.name, obj.object_key, ObjectStatus.FAILED, error="interrupted"
            )
            raise
        except ZKillboardRefused:
            # A pause or stop of the whole source, not a fault of this object: it keeps the
            # status it had, so the refusal does not count against it.
            registry.mark(self.dataset.name, obj.object_key, obj.status, error=obj.last_error)
            raise
        except UpstreamChangedError as exc:
            # Rewritten upstream since discovery: not a failure, the next sync takes fresh
            # headers (last_error is set) and fetches the new file (design §6). A
            # provisional object keeps its status: its live revision is still the copy served.
            status = (
                ObjectStatus.PROVISIONAL
                if obj.status is ObjectStatus.PROVISIONAL
                else ObjectStatus.CHANGED
            )
            registry.mark(
                self.dataset.name,
                obj.object_key,
                status,
                error=f"rewritten upstream during the sync: {exc}",
            )
            raise
        except Exception as exc:
            if revision is not None and revision.status is RevisionStatus.FETCHED:
                registry.set_revision_status(
                    self.dataset.name, obj.object_key, revision.revision, RevisionStatus.FAILED
                )
            registry.mark(
                self.dataset.name,
                obj.object_key,
                ObjectStatus.FAILED,
                error=f"{type(exc).__name__}: {exc}",
            )
            raise

    def _live_revision(self, ctx: RunContext, obj: SourceObject) -> SourceRevision | None:
        """The live revision when it already holds this upstream etag under this parser.

        Upstream sometimes rewrites a file with identical content, which moves only its
        Last-Modified; that must not add a revision. ``--force`` always re-imports.
        """
        if self.force or obj.current_revision is None or obj.upstream_etag is None:
            return None
        for r in ctx.registry.revisions(self.dataset.name, obj.object_key):
            if (
                r.revision == obj.current_revision
                and r.status is RevisionStatus.IMPORTED
                and r.upstream_etag == obj.upstream_etag
                and r.parser_version == self.dataset.parser_version
            ):
                return r
        return None

    def _has_raw(self, ctx: RunContext, obj: SourceObject) -> bool:
        return obj.upstream_etag is not None and any(
            r.upstream_etag == obj.upstream_etag and (ctx.settings.data_dir / r.raw_path).is_file()
            for r in ctx.registry.revisions(self.dataset.name, obj.object_key)
        )

    def _reusable_revision(self, ctx: RunContext, obj: SourceObject) -> SourceRevision | None:
        """A retained raw file for this exact upstream etag, if we still have one.

        Covers a failed import of an already fetched file and a parser version bump. The
        latter gets a fresh revision row pointing at the same raw file so the chain shows
        which parser produced the live data.
        """
        if obj.upstream_etag is None:
            return None
        candidates = [
            r
            for r in reversed(ctx.registry.revisions(self.dataset.name, obj.object_key))
            if r.upstream_etag == obj.upstream_etag
            and (ctx.settings.data_dir / r.raw_path).is_file()
        ]
        if not candidates:
            return None
        latest = candidates[0]
        if (
            latest.status is RevisionStatus.FETCHED
            and latest.parser_version == self.dataset.parser_version
        ):
            log.info("reusing fetched revision %d", latest.revision)
            return latest
        log.info("reusing raw file of revision %d", latest.revision)
        return ctx.registry.add_revision(
            NewRevision(
                dataset=self.dataset.name,
                object_key=obj.object_key,
                sha256=latest.sha256,
                size=latest.size,
                raw_path=latest.raw_path,
                upstream_etag=latest.upstream_etag,
                upstream_last_modified=latest.upstream_last_modified,
                parser_version=self.dataset.parser_version,
                fetched_at=latest.fetched_at,
            )
        )

    def _fetch(self, ctx: RunContext, obj: SourceObject) -> SourceRevision:
        settings = ctx.settings
        _, _, suffix = split_object_name(obj.object_key)
        into_dir = raw_dir_for(settings, self.dataset, obj.object_key)
        download = self.client.download(
            obj.url,
            into_dir=into_dir,
            suffix=suffix,
            expected_size=obj.upstream_size,
            expected_etag=obj.upstream_etag,
        )
        log.info("fetched %d bytes sha256=%s", download.size, download.sha256[:12])
        revision = ctx.registry.add_revision(
            NewRevision(
                dataset=self.dataset.name,
                object_key=obj.object_key,
                sha256=download.sha256,
                size=download.size,
                raw_path=str(download.path.relative_to(settings.data_dir)),
                upstream_etag=download.etag or obj.upstream_etag,
                upstream_last_modified=download.last_modified or obj.upstream_last_modified,
                parser_version=self.dataset.parser_version,
                fetched_at=datetime.now(UTC),
            )
        )
        ctx.registry.mark(self.dataset.name, obj.object_key, ObjectStatus.FETCHED)
        return revision


def _with_known_headers(obj: DiscoveredObject, known: SourceObject) -> DiscoveredObject:
    return replace(
        obj,
        etag=known.upstream_etag,
        size=known.upstream_size,
        last_modified=known.upstream_last_modified,
    )


def partition_metadata(
    dataset: Dataset,
    obj: SourceObject,
    revision: SourceRevision,
    *,
    extra: Iterable[tuple[str, str]] = (),
) -> dict[str, str]:
    meta = {
        "evedw.dataset": dataset.name,
        "evedw.object_key": obj.object_key,
        "evedw.revision": str(revision.revision),
        "evedw.source_sha256": revision.sha256,
        "evedw.parser_version": str(revision.parser_version),
        "evedw.written_at": datetime.now(UTC).isoformat(),
    }
    meta.update(dict(extra))
    return meta
