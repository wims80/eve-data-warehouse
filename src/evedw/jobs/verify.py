"""Read-only consistency checks between registry, lake, raw files and upstream totals."""

import gzip
import hashlib
import json
import logging
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from pathlib import Path

from evedw.config import Settings
from evedw.domain.datasets import MARKET_ORDERS, Dataset, snapshot_time
from evedw.domain.registry import DiscoveredObject, ObjectStatus, SourceObject, SourceRevision
from evedw.domain.schemas import (
    DAILY_SOURCES,
    DATASET_TABLES,
    KILLMAIL_SOURCES,
    partition_date,
    partition_name,
    source_table,
)
from evedw.jobs.order_book import snapshot_counts
from evedw.jobs.order_sync import SNAPSHOTS_META
from evedw.jobs.runner import JobOutcome, RunContext
from evedw.sources.everef import EveRefClient
from evedw.store.base import Lake, Registry

log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class Issue:
    dataset: str
    object_key: str | None
    kind: str
    detail: str


@dataclass(slots=True)
class VerifyReport:
    dataset: str
    objects_checked: int = 0
    raw_files_hashed: int = 0
    issues: list[Issue] = field(default_factory=lambda: [])
    notes: list[Issue] = field(default_factory=lambda: [])
    """Findings about the sources that the warehouse cannot fix, such as a day one
    upstream lacks; reported, never a failure."""

    @property
    def ok(self) -> bool:
        return not self.issues

    def to_json(self) -> str:
        return json.dumps(
            {
                "dataset": self.dataset,
                "objects_checked": self.objects_checked,
                "raw_files_hashed": self.raw_files_hashed,
                "ok": self.ok,
                "issues": [asdict(i) for i in self.issues],
                "notes": [asdict(i) for i in self.notes],
            },
            indent=2,
        )

    def to_text(self) -> str:
        head = (
            f"{self.dataset}: {self.objects_checked} objects checked, "
            f"{self.raw_files_hashed} raw files hashed, {len(self.issues)} issues"
        )
        lines = [head]
        for issue in self.issues:
            where = issue.object_key or "-"
            lines.append(f"  {issue.kind:<18} {where:<44} {issue.detail}")
        for note in self.notes:
            lines.append(f"  note: {note.kind:<18} {note.detail}")
        return "\n".join(lines)


def sha256_file(path: Path, *, gzipped: bool = False) -> str:
    """sha256 of the file, or of its decompressed bytes when the warehouse gzipped it."""
    digest = hashlib.sha256()
    with gzip.open(path, "rb") if gzipped else path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_dataset(
    settings: Settings,
    registry: Registry,
    lake: Lake,
    dataset: Dataset,
    *,
    date_from: date | None = None,
    date_to: date | None = None,
    hash_raw: bool = True,
    totals: Mapping[str, int] | None = None,
    client: EveRefClient | None = None,
) -> VerifyReport:
    """``client``, when given, HEADs each file whose count disagrees with ``totals``, so a
    day upstream has republished since the last sync is a note rather than an issue."""
    report = VerifyReport(dataset=dataset.name)
    tables = DATASET_TABLES.get(dataset.name, ())
    partitions = {table: {p.partition: p for p in lake.partitions(table)} for table in tables}
    objects = registry.objects(dataset=dataset.name, date_from=date_from, date_to=date_to)
    registered_dates: set[date] = set()
    mismatches: list[tuple[SourceObject, SourceRevision, int]] = []

    for obj in objects:
        if obj.status is ObjectStatus.FAILED:
            report.issues.append(
                Issue(dataset.name, obj.object_key, "failed_object", obj.last_error or "")
            )
        if obj.current_revision is None:
            continue
        # Gone upstream, changed or failed since: the lake still holds what its current
        # revision wrote, so that is checked like any other (§12), and it is no orphan.
        if obj.logical_date is not None:
            registered_dates.add(obj.logical_date)
        report.objects_checked += 1
        revision = registry.current_revision(dataset.name, obj.object_key)
        if revision is None:
            report.issues.append(
                Issue(
                    dataset.name, obj.object_key, "missing_revision", "current revision row absent"
                )
            )
            continue
        if obj.logical_date is not None:
            for index, table in enumerate(tables):
                name = partition_name(table, obj.logical_date)
                info = partitions[table].get(name)
                if info is None:
                    report.issues.append(
                        Issue(dataset.name, obj.object_key, "missing_partition", f"{table}/{name}")
                    )
                    continue
                if index == 0 and info.row_count != revision.observed_count:
                    report.issues.append(
                        Issue(
                            dataset.name,
                            obj.object_key,
                            "row_count",
                            f"{table}/{name} has {info.row_count} rows, "
                            f"registry says {revision.observed_count}",
                        )
                    )
                unknown = info.metadata.get("evedw.unknown_keys")
                if index == 0 and unknown and unknown != "{}":
                    report.issues.append(
                        Issue(dataset.name, obj.object_key, "unknown_keys", unknown)
                    )
                meta_rev = info.metadata.get("evedw.revision")
                if meta_rev is not None and meta_rev != str(revision.revision):
                    report.issues.append(
                        Issue(
                            dataset.name,
                            obj.object_key,
                            "stale_partition",
                            f"{table}/{name} was written by revision {meta_rev}, "
                            f"current is {revision.revision}",
                        )
                    )
        raw = settings.data_dir / revision.raw_path
        if not dataset.raw_retained:
            pass
        elif not raw.is_file():
            report.issues.append(
                Issue(dataset.name, obj.object_key, "missing_raw", str(revision.raw_path))
            )
        elif hash_raw:
            report.raw_files_hashed += 1
            actual = sha256_file(raw, gzipped=dataset.raw_gzipped)
            if actual != revision.sha256:
                report.issues.append(
                    Issue(
                        dataset.name,
                        obj.object_key,
                        "raw_hash",
                        f"{revision.raw_path} hashes to {actual[:12]}, "
                        f"registry says {revision.sha256[:12]}",
                    )
                )
        if obj.status is ObjectStatus.PROVISIONAL:
            # Upstream's download still serves an older copy than its headers announce;
            # the sync takes the newer one when it is served (design §6).
            report.notes.append(
                Issue(
                    dataset.name,
                    obj.object_key,
                    "provisional",
                    f"{obj.object_key}: revision {revision.revision} is the older copy "
                    f"upstream still serves ({revision.observed_count} rows)",
                )
            )
        elif obj.status is ObjectStatus.GONE and dataset.name != MARKET_ORDERS.name:
            # Its rows stay (design §6); said once here, as the order days say it for theirs.
            report.notes.append(
                Issue(
                    dataset.name,
                    obj.object_key,
                    "upstream_gone",
                    f"{obj.object_key} is no longer listed; its rows stay in the lake",
                )
            )
        elif (
            obj.status is ObjectStatus.IMPORTED
            and totals is not None
            and obj.logical_date is not None
        ):
            # Only an imported object's count is upstream's: a changed one is known to
            # differ, and a gone one has no upstream count any more.
            expected = totals.get(dataset.totals_key(obj.logical_date))
            if expected is not None and expected != revision.observed_count:
                mismatches.append((obj, revision, expected))

    _check_counts(report, dataset, mismatches, client)
    if dataset.name == MARKET_ORDERS.name:
        _check_order_days(
            report, registry, lake, objects, whole=date_from is None and date_to is None
        )

    if date_from is None and date_to is None:
        for table in tables:
            for name in partitions[table]:
                day = partition_date(name)
                if day is None or day not in registered_dates:
                    report.issues.append(
                        Issue(dataset.name, None, "orphan_partition", f"{table}/{name}")
                    )
    return report


def _check_order_days(
    report: VerifyReport,
    registry: Registry,
    lake: Lake,
    objects: list[SourceObject],
    *,
    whole: bool,
) -> None:
    """Design §12: every imported snapshot's time is in its day partition and the book
    rebuilt there holds its ``observed_count``; every snapshot time in a partition is one
    an imported object accounts for."""
    by_day: dict[date, dict[datetime, SourceObject]] = {}
    for obj in objects:
        at = snapshot_time(obj.object_key.rpartition("/")[2])
        # Whatever its status, a snapshot with a current revision keeps its rows: gone
        # upstream (design §6), changed and awaiting re-import, or failed since.
        if obj.current_revision is not None and obj.logical_date and at is not None:
            by_day.setdefault(obj.logical_date, {})[at] = obj
            if obj.status is ObjectStatus.GONE:
                report.notes.append(
                    Issue(
                        MARKET_ORDERS.name,
                        obj.object_key,
                        "upstream_gone",
                        f"{obj.object_key} is no longer listed; its rows stay in the lake",
                    )
                )
    name = MARKET_ORDERS.name
    for day, snapshots in sorted(by_day.items()):
        partition = partition_name("market_orders", day)
        rows = lake.read_partition("market_orders", partition, columns=["snapshot_time", "change"])
        if rows is None:
            report.issues.append(
                Issue(name, None, "missing_partition", f"market_orders/{partition}")
            )
            continue
        counts = snapshot_counts(rows)
        info = lake.partition("market_orders", partition)
        merged: set[str] = set()
        if info is not None and info.metadata.get(SNAPSHOTS_META):
            listed: dict[str, int] = json.loads(info.metadata[SNAPSHOTS_META])
            merged = set(listed)
        for at, obj in sorted(snapshots.items()):
            revision = registry.current_revision(name, obj.object_key)
            expected = None if revision is None else revision.observed_count
            earlier = max((t for t in counts if t < at), default=None)
            if (
                at not in counts
                and obj.object_key in merged
                and earlier is not None
                and counts[earlier] == expected
            ):
                # Merged, and its book equals the one before it, so it changed no row
                # (design §7.4). Not merged at all is still a missing snapshot.
                continue
            if at not in counts:
                report.issues.append(
                    Issue(
                        name,
                        obj.object_key,
                        "missing_snapshot",
                        f"{at.isoformat()} not in {partition}",
                    )
                )
            elif counts[at] != expected:
                report.issues.append(
                    Issue(
                        name,
                        obj.object_key,
                        "row_count",
                        f"book at {at.isoformat()} holds {counts[at]} orders, "
                        f"registry says {expected}",
                    )
                )
        for at in sorted(set(counts) - set(snapshots)):
            report.issues.append(
                Issue(
                    name,
                    None,
                    "orphan_snapshot",
                    f"{partition} has {at.isoformat()}, no imported object",
                )
            )
    if whole:
        for info in lake.partitions("market_orders"):
            day = partition_date(info.partition)
            if day is None or day not in by_day:
                report.issues.append(
                    Issue(name, None, "orphan_partition", f"market_orders/{info.partition}")
                )


def _check_counts(
    report: VerifyReport,
    dataset: Dataset,
    mismatches: list[tuple[SourceObject, SourceRevision, int]],
    client: EveRefClient | None,
) -> None:
    """totals.json counts the file upstream serves now, which can be newer than the last
    sync's: on 2026-10-19 all 18 mismatched killmail days had been republished hours
    before verify ran. A HEAD that reports another etag than the imported revision's makes
    the gap a note; an unchanged etag, or a HEAD that fails, leaves it an issue."""
    if not mismatches:
        return
    served: dict[str, str | None] = {}
    if client is not None:
        probes = [
            DiscoveredObject(
                dataset=dataset.name,
                object_key=obj.object_key,
                url=obj.url,
                logical_date=obj.logical_date,
                etag=revision.upstream_etag,
                size=None,
                last_modified=None,
                expected_count=expected,
            )
            for obj, revision, expected in mismatches
        ]
        served = {seen.object_key: seen.etag for seen in client.refresh_headers(probes)}
    for obj, revision, expected in mismatches:
        etag = served.get(obj.object_key)
        gap = f"totals.json says {expected}, imported {revision.observed_count}"
        if (
            etag is not None
            and revision.upstream_etag is not None
            and etag != revision.upstream_etag
        ):
            report.notes.append(
                Issue(
                    dataset.name,
                    obj.object_key,
                    "upstream_ahead",
                    f"{obj.object_key}: {gap} from revision {revision.revision}; upstream "
                    "serves a newer file, which the next sync imports",
                )
            )
        else:
            report.issues.append(Issue(dataset.name, obj.object_key, "expected_count", gap))


MERGED = "killmails:merged"
"""Report name of the cross-source killmail checks."""


def verify_killmail_layers(
    lake: Lake, *, date_from: date | None = None, date_to: date | None = None
) -> VerifyReport:
    """Design §12: no killmail twice in the merged layer; each merged day holds at least
    every source's distinct killmails of that day; days one daily source lacks, as notes."""
    report = VerifyReport(dataset=MERGED)

    def counts(table: str) -> dict[date, tuple[int, int]]:
        rows = lake.killmail_day_counts(table).to_pylist()
        return {
            r["day"]: (int(r["killmails"]), int(r["distinct_ids"]))
            for r in rows
            if (date_from is None or r["day"] >= date_from)
            and (date_to is None or r["day"] <= date_to)
        }

    # Sources first: a live flush or sync between the two reads then only adds to the
    # merged side. Read the other way round, today's merged day looked short of the live
    # feed whenever a flush landed in between.
    sources = {s: counts(source_table(s, "killmails")) for s in KILLMAIL_SOURCES}
    merged = counts("killmails")
    if not merged and not any(sources.values()):
        return report
    report.objects_checked = len(merged)
    duplicated = sum(rows - ids for rows, ids in merged.values())
    if duplicated:
        report.issues.append(
            Issue(MERGED, None, "duplicate_killmail", f"{duplicated} rows repeat a killmail_id")
        )
    days = sorted(set(merged).union(*(set(c) for c in sources.values())))
    for day in days:
        have = merged.get(day, (0, 0))[1]
        for source, by_day in sources.items():
            ids = by_day.get(day, (0, 0))[1]
            if ids > have:
                report.issues.append(
                    Issue(
                        MERGED,
                        None,
                        "merged_short",
                        f"{day}: merged has {have} killmails, {source} has {ids}",
                    )
                )
        # The live feed covers only the days since it started; daily sources cover all.
        present = {
            s: by_day[day][1]
            for s, by_day in sources.items()
            if s in DAILY_SOURCES and day in by_day
        }
        for source in DAILY_SOURCES:
            if source not in present and present:
                others = ", ".join(f"{s} has {n:,}" for s, n in present.items())
                report.notes.append(
                    Issue(MERGED, None, "source_lacks_day", f"{source} lacks {day} ({others})")
                )
    return report


class VerifyError(RuntimeError):
    """The scheduled verify found issues. The run is recorded as failed with the summary
    so drift shows up in the run log; the detail is in the service log."""


@dataclass(slots=True)
class VerifyJob:
    """``verify`` as a job: every dataset, issues logged, failure when any are found."""

    lake: Lake
    datasets: list[Dataset]
    clients: Mapping[str, EveRefClient]
    """Source of each dataset's totals.json by dataset name; a dataset without one skips
    the expected-count check."""
    date_from: date | None = None
    date_to: date | None = None
    hash_raw: bool = True

    def __call__(self, ctx: RunContext) -> JobOutcome:
        checked = 0
        issues: list[Issue] = []
        for dataset in self.datasets:
            ctx.check_cancelled()
            client = self.clients.get(dataset.name)
            totals = client.totals(dataset) if client is not None and dataset.totals_path else None
            report = verify_dataset(
                ctx.settings,
                ctx.registry,
                self.lake,
                dataset,
                date_from=self.date_from,
                date_to=self.date_to,
                hash_raw=self.hash_raw,
                totals=totals,
                client=client,
            )
            checked += report.objects_checked
            issues.extend(report.issues)
            for issue in report.issues:
                log.warning(
                    "%s %s %s",
                    issue.kind,
                    issue.object_key or "-",
                    issue.detail,
                    extra={"dataset": issue.dataset},
                )
            for note in report.notes:
                log.info("note: %s %s", note.kind, note.detail, extra={"dataset": note.dataset})
            log.info("%s", report.to_text().splitlines()[0])
        if any(d.name in ("killmails", "zkillboard_killmails") for d in self.datasets):
            merged = verify_killmail_layers(
                self.lake, date_from=self.date_from, date_to=self.date_to
            )
            issues.extend(merged.issues)
            for issue in merged.issues:
                log.warning("%s %s", issue.kind, issue.detail, extra={"dataset": MERGED})
            for note in merged.notes:
                log.info("note: %s %s", note.kind, note.detail, extra={"dataset": MERGED})
            log.info("%s", merged.to_text().splitlines()[0])
        if issues:
            kinds = sorted({i.kind for i in issues})
            raise VerifyError(f"{len(issues)} issues ({', '.join(kinds)}) in {checked} objects")
        return JobOutcome(objects_changed=checked, rows_written=0)
