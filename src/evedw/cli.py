"""The ``evedw`` command line. Commands trigger jobs or report; import logic lives in jobs.

A job command first looks for a running service (the writer lock names it). If there is
one, the job is queued over HTTP and the command follows the run until it finishes. If
there is none, the command takes the writer lock and runs the same job in-process.
"""

import time
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Annotated, Any

import typer

from evedw import __version__
from evedw.config import Settings
from evedw.domain.datasets import DATASETS, ENTITIES_BACKFILL, SYNC_DATASETS, Dataset, get_dataset
from evedw.domain.registry import DatasetSummary, ImportRun, RunStatus, Trigger
from evedw.domain.schemas import ENTITY_TABLES
from evedw.domain.speed import Sample, describe
from evedw.jobs.catalog import JobCatalog, UnknownJobError
from evedw.jobs.recovery import recover_interrupted
from evedw.jobs.refresh import DISCOVERY_STATE, refresh_status
from evedw.jobs.runner import JobCancelled, LockHeldError, WriterLock
from evedw.jobs.verify import VerifyReport, verify_dataset, verify_killmail_layers
from evedw.logs import setup_logging
from evedw.service.client import ServiceClient, ServiceError, find_service
from evedw.sources.esi import load_policy, save_policy
from evedw.sources.everef import EveRefClient
from evedw.sources.zkillboard import ZKillboardClient
from evedw.sources.zkillboard import load_policy as load_zkillboard_policy
from evedw.sources.zkillboard import save_policy as save_zkillboard_policy
from evedw.store import open_entity_store, open_lake, open_registry
from evedw.store.base import Registry

app = typer.Typer(no_args_is_help=True, help="EVE data warehouse.")
entities_app = typer.Typer(no_args_is_help=True, help="Character, corporation and alliance tables.")
esi_app = typer.Typer(no_args_is_help=True, help="ESI policy state.")
killmails_app = typer.Typer(no_args_is_help=True, help="The merged killmail layer.")
zkillboard_app = typer.Typer(no_args_is_help=True, help="zKillboard policy state.")
live_app = typer.Typer(no_args_is_help=True, help="zKillboard's live feed.")
app.add_typer(entities_app, name="entities")
app.add_typer(esi_app, name="esi")
app.add_typer(killmails_app, name="killmails")
app.add_typer(zkillboard_app, name="zkillboard")
app.add_typer(live_app, name="live")

DATE_FORMATS = ["%Y-%m-%d"]

NoWait = Annotated[
    bool,
    typer.Option(
        "--no-wait",
        help="When a service runs the job, return after queueing instead of following it.",
    ),
]


@dataclass(slots=True)
class CliState:
    settings: Settings


def _state(ctx: typer.Context) -> CliState:
    state = ctx.obj
    if not isinstance(state, CliState):
        raise RuntimeError("CLI state missing")
    return state


def _day(value: datetime | None) -> date | None:
    return value.date() if value is not None else None


def _fail(message: str, *, code: int = 1) -> typer.Exit:
    typer.echo(f"error: {message}", err=True)
    return typer.Exit(code=code)


@contextmanager
def _writer(settings: Settings) -> Generator[tuple[WriterLock, Registry]]:
    settings.ensure_dirs()
    try:
        lock = WriterLock(settings.lock_path)
        lock.acquire()
    except LockHeldError as exc:
        raise _fail(str(exc)) from None
    registry = open_registry(settings)
    try:
        yield lock, registry
    finally:
        registry.close()
        lock.release()


def _require_migrated(registry: Registry) -> None:
    if registry.schema_version() == 0:
        raise _fail("registry is not migrated; run `evedw migrate`")


@contextmanager
def _service(settings: Settings) -> Generator[ServiceClient | None]:
    client = find_service(settings)
    try:
        yield client
    except ServiceError as exc:
        raise _fail(str(exc)) from None
    finally:
        if client is not None:
            client.close()


def _dispatch(
    settings: Settings, job: str, params: dict[str, Any], *, wait: bool = True
) -> ImportRun | None:
    """Queue ``job`` on the running service, or run it here under the writer lock.

    Returns the finished run, or ``None`` when it was queued and not awaited. Exits
    non-zero on a failed run, a bad parameter or an unreachable service.
    """
    with _service(settings) as service:
        if service is not None:
            run_id = service.trigger(job, params)
            print(f"queued run {run_id} for {job} on {service.base_url}")
            if not wait:
                return None
            try:
                run = service.wait(run_id)
            except KeyboardInterrupt:
                print(f"\nrun {run_id} continues in the service; `evedw status` shows it")
                raise typer.Exit(code=130) from None
            if run.status is not RunStatus.SUCCEEDED:
                raise _fail(f"run {run_id} {run.status.value}: {run.error}")
            return run
    with _writer(settings) as (lock, registry):
        _require_migrated(registry)
        # Holding the writer lock proves no other process works on anything left unfinished.
        recover_interrupted(
            registry,
            now=datetime.now(UTC),
            reason="interrupted: the process stopped before it finished",
        )
        entities = open_entity_store(settings)
        try:
            catalog = JobCatalog(settings, registry, open_lake(settings), entities)
            try:
                return catalog.run(job, params, trigger=Trigger.CLI, lock=lock)
            except (UnknownJobError, ValueError) as exc:
                raise _fail(str(exc.args[0]), code=2) from None
            except JobCancelled:
                raise typer.Exit(code=130) from None
            except Exception as exc:
                raise _fail(str(exc)) from None
        finally:
            entities.close()


def _print_run(run: ImportRun | None, *, objects: str = "objects imported") -> None:
    if run is None:
        return
    print(
        f"run {run.run_id} {run.status.value}: {run.objects_changed} {objects}, "
        f"{run.rows_written} rows written"
    )


@app.callback()
def main(
    ctx: typer.Context,
    data_dir: Annotated[
        Path | None,
        typer.Option(
            "--data-dir", help="Overrides EVEDW_DATA_DIR. Relative to the current directory."
        ),
    ] = None,
    log_level: Annotated[
        str | None, typer.Option("--log-level", help="Overrides EVEDW_LOG_LEVEL.")
    ] = None,
) -> None:
    overrides: dict[str, object] = {}
    if data_dir is not None:
        overrides["data_dir"] = data_dir.resolve()  # relative to where it was typed
    if log_level is not None:
        overrides["log_level"] = log_level
    settings = Settings.load(**overrides)
    setup_logging(settings.log_level)
    ctx.obj = CliState(settings=settings)


@app.command()
def version() -> None:
    """Print the version."""
    print(__version__)


@app.command()
def migrate(ctx: typer.Context) -> None:
    """Create or upgrade the registry schema."""
    settings = _state(ctx).settings
    with _writer(settings) as (_, registry):
        before = registry.schema_version()
        after = registry.migrate()
        moved = open_lake(settings).migrate_layout()
    if after == before:
        print(f"registry schema is current at version {after}")
    else:
        print(f"registry schema upgraded from version {before} to {after}")
    for line in moved:
        print(f"lake: {line}")
    if any(line.startswith("moved ") for line in moved):
        print("lake: build the merged killmail layer with `evedw killmails merge`")


@app.command()
def serve(
    ctx: typer.Context,
    bind: Annotated[
        str | None, typer.Option("--bind", help="host:port, overrides EVEDW_BIND.")
    ] = None,
) -> None:
    """Run the warehouse service: HTTP API plus the job scheduler. Holds the writer lock."""
    import uvicorn

    from evedw.service.app import create_app

    settings = _state(ctx).settings
    if bind is not None:
        settings.bind = bind
    # Fail with a plain message before uvicorn starts; its own startup failure exits 3.
    settings.ensure_dirs()
    holder = WriterLock(settings.lock_path).holder()
    if holder is not None:
        raise _fail(str(LockHeldError(settings.lock_path, holder)))
    if not settings.warehouse_path.exists():
        raise _fail("registry is not migrated; run `evedw migrate`")
    uvicorn.run(
        create_app(settings),
        host=settings.bind_host,
        port=settings.bind_port,
        log_config=None,
        access_log=False,
    )


def _print_status(
    settings: Settings,
    version: int | None,
    summaries: list[DatasetSummary],
    runs: list[ImportRun],
    *,
    service_url: str | None,
    entity_counts: Mapping[str, int] | None = None,
    queue: Mapping[str, Mapping[str, int]] | None = None,
) -> None:
    print(f"data dir      {settings.data_dir.resolve()}")
    if version is not None:
        print(f"schema        version {version}")
    print(f"service       {service_url or 'not running'}")
    by_name = {s.dataset: s for s in summaries}
    print()
    print(
        f"{'dataset':<20} {'parser':>6} {'imported':>9} {'provisional':>11} {'pending':>8} "
        f"{'other':>6}  range"
    )
    for name, dataset in sorted(DATASETS.items()):
        if name == ENTITIES_BACKFILL.name:
            continue  # snapshot archives, not a dataset of rows: their own line below
        summary = by_name.get(name)
        if summary is None:
            print(f"{name:<20} {dataset.parser_version:>6} {0:>9} {0:>11} {0:>8} {0:>6}  -")
            continue
        counts = summary.objects_by_status
        imported = counts.get("imported", 0)
        provisional = counts.get("provisional", 0)
        pending = sum(counts.get(s, 0) for s in ("new", "changed", "fetched", "failed"))
        other = sum(counts.values()) - imported - provisional - pending
        if summary.oldest_imported and summary.newest_imported:
            span = f"{summary.oldest_imported} .. {summary.newest_imported}"
        else:
            span = "-"
        print(
            f"{name:<20} {dataset.parser_version:>6} {imported:>9} {provisional:>11} "
            f"{pending:>8} {other:>6}  {span}"
        )
    print()
    print(snapshot_line(by_name.get(ENTITIES_BACKFILL.name)))
    if entity_counts is not None:
        print(_entities_line(entity_counts, queue))
    print()
    if not runs:
        print("no runs recorded")
        return
    print(f"{'started (UTC)':<20} {'job':<24} {'trigger':<8} {'status':<10} detail")
    for run in runs:
        started = run.started_at.strftime("%Y-%m-%d %H:%M:%S")
        detail = run.error or f"objects={run.objects_changed} rows={run.rows_written}"
        print(f"{started:<20} {run.job:<24} {run.trigger.value:<8} {run.status.value:<10} {detail}")


def snapshot_line(summary: DatasetSummary | None) -> str:
    """The eve-kill backfill archives that seed the entity tables (design §2.3)."""
    if summary is None:
        return "entity snapshots   none seeded"
    counts = summary.objects_by_status
    seeded = counts.get("imported", 0)
    skipped = counts.get("skipped", 0)
    waiting = sum(v for k, v in counts.items() if k not in ("imported", "skipped", "gone"))
    span = (
        f" ({summary.oldest_imported} .. {summary.newest_imported})"
        if summary.oldest_imported and summary.newest_imported
        else ""
    )
    parts = [f"{seeded} seeded{span}"]
    if skipped:
        parts.append(f"{skipped} unsupported")
    if waiting:
        parts.append(f"{waiting} waiting")
    return "entity snapshots   " + ", ".join(parts)


def _entities_line(counts: Mapping[str, int], queue: Mapping[str, Mapping[str, int]] | None) -> str:
    tables = ", ".join(
        f"{counts.get(t, 0):,} {t}" for t in ("characters", "corporations", "alliances")
    )
    if not queue:
        return f"entities           {tables}"
    waiting = sum(queue.get(c, {}).get("due", 0) for c in ("focus", "change", "active"))
    return f"entities           {tables}; {waiting:,} due for refresh (focus, change, active)"


@app.command()
def status(ctx: typer.Context) -> None:
    """Show datasets, object counts by status and recent runs."""
    settings = _state(ctx).settings
    with _service(settings) as service:
        if service is not None:
            summaries, counts = service.datasets()
            queue, _ = service.entity_refresh()
            _print_status(
                settings,
                None,
                summaries,
                service.runs(limit=10),
                service_url=service.base_url,
                entity_counts=counts,
                queue=queue,
            )
            return
    if not settings.warehouse_path.exists():
        print(f"no warehouse at {settings.warehouse_path}; run `evedw migrate` first")
        raise typer.Exit(code=1)
    registry = open_registry(settings, read_only=True)
    try:
        version = registry.schema_version()
        if version == 0:
            print("registry is not migrated; run `evedw migrate`")
            raise typer.Exit(code=1)
        summaries = registry.dataset_summaries()
        runs = registry.runs(limit=10)
        queue, _ = refresh_status(registry, now=datetime.now(UTC))
    finally:
        registry.close()
    # The entity tables share the database; DuckDB will not hold it read-only and
    # read-write at once in one process, so they are read after the registry is closed.
    entities = open_entity_store(settings)
    try:
        counts = {table: entities.count(table) for table in ENTITY_TABLES}
    finally:
        entities.close()
    _print_status(
        settings, version, summaries, runs, service_url=None, entity_counts=counts, queue=queue
    )


@app.command()
def sync(
    ctx: typer.Context,
    dataset: Annotated[str, typer.Argument(help="Dataset name, e.g. market_history.")],
    date_from: Annotated[
        datetime | None,
        typer.Option("--from", formats=DATE_FORMATS, help="Earliest day, inclusive."),
    ] = None,
    date_to: Annotated[
        datetime | None,
        typer.Option("--to", formats=DATE_FORMATS, help="Latest day, inclusive."),
    ] = None,
    force: Annotated[
        bool, typer.Option("--force", help="Re-import already imported days in range.")
    ] = False,
    sweep: Annotated[
        bool,
        typer.Option("--sweep", help="Re-check the headers of every file, not only recent ones."),
    ] = False,
    offline: Annotated[
        bool,
        typer.Option(
            "--offline",
            help="No network: import only from retained raw files. "
            "With --force, rebuilds the lake from raw/.",
        ),
    ] = False,
    no_wait: NoWait = False,
) -> None:
    """Discover, fetch and import changed objects of a dataset, newest first."""
    settings = _state(ctx).settings
    try:
        ds = get_dataset(dataset)
    except KeyError as exc:
        raise _fail(exc.args[0], code=2) from None
    if ds.name not in SYNC_DATASETS:
        # zKillboard history has no per-year index but is synced by date like EVE Ref.
        raise _fail(f"{ds.name} is not synced by date; use `evedw entities seed`", code=2)
    run = _dispatch(
        settings,
        f"sync:{ds.name}",
        {
            "from": _day(date_from),
            "to": _day(date_to),
            "force": force,
            "sweep": sweep,
            "offline": offline,
        },
        wait=not no_wait,
    )
    _print_run(run)


@app.command()
def verify(
    ctx: typer.Context,
    dataset: Annotated[str | None, typer.Option("--dataset", help="Limit to one dataset.")] = None,
    date_from: Annotated[datetime | None, typer.Option("--from", formats=DATE_FORMATS)] = None,
    date_to: Annotated[datetime | None, typer.Option("--to", formats=DATE_FORMATS)] = None,
    as_json: Annotated[bool, typer.Option("--json", help="Machine-readable output.")] = False,
    no_hash: Annotated[
        bool, typer.Option("--no-hash", help="Skip hashing retained raw files.")
    ] = False,
    offline: Annotated[
        bool, typer.Option("--offline", help="Do not fetch totals.json for count checks.")
    ] = False,
    no_wait: NoWait = False,
) -> None:
    """Check registry, lake and raw files against each other and upstream totals.

    With a service running, the check runs there as a `verify` job and this command
    reports the run; the issue list is in the service log."""
    settings = _state(ctx).settings
    names = [dataset] if dataset else list(SYNC_DATASETS)
    try:
        datasets = [get_dataset(n) for n in names]
    except KeyError as exc:
        raise _fail(exc.args[0], code=2) from None
    with _service(settings) as service:
        if service is not None:
            run_id = service.trigger(
                "verify",
                {
                    "dataset": dataset,
                    "from": _day(date_from),
                    "to": _day(date_to),
                    "hash": not no_hash,
                    "offline": offline,
                },
            )
            print(f"queued run {run_id} for verify on {service.base_url}")
            if no_wait:
                return
            run = service.wait(run_id)
            if run.status is RunStatus.SUCCEEDED:
                print(f"run {run_id} succeeded: {run.objects_changed} objects checked, no issues")
                return
            raise _fail(f"run {run_id} {run.status.value}: {run.error}")
    settings.ensure_dirs()
    registry = open_registry(settings, read_only=True)
    lake = open_lake(settings)
    clients = {} if offline else {ds.name: _source_client(settings, ds) for ds in datasets}
    failed = False
    try:
        reports: list[VerifyReport] = []
        for ds in datasets:
            client = clients.get(ds.name)
            totals = client.totals(ds) if client is not None and ds.totals_path else None
            report = verify_dataset(
                settings,
                registry,
                lake,
                ds,
                date_from=_day(date_from),
                date_to=_day(date_to),
                hash_raw=not no_hash,
                totals=totals,
                client=client,
            )
            reports.append(report)
            failed = failed or not report.ok
        if any(ds.name in ("killmails", "zkillboard_killmails") for ds in datasets):
            merged = verify_killmail_layers(lake, date_from=_day(date_from), date_to=_day(date_to))
            reports.append(merged)
            failed = failed or not merged.ok
        if as_json:
            print("[" + ",\n".join(r.to_json() for r in reports) + "]")
        else:
            for report in reports:
                print(report.to_text())
    finally:
        registry.close()
        for client in clients.values():
            client.close()
    if failed:
        raise typer.Exit(code=1)


def _source_client(settings: Settings, dataset: Dataset) -> EveRefClient:
    """The upstream client of a dataset, for reading its totals."""
    if dataset.source == "zkillboard":
        return ZKillboardClient(
            settings.zkillboard_base_url,
            policy_path=settings.zkillboard_policy_path,
            contact=settings.esi_contact,
            spacing=settings.zkillboard_spacing,
        )
    return EveRefClient(
        settings.everef_base_url, contact=settings.esi_contact, spacing=settings.everef_spacing
    )


@app.command()
def views(ctx: typer.Context) -> None:
    """Print DuckDB view DDL for consumers that read the lake directly."""
    settings = _state(ctx).settings
    print(open_lake(settings).view_sql(), end="")


# --- entities -----------------------------------------------------------------------------


@entities_app.command("seed")
def entities_seed(
    ctx: typer.Context,
    snapshot: Annotated[
        str,
        typer.Argument(
            help="Backfill snapshot date (YYYY-MM-DD), 'latest', or 'all' for every "
            "archive not yet imported."
        ),
    ] = "latest",
    force: Annotated[bool, typer.Option("--force", help="Re-import an imported snapshot.")] = False,
    no_wait: NoWait = False,
) -> None:
    """Import an EVE Ref character/corporation/alliance backfill into the entity tables."""
    settings = _state(ctx).settings
    if snapshot not in ("latest", "all"):
        try:
            date.fromisoformat(snapshot)
        except ValueError:
            raise _fail(f"not a date: {snapshot!r}", code=2) from None
    run = _dispatch(
        settings, "entities:seed", {"snapshot": snapshot, "force": force}, wait=not no_wait
    )
    _print_run(run, objects="archives imported")
    if run is not None:
        _print_entity_counts(settings)


def _print_entity_counts(settings: Settings) -> None:
    with _service(settings) as service:
        if service is not None:
            _, counts = service.datasets()
            queue, sweeps = service.entity_refresh()
        else:
            with _writer(settings) as (_, registry):
                _require_migrated(registry)
                entities = open_entity_store(settings)
                try:
                    counts = {table: entities.count(table) for table in ENTITY_TABLES}
                finally:
                    entities.close()
                queue, sweeps = refresh_status(registry, now=datetime.now(UTC))
    for table, count in counts.items():
        print(f"{table:<30} {count:>12}")
    print()
    print(f"{'refresh queue':<30} {'entries':>12} {'due':>12}")
    for cls, numbers in queue.items():
        print(f"  {cls:<28} {numbers['entries']:>12} {numbers['due']:>12}")
    print()
    for name, value in sweeps.items():
        if name == DISCOVERY_STATE:
            continue
        detail = ", ".join(f"{k}={v}" for k, v in sorted(value.items())) or "not started"
        print(f"{name:<22} {detail}")
    print()
    for line in discovery_lines(sweeps.get(DISCOVERY_STATE) or {}):
        print(line)


def discovery_lines(state: Mapping[str, Any]) -> list[str]:
    """Discovery progress (design §7.3) as sentences, not the raw state."""
    if not state:
        return ["discovery          not run yet"]
    last = _when(state.get("last_run"))
    lines = [
        f"discovery          last run {last}, {int(state.get('new_found', 0)):,} new "
        f"characters found past the highest id ({state.get('after', '-')})"
    ]
    done = state.get("full_done_at")
    pages = int(state.get("full_pages", 0))
    found = int(state.get("full_found", 0))
    if done:
        lines.append(f"full walk          done {_when(done)}, {pages:,} pages, {found:,} found")
    elif pages:
        lines.append(
            f"full walk          {pages:,} pages read so far, {found:,} found, "
            f"next after id {state.get('full_after', '-')}"
        )
    else:
        lines.append("full walk          not started")
    return lines


def _when(value: Any) -> str:
    if not isinstance(value, str):
        return "-"
    try:
        return datetime.fromisoformat(value).astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")
    except ValueError:
        return value


@entities_app.command("refresh")
def entities_refresh(
    ctx: typer.Context,
    budget: Annotated[
        int | None,
        typer.Option(
            "--budget", help="Requests this run may send; the daily budget still applies."
        ),
    ] = None,
    no_populate: Annotated[
        bool,
        typer.Option("--no-populate", help="Only drain the queue: no sweeps, no new work."),
    ] = False,
    no_wait: NoWait = False,
) -> None:
    """Refresh queued entities from ESI within the request budget."""
    settings = _state(ctx).settings
    run = _dispatch(
        settings,
        "entities:refresh",
        {"budget": budget, "populate": not no_populate},
        wait=not no_wait,
    )
    _print_run(run, objects="entities refreshed")
    if run is not None:
        policy = load_policy(settings.esi_policy_path)
        print(
            f"esi requests={policy.requests} cache_hits={policy.cache_hits} "
            f"budget_used_today={policy.used_on(datetime.now(UTC).date())}"
        )


@entities_app.command("add")
def entities_add(
    ctx: typer.Context,
    kind: Annotated[str, typer.Argument(help="character, corporation or alliance.")],
    entities: Annotated[
        list[str],
        typer.Argument(help="One or more ids or exact names (quote names with spaces)."),
    ],
    members: Annotated[
        bool,
        typer.Option(
            "--members",
            help="Also the members: a corporation's characters, an alliance's corporations "
            "and their characters, from our tables, ESI and eve-kill.",
        ),
    ] = False,
    no_wait: NoWait = False,
) -> None:
    """Fetch these entities from ESI now, ahead of everything else on the refresh queue.
    Names resolve through ESI and must match exactly."""
    settings = _state(ctx).settings
    ids = [int(e) for e in entities if e.strip().isdigit()]
    names = [e for e in entities if not e.strip().isdigit()]
    params: dict[str, Any] = {"kind": kind, "members": members}
    if ids:
        params["ids"] = ids
    if names:
        params["names"] = names
    run = _dispatch(settings, "entities:add", params, wait=not no_wait)
    _print_run(run, objects="entities added")


@entities_app.command("discover")
def entities_discover(
    ctx: typer.Context,
    full_pages: Annotated[
        int | None,
        typer.Option(
            "--full-pages",
            help="Pages of the full character walk this run may read (default: to the end; "
            "0 skips it).",
        ),
    ] = None,
    no_wait: NoWait = False,
) -> None:
    """Find characters we do not have in eve-kill's character list and queue them, and the
    corporations and alliances they name, for an ESI refresh."""
    settings = _state(ctx).settings
    run = _dispatch(settings, "entities:discover", {"full_pages": full_pages}, wait=not no_wait)
    _print_run(run, objects="entities queued")


@entities_app.command("export")
def entities_export(ctx: typer.Context, no_wait: NoWait = False) -> None:
    """Write the entity tables to Parquet under the lake for consumers."""
    settings = _state(ctx).settings
    run = _dispatch(settings, "entities:export", {}, wait=not no_wait)
    _print_run(run, objects="files written")


@entities_app.command("status")
def entities_status(ctx: typer.Context) -> None:
    """Row counts of the entity tables."""
    _print_entity_counts(_state(ctx).settings)


def _speed_sample(settings: Settings) -> Sample:
    policy = load_policy(settings.esi_policy_path)
    characters: int | None = None
    with _service(settings) as service:
        if service is not None:
            _, counts = service.datasets()
            queue, sweeps = service.entity_refresh()
            characters = counts.get("characters")
        else:
            if not settings.warehouse_path.exists():
                raise _fail(f"no warehouse at {settings.warehouse_path}; run `evedw migrate`")
            registry = open_registry(settings, read_only=True)
            try:
                _require_migrated(registry)
                queue, sweeps = refresh_status(registry, now=datetime.now(UTC))
            finally:
                registry.close()
    return Sample(
        at=datetime.now(UTC),
        esi_requests=policy.requests,
        budget_used=policy.used_on(datetime.now(UTC).date()),
        pace=max(policy.spacing, settings.esi_spacing),
        cycle=dict(sweeps.get("affiliation_cycle", {})),
        queue={name: numbers["entries"] for name, numbers in queue.items()},
        characters=characters,
    )


@app.command()
def speed(
    ctx: typer.Context,
    seconds: Annotated[
        int, typer.Option("--seconds", min=1, help="Length of the measuring window.")
    ] = 60,
    watch: Annotated[
        bool, typer.Option("--watch", help="Keep measuring, one report per window, until Ctrl-C.")
    ] = False,
) -> None:
    """Measure ESI requests, affiliation progress and queue growth over a window.

    Reads the counters twice, ``--seconds`` apart; sends no ESI requests."""
    settings = _state(ctx).settings
    before = _speed_sample(settings)
    try:
        while True:
            time.sleep(seconds)
            after = _speed_sample(settings)
            print("\n".join(describe(before, after, budget=settings.esi_daily_budget)))
            if not watch:
                return
            print()
            before = after
    except KeyboardInterrupt:
        return


# --- esi ----------------------------------------------------------------------------------


@esi_app.command("status")
def esi_status(ctx: typer.Context) -> None:
    """Show the persisted ESI policy state: stops, cooldowns, budget, counters."""
    settings = _state(ctx).settings
    policy = load_policy(settings.esi_policy_path)
    now = int(datetime.now(UTC).timestamp())
    print(f"stopped        {policy.stopped or 'no'}")
    blocked = policy.blocked_until - now
    print(f"blocked        {f'{blocked}s' if blocked > 0 else 'no'}")
    if policy.downtime_since:
        since = datetime.fromtimestamp(policy.downtime_since, tz=UTC)
        print(f"downtime       paused since {since:%H:%M:%S} UTC ({policy.downtime_reason})")
    elif policy.resumed_at:
        resumed = datetime.fromtimestamp(policy.resumed_at, tz=UTC)
        print(f"downtime       no; last resumed {resumed:%Y-%m-%d %H:%M} UTC")
    else:
        print("downtime       no")
    print(
        f"pace           {max(policy.spacing, settings.esi_spacing):.2f}s between requests "
        f"(calm {settings.esi_spacing:.2f}s), {policy.slowdowns} slowdowns"
    )
    print(
        f"budget         {policy.budget_used} of {settings.esi_daily_budget} used "
        f"on {policy.budget_day or 'no day yet'}"
    )
    print(
        f"counters       requests={policy.requests} cache_hits={policy.cache_hits} "
        f"retries={policy.retries} pauses={policy.pauses}"
    )
    for route, group in sorted(policy.routes.items()):
        bucket = policy.buckets.get(group)
        detail = (
            f"{bucket.remaining}/{bucket.limit} per {bucket.window}s" if bucket else "no bucket"
        )
        print(f"  {route:<45} {group:<12} {detail}")


@esi_app.command("resume")
def esi_resume(ctx: typer.Context) -> None:
    """Clear a 403/420 stop after reviewing why it happened.

    Only the policy file changes. A running service reads it afresh for every refresh
    job, and nothing talks to ESI while the stop is set, so no lock is needed."""
    settings = _state(ctx).settings
    policy = load_policy(settings.esi_policy_path)
    if not policy.stopped:
        print("ESI is not stopped")
        return
    reason = policy.stopped
    policy.stopped = None
    save_policy(settings.esi_policy_path, policy)
    print(f"cleared stop: {reason}")


# --- killmails ----------------------------------------------------------------------------


@killmails_app.command("merge")
def killmails_merge(
    ctx: typer.Context,
    date_from: Annotated[
        datetime | None,
        typer.Option("--from", formats=DATE_FORMATS, help="First merged day, inclusive."),
    ] = None,
    date_to: Annotated[
        datetime | None,
        typer.Option("--to", formats=DATE_FORMATS, help="Last merged day, inclusive."),
    ] = None,
    no_wait: NoWait = False,
) -> None:
    """Rebuild the merged killmail layer from the per-source partitions; every day by
    default."""
    settings = _state(ctx).settings
    run = _dispatch(
        settings,
        "killmails:merge",
        {"from": _day(date_from), "to": _day(date_to)},
        wait=not no_wait,
    )
    _print_run(run, objects="days merged")


# --- zkillboard ---------------------------------------------------------------------------


@zkillboard_app.command("status")
def zkillboard_status(ctx: typer.Context) -> None:
    """Show the zKillboard policy state: pause, refusals today, stop (design §11a)."""
    settings = _state(ctx).settings
    policy = load_zkillboard_policy(settings.zkillboard_policy_path)
    now = datetime.now(UTC).timestamp()
    print(f"stopped        {policy.stopped or 'no'}")
    paused = policy.blocked_until - now
    print(f"paused         {f'{paused:.0f}s' if paused > 0 else 'no'}")
    today = datetime.now(UTC).date()
    refusals = [r for r in policy.refusals if datetime.fromtimestamp(r, tz=UTC).date() == today]
    print(f"refusals today {len(refusals)}")


@zkillboard_app.command("resume")
def zkillboard_resume(ctx: typer.Context) -> None:
    """Clear a zKillboard stop and pause after reviewing why they happened."""
    settings = _state(ctx).settings
    policy = load_zkillboard_policy(settings.zkillboard_policy_path)
    if not policy.stopped and policy.blocked_until <= datetime.now(UTC).timestamp():
        print("zKillboard is not stopped or paused")
        return
    reason = policy.stopped or "pause"
    policy.stopped = None
    policy.blocked_until = 0
    save_zkillboard_policy(settings.zkillboard_policy_path, policy)
    print(f"cleared: {reason}")


# --- live -------------------------------------------------------------------------------


@live_app.command("status")
def live_status(ctx: typer.Context) -> None:
    """Show the live feed follower: sequence, lag, killmails today, last error."""
    settings = _state(ctx).settings
    with _service(settings) as service:
        if service is None:
            raise _fail("the live feed is followed by the service; it is not running")
        live = service.live()
    if not live.enabled:
        print("live feed     not followed (EVEDW_ZKILLBOARD_LIVE is off)")
        return

    def when(value: datetime | None) -> str:
        return value.strftime("%Y-%m-%d %H:%M:%S") if value is not None else "-"

    lag = f"{live.lag_seconds:.0f}s" if live.lag_seconds is not None else "-"
    print(f"state         {live.state}")
    print(f"sequence      next {live.next_sequence or '-'}, pointer {live.pointer or '-'}")
    print(f"last object   {when(live.last_object_at)} UTC, lag {lag}")
    print(f"today         {live.objects_today} objects ({live.today or '-'})")
    print(f"flushed       up to {live.flushed_sequence or '-'} at {when(live.last_flush_at)} UTC")
    if live.skipped_sequences:
        print(f"skipped       {live.skipped_sequences} sequences never published")
    if live.last_error:
        print(f"last error    {when(live.last_error_at)} UTC  {live.last_error}")
