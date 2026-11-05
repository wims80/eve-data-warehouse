"""Dataset definitions.

A dataset is a family of upstream source objects that share discovery rules and a
normaliser. ``parser_version`` is bumped whenever a normaliser's output changes; the
registry then treats every object of that dataset as changed, which triggers a
re-import from the retained raw files.
"""

import re
from dataclasses import dataclass
from datetime import UTC, date, datetime


@dataclass(frozen=True, slots=True)
class Dataset:
    name: str
    parser_version: int
    first_date: date
    index_path: str | None
    """Path under the EVE Ref base URL of the per-year index, with a ``{year}`` placeholder.
    ``None`` when the dataset is not discovered through index.json."""
    totals_path: str | None
    totals_key_format: str | None
    """``strftime`` format of the keys in totals.json."""
    object_name_pattern: re.Pattern[str]
    """Matches an object's file name and captures the logical date in group ``date``."""
    listing_path: str | None = None
    """Directory under the base URL whose HTML listing is parsed when there is no
    index.json. Its ``index.json`` is still tried first."""
    unsupported: tuple[tuple[str, str], ...] = ()
    """``(object file name, reason)`` of upstream objects this dataset cannot import.
    Sync marks them ``skipped`` instead of fetching them."""
    date_format: str = "%Y-%m-%d"
    """``strptime`` format of the date captured from an object's file name."""
    source: str = "everef"
    """Upstream the dataset comes from: ``everef`` or ``zkillboard``."""
    raw_gzipped: bool = False
    """Raw files are stored gzip-compressed by the warehouse; their sha256 is that of the
    file as served, so it is checked against the decompressed bytes."""
    raw_retained: bool = True
    """Raw files are kept under ``raw/``. ``market_orders`` keeps none (design §4): its
    revisions record the sha256 with an empty ``raw_path``."""

    def unsupported_reason(self, object_key: str) -> str | None:
        name = object_key.rpartition("/")[2]
        return next((reason for n, reason in self.unsupported if n == name), None)

    def years(self, today: date) -> range:
        return range(self.first_date.year, today.year + 1)

    def index_url(self, base_url: str, year: int) -> str:
        if self.index_path is None:
            raise ValueError(f"dataset {self.name} has no index")
        return f"{base_url.rstrip('/')}/{self.index_path.format(year=year)}"

    def listing_url(self, base_url: str) -> str:
        if self.listing_path is None:
            raise ValueError(f"dataset {self.name} has no directory listing")
        return f"{base_url.rstrip('/')}/{self.listing_path.strip('/')}/"

    def totals_url(self, base_url: str) -> str:
        if self.totals_path is None:
            raise ValueError(f"dataset {self.name} has no totals")
        return f"{base_url.rstrip('/')}/{self.totals_path}"

    def logical_date(self, name: str) -> date | None:
        match = self.object_name_pattern.match(name)
        if match is None:
            return None
        return datetime.strptime(match.group("date"), self.date_format).date()  # noqa: DTZ007

    def object_key(self, year: int, name: str) -> str:
        return f"{year}/{name}"

    def totals_key(self, day: date) -> str:
        if self.totals_key_format is None:
            raise ValueError(f"dataset {self.name} has no totals")
        return day.strftime(self.totals_key_format)


KILLMAILS = Dataset(
    name="killmails",
    parser_version=1,
    first_date=date(2007, 12, 5),
    index_path="killmails/{year}/index.json",
    totals_path="killmails/totals.json",
    totals_key_format="%Y%m%d",
    object_name_pattern=re.compile(r"^killmails-(?P<date>\d{4}-\d{2}-\d{2})\.tar\.bz2$"),
)

MARKET_HISTORY = Dataset(
    name="market_history",
    parser_version=1,
    first_date=date(2003, 1, 1),
    index_path="market-history/{year}/index.json",
    totals_path="market-history/totals.json",
    totals_key_format="%Y-%m-%d",
    object_name_pattern=re.compile(r"^market-history-(?P<date>\d{4}-\d{2}-\d{2})\.csv\.bz2$"),
)

ENTITIES_BACKFILL = Dataset(
    name="entities_backfill",
    parser_version=2,
    first_date=date(2024, 5, 31),
    index_path=None,
    totals_path=None,
    totals_key_format=None,
    object_name_pattern=re.compile(
        r"^eve-kill-com-karbowiak-(?P<date>\d{4}-\d{2}-\d{2})\.tar\.bz2$"
    ),
    listing_path="characters-corporations-alliances/backfills",
    unsupported=(
        (
            "eve-kill-com-karbowiak-2024-05-31.tar.bz2",
            "MongoDB export format (newline-delimited, $oid/$date wrappers); "
            "superseded by the later snapshots",
        ),
    ),
)

ZKILLBOARD_KILLMAILS = Dataset(
    name="zkillboard_killmails",
    parser_version=1,
    first_date=date(2007, 12, 5),
    index_path=None,
    totals_path="history/totals.json",
    totals_key_format="%Y%m%d",
    object_name_pattern=re.compile(r"^(?P<date>\d{8})\.json$"),
    date_format="%Y%m%d",
    source="zkillboard",
    raw_gzipped=True,
)
"""zKillboard's R2Z2 daily history (design §2.4): one ``history/raw/YYYYMMDD.json`` per UTC
day, discovered from ``history/totals.json``."""

MARKET_ORDERS = Dataset(
    name="market_orders",
    parser_version=1,
    first_date=date(2021, 6, 19),
    index_path="market-orders/history/{year}/index.json",
    totals_path=None,
    totals_key_format=None,
    object_name_pattern=re.compile(
        r"^market-orders-(?P<date>\d{4}-\d{2}-\d{2})_(?P<time>\d{2}-\d{2}-\d{2})\.v3\.csv\.bz2$"
    ),
    raw_retained=False,
)
"""EVE Ref's market order snapshots (design §2.5): the year index lists day directories,
each day's ``index.json`` the day's snapshot files."""


def snapshot_time(name: str) -> datetime | None:
    """UTC start of the market order snapshot a file name describes, or None."""
    match = MARKET_ORDERS.object_name_pattern.match(name)
    if match is None:
        return None
    stamp = f"{match.group('date')} {match.group('time')}"
    return datetime.strptime(stamp, "%Y-%m-%d %H-%M-%S").replace(tzinfo=UTC)


DATASETS: dict[str, Dataset] = {
    d.name: d
    for d in (KILLMAILS, MARKET_HISTORY, ENTITIES_BACKFILL, ZKILLBOARD_KILLMAILS, MARKET_ORDERS)
}

SYNC_DATASETS: tuple[str, ...] = (
    "killmails",
    "market_history",
    "zkillboard_killmails",
    "market_orders",
)
"""Datasets synced by ``sync:<name>``; the entity backfill is imported by ``entities:seed``."""


def get_dataset(name: str) -> Dataset:
    try:
        return DATASETS[name]
    except KeyError:
        known = ", ".join(sorted(DATASETS))
        raise KeyError(f"unknown dataset {name!r}; known: {known}") from None
