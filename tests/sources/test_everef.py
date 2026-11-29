import hashlib
from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path

import httpx
import pytest
import respx

from evedw.domain.datasets import MARKET_HISTORY
from evedw.domain.registry import DiscoveredObject
from evedw.sources.everef import (
    MAX_SPACING,
    RATE_LIMITED_HOLD,
    RELAX_EVERY,
    DownloadError,
    EveRefClient,
    Pace,
    UpstreamChangedError,
    normalize_etag,
    parse_http_date,
    parse_timestamp,
)
from tests.helpers import BASE_URL, FakeEveRef, market_csv_bz2, md5, publish_three_days


@pytest.fixture
def router() -> Iterator[respx.Router]:
    with respx.mock(assert_all_called=False) as mock:
        yield mock


@pytest.fixture
def fake(router: respx.Router) -> FakeEveRef:
    return FakeEveRef(router, MARKET_HISTORY)


@pytest.fixture
def sleeps() -> list[float]:
    return []


@pytest.fixture
def client(sleeps: list[float]) -> Iterator[EveRefClient]:
    c = EveRefClient(
        BASE_URL,
        client=httpx.Client(),
        attempts=3,
        backoff_seconds=0.0,
        sleep=sleeps.append,
        spacing=0.0,
    )
    yield c
    c.close()


def test_normalizers() -> None:
    assert normalize_etag('"abc"') == "abc"
    assert normalize_etag('W/"abc"') == "abc"
    assert normalize_etag("abc") == "abc"
    assert normalize_etag(None) is None
    assert parse_timestamp("2026-04-05T17:12:20.959Z") == datetime(
        2026, 4, 5, 17, 12, 20, 959000, tzinfo=UTC
    )
    assert parse_timestamp("2026-04-05T17:12:20") is None
    assert parse_timestamp(None) is None
    assert parse_http_date("Sun, 29 Nov 2026 12:00:00 GMT") == datetime(
        2026, 11, 29, 12, tzinfo=UTC
    )
    # "-0000" parses naive; HTTP dates are UTC, so it is taken as UTC.
    assert parse_http_date("Sun, 29 Nov 2026 12:00:00 -0000") == datetime(
        2026, 11, 29, 12, tzinfo=UTC
    )
    assert parse_http_date("Sun, 29 Nov 2026 13:00:00 +0100") == datetime(
        2026, 11, 29, 12, tzinfo=UTC
    )
    assert parse_http_date("not a date") is None


def test_year_index_and_totals(fake: FakeEveRef, client: EveRefClient) -> None:
    day = date(2026, 10, 1)
    data = market_csv_bz2(day)
    fake.put(day, data, expected=300)
    fake.missing_years.add(2003)

    entries = client.year_index(MARKET_HISTORY, 2026)
    assert entries is not None and len(entries) == 1
    entry = entries[0]
    assert entry.name == "market-history-2026-10-01.csv.bz2"
    assert entry.size == len(data) and entry.etag == md5(data)
    assert entry.last_modified == datetime(2026, 10, 1, 12, tzinfo=UTC)
    assert entry.url == fake.url_for(day)

    assert client.year_index(MARKET_HISTORY, 2003) is None
    assert client.totals(MARKET_HISTORY) == {"2026-10-01": 300}


def test_discover_joins_index_and_totals(fake: FakeEveRef, client: EveRefClient) -> None:
    d1, d2 = date(2025, 12, 31), date(2026, 1, 1)
    fake.put(d1, market_csv_bz2(d1), expected=10)
    fake.put(d2, market_csv_bz2(d2))
    found = client.discover(MARKET_HISTORY, [2025, 2026])
    assert [(o.object_key, o.logical_date, o.expected_count) for o in found] == [
        ("2025/market-history-2025-12-31.csv.bz2", d1, 10),
        ("2026/market-history-2026-01-01.csv.bz2", d2, None),
    ]
    assert all(o.dataset == "market_history" and o.etag for o in found)


def test_download_verifies_and_names_by_hash(
    fake: FakeEveRef, client: EveRefClient, tmp_path: Path
) -> None:
    day = date(2026, 10, 1)
    data = market_csv_bz2(day)
    fake.put(day, data)
    result = client.download(
        fake.url_for(day),
        into_dir=tmp_path / "raw",
        suffix=".csv.bz2",
        expected_size=len(data),
        expected_etag=md5(data),
    )
    sha = hashlib.sha256(data).hexdigest()
    assert result.sha256 == sha and result.size == len(data)
    assert result.path == tmp_path / "raw" / f"{sha}.csv.bz2"
    assert result.path.read_bytes() == data
    assert result.etag == md5(data)
    assert result.last_modified == datetime(2026, 10, 1, 12, tzinfo=UTC)
    assert list((tmp_path / "raw").iterdir()) == [result.path]


def test_download_detects_rewritten_upstream(
    fake: FakeEveRef, client: EveRefClient, tmp_path: Path
) -> None:
    day = date(2026, 10, 1)
    data = market_csv_bz2(day)
    fake.put(day, data)
    fake.serve_instead[day] = market_csv_bz2(day, rows=5)
    with pytest.raises(UpstreamChangedError, match="etag"):
        client.download(
            fake.url_for(day),
            into_dir=tmp_path,
            suffix=".csv.bz2",
            expected_size=len(data),
            expected_etag=md5(data),
        )
    with pytest.raises(UpstreamChangedError, match="size"):
        client.download(
            fake.url_for(day),
            into_dir=tmp_path,
            suffix=".csv.bz2",
            expected_size=len(data),
            expected_etag=None,
        )
    assert not any(tmp_path.glob("*.part"))


def test_retries_then_succeeds(
    router: respx.Router, client: EveRefClient, sleeps: list[float]
) -> None:
    url = f"{BASE_URL}/market-history/totals.json"
    router.get(url).mock(
        side_effect=[
            httpx.Response(503),
            httpx.ConnectError("boom"),
            httpx.Response(200, json={"a": 1}),
        ]
    )
    assert client.totals(MARKET_HISTORY) == {"a": 1}
    assert len(sleeps) == 2


def test_gives_up_after_attempts(
    router: respx.Router, client: EveRefClient, tmp_path: Path
) -> None:
    url = f"{BASE_URL}/market-history/2026/market-history-2026-10-01.csv.bz2"
    router.get(url).mock(return_value=httpx.Response(502))
    with pytest.raises(DownloadError, match="3 attempts"):
        client.download(
            url, into_dir=tmp_path, suffix=".csv.bz2", expected_size=None, expected_etag=None
        )
    assert not any(tmp_path.iterdir())


BACKFILL_HTML = (
    '<html><body><div class="container"><pre><table class="table table-sm">'
    '<thead><th>File</th><th class="text-right">Size</th><th class="text-right">Size (bytes)</th>'
    '<th class="text-right">Last modified</th></thead><tbody>'
    '<tr class="data-file"><td><a class="data-file-url" '
    'href="/characters-corporations-alliances/backfills/eve-kill-com-karbowiak-2025-03-13.tar.bz2">'
    "eve-kill-com-karbowiak-2025-03-13.tar.bz2</a></td>"
    '<td class="data-file-size-formatted text-right">620.47 MiB</td>'
    '<td class="data-file-size-bytes text-right">650,606,182</td>'
    '<td class="data-file-last-modified text-right">'
    '<time datetime="2025-03-13T00:00:00Z">2025-03-13 00:00:00 UTC</time></td></tr>'
    '<tr class="data-file"><td><a class="data-file-url" '
    'href="/characters-corporations-alliances/backfills/eve-kill-com-karbowiak-2026-05-10.tar.bz2">'
    "eve-kill-com-karbowiak-2026-05-10.tar.bz2</a></td>"
    '<td class="data-file-size-formatted text-right">819.18 MiB</td>'
    '<td class="data-file-size-bytes text-right">858,967,779</td>'
    '<td class="data-file-last-modified text-right">'
    '<time datetime="2026-05-10T00:00:00Z">2026-05-10 00:00:00 UTC</time></td></tr>'
    "</tbody></table></pre></div></body></html>"
)


def test_parse_html_listing() -> None:
    from evedw.sources.everef import parse_html_listing

    base = "https://everef.test/characters-corporations-alliances/backfills/"
    entries = parse_html_listing(BACKFILL_HTML, base)
    assert [e.name for e in entries] == [
        "eve-kill-com-karbowiak-2025-03-13.tar.bz2",
        "eve-kill-com-karbowiak-2026-05-10.tar.bz2",
    ]
    assert entries[1].size == 858_967_779 and entries[1].etag is None
    assert entries[1].url == base + "eve-kill-com-karbowiak-2026-05-10.tar.bz2"
    assert entries[1].last_modified == datetime(2026, 5, 10, tzinfo=UTC)


def test_discover_listing_dataset_tries_index_then_html(
    router: respx.Router, client: EveRefClient
) -> None:
    from evedw.domain.datasets import ENTITIES_BACKFILL

    base = f"{BASE_URL}/characters-corporations-alliances/backfills/"
    router.get(base + "index.json").mock(return_value=httpx.Response(404))
    router.get(base).mock(return_value=httpx.Response(200, text=BACKFILL_HTML))
    found = client.discover(ENTITIES_BACKFILL, [])
    assert [(o.object_key, o.logical_date, o.size) for o in found] == [
        ("2025/eve-kill-com-karbowiak-2025-03-13.tar.bz2", date(2025, 3, 13), 650_606_182),
        ("2026/eve-kill-com-karbowiak-2026-05-10.tar.bz2", date(2026, 5, 10), 858_967_779),
    ]
    assert all(o.expected_count is None and o.etag is None for o in found)


def test_rate_limit_waits_as_asked_and_at_least_the_floor(router: respx.Router) -> None:
    now = [100.0]
    sleeps: list[float] = []

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    client = EveRefClient(
        BASE_URL,
        client=httpx.Client(),
        attempts=3,
        backoff_seconds=0.0,
        sleep=sleep,
        spacing=0.0,
        clock=lambda: now[0],
    )
    url = f"{BASE_URL}/market-history/2026/x.csv.bz2"
    router.head(url).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "90"}),
            httpx.Response(429),
            httpx.Response(200, headers={"ETag": '"e"'}),
        ]
    )
    assert client._request("HEAD", url) is not None  # pyright: ignore[reportPrivateUsage]
    client.close()
    # Retry-After 90 is below the 120 s floor; no header on the second: the floor, doubled.
    assert sleeps == [120.0, 240.0]


def test_a_429_on_the_last_attempt_still_holds_the_next_request(router: respx.Router) -> None:
    now = [100.0]
    sleeps: list[float] = []

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    client = EveRefClient(
        BASE_URL,
        client=httpx.Client(),
        attempts=2,
        backoff_seconds=0.0,
        sleep=sleep,
        spacing=0.0,
        clock=lambda: now[0],
    )
    refused = f"{BASE_URL}/market-history/2026/x.csv.bz2"
    router.head(refused).mock(return_value=httpx.Response(429))
    other = f"{BASE_URL}/market-history/2026/y.csv.bz2"
    router.head(other).mock(return_value=httpx.Response(200, headers={"ETag": '"e"'}))
    with pytest.raises(DownloadError):
        client._request("HEAD", refused)  # pyright: ignore[reportPrivateUsage]
    assert sleeps == [120.0]
    # The give-up 429 holds the pace too: the next file waits instead of going out at once.
    assert client._request("HEAD", other) is not None  # pyright: ignore[reportPrivateUsage]
    client.close()
    assert sleeps == [120.0, 240.0]


def test_rate_limit_waits_grow_to_the_cap_unless_retry_after_asks_for_more(
    router: respx.Router,
) -> None:
    now = [100.0]
    sleeps: list[float] = []

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    client = EveRefClient(
        BASE_URL,
        client=httpx.Client(),
        attempts=5,
        backoff_seconds=0.0,
        sleep=sleep,
        spacing=0.0,
        clock=lambda: now[0],
    )
    url = f"{BASE_URL}/market-history/2026/x.csv.bz2"
    router.head(url).mock(
        side_effect=[
            httpx.Response(429),
            httpx.Response(429),
            httpx.Response(429),
            httpx.Response(429, headers={"Retry-After": "900"}),
            httpx.Response(200, headers={"ETag": '"e"'}),
        ]
    )
    assert client._request("HEAD", url) is not None  # pyright: ignore[reportPrivateUsage]
    client.close()
    assert sleeps == [120.0, 240.0, 480.0, 900.0]


def test_rate_limit_holds_every_client_sharing_the_pace() -> None:
    pace = Pace(0.5)
    slept: list[float] = []
    pace.rate_limited(100.0, 30.0)
    pace.rate_limited(100.5, 30.0)  # the other thread's 429 from the same burst
    assert pace.spacing == 1.0
    # Another client's next request waits out the hold, then keeps the slower spacing.
    pace.wait(lambda: 101.0, slept.append)
    pace.wait(lambda: 130.5, slept.append)
    assert slept == [29.5, 1.0]


def test_slot_taken_before_a_429_waits_for_its_hold() -> None:
    pace = Pace(2.0)
    now = [100.0]
    slept: list[float] = []
    pace.wait(lambda: now[0], slept.append)  # thread A starts at 100

    def sleep_while_a_is_refused(seconds: float) -> None:
        # Thread B sleeps for its slot at 102; A's 429 arrives at 101 and holds 30 s.
        slept.append(seconds)
        if len(slept) == 1:
            pace.rate_limited(101.0, 30.0)
        now[0] += seconds

    pace.wait(lambda: now[0], sleep_while_a_is_refused)
    assert slept == [2.0, 29.0]  # B starts at 131, when the hold ends, not at 102


def test_rate_limit_doubles_per_hold_up_to_the_max_and_relaxes_after_the_hold() -> None:
    pace = Pace(0.5)
    now = 0.0
    for _ in range(6):
        pace.rate_limited(now, 30.0)
        now += 31.0
    assert pace.spacing == MAX_SPACING
    last_429 = now - 31.0
    pace.wait(lambda: last_429 + RATE_LIMITED_HOLD - 1, lambda _: None)
    assert pace.spacing == MAX_SPACING
    when = last_429 + RATE_LIMITED_HOLD
    pace.wait(lambda: when, lambda _: None)
    assert pace.spacing == MAX_SPACING / 2
    pace.wait(lambda: when + 1, lambda _: None)  # one halving per RELAX_EVERY
    assert pace.spacing == MAX_SPACING / 2
    for step in range(1, 4):
        pace.wait(lambda s=step: when + s * RELAX_EVERY, lambda _: None)
    assert pace.spacing == 0.5


def test_a_quiet_stretch_takes_every_halving_due_during_it() -> None:
    pace = Pace(0.5)
    for step in range(4):  # 1, 2, 4, 8 s
        pace.rate_limited(step * 31.0, 30.0)
    assert pace.spacing == MAX_SPACING
    # Six hours without a request: the next one finds the pace back at the floor.
    pace.wait(lambda: 93.0 + 6 * 3600, lambda _: None)
    assert pace.spacing == 0.5


def test_floor_change_applies_when_calm() -> None:
    pace = Pace(0.5)
    EveRefClient(BASE_URL, client=httpx.Client(), spacing=0.0, pace=pace).close()
    assert pace.spacing == 0.0


def test_failed_head_keeps_index_metadata_instead_of_failing(
    router: respx.Router, client: EveRefClient
) -> None:
    def obj(name: str) -> DiscoveredObject:
        return DiscoveredObject(
            dataset="market_history",
            object_key=f"2026/{name}",
            url=f"{BASE_URL}/market-history/2026/{name}",
            logical_date=date(2026, 10, 1),
            etag="index-etag",
            size=10,
            last_modified=None,
            expected_count=None,
        )

    router.head(f"{BASE_URL}/market-history/2026/a").mock(return_value=httpx.Response(429))
    router.head(f"{BASE_URL}/market-history/2026/b").mock(
        return_value=httpx.Response(200, headers={"ETag": '"served"', "Content-Length": "11"})
    )
    a, b = client.refresh_headers([obj("a"), obj("b")])
    assert a.etag == "index-etag" and a.size == 10
    assert b.etag == "served" and b.size == 11


def test_requests_start_at_least_spacing_apart(fake: FakeEveRef) -> None:
    now = [100.0]
    slept: list[float] = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        now[0] += seconds

    client = EveRefClient(
        BASE_URL, client=httpx.Client(), sleep=sleep, spacing=0.5, clock=lambda: now[0]
    )
    publish_three_days(fake)
    client.totals(MARKET_HISTORY)
    client.totals(MARKET_HISTORY)
    now[0] += 2.0  # a pause longer than the spacing costs nothing
    client.totals(MARKET_HISTORY)
    client.close()
    assert slept == [0.5]
