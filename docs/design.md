# EVE Data Warehouse: design

Status: accepted design, 2026-10-05. Supersedes the `../../rust/kat` architecture.
Implementation milestones live in [plan.md](plan.md). Working rules for
sessions live in [../CLAUDE.md](../CLAUDE.md).

## 1. Purpose and scope

A local warehouse service that keeps a broad EVE Online dataset complete and
current on a developer machine and delivers it to local applications. Raw
EVE data is in scope; analysis built on it is not. Coverage aims at the
whole population of a dataset, not at what happens to appear on killmails.

In scope:

- Killmail history, full EVE Ref history from 2007-12-05 to the latest closed
  UTC day.
- Character, corporation and alliance history: identity plus employment and
  alliance membership events, for every entity the warehouse knows of.
- Market price history, EVE Ref daily market history for all regions.
- Market order books, EVE Ref's half-hourly snapshots of every public order
  (added 2026-11-04, sections 2.5 and 7.4).
- Self-updating on a schedule, manual runs of the same jobs, a registry that
  records every source object imported and every revision of it, including
  upstream backfills.
- A store boundary that lets the database be swapped by writing one new store
  package.

Out of scope, by decision. These become consumer applications that read the
warehouse:

- ISK valuation of killmails, blueprint and manufacturing cost fallbacks.
- Membership reconstruction, throw weight, fight reconstruction, dashboards.
- EveWho, DOTLAN and zKillboard scraping. zKillboard's documented R2Z2 API is
  a source (decided 2026-10-11, section 2.4); scraping its web pages or
  querying its per-killmail API in bulk is not. Documented third-party APIs
  are allowed as discovery sources (decided 2026-10-13, M10): eve-kill's
  public API names characters, corporations and alliances ESI cannot list,
  and everything it names is fetched from ESI before it is stored. ESI stays
  the source of truth; nothing from eve-kill is stored.
- Disk budgeting beyond a free-space floor. Nothing is deleted automatically.
- Authenticated ESI (EVE SSO login), and with it full corporation member
  lists. Only public endpoints are used (decided 2026-10-07).

## 2. Sources and how they change

Facts below were measured on 2026-10-05 against live EVE Ref data.

### 2.1 EVE Ref killmails

- URL pattern: `https://data.everef.net/killmails/<year>/killmails-<YYYY-MM-DD>.tar.bz2`.
- Per-year index: `https://data.everef.net/killmails/<year>/index.json`, an
  array of `{name, size, etag, last_modified, file_time, type, url}`. This is
  the change feed. Twenty requests cover all years.
- Expected counts: `https://data.everef.net/killmails/totals.json`, keys are
  `YYYYMMDD`, values are killmail counts per day.
- Archive layout: `killmails/<killmail_id>.json`, one compact single-line JSON
  document per killmail, the ESI body plus two EVE Ref additions,
  `killmail_hash` and `http_last_modified`. Top-level keys observed:
  `attackers, http_last_modified, killmail_hash, killmail_id, killmail_time,
  moon_id, solar_system_id, victim, war_id`.
- Items nest one level: a container item carries an `items` array whose
  members have no further `items`. Zero deeper nesting was observed in a full
  day; the normaliser must still reject deeper nesting loudly rather than
  silently drop it.
- Days are rewritten in place when late killmails arrive. The `last_modified`
  of a day can be months after the day itself.
- The per-year index lags the files it lists. Measured 2026-10-05: the 2026
  index was regenerated at 07:23 UTC, the files it lists were rewritten at
  11:35 the same day, and 57 of 275 entries carried an ETag the file no
  longer had. The 2025 index was last regenerated on 2026-06-22 while two of
  forty sampled 2025 files had changed since. Indexes for 2020 and 2012
  matched. The index is therefore the listing, never the change feed; see
  section 6.
- Size: a 2026 day is around 3 MB compressed and 15k killmails. 2007 days are
  a few thousand killmails. Full history measured 95.6M killmails on
  2026-10-05 (section 4).
- The same killmail ID can appear in two daily archives (kat found about
  14k such IDs). The lake keys facts by `(source_date, killmail_id)` and
  provides a deduplicating view for consumers that need one row per ID.

### 2.2 EVE Ref market history

- URL pattern: `https://data.everef.net/market-history/<year>/market-history-<YYYY-MM-DD>.csv.bz2`.
- Same per-year `index.json` shape. `totals.json` keys are `YYYY-MM-DD`.
- CSV header: `average,date,highest,lowest,order_count,volume,http_last_modified,region_id,type_id`.
  All regions are included, about 48k rows per day.
- The header changed over time. Measured over all 8,403 files on 2026-10-05:
  up to 2018 `date,region_id,type_id,average,highest,lowest,volume,order_count`;
  then `lowest` and `highest` swap places; from 2020-06-18 the current
  columns plus `http_last_modified`, in two orders. Columns are read by name,
  only these two column sets are accepted, and `http_last_modified` is NULL
  before 2020-06-18.
- Days are rewritten in place, and old days are rewritten long after the fact:
  the 2026-01-01 file was last modified 2026-10-03. The market history index
  was fresh when measured, but the same header-refresh policy applies to it
  as to killmails.

### 2.3 Character, corporation and alliance history

- Bulk seed: `https://data.everef.net/characters-corporations-alliances/backfills/eve-kill-com-karbowiak-<YYYY-MM-DD>.tar.bz2`.
  Four exist (2024-05-31, 2024-09-27, 2025-03-13, 2026-05-10; 278 MB,
  573 MB, 651 MB, 859 MB). The directory's `index.json` returns 404, so
  discovery parses the HTML listing (`<tr class="data-file">` rows with the
  link, a byte-size cell and a `<time datetime>`); the listing has size and
  last-modified but no ETag, so the HEAD refresh of section 6 supplies it.
- Archive layout, measured on the 2026-05-10 file: one directory containing
  `characters.json` (10.3 GB, 20,826,709 records, 1,409,845 with a non-empty
  `history`, 13,067,089 history events, longest history 1,120),
  `corporations.json` (562 MB, 978,601 records, 20,329 with history, 59,014
  events) and `alliances.json` (6.6 MB, 18,201 records). Each member is one
  JSON array with one record per line. The exact key sets are pinned in
  `jobs/entities.py` and summarised in section 7.3. Top-level timestamps look
  like `2003-03-12 20:04:00+00` with optional fractions; history
  `start_date` values are ISO `2010-11-02T20:05:00.000Z`. Corporation
  history events have no `is_deleted`; that column is only filled from ESI.
  `deleted` is true for 2,857,776 characters, 2,485,188 of which sit in
  Doomheim (corporation 1000001); no corporation or alliance in the file is
  marked deleted.
- DuckDB reads the 10 GB array directly with `read_json(format='array')` in
  about 15 seconds per pass as long as the query streams; a `list()`
  aggregate over all records exhausts memory.
- Currency: ESI, public endpoints only, pinned to compatibility date
  2026-08-18 (the newest listed by `/meta/compatibility-dates` on
  2026-10-05). Routes have no version prefix and no trailing slash:
  `GET /characters/{id}`, `GET /characters/{id}/corporationhistory`,
  `GET /corporations/{id}`, `GET /corporations/{id}/alliancehistory`,
  `GET /alliances/{id}`, `POST /universe/names`. All return `Cache-Control`,
  `ETag` and `Last-Modified`. Refresh is driven by the IDs that appear in
  recently imported killmails, under a daily request budget.
- A snapshot date is an observation horizon, not an event date. Every entity
  row records `observed_at` and `source`.
- The archives are eve-kill.com database exports and differ by generation,
  measured 2026-10-07. 2024-05-31 is a MongoDB export (newline-delimited,
  `$oid`/`$date` wrappers, other field names) and is marked unsupported
  (section 6). 2025-03-13 carries Mongo `_id`/`__v`. 2024-09-27 embeds whole
  ESI responses (`error`, `body`, `headers`). Error placeholder records (an
  `error` key or no name) are skipped. eve-kill fetched history only for
  entities it cared about: after seeding 2024-09-27, 2025-03-13 and
  2026-05-10, 1,433,725 of 17,970,116 live characters have employment
  history and 97,738 of 978,705 corporations have alliance history. Older
  snapshots added 261k employment and 166k alliance-history events.
- ESI facts for the refresh, checked 2026-10-07 against the specification
  and a two-request probe: `POST /characters/affiliation` takes 1 to 1,000
  character ids and returns `character_id, corporation_id, alliance_id,
  faction_id`; a deleted character comes back in Doomheim; one nonexistent
  id fails the batch with `400 Invalid character ID`. `GET /alliances` lists
  live alliance ids and `GET /alliances/{id}/corporations` an alliance's
  members. Character history does not record the move to Doomheim. None of
  these routes sends rate-limit bucket headers, so only the error limit and
  our own pacing (at most 86,400 requests a day) bound them.
- Discovery: eve-kill.com's public API (`https://eve-kill.com/api`, no
  authentication for reads, behind Cloudflare, responses cached 30 s). Its
  documentation is linked from the site as "API Docs"
  (`https://eve-kill.com/docs`); the OpenAPI document
  (`https://eve-kill.com/api/openapi.json`, version v0.2.5, checked
  2026-10-14) calls `/api` "the data API used by the website and third-party
  applications", names EVE-KILL on GitHub (`https://github.com/eve-kill`) as
  the contact, and tags every operation we use `x-audience: public`. Its only
  usage rules, under "Responsible use": every request sends an identifying
  User-Agent with an application name and a way to contact its operator,
  responses are reused according to their cache headers, the live feed is
  preferred for continuous consumption, and traffic shaping and rate
  limiting, when enabled, happen at the network edge. `GET /characters`
  ("Cursor-paginated list of every known character") takes `name`, `limit`
  (schema maximum 1,000; its description says 100, the server takes 1,000)
  and `after` ("Ascending cursor"); there is no sort, it pages by ascending
  id, the next page `after` the `pagination.cursor` it returns, `hasMore`
  false at the end. Rows carry `character_id, name, corporation_id,
  alliance_id, faction_id, security_status, last_active`.
  `GET /corporations/{id}/members` and `GET /alliances/{id}/members` page the
  same way. Checked 2026-10-13 with five requests: `GET /characters/count`
  said 21,066,733 (we had 20,864,395) and 384 characters lay past our
  highest id. The `/api` index page lists sorts for `/characters` that the
  OpenAPI document does not.
  Names resolve through ESI, not eve-kill: `POST /universe/ids` takes up to
  500 names and answers exact matches by category, cached 12 hours (ESI
  specification, checked 2026-10-13).

### 2.4 zKillboard R2Z2 killmails

zKillboard publishes every killmail it learns of through R2Z2, a documented
API (`https://r2z2.zkillboard.com`, replacing RedisQ since 2026-05-31,
checked 2026-10-11):

- `/history/totals.json`: killmails per UTC day, keyed `YYYYMMDD`, every day
  since 2007-12-05.
- `/history/raw/{YYYYMMDD}.json`: every killmail of that day as one JSON
  object mapping killmail id to the ESI killmail, without hashes or zKillboard
  metadata; about 37 MB for a recent day. ETag and Last-Modified are served.
- `/history/{YYYYMMDD}.json`: the compact index of that day, killmail id to
  hash.
- `/ephemeral/sequence.json` and `/ephemeral/{sequence}.json`: the live feed
  (M9). Sequence ids are global and strictly increasing; the pointer in
  `sequence.json` moves every 51 killmails, so it can trail the newest
  object; an object is kept at least 24 hours, and a reprocessed killmail
  comes back under a new sequence. An object as served on 2026-10-12 has
  `killmail_id`, `hash`, `sequence_id`, `uploaded_at` (epoch seconds), `esi`
  (the ESI killmail) and `zkb` (`locationID`, `hash`, `fittedValue`,
  `droppedValue`, `destroyedValue`, `totalValue`, `totalDroppableValue`,
  `points`, `npc`, `solo`, `awox`, `labels`, `attackerCount`, `href`); the
  documentation also names an optional `sequence_updated` marker. The `zkb`
  metadata exists only on this feed.

Compared with EVE Ref (2026-10-11, 6,881 days to 2026-10-06): 95,624,822
killmails against 95,628,630, 6,431 days equal. zKillboard has more on 446
days, mostly recent ones that EVE Ref has not republished yet, and has
2026-07-13, which EVE Ref lacks entirely (15,746 killmails). EVE Ref has more
on 4 days; zKillboard's history lacks most of 2023-05-06 (1 against 17,240)
and part of 2023-05-08. Neither source is complete alone, so the warehouse
keeps both and merges them (section 7.1).

### 2.5 EVE Ref market order snapshots

Measured 2026-11-04 against live EVE Ref.

- Listing: `market-orders/history/index.json` names one directory per year
  (2021 to now), each year's `index.json` one directory per UTC day, and
  each day's `index.json` the day's files with the usual `{name, size,
  etag, last_modified, url}`. Years and days carry no metadata of their
  own, so a day's files are known only by reading its index.
- Files: `market-orders-<YYYY-MM-DD>_<HH-MM-SS>.v3.csv.bz2`, a full scrape
  of ESI's region order books started at that UTC time, at :15 and :45 since
  at least 2023 (48 a day); 2021 days have other times. History starts
  2021-06-19 (14 files that day); 2023 lists 360 days, so whole days are
  missing upstream.
- Size: 2026-11-03 12:15 held 1,592,425 orders (61 regions, 19,568 types,
  105,236 orders in player structures at 5,228 locations), 20.4 MB bz2, 221 MB
  CSV, 22.6 MB ZSTD Parquet. A 2023 file is about 17.3 MB, 2021 about 17.1 MB.
- Columns, read by name: `duration, is_buy_order, issued, location_id,
  min_volume, order_id, price, range, system_id, type_id, volume_remain,
  volume_total, http_last_modified, station_id, region_id,
  constellation_id`. Files up to at least 2023-05 add `universe_id` (`eve`,
  or `wormhole` for wormhole regions such as Thera) and order the
  columns differently. `station_id` is empty for structure orders.
- Between consecutive snapshots little changes: 12:15 to 12:45 on
  2026-11-03, 1,983 orders appeared, 1,898 went and 9,016 changed price,
  volume or issue time, 12,897 of 1.59M, 0.21 MB of Parquet.
- Every snapshot is a new file; none is rewritten in place as far as
  observed. There is no totals.json.
- Some files are empty: `market-orders-2026-02-19_00-15-07` is a 37-byte bz2
  of no bytes (found 2026-11-05), a scrape that produced nothing.
- `market-orders-latest.v3.csv.bz2` at the top is a copy of the newest
  snapshot and is ignored.

## 3. Architecture

Three layers, dependencies point downward only.

```
service   FastAPI app, asyncio scheduler, job runner, writer lock
jobs      discover, fetch, import, verify, entity seed/refresh/export
sources   EVE Ref client, ESI client with policy and cache, archive readers
store     Protocols (base.py) and one backend package per database
domain    dataset definitions, Arrow schemas, value types; no I/O
```

Rules:

- `domain` imports nothing from the other layers and performs no I/O.
- `store/base.py` defines Protocols only. A backend package such as
  `store/duckdb_lake/` implements them and is the only place that imports a
  database driver.
- `jobs` talk to the store only through the Protocols. `sources` return Arrow
  tables or file paths, never database handles.
- Arrow is the interchange type across every boundary: sources produce it,
  the store consumes and returns it, the API streams it.
- The CLI never imports data itself. It calls the running service, or, when
  no service is running, starts the job runner in-process under the same
  writer lock. Manual and scheduled runs execute identical code.

Package layout:

```
pyproject.toml
CLAUDE.md
docs/design.md, docs/plan.md, docs/prototypes/
src/evedw/
  config.py            pydantic-settings, EVEDW_ prefix, .env support
  domain/
    datasets.py        Dataset definitions: name, index URLs, totals URL, parser_version
    schemas.py         pyarrow schemas for every lake table and registry table
    ids.py             small value types (ObjectKey, Revision, RunId)
  sources/
    everef.py          index.json discovery, totals, download with etag/size checks
    archives.py        tar.bz2 and csv.bz2 readers producing NDJSON/CSV scratch files
    zkillboard.py      R2Z2 history and live feed under the policy of section 11a
    evekill.py         eve-kill character and member lists under the policy of section 11b
    gate.py            one request in flight, spaced, per source and process
    agent.py           the User-Agent the third-party sources get
    state_file.py      atomic writes of the clients' JSON state (policy.json)
    esi/
      client.py        httpx client, headers, compatibility date, conditional requests
      policy.py        pacing, error limits, Retry-After, budget; persisted as JSON
  store/
    base.py            Protocols: Registry, Lake, EntityStore, ResponseCache, Queries
    duckdb_lake/
      registry.py      registry tables in warehouse.duckdb
      lake.py          Parquet writer with atomic replace, view DDL
      entities.py      entity tables, upserts, export
      cache.py         ESI response cache table
      queries.py       named query runner: parses the query headers, binds parameters
      queries/*.sql    named read queries
      migrations/*.sql registry schema versions
  jobs/
    runner.py          writer lock, run log, cancellation, trigger source
    recovery.py        at startup: runs and objects a killed process left unfinished
    catalog.py         job names, parameter validation, builds a job from name + params
    scheduler.py       asyncio interval scheduler
    sync.py            discover + fetch + import per dataset, newest first
    killmails.py       NDJSON -> normalised tables
    killmail_merge.py  the merged killmail layer
    follower.py        zKillboard live feed follower, run by the service (section 7.1)
    discovery.py       characters from eve-kill's list onto the refresh queue (section 7.3)
    focus.py           entities add: names, members, refreshed in the same run
    live_raw.py        the feed's hourly raw files
    live_flush.py      raw live objects -> the live source and killmail_zkb
    market.py          CSV -> table
    entities.py        seed from backfill, ESI refresh, Parquet export
    verify.py          counts, file integrity, registry consistency
  service/
    app.py             FastAPI factory and lifespan
    state.py           what the service owns; routes reach it through the request
    worker.py          job worker: an esi and an archive lane, one run at a time each, cancel on stop
    models.py          response bodies, shared with the client
    client.py          HTTP client the CLI uses when a service holds the lock
    routes/            health, live, datasets, jobs, runs, lake, query
  cli.py               typer entry point `evedw`
tests/
  fixtures/            one small real day of each dataset, trimmed
```

## 4. Storage layout

Everything lives under `EVEDW_DATA_DIR` (default `./data`).

```
data/
  warehouse.duckdb                 registry, run log, entity tables, ESI response cache. Private to the service.
  writer.lock                      flock held by the single writer
  esi/policy.json                  ESI pacing state: cooldowns, stop flag, daily budget use
  raw/
    killmails/2026/killmails-2026-10-01/<sha256>.tar.bz2
    market_history/2026/market-history-2026-10-01/<sha256>.csv.bz2
    entities_backfill/<year>/<name>/<sha256>.tar.bz2
    zkillboard_killmails/2026/20261001/<sha256>.json.gz, <sha256>.index.json.gz
    zkillboard/live/2026-10-12/20.ndjson.gz           live feed objects fetched 20:00-20:59 UTC
  zkillboard/policy.json           zKillboard refusals and stop flag (section 11)
  lake/
    killmails/source_date=2026-10-01/data.parquet      merged: one row per killmail
    attackers/source_date=2026-10-01/data.parquet
    items/source_date=2026-10-01/data.parquet
    sources/everef/{killmails,attackers,items}/source_date=2026-10-01/data.parquet
    sources/zkillboard/{killmails,attackers,items}/source_date=2026-10-01/data.parquet
    sources/live/{killmails,attackers,items}/source_date=2026-10-12/data.parquet
    killmail_zkb/source_date=2026-10-12/data.parquet  zKillboard metadata from the live feed
    LAYOUT                                             lake layout version (2)
    market_history/date=2026-10-01/data.parquet
    market_orders/date=2026-11-04/data.parquet         order book plus changes (section 7.4)
    entities/characters.parquet, corporations.parquet, alliances.parquet,
             character_employment.parquet, corporation_alliance_history.parquet
  scratch/                          per-run extraction dirs, deleted after the run
```

- Raw archives are retained per content hash, every revision. They are the
  evidence and the regeneration source; the lake can always be rebuilt from
  them with no network. The exception is `market_orders` (decided
  2026-11-04): its snapshots are about 1 GB a day, so they are downloaded
  to scratch, imported and deleted. The registry still records each
  snapshot's sha256, size and etag, with an empty `raw_path`; the lake
  partition holds every snapshot losslessly (section 7.4), and EVE Ref keeps
  the files.
- The lake is the delivery contract. Any process may read it at any time.
  The partition column is stored inside each file as well as in the
  directory name, so a single file is self-describing. DuckDB reads the
  layout as is with or without `hive_partitioning`. pyarrow's and Polars'
  hive mode infers the directory value as a string and conflicts with the
  date column in the file, so those readers should use plain directory
  scans and rely on Parquet statistics for date pruning, or declare the
  partition schema as date explicitly. `evedw views` prints DuckDB view DDL
  for consumers.
- `warehouse.duckdb` is opened only by the service. DuckDB permits one
  writer or many readers on a file, not both, so consumers must never open
  it. Entity tables are exported to Parquet for them.
- Parquet files carry key-value metadata: `dataset`, `object_key`,
  `revision`, `source_sha256`, `parser_version`, `written_at`. A merged
  partition carries instead the source partitions it was built from, with
  their revisions, under `evedw.built_from`.
- Layout version 2 (2026-10-11) moved the EVE Ref killmail partitions from
  `lake/{killmails,attackers,items}` to `lake/sources/everef/`; `evedw
  migrate` does the move with directory renames and writes `lake/LAYOUT`,
  and the service refuses to start on an older layout.

Sizes measured 2026-10-05 after the full backfill (killmails 2007-12-05 to
2026-10-03, 6,877 days; market history 2003-10-01 to 2026-10-04, 8,403 days),
ZSTD Parquet:

| Table | Per recent day | Full history, measured |
| --- | --- | --- |
| killmails | 1.2 MB | 5.6 GB, 95,579,144 rows (95,565,101 distinct ids) |
| attackers | 0.8 MB | 4.4 GB, 441,519,636 rows |
| items | 0.9 MB | 4.6 GB, 1,403,479,129 rows |
| market_history | 0.8 MB | 7.1 GB, 425,033,763 rows |
| raw killmail archives | 3 MB | 14.8 GB |
| raw market archives | 0.6 MB | 4.5 GB |
| entity tables in warehouse.duckdb (2026-05-10 seed) | | 2.1 GB |
| entity Parquet export | | 0.5 GB |
| raw backfill archive | | 0.82 GB each |

The whole data dir is about 45 GB. Backfill wall time on this machine, one
object at a time, newest first: market history 6,104 days in 15.5 min when
the raw files were already retained (the first pass downloaded at about
2.7 days a second, roughly 50 min for all of history); killmails 6,408 days
in 2 h 52 min including downloads. No day of either dataset disagreed with
totals.json. The disk guard is a free-space floor
(`EVEDW_MIN_FREE_GB`, default 20) checked before each download and import.

## 5. Registry

Registry tables live in the store backend. The Protocol exposes them as
operations, not SQL. Columns below are the logical model.

`source_object`, one row per upstream file:

| column | notes |
| --- | --- |
| dataset | `killmails`, `market_history`, `entities_backfill` |
| object_key | `2026/killmails-2026-10-01.tar.bz2` |
| url | |
| logical_date | the day the object covers; the snapshot date for backfills |
| upstream_etag, upstream_size, upstream_last_modified | from index.json |
| expected_count | from totals.json, null if absent |
| discovered_at, last_seen_at | |
| current_revision | revision number whose data is live in the lake, null if none |
| status | `new`, `changed`, `fetching`, `fetched`, `importing`, `imported`, `provisional`, `failed`, `gone`, `skipped` |
| last_error | |
| stale_etag, stale_runs | the etag downloads kept serving while discovery recorded another, and for how many consecutive syncs (section 6) |

Discovery keeps its progress under `discovery.characters`: the highest
character id seen, the full walk's cursor and completion time, and counts
(section 7.3). The live follower keeps its place in the state table (`sweep_state`):
`zkillboard.live.sequence` holds the next sequence to fetch and when the last
object came, `zkillboard.live.flushed` the last sequence written to the lake.

`source_revision`, one row per fetched content hash of an object:

| column | notes |
| --- | --- |
| dataset, object_key, revision | revision is 1, 2, 3 per object |
| sha256, size, raw_path | |
| upstream_etag, upstream_last_modified | as seen at fetch time |
| fetched_at, imported_at | |
| parser_version | |
| observed_count | rows produced by the normaliser |
| verified | `expected_count` matched, or null when no expectation |
| status | `fetched`, `imported`, `superseded`, `failed` |

`import_run`, append-only:

| column | notes |
| --- | --- |
| run_id, job, trigger (`schedule`, `manual`, `cli`) | `manual` is an HTTP trigger, `cli` an in-process run |
| started_at, finished_at, status | `queued`, `running`, `succeeded`, `failed`, `cancelled`. The service inserts a run as `queued` so a trigger can return its id before the writer is free; `started_at` is reset when it starts. |
| params_json | |
| objects_changed, rows_written | |
| error | |

`entity_refresh` queue: `kind, entity_id, priority, last_refreshed_at,
next_due_at, etag, failures, last_error`.

`sweep_state`: `key, value, updated_at`. Small JSON documents holding the
refresh job's progress (alliance sweep position, affiliation cursor, crawl
cursors), so a restart resumes a sweep instead of starting it again.

`schema_version` for registry migrations.

## 6. Object lifecycle

```
discover   fetch per-year index.json for the object listing, then HEAD a
           bounded set of files and take etag, size and last_modified from
           the response headers, because the index lags the files (section
           2.1). The set is: every object inside an explicit date range,
           every object not yet in the registry, every object still pending
           (it is about to be downloaded), every object whose index
           entry differs from the registry while its year's listing has
           changed, every object younger than
           `EVEDW_HEAD_DAYS` (default 30; 120 until 2026-10-09, about 1,200
           HEADs a day; older rewrites are caught by the weekly sweep), and
           on a sweep every object.
           A sweep runs in slices (decided 2026-10-20): each run HEADs the
           objects after the cursor, oldest first, for at most
           `EVEDW_SWEEP_SLICE` (15 minutes), saving the cursor in registry
           state (`sweep:<dataset>`) every ten objects, each ten upserted
           before the cursor moves past them (until 2026-11-29 they waited
           for the end of the run, so a stopped slice lost the headers
           behind its cursor for the whole pass), and the scheduler runs
           the next slice `EVEDW_SWEEP_CONTINUE` (an hour) after the last
           until the pass is complete; `EVEDW_SWEEP_INTERVAL` (a week) then
           counts from the end of the pass. The first unsliced killmail sweep,
           2026-10-20 14:59 to 22:04 UTC, reached only 2010-05 (about 880 of
           6,892 days): EVE Ref answered HEADs of old files at about two a
           minute (144 429s), and every other archive job waited behind it.
           HEADs run two at a time, as EVE Ref's download guide does
           (`rclone --checkers 2`), and every EVE Ref request starts at
           least `EVEDW_EVEREF_SPACING` (4 s; 0.5 s until 2026-10-19)
           after the previous one, across both: at full speed two
           back-to-back syncs drew 429s around their 55th request
           (2026-10-09). Since 2026-10-18 EVE Ref allows far less, about 20
           to 25 requests a minute or two, and counts recent requests
           against it: on 2026-10-19 a sync starting at 0.5 s or 2 s drew a
           429 within about 25 requests, 4 s right after a hold within 5,
           while a 4 s start after a quiet stretch (54 requests) and 8 s
           (about 135 requests over two syncs) drew none. A sync of about
           55 requests takes about 4 minutes; a full killmail sweep is
           about 7,000 requests, which at the old-file rate is days of
           slices. A 429 waits for `Retry-After`, at least 120 seconds,
           doubling per attempt up to 10 minutes (30 seconds until
           2026-10-20: EVE Ref sends no `Retry-After`, and on 2026-10-20 the
           retry after 30 s, and the next request after 60 s at the 8 s
           pace, each drew another 429), and the pace adapts (decided 2026-10-18):
           the wait holds every EVE Ref request of the process, not only the
           one that was refused, and the spacing doubles once per hold, up
           to 8 s. It stays slowed for 30 minutes after the last 429, then
           halves towards `EVEDW_EVEREF_SPACING` every 5 minutes; the
           halvings due during a quiet stretch are all taken by its next
           request (until 2026-10-19 only one was, so six hours after a 429
           a sync still started at 2 s).
           The pace is shared by every EVE Ref job of the service, so the
           market sync that follows a rate-limited killmail sync starts
           slow. Before, only the refused request waited, the other HEAD
           thread kept going, and each new job started at the floor: on
           2026-10-18 the killmail and market syncs drew a pair of 429s
           about every 32 s (89 in two days). The pace is not persisted
           across restarts. A file whose HEAD still fails keeps its
           index metadata for this run, so one file cannot fail discovery;
           measured 2026-10-07, eight concurrent HEADs drew 429s from EVE
           Ref and aborted a killmail sync. Then compare with source_object: new or different ->
           status `changed`. `last_modified` compares at whole seconds,
           because the index carries milliseconds and HTTP dates do not.
           Entries that vanished -> `gone` (data stays). Refresh
           expected_count from totals.json.
           Listings (every year's index.json, totals.json, the backfill
           listing) are conditional GETs (decided 2026-10-09): the last body
           and its ETag and Last-Modified live in the store's response
           cache, the request carries `If-None-Match` and
           `If-Modified-Since`, and a 304 reuses the cached body. EVE Ref's
           Cloudflare front weakens the ETag (`W/"..."`) of a body it
           compresses and then ignores the weak form, so the strong form is
           sent; the tag is the file's content hash (checked 2026-10-09: the
           weak tag drew a 200, the strong tag and the date each a 304).
           Since 2026-10-18 about 06:00 UTC EVE Ref answers 200 even to the
           strong tag (`cf-cache-status: DYNAMIC`), so a listing also counts
           as unchanged when a 200 brings exactly the cached body (decided
           2026-10-18); without that every listing looked changed, every
           lagging entry was HEADed again on every sync (42 to 121 HEADs),
           and the syncs drew 429s. Every
           year is still read on every sync; an unchanged one costs a
           request but no download (a killmail year's index is about
           117 KB). An entry of an unchanged listing that still differs
           from the registry (EVE Ref regenerates past indexes months late)
           is the one HEAD checked when the listing last changed, so it
           takes the registry's file metadata instead of another HEAD;
           before, about 30 such killmail days were HEADed on every sync.
           A listing that answers 404 drops its cached body. Each
           sync logs `EVE Ref traffic: N listing requests (M answered 304,
           U unchanged 200), H HEADs, D downloads` (`zKillboard traffic: ...` for zKillboard
           syncs since 2026-10-12). Measured over 12 scheduled syncs,
           2026-10-09 22:12 to 2026-10-11 05:00 UTC: killmails 20 or 21 of
           21 listings answered 304, market history 22 or 23 of 25 (the
           current year and the totals change with every new day), 28 to
           36 HEADs a sync, 60 to 81 when EVE Ref republished a batch of
           days and a year's listing changed, and no 429; before, every
           scheduled sync downloaded all 46 listings, sent several hundred
           HEADs and drew 4 to 5 429s.
           A file rewritten upstream between its HEAD and its download no
           longer matches the etag the HEAD recorded: the download is
           refused, the object goes back to `changed` with the reason in
           `last_error`, and the run carries on without counting it as a
           failure (decided 2026-10-11; zKillboard rewrites about 1 in 250
           history days during a long backfill run). An object with a
           `last_error` always gets fresh headers on the next sync, so it is
           fetched with its new etag then.
           Upstream can also keep serving an older copy for hours: on
           2026-10-12 zKillboard's HEAD and `totals.json` announced a
           republished day while its GET kept serving the previous file,
           with the same etag, on every sync from 18:00 to the next morning
           (nine days at once after one republish; two cleared only when the
           day was rewritten again). The refused download records the etag
           it was served (`stale_etag`) and counts consecutive syncs that
           served it (`stale_runs`, reset when another etag is served). At
           three (decided 2026-10-12), the sync takes the copy it is served:
           it imports it, or keeps the live revision if that is already this
           copy, and the object goes to `provisional`. A provisional object
           stays pending: every sync HEADs it and checks the download again,
           which costs a HEAD and a GET aborted after its headers while the
           older copy is still served, and imports the announced file as a
           normal revision once it is served, which clears `stale_etag`.
           The older copy is still whole ESI killmails, so the day stays
           complete apart from what the newer copy adds; `verify` lists
           provisional objects as notes. The rule is the same for every
           source.
fetch      skip an object whose live revision already has its etag under
           the current parser_version (an identical rewrite upstream only
           moves Last-Modified); mark it `imported` again, unless forced.
           Otherwise download to scratch, verify Content-Length against index size and
           response ETag against index etag. Mismatch means the upstream file
           moved under us: re-discover that object instead of failing the
           run. Hash to sha256, move into raw/, insert source_revision.
import     extract to scratch, normalise with DuckDB into temp tables, write
           Parquet to `<partition>/data.parquet.tmp`, compare observed_count
           with expected_count, then os.replace() over data.parquet. Update
           source_revision and source_object.current_revision in one
           registry transaction. Previous revision -> `superseded`.
verify     recount Parquet partitions against registry and totals, confirm
           every current revision's raw file exists and hashes correctly,
           report drift. Read-only.
```

A dataset can name upstream objects it does not support, with the reason
(`Dataset.unsupported`). Sync marks them `skipped` instead of fetching them;
they stay listed in the registry and are reported, never retried.

Properties this gives:

- A backfilled day is just revision N+1 of an object. The registry keeps the
  full chain, so "what changed since my last pull" is a query.
- Interrupted runs leave at most a `.tmp` file and an object in `fetching`
  or `importing`; the next run redoes that object. A cancelled run marks it
  `failed` itself; after a kill (SIGKILL, OOM, power loss) the service, or a
  CLI job run without it, marks every object still `fetching` or
  `importing` `failed` when it next takes the writer lock, beside recording
  the dead process's runs `cancelled`
  (decided 2026-11-29: nothing selected those statuses, so a killed object
  stayed unimported until upstream rewrote it). Readers never see a partial
  day because the replace is atomic.
- Raising `parser_version` for a dataset marks every object `changed`
  without refetching: import reuses the retained raw file.
- Count mismatches do not block import. The revision is marked unverified
  and reported, because totals.json and the archive are not updated at the
  same instant upstream.
- Sync order is newest first, so the most useful data arrives first on a
  cold start and the common incremental case finishes in seconds.

## 7. Dataset specifications

### 7.1 Killmails

Normalisation runs inside DuckDB with an explicit column schema. Schema
inference across days is not used because it drifts. The reference query is
`docs/prototypes/killmail_normalise.py`, measured on 2026-10-01:

| step | result |
| --- | --- |
| concatenate 14,807 member files into one NDJSON, no parsing | 0.09 s |
| read NDJSON with explicit schema | 0.05 s |
| same data read as 14,807 separate files | 3.2 s |
| normalise to three tables and write Parquet | 0.9 s |

The archive reader therefore writes one NDJSON file per day; it never hands
DuckDB a glob of small files.

Measured 2026-10-05 against live EVE Ref: one year (330 days to import,
5.53M killmails) synced in 10 min 14 s end to end, about 1.9 s per day
including download, header checks and the three Parquet writes. Every day's
row count matched totals.json. `verify` without hashing covers a year in
under a second; hashing the raw archives is what makes it slow.

Tables, all with leading `source_date DATE`:

- `killmails`: `killmail_id, killmail_hash, killmail_time, http_last_modified,
  solar_system_id, moon_id, war_id, victim_character_id,
  victim_corporation_id, victim_alliance_id, victim_faction_id,
  victim_ship_type_id, damage_taken, pos_x, pos_y, pos_z, attacker_count`.
- `attackers`: `killmail_id, ordinal, character_id, corporation_id,
  alliance_id, faction_id, ship_type_id, weapon_type_id, damage_done,
  final_blow, security_status`.
- `items`: `killmail_id, parent_ordinal, ordinal, flag, item_type_id,
  quantity_destroyed, quantity_dropped, singleton`. `parent_ordinal` is null
  for top-level items and the container's ordinal for nested ones.

Damage fields are `BIGINT` and keep the sign; historical killmails contain
negative damage and the source value is preserved.

Schema drift check: each import collects the distinct key sets at the
top level, `victim`, `attackers[*]` and `victim.items[*]` with `json_keys`
and compares them with the expected sets. Unknown keys are logged, written
into the partition metadata as `evedw.unknown_keys`, and reported by
`verify` as an `unknown_keys` issue. They do not fail the import. Items
nested deeper than one level do fail it, with a `NestingError`, because the
schema would silently drop them otherwise.

The three partitions of a day are written attackers, items, killmails, and
the registry promotes the revision only after all three. A reader that
scans two tables during that window can see a new killmails partition next
to an old attackers partition for that day. Consumers that join tables and
need a consistent day should filter by the registry's current revision
through the partition metadata, or read through the service.

Two layers (decided 2026-10-11). The per-source layer holds what each
source's files say: `sources/everef/{killmails,attackers,items}` from EVE
Ref's archives (dataset `killmails`) and `sources/zkillboard/...` from
zKillboard's daily history (dataset `zkillboard_killmails`), one partition
per upstream file, `source_date` the file's day. Consumers never read it; it
exists so every merged row traces to a source revision and the merged layer
can be rebuilt from it.

The merged layer is what consumers read: `killmails`, `attackers`, `items`,
one partition per UTC day of `killmail_time`, `source_date` that day, one row
per `killmail_id`. `killmails` adds `sources`, the list of sources that have
the killmail (`everef`, `zkillboard`, later `live`). Both sources carry the
same immutable ESI killmail, so where both have one EVE Ref's rows are kept,
its hash and `http_last_modified` included; zKillboard's raw history has no
hashes, so its killmails take theirs from the day's compact index. A merged
day is built from the source partitions of that day and the days either side,
because upstream files spill over: EVE Ref's 2026-01-06 file also carries
14,042 killmails of 2026-01-05, which is how 14,043 ids came to sit in two
day partitions before the merge. Each sync merges the days it imported, and
`evedw killmails merge [--from --to]` (job `killmails:merge`) rebuilds any
range. Before a source day's partitions are written, the merged days it can
reach are recorded in registry state (`killmails:merge_pending`); a merge
removes each day it rebuilds, and every killmail sync also merges whatever
is still recorded (decided 2026-11-29: the merge ran only at the end of a
sync, so a run cancelled by a restart left its imported days stale in the
merged layer, and no later sync looked at them again); a merged partition is written through `data.parquet.tmp` and
`os.replace` like every other, and its metadata names the source partitions
and revisions it was built from.

Consumer views, generated by the backend and printable with `evedw views`:
`killmails`, `attackers`, `items` over the merged layer. `killmails_unique`
is gone: the merged layer already has one row per killmail.

zKillboard's day file is one JSON object, not NDJSON; its reader writes one
line per killmail, with `killmail_hash` from the index, and the same
normaliser runs on it. The raw day file and its index are stored
gzip-compressed (`<sha256>.json.gz`, `<sha256>.index.json.gz`), the sha256
being that of the day file as served. Discovery reads `totals.json` with a
conditional GET; a day whose count did not change since the last body keeps
the file metadata in the registry, and only new days, days whose count
changed, the last `EVEDW_HEAD_DAYS` days and every day on the weekly sweep
get a HEAD. The first import of the whole history runs in scheduled slices
of `EVEDW_ZKILLBOARD_SYNC_MAX` days (default 1,000) an hour, newest first,
so it never holds the worker for half a day: about seven runs for the whole
history.

Measured 2026-10-12 at M8 acceptance. The zKillboard history import ran from
2026-10-11 14:00 to 2026-10-12 00:13 UTC in 1,000-day hourly slices (300 s
apart for the last runs), about 3.5 s a day for recent days and faster for
old ones, with no 403 or 429; it retains 23 GB of gzipped raw files. Over
6,886 days (2007-12-05 to 2026-10-11) the merged layer holds 95,739,833
killmails, each id once: 95,666,326 from both sources, 51,733 from
zKillboard only, 21,774 from EVE Ref only. EVE Ref's partitions hold
95,702,143 rows of 95,688,100 distinct ids (the 14,043 repeated across
2026-01-05/06), zKillboard's 95,718,059. Counting each source's distinct
killmails per UTC day of `killmail_time`, the sources agree on 6,489 days,
zKillboard has more on 394 and EVE Ref on 3; no merged day is below either.
EVE Ref lacks 2026-07-13 (15,746 killmails) and, until it publishes it,
2026-10-11. Nine zKillboard days were provisional (section 6): their older
copies are 1 to 5 killmails short of `totals.json`. `verify` with hashing
covers all datasets in about 7 minutes, most of it decompressing
zKillboard's raw files.

EVE Ref's killmails become a cross-check (decided 2026-10-30). Counted
that day over the merged layer, 96,038,530 killmails from 2007-12-05 to
2026-10-30: 95,964,378 (99.92%) in both histories; 47,612 in zKillboard's
only (15,516 of 2026-10-29/30, which EVE Ref had not published yet, 14,896
of 2026-07-13, and 17,200 over 459 other days, clustered around 2026-07-13);
21,749 in EVE Ref's only, all of 2023-05-06 to 2023-05-08; and 4,791 only in
the live feed, nearly all of the day itself. EVE Ref has held nothing
zKillboard lacks since 2023-05-08, while its weekly killmail sweep (about
7,000 HEADs at the 4 to 8 s pace of section 6) found every old file
unchanged. So `sync:killmails` runs daily instead of every 6 h, still a
second source should zKillboard's history lose days again as it did in
2023-05, and still compared by `verify`; the killmail sweep is not
scheduled unless `EVEDW_SWEEP_KILLMAILS` is set, and a manual `evedw sync
killmails --sweep` still runs one. The pass in progress that day was left
to finish before the change was deployed. Market history and zKillboard's
history keep their weekly sweeps.

Live killmails (decided 2026-10-12, M9). A follower inside the service
reads zKillboard's live feed one sequence at a time (section 11a) and appends
every object, as served, to an hourly NDJSON file under
`raw/zkillboard/live/<day>/`, gzip-compressed once its hour has closed and
never modified after. It stores the next sequence after each object, so a
restart resumes where it stopped and can fetch an object twice but never
skip one; it starts from `sequence.json` the first time and after more than
24 hours away, when the feed no longer holds what it missed and the daily
history covers it. A sequence that still answers 404 two minutes after the
pointer in `sequence.json` (read at most once a minute while the feed answers
404) has passed it is one zKillboard never published, and is skipped; the two
minutes, added 2026-10-13 after a skip on the first such 404, let a
moment-late publication or a 404 the CDN still caches resolve first. Every `EVEDW_LIVE_FLUSH_INTERVAL` (30 s) the
follower writes what it fetched since its last flush: the newest sequence of
each killmail wins, and for each UTC day of `killmail_time` among them the
day's `live` source partitions (`sources/live/`, the same three tables) and
its `killmail_zkb` partition are rewritten with the new killmails in place of
earlier copies. The merged layer is then rebuilt for those days. `live` is
the last source in precedence, so a killmail a daily file has keeps that
file's rows and `sources` names `live` as well; when a day's daily files
arrive, the live rows remain only for killmails they still lack. A merged day
is read and written under one lock, because the follower and a sync can
merge the same day. The follower is not a queued job: a flush every 30 s
would put about 2,900 runs a day into the run log. Live partitions are
built from the raw files, so deleting them and the flushed checkpoint
rebuilds them.

Measured at M9 acceptance (2026-10-12 20:44 to 2026-10-13 20:44 UTC). The
follower fetched 14,802 objects, sequences 100003843 to 100018644 with none
missing, none fetched twice and none skipped, across one deliberate restart
that resumed at the stored sequence; 14,802 distinct killmails, none
reprocessed that day. R2Z2 publishes an object about 54 s after its
`uploaded_at` (52.9 to 58.7 s over a 5-minute sample); the follower fetches
it within the 6 s of a 404 wait and the flush runs every 30 to 32 s, so a
killmail is in the merged layer under 40 s after R2Z2 publishes it, 55 to
90 s after zKillboard's upload. 2,610 flushes, 24 hourly history syncs
sharing the gate, no 403 or 429 from zKillboard. When zKillboard's 2026-10-12
file arrived (06:28 UTC), the day held 12,433 killmails from it alone, 2,152
from it and the feed, and live-only rows for killmails it lacked (3 then, 48
by evening as late uploads kept coming). Late uploads reach back months: live
partitions cover 83 days from 2026-07-15. A day of raw objects is about
6.4 MB gzipped.

`killmail_zkb`: `source_date` (the UTC day of `killmail_time`),
`killmail_id, sequence_id, uploaded_at, killmail_hash, location_id,
total_value, fitted_value, dropped_value, destroyed_value,
total_droppable_value, points, npc, solo, awox, attacker_count, labels`, one
row per killmail seen on the live feed, kept for every day. zKillboard
revalues killmails it reprocesses; the newest sequence wins. `href` is not
stored (ESI's URL, built from id and hash); other unknown keys are logged and
recorded in the partition metadata, as for killmails.

### 7.2 Market history

One table `market_history` partitioned by `date`: `date, region_id, type_id,
average, highest, lowest, order_count, volume, http_last_modified`. Prices
are `DOUBLE`, counts `BIGINT`. DuckDB reads the decompressed CSV directly with
an explicit column list. Verification compares row count with totals.json.

Measured 2026-10-05 against live EVE Ref: 34 days (2026-09-01 to 2026-10-04)
synced in 13 s wall time, about 49k rows per day, 0.56 MB raw and 0.8 MB
Parquet per day. A second sync with nothing changed took under two seconds.

### 7.3 Entities

Native tables in the store backend, exported to Parquet after each refresh
job:

- `characters`: `character_id, name, corporation_id, alliance_id, faction_id,
  birthday, security_status, deleted, observed_at, source`.
- `corporations`: `corporation_id, name, ticker, alliance_id, ceo_id,
  member_count, date_founded, deleted, observed_at, source`.
- `alliances`: `alliance_id, name, ticker, executor_corporation_id,
  date_founded, deleted, observed_at, source`.
- `character_employment`: `character_id, record_id, corporation_id,
  start_date, observed_at, source`. Primary key `(character_id, record_id)`.
- `corporation_alliance_history`: `corporation_id, record_id, alliance_id,
  start_date, is_deleted, observed_at, source`. Primary key
  `(corporation_id, record_id)`.

`source` is `everef_backfill:<sha256>` or `esi`. Every upsert is "newer
observation wins": a stored row is replaced only when the incoming
`observed_at` is not older. Backfill rows carry the record's own `updatedAt`
(falling back to the snapshot date), ESI rows carry the request time, so ESI
always wins over a backfill and an older backfill never overwrites a newer
one. Primary keys are the entity id, or `(entity id, record_id)` for history.

Field mapping, pinned 2026-10-05 from the 2026-05-10 archive (full key sets
in `jobs/entities.py`; an unlisted upstream key is logged by the seed and
reported in its counts, never absorbed):

| table | backfill source | ESI source |
| --- | --- | --- |
| characters.deleted | `deleted` flag | `corporation_id == 1000001` (Doomheim), or a 404/410 on refresh |
| corporations.deleted | `deleted` flag (never true in the file) | `state == "closed"`, or a 404/410 |
| alliances.deleted | `deleted` flag | 404/410 on refresh |
| character_employment | `history[]` of `{record_id, corporation_id, start_date}` | `/corporationhistory` |
| corporation_alliance_history | `history[]` of `{record_id, alliance_id, start_date}`; `is_deleted` NULL | `/alliancehistory` incl. `is_deleted` |

Dropped on purpose: descriptions, genders, races, bloodlines, home stations,
shares, tax rates, URLs, creator ids, `last_active`, `createdAt`,
`achievement_score`, titles. They are not history and consumers that want
them can call ESI.

Seed job (`evedw entities seed [date|latest|all]`): the archive is a registry
object of dataset `entities_backfill`, discovered from the HTML listing,
fetched and retained like any other object, and imported by streaming the
three members out of the tar into scratch, then reading each with DuckDB
`read_json(format='array')` and explicit columns. Entities and history are
two passes over the same file, streamed into the store in batches of 250,000
rows so the 10 GB character file never has to fit in memory. The object's
`observed_count` is the number of entity records (characters, corporations
and alliances). Re-running the seed on an imported snapshot does nothing;
`--force` re-imports it, which is a no-op for the data because of the upsert
rule. Error placeholder records are skipped (parser_version 2). `all`
seeds every listed archive that is not imported yet, newest first; an older snapshot only adds rows the newer ones lack (history events,
entities gone since), because the upsert never replaces a newer
observation. The scheduler runs `entities:seed all` daily, so a new upstream
backfill is imported without an operator.

Refresh job (`evedw entities refresh [--budget N]`). Change is detected in
bulk, history is fetched only for what changed, and the rest of the budget
completes history that was never fetched. One run is a slice that works
through these steps in order until its budget is spent; progress lives in
the registry's `sweep_state`, so a restart resumes where the slice stopped.

1. Alliance sweep, every `EVEDW_ALLIANCE_SWEEP_INTERVAL` (daily).
   `GET /alliances`, then `GET /alliances/{id}/corporations` per live
   alliance. A corporation newly listed under an alliance gets that
   `alliance_id` written at once and is queued as a change; a stored member
   no longer listed is queued as a change without a write (it may have
   switched to an alliance processed later). An alliance absent from the
   list is marked deleted. Unknown alliances and corporations are queued as
   changes. Alliances and member corporations whose details are older than
   `EVEDW_ESI_REFRESH_INTERVAL` are queued as active.
2. Affiliation, recent: once a day the characters on killmails of the last
   `EVEDW_ESI_RECENT_DAYS` days, 1,000 per `POST /characters/affiliation`.
   The pass keeps a cursor after every batch, so an interrupted pass
   resumes; characters added to the window below the cursor meanwhile wait
   for the next day's pass.

   Steps 1 to 3 treat a request ESI keeps failing (5xx or timeout after
   every retry) alike (decided 2026-11-15): the error is counted, the step
   saves where it was and stops, and the slice goes on to the queueing and
   the drain; the next slice resumes the step. Until then only the alliance
   sweep did; on 2026-11-05, during a three-hour 504 storm, an affiliation
   batch that gave up failed the whole run, so for hours no slice reached
   the drain and every retry sent the recent pass's batches from the start.
3. Affiliation cycle: every live character in id order, 1,000 per request,
   one pass per `EVEDW_AFFILIATION_CYCLE` (weekly), about 18,000 requests
   swept as fast as the budget allows, then idle until the next cycle.
   After the live characters, the same cycle checks every character stored
   in Doomheim (deleted, corporation 1000001), about 2,500 more requests
   (decided 2026-10-16): a biomassed character can be restored, and before,
   only a killmail brought it back into view. Characters deleted because ESI
   answered 404 keep their last corporation and are not asked for, since one
   unknown id fails a whole batch. The cycle state counts the Doomheim pass
   separately (`doomheim_checked`, `doomheim_changed`). Per
   character: Doomheim marks it deleted; a restored one (a corporation
   other than Doomheim for a character marked deleted) is marked live again
   and queued as a change, which fetches its history; a different corporation writes the
   new affiliation at once and queues a change; a different alliance or
   faction only writes; an unknown character or corporation is queued as a
   change. A `400` batch is retried in tenths until the invalid ids are
   isolated, about four errors per invalid id in a batch of 1,000 (halving
   cost about ten); an invalid known character is marked deleted, so it is
   never sent again. Measured 2026-10-07: invalid ids cluster among the
   newest character ids (above 2.1 billion).
4. Active: entities on killmails of the last `EVEDW_ESI_RECENT_DAYS` days
   whose details are older than `EVEDW_ESI_REFRESH_INTERVAL` (30 days).
5. Crawl feed: when fewer than a day of crawl entries is due, more are
   queued. First every character and corporation that appears on any
   killmail and has no queue entry, then every other live character and
   corporation by id, highest first.
6. Drain the queue. Priorities are classes: -1 focus, 0 change, 1 active,
   3 crawl, 4 deferred; 2 is a settled entry, idle until something queues
   it again. A crawl entry whose entity is marked deleted, or is not stored
   at all (about 64,500 characters seen only on killmails), moves to
   deferred without a request and is requested once the rest of the crawl
   is done (decided 2026-10-09): on 2026-10-09 the crawl met runs of such
   characters that mostly answered 404, one slice hit the 100-error stop
   after 1,658 requests and the pace sat at 1 to 2 s, about 30 requests a
   minute instead of 270. Nothing is skipped; they just stop holding up
   the live ones. A deferred entry fetches history only for a stored
   entity and details and history for one that is not stored. A live
   character among the unknown ones is found earlier by M10's discovery,
   which queues it as a change.
   Within a class kinds take turns, so corporations never wait behind
   characters. A focus, change or active entry fetches details and history
   (an alliance only details); a crawl entry fetches history only, one
   request. Success sets
   `last_refreshed_at`, priority 2 and a next-due time ten years out. A
   404/410 marks the stored row deleted with `source = 'esi'`; other 4xx
   park the entry for a year with the status recorded. Either answer is
   definitive and sets `last_refreshed_at`; until 2026-10-09 it did not, so
   step 4 saw every deleted entity on a recent killmail as never refreshed
   and asked again every slice, 25 to 46 404s a slice; transient failures
   back off by hours, doubling per failure up to a day. A 403 or 420 raises
   out of the job, which records the run as failed; nothing else talks to
   ESI until `evedw esi resume`.

Operator focus (`evedw entities add <kind> <id-or-name>... [--members]`, job
`entities:add`, decided 2026-10-08, names and same-run refresh 2026-10-13)
steers the importer without changing what it stores: it queues the named
entities as `focus`, ahead of every other class, and then refreshes them in
the same run with a drain whose budget is exactly their requests, so focus
entries are served and the drain stops. Names resolve through ESI's
`POST /universe/ids`, exact matches only; a name that matches nothing is
logged and left out. With `--members` a corporation brings its known
characters, and an alliance brings the corporations ESI lists for it now
(one request) plus those stored with it, and their known characters; both
also bring every character eve-kill lists as a member, so members the
warehouse never saw are fetched too. A settled entry is pulled forward, since
a push keeps the lower priority. The job is generic: it takes kinds, ids and
names, never a report's notion of what it needs, and queries for a report
live with the report (section 1).

Discovery (`entities:discover`, decided 2026-10-13, M10) finds characters
that never appear on a killmail or in a backfill. Each run first walks
eve-kill's character list past the highest id seen (at first our own highest
character id), so characters created since the last run are found without a
command; then it continues the one-time full walk of the list, about 21,000
pages, at most `EVEDW_DISCOVER_FULL_PAGES` (600, about 10 minutes) a run, from
the cursor the last run saved, until it has reached the end once. On every
page the characters we do not store, and the corporations and alliances they
name that we do not store, go on the queue as `change`, and the refresh
slices fetch them from ESI. Progress is saved after every page, so a stopped
run resumes where it was. While the walk seeds an empty store, the walk past
the highest id waits for it and the highest id it listed is kept apart
(`seeded_up_to`) until the walk ends (decided 2026-11-29: saved as the
starting point at once, the next run read the rest of the list past it in
one unbounded run). A cursor that does not advance ends that walk for the
run with a warning, and an unfinished full walk is not marked complete. It
runs every `EVEDW_DISCOVER_INTERVAL` (hourly) in
the archive lane, since it sends no ESI request; a run with nothing new costs
one request. With no character stored there is no "past", so the new walk
waits for the full walk to provide the highest id.

Measured at M10 acceptance (2026-10-14 12:10 to 2026-10-15 23:13 UTC, 31
runs, none failed): 18,200 eve-kill requests, no 403 or 429, one retried
transport error. The walk past the highest id found 2,336 new characters,
about 73 an hour. The full walk read 18,168 pages listing 18,170,199
characters (eve-kill's own count, an estimate, said 21,066,733) and found
220,634 we did not store: 227 up to id 2,116,132,034, 62,416 and 156,610 in
its last two slices, which covered the ids created since the 2026-05-10
backfill snapshot by characters that never appeared on a killmail. With the
corporations they named, 226,807 entities went on the change queue, about
450,000 ESI requests for the refresh slices. Manual adds, measured the same
day: a character by name, stored with its history, in one run of three ESI
requests; corporation 98745427 with `--members` in one run of 26 ESI
requests and one eve-kill request, storing two members only eve-kill listed;
both also with the service stopped. A manual add waits for a refresh slice
already running in the ESI lane, 16 minutes in that test.

The daily budget (`EVEDW_ESI_DAILY_BUDGET`, default 800,000) bounds all of
it. Steps 1 to 4 need a few thousand requests a day plus the change rate;
the crawl gets the rest. At the calm pace (section 11) the pace, not the
budget, is the limit. Measured 2026-10-07 and 08 with one request in
flight: at 0.2 s spacing affiliation batches went out at about 120 a minute
(ESI takes about 0.3 s to answer one) and the drain's detail and history
GETs at about 220 a minute; at 0.1 s at 325 a minute, and at 0.05 s at
377 a minute, about 540,000 a day. Each GET cycle is now mostly ESI's
response time (about 0.1 s), so a lower floor gains little: even none would
give at most about 550 a minute. At 540,000 a day character history (16.5M
characters, one request each) completes in about a month. The budget was
80,000 (about eight months) until the adaptive pace replaced the fixed
one-second spacing on 2026-10-07, then
300,000, which the drain slightly exceeded; it was raised to 800,000 with
the 0.05 s floor on 2026-10-08 after a clean first cycle (0 errors, 0
slowdowns), so it stays a safety cap above what the pace can send. The
floor is 0.1 s again since 2026-10-27 (section 11), about 470,000 a day, so
character history takes about five weeks.
`evedw entities status` shows the sweep state and the queue per class.

First live run (M6 acceptance, 2026-10-07 and 08):

- Alliance sweep 15:20 to 16:30 UTC: 3,643 live alliances listed, 14,824
  stored alliances marked closed, 1,703 corporations moved to a new
  alliance and queued as changes.
- Affiliation cycle 16:31 to 22:35 UTC, unattended: 17,969,441 characters
  checked, 171,366 changed corporation (about 1%), concentrated among the
  newest ids (the last 5M checked produced 42,000 of them).
- Crawl feed, first pass, about 4.5 minutes of DuckDB work and no ESI
  requests: 3,645,815 of 3,804,176 killmail characters and 525,629 of
  550,554 killmail corporations had no queue entry and were queued.
- Spot checks with the service stopped: 3 sweep-moved corporations and 3
  changed characters matched live ESI; of the entities refreshed since,
  3,005 of 3,005 corporations and 2,993 of 3,009 characters agree with
  their newest history record. The 16 that do not are most likely ESI's
  corporation history lagging affiliation, and settle on the next
  refresh. About 1,300 characters whose stored corporation already
  differed from their stored history only had an alliance or faction
  change, so they were written but not queued; the crawl brings their
  history. Newest record means newest `start_date`, then `record_id`:
  294,430 characters have two records with the same `start_date`.
- Storage per row in DuckDB: characters 35.7 B, character_employment
  25.2 B, corporations 39.9 B, refresh queue 4.4 B. A full crawl at 3 to 9
  employment records per character adds about 1.3 to 3.8 GB to
  `warehouse.duckdb` (2.4 GB now) and 0.6 to 1.8 GB to the Parquet export.
- Request mix of the first full UTC day at the final settings (2026-10-08,
  0.05 s floor, 76 slices, about 380,000 requests): the drain about 99%
  (189,901 entities refreshed in full, two requests each, among them 5,404
  focused with `entities add`), the daily alliance sweep about 3,650 (one
  per live alliance; it found 1,126 changes with the recent affiliation
  pass and closed one alliance), the recent affiliation pass about 50
  (50,619 characters). ESI error responses: 66 `404` for deleted entities,
  87 `5xx` attempts (61 of them in the 11:00 downtime, before the downtime
  pause existed; the rest single 504s, retried), no 420 or 429. EVE Ref
  answered 38 `429`s across eight syncs, all retried (M7's subject).
- The change queue (about 171,000 from the cycle) was empty at about 21:20
  on 2026-10-08 and the active queue at about 02:49 on 2026-10-09. The
  crawl's first slices refreshed about 4,200 to 5,000 entities per 5,000
  requests, about 270 a minute, one request each; 404s for characters ESI
  no longer has ran at 0.4 to 0.9% and each slice tripped one precautionary
  slowdown at 89 errors left.

Export job (`evedw entities export`): `COPY` each table to
`lake/entities/<table>.parquet.tmp`, fsync, replace. `evedw views` adds a
view per exported file.

### 7.4 Market orders

Decided 2026-11-04. One table `market_orders` partitioned by `date`, the
UTC day of the snapshot. A day partition holds the day's first imported
snapshot in full (`change = 'book'`) and, for every later snapshot of the
day, only what changed since the one before it: `new` (order not in the
previous snapshot), `gone` (no longer listed; the row carries its last
values) and `changed` (any column other than `http_last_modified`
differs). Every snapshot of the day can be rebuilt from the partition: the
book at time *t* is, per `order_id`, the last row with `snapshot_time <= t`,
dropped when that row is `gone`. A `http_last_modified` that moved while
nothing else did is not kept.

Columns: `date, snapshot_time, change, order_id, type_id, region_id,
constellation_id, system_id, station_id, location_id, is_buy_order, price,
volume_remain, volume_total, min_volume, duration, issued, range,
http_last_modified`. `snapshot_time` comes from the file name.
`universe_id` (up to at least 2023-05) follows from the region and is
dropped; until 2026-11-06 anything but `eve` was rejected, which failed
the 2023-05 books with Thera orders. An order listed
twice in one snapshot keeps the row with the latest `http_last_modified`,
and the importer logs how many it dropped.

Coverage (decided 2026-11-04): every snapshot from
`EVEDW_MARKET_ORDERS_FULL_FROM` (2026-11-04) on; before that one book a day,
the earliest snapshot listed for the day, back to 2021-06-19. The other
snapshots of those days are registered and marked `skipped`.

A file with no orders (empty, or a header only) is a failed scrape, not an
empty market (decided 2026-11-05): it is marked `skipped` with the reason
"empty upstream", its revision `failed`, and never becomes a book. On a
book-only day the next listed snapshot becomes the book; in a full day the
following snapshot is diffed against the one before the empty file. An
upstream rewrite of the file makes it a candidate again.

Sync (`sync:market_orders`, hourly) reads the three listing levels:

- Every year's index on every sync (six requests in 2026).
- Day indexes: every day not listed yet, newest first, at most
  `EVEDW_MARKET_ORDERS_SYNC_MAX` (200) a run; today and yesterday always;
  and the `EVEDW_MARKET_ORDERS_RECHECK` (10) days listed longest ago, so
  every past day is re-read in rotation (about eight days a pass at hourly
  syncs). `--sweep` lists every day. Listing times are kept in registry
  state `market_orders:listed`.
- Day indexes are conditional GETs like every listing; files get no HEAD,
  because a snapshot is never rewritten. The download still checks the
  served etag and size against the day's index.
- Objects of a listed day missing from its index go to `gone`; the lake
  keeps their rows.

Import takes pending snapshots day by day, newest day first and oldest
snapshot first within a day, at most `EVEDW_MARKET_ORDERS_SYNC_MAX` a run.
Each snapshot is merged into its day: the book before it and the book
after it are rebuilt from the partition, the rows of its own time and of
the next snapshot's time are recomputed, and the day is written to
`data.parquet.tmp` and promoted with `os.replace`. A snapshot that arrives
late, or one rewritten upstream, therefore slots in anywhere in the day.
The partition's `evedw.snapshots` metadata lists each snapshot's object
key and revision. `observed_count` is the number of orders in the
snapshot. A snapshot whose book equals the one before it has no rows of
its own; the metadata is what records it, so a snapshot slotted in before
it recomputes its rows against it, and verify counts it with the book of
the snapshot before it.

A parser change needs the snapshots again, because no raw file is kept:
raising `parser_version` re-downloads every imported snapshot. Prefer a
lake-to-lake migration.

Size: about 22 MB a day for a book-only day, about 32 MB for a full day
(book plus 47 change sets); the 2021-06-19 to 2026-11-03 backfill is about
1,965 downloads, roughly 37 GB transferred and 43 GB of Parquet.

## 8. Jobs and scheduling

| job | default interval | what it does |
| --- | --- | --- |
| `sync:killmails` | daily (every 6 h until 2026-10-30) | discover, fetch, import changed objects, newest first |
| `sync:market_history` | every 6 h | same |
| `sync:market_orders` | hourly (`EVEDW_SYNC_INTERVAL_MARKET_ORDERS`) | year and day listings, snapshots merged into their day, at most `EVEDW_MARKET_ORDERS_SYNC_MAX` a run (section 7.4) |
| `sync:*` with sweep (not `killmails` since 2026-10-30, `EVEDW_SWEEP_KILLMAILS`) | a slice hourly (`EVEDW_SWEEP_CONTINUE`) during a pass, a pass weekly (`EVEDW_SWEEP_INTERVAL`) | same, and up to `EVEDW_SWEEP_SLICE` of header checks of old files, oldest first |
| `entities:refresh` | continuous, paced by ESI policy | sweeps, change queue, active refresh, history crawl (section 7.3) |
| `entities:seed` all | daily (`EVEDW_SEED_INTERVAL`) | import any listed backfill archive not yet seeded |
| `entities:export` | daily | write entity Parquet snapshots |
| `entities:discover` | hourly (`EVEDW_DISCOVER_INTERVAL`) | eve-kill's character list past the highest id seen, then a slice of the full walk (section 7.3) |
| `verify` | weekly | read-only consistency report |
| live feed follower | continuous, not a job | follows zKillboard's live feed, flushes every 30 s (section 7.1) |

The scheduler is a small asyncio loop owned by the service: each entry has a
job name, parameters, an interval and a next-due time. Every run, scheduled
or triggered, goes through the service's job worker, which has two lanes
(decided 2026-10-11), each executing one run at a time in a thread: the
`esi` lane runs every job that sends ESI requests (`entities:refresh`,
`entities:add`) and the `archive` lane everything else (syncs,
`killmails:merge`, `entities:seed`, `entities:export`, `verify`). A long
archive job, such as a zKillboard history slice or a weekly sweep, no longer
holds up the entity refresh, and ESI still sees one job and one request at a
time. The scheduler starts each due entry on its own and never starts an
entry again while its run is in progress. Within a lane, a scheduled refresh
slice yields to any other queued run. An entry's next due
time is computed when its run finishes, so the cadence is measured from the
end of the previous run and a slow run never queues itself twice. A failed
run reschedules at the normal interval with the error in the run log. At
startup the next-due times are seeded from the run log: the last run of the
same job with the same parameters counts whatever its trigger, however far
back it lies (until 2026-11-29 only the last 50 runs of a job were read, so
the weekly zKillboard sweep fell behind the hourly syncs of the same job
after two days and every restart ran it again), so a manual
sync pushes the next scheduled one back a full interval, and a restart does
not reset a weekly job. A cancelled run does not count: it stopped before
finishing, so after a restart its job is due again. An entry with no recorded run is due immediately,
except the sweeps and `verify`, which wait one interval from when the
scheduler first saw them without a run; that time is kept in registry
state (`scheduler:first_seen:<label>`), so a restart does not push it back
(decided 2026-10-20: the interval used to count from startup, and with
restarts more often than weekly no sweep had run since at least
2026-10-01). No third-party scheduler.

`entities:refresh` is "continuous" as slices: every `EVEDW_REFRESH_INTERVAL`
(1 min) a refresh run may send at most `EVEDW_REFRESH_SLICE` (5,000) requests,
about 20 to 30 minutes at the calm pace, then yields so a sync is never
blocked for hours by a long drain. A queued scheduled slice also lets any
other queued run start before it, so a triggered backfill does not wait
behind refresh work; a manually triggered refresh keeps its place. It is not scheduled at all while
`EVEDW_ESI_CONTACT` is unset, because ESI asks for contact details in the
User-Agent; the service logs a warning instead. `entities:export` runs every
`EVEDW_EXPORT_INTERVAL` (daily) and `verify` every `EVEDW_VERIFY_INTERVAL`
(weekly) as a job: issues are logged and the run is recorded as failed with
their count and kinds, so drift shows up in the run log.

The live feed follower is a thread the service starts beside the scheduler
when `EVEDW_ZKILLBOARD_LIVE` is on (default), and stops first on shutdown,
after a last flush. It sends zKillboard requests through the same
process-wide gate as the history syncs (section 11a) and writes the lake
outside the job worker, under the service's writer lock.

The scheduled syncs carry no date range, so the first service run on a data
dir that was only partially synced from the CLI performs the full backfill,
newest first.

Unattended, the service runs as a systemd user unit (decided 2026-10-08):
`Restart=on-failure`, `SIGTERM` to stop with a 120 s grace, stdout to the
journal, which does the rotation. No log file is written. A restart is how
code and `.env` changes take effect; the cancelled run resumes from its
saved state. `docs/operations.md` has the unit and the restart rules.

The writer lock is an `fcntl.flock` on `data/writer.lock`. The service holds
it for its lifetime and writes `service <url>` into the file next to its pid.
A CLI command reads the holder: when it names a service, the command sends
an HTTP trigger and follows the run; otherwise it takes the lock and runs the
job in-process. `evedw status` and `evedw entities status` read through the
service for the same reason, because DuckDB does not let a second process
open `warehouse.duckdb` while the service has it open.

`evedw speed [--seconds N] [--watch]` (added 2026-10-08) reads the ESI
counters in `policy.json` and the refresh state the same way, twice, `N`
seconds apart (default 60), and prints requests per minute with a daily
projection, when the budget would run out, affiliation cycle progress with
an upper bound on the time left, and queue growth per class. It sends no ESI
requests; `--watch` repeats until Ctrl-C.

On shutdown the service sets a cancel flag that jobs check between objects
(sync), before every HEAD of a header refresh, between entities (refresh) and
between merged days, waits for the current run to notice it, records it
`cancelled`, and marks queued runs cancelled without starting them. A run a
killed process left `queued` or `running` is recorded `cancelled` when the
service next starts, since the writer lock proves nothing else runs it
(2026-10-11: a sweep-length HEAD phase that did not check the flag outlived
systemd's 120 s stop grace and was killed).

Every job accepts a date range and a `--force` flag that treats objects in
range as `changed`. That is the manual backfill path. `sync --offline` sends
no requests: it skips discovery and works only on objects whose current
etag has a retained raw file, so `sync --offline --force` rebuilds the lake
from `raw/` (section 4). It needs the registry; `raw/` alone does not record
etags or expected counts.

## 9. Service API

Bound to `127.0.0.1:8470` by default. No authentication, local only.

| method and path | purpose |
| --- | --- |
| `GET /datasets` | names, parser versions, object counts by status, newest and oldest logical date, plus row counts of the entity tables |
| `GET /datasets/{name}/objects?changed_since=<ts>` | objects whose current revision was imported after a timestamp (timezone required). The incremental pull primitive for consumers. Without the parameter: every object, oldest first. |
| `GET /datasets/{name}/objects/{key}` | the object and its full revision chain |
| `GET /jobs` | job names |
| `POST /jobs/{name}` with the parameters as a JSON object | queues the job and returns `202` with the run id. Unknown job `404`, bad parameter `422`. Parameters per job: sync `{from, to, force, sweep, offline}`, `entities:seed` `{snapshot, force}`, `entities:refresh` `{budget, populate}`, `entities:add` `{kind, ids, names, members}`, `entities:discover` `{full_pages}`, `verify` `{dataset, from, to, hash, offline}`. |
| `GET /runs?limit=&job=` and `GET /runs/{id}` | run log |
| `GET /lake?table=` | partition manifest: table, partition, path, row count, revision, source sha256, parser version, written_at |
| `GET /query` | the named queries and their parameters |
| `GET /query/{named}?params` | runs a named read query from `store/.../queries/`, returns an Arrow IPC stream when `Accept: application/vnd.apache.arrow.stream` (row count in `X-Row-Count`), else JSON `{name, row_count, columns, rows}` with rows as objects |
| `GET /health` | lock held, free space, the current and queued runs, the schedule with next-due times, last run per job, the live follower |
| `GET /live` | the live follower: state, next sequence, pointer, last object and lag, objects today, last flush, skipped sequences, last error (`evedw live status`) |

Named queries are deliberately few: by-date-range reads of each table and
entity lookups by ID. Analytical queries belong in consumers reading Parquet.
A query file declares its parameters in leading comment lines
(`-- param date_from: date required`); kinds are `date`, `int`, `ids` (a
comma-separated list) and `str`. Entity queries read the live tables, so
they are fresher than the daily Parquet export. The whole result is built in
memory before it is streamed; a consumer that wants a year of killmails
should read the lake directly (see `docs/consumers.md`).

## 10. Store boundary and swapping

`store/base.py` Protocols:

- `Registry`: `upsert_objects`, `mark`, `objects(status, dataset)`,
  `add_revision`, `promote(object, revision)`, `start_run`, `finish_run`,
  `runs`, `refresh_push`, `refresh_pop`, `refresh_update`,
  `refresh_filter`, `refresh_counts`, `state_get`, `state_put`.
- `Lake`: `write_partition(table, partition, arrow_table, metadata)`,
  `partitions(table)`, `read(table, date_from, date_to)`, `view_sql()`.
- `EntityStore`: `upsert(table, arrow_table)` with the newer-observation
  rule of section 7.3, `lookup(table, ids)`, `ids(table, ...)` for
  cursors over live entities, `count(table)`, `export_parquet(dir)`.
- `ResponseCache`: `get(key)`, `put(entry)`, `delete(key)`; the body and
  validator store of the ESI client and of EVE Ref listings (section 6),
  keyed apart. In DuckDB it is the `esi_cache` table.
- `Queries`: `names()`, `describe(name)`, `run(name, params) -> pyarrow.Table`
  with `params` as the raw strings of a query string, converted by the
  declared kinds.

The DuckDB backend is the first implementation. Facts live in Parquet
regardless of backend, so a second backend (ClickHouse, Postgres with ADBC)
only has to implement registry, entities, response cache and named queries,
and can leave `Lake` as the shared Parquet implementation or replace it. The
boundary is exercised by a contract test suite that any backend must pass
(`tests/store/test_*_contract.py`).

What is not abstracted: the SQL inside named queries and inside the killmail
normaliser. These are per-backend files by design.

## 11. ESI policy

Binding for every ESI request made by this project, including ad hoc scripts.

- One request in flight, five attempts for transient failures (transport
  errors, 408, 429, 5xx) with exponential backoff and jitter. Every request
  goes through `EsiClient._request`. A process-wide lock is held while a
  request is out, so one request in flight holds across every client in the
  process; all ESI jobs also share the worker's `esi` lane (section 8).
- The pace adapts (decided 2026-10-07). CCP publishes no request-rate cap
  for the routes we use (none sends `X-RateLimit-Group`); what gets an
  application banned is ignoring the error limit or getting around the cache
  (developers.eveonline.com, checked 2026-10-07). So the next request waits
  `EVEDW_ESI_SPACING` (0.1 s; 0.2 s until 2026-10-08, then briefly 0.1 s,
  0.05 s from 2026-10-08 to 2026-10-27) after the previous response when
  calm, which with one request in flight is at most 10 a second, in practice
  about 5 for small GETs because ESI's response time (about 0.1 s, measured
  2026-10-08 with the service at 10% CPU) adds to the gap. The floor went
  back to 0.1 s on 2026-10-27 (decided 2026-10-27): at 0.05 s the refresh
  drew a lone 429 on `/characters/{id}/corporationhistory` every one to
  five hours from 2026-10-25 (error limit untouched, 99 left), and on
  2026-10-27 13:09 UTC a run of 504s and a 520 on the same route; 0.1 s
  costs about 14% of the throughput (325 instead of 377 GETs a minute) for
  twice the gap. CCP's
  pages (rate limiting and best practices, checked 2026-10-08) set no
  request-rate cap for routes without a bucket and ask only that the shared
  API is not abused and that clients do not operate at a limit; a steady
  single stream fits that, back-to-back requests at about 14 a second
  around the clock would push it, so the floor stays above zero. They also
  warn of an undocumented limiter that can answer 429 without headers,
  which the pace treats as a warning sign like any other 429. A warning sign doubles
  the spacing, at most once a minute, up to 2 s: a 429, 420 or 5xx, a
  transport error, fewer than 90 of the 100 legacy errors left in the
  window, or a rate-limit bucket below half. After 5 quiet minutes the
  spacing halves back towards the floor; after a 420 or 429, only once 30
  minutes have passed since it (decided 2026-10-14): on 2026-10-13 and 14 the
  pace went back to the floor five minutes after each 429 on
  `/characters/{id}/corporationhistory`, a route without a rate-limit group,
  and drew the next one within one to two hours, always just past a
  ten-minute mark. Every change is logged (`ESI pace
  slowed to ...` at warning level), counted in `slowdowns` and shown by
  `evedw esi status`; spacing and timers live in `policy.json`, so a
  restart keeps a slowed pace. A fresh policy starts at 1 s and ramps
  down.
- EVE's daily downtime at 11:00 UTC pauses ESI work (decided 2026-10-08).
  Without it, the 2026-10-08 downtime cost about 60 failing requests in 7
  minutes, put 11 entities back by an hour and slowed the pace to 2 s, so
  throughput took another 30 minutes to recover. Downtime sometimes begins a
  minute or two early, so the pause starts at whichever comes first: 10:58
  UTC, or the first 5xx or transport error from 10:45 on. Inside that window
  (10:45 to 11:30) a server error is expected: it is not retried, does not
  slow the pace and raises `EsiDowntimeError`: the request counts as not
  done rather than failed. The refresh slice ends early and leaves the entity or
  batch in hand due, so what met the downtime is retried as soon as ESI is
  back. While paused, every request raises without being sent except
  `GET /status`, checked once a minute (the first a minute after the pause
  begins; one attempt, `store=False`). The pause ends when `/status`
  answers, is not in VIP mode, and shows a `start_time` after 10:45 today,
  that is, the server has restarted since the window opened; this also
  covers a downtime that starts late. From 11:30 a healthy `/status` is
  enough, so a day without a restart cannot pause the warehouse for good;
  a downtime that overruns stays paused until `/status` answers. The pause
  state lives in `policy.json` and `evedw esi status` shows it. Outside the
  window, server errors are handled as before: retries, slowdowns,
  transient backoff.
- Send `User-Agent` with project name, version and `EVEDW_ESI_CONTACT`.
  Send `X-Compatibility-Date`, pinned in `config.py` (2026-08-18, verified
  2026-10-05 against `/meta/openapi.json?compatibility_date=`). Check the
  live specification before adding an endpoint or moving the date.
- Honour `Cache-Control`, `Expires`, `Age`, `Date`, `ETag` and
  `Last-Modified`. Bodies and validators live in the store's
  `ResponseCache`, keyed by base URL, method, route and body. A fresh entry
  is served without a request; an expired one is revalidated with
  `If-None-Match` or `If-Modified-Since`, and a 304 keeps the cached body and
  takes the new expiry. `no-store` responses are never kept. Requests the
  warehouse does not repeat within their cache lifetime are sent with
  `store=False` and keep nothing: affiliation batches, and entity details
  and history fetched by the refresh, whose queue entry is then not due
  again for at least a day. Otherwise the crawl alone would add millions
  of cache rows.
- Read both the per-bucket `X-RateLimit-Group/Limit/Remaining` headers and
  the legacy `X-ESI-Error-Limit-Remain/Reset` headers. Reserve bucket units
  before sending, pause a full window when a bucket is near exhaustion,
  pause a minute on a malformed or negative legacy header, an hour on an
  unparseable limit. Honour `Retry-After` as seconds or a date; a 429
  without it holds a minute. A retried 429 logs the rate-limit headers it
  carried (or `no rate-limit headers`) and the pause actually taken, the
  longest of the backoff and what the headers asked (decided 2026-10-20;
  before, the log showed only the backoff). Checked 2026-10-20 against the
  spec for compatibility date 2026-08-18, the newest: of our routes only
  `/status` has an `x-rate-limit` group (600 tokens per 15 minutes), and in
  4.3 million requests no other group was ever sent, so the occasional 429
  on `/characters/{id}/corporationhistory` (three on 2026-10-19) comes from
  the deeper limiter in EVE's server code. The whole
  state is written to `data/esi/policy.json` after every change, so a
  restart does not reset a cooldown.
- A 420 or a 403 sets `stopped` with the reason; every later request raises
  until an operator runs `evedw esi resume`. Other 4xx are permanent for
  that request: raised to the caller, recorded on the entity, not retried.
- A daily request budget (`EVEDW_ESI_DAILY_BUDGET`, default 800,000; 80,000
  until the adaptive pace on 2026-10-07, then 300,000, and 800,000 with the
  0.05 s floor on 2026-10-08) counts requests sent,
  including revalidations and retries, not cache hits; it is kept in the
  policy file and resets by UTC day.
- `POST /universe/names` and `POST /characters/affiliation` batch at most
  1,000 distinct positive IDs. The client raises a rejected batch to the
  caller. The affiliation sweep alone retries a `400` batch in tenths to
  isolate invalid ids; every split request counts against the budget and
  the error limit.
- ESI's error limit is 100 non-2xx/3xx responses a minute on routes
  without bucket limits; past it every route answers 420, and CCP warns
  that ignoring it can get an application banned (checked 2026-10-07).
  At 20 requests a second the limit could be reached in 5 seconds of
  errors, so three guards stack: the pace slows from the tenth error in a
  window, every request pauses until the window resets when 20 or fewer
  remain, and a refresh slice counts
  its error responses, logs them with its batch splits, and ends early at
  100. It checks the cap only after saving progress, so a failing request
  is never sent again because a slice stopped halfway.
- Tests mock ESI (`tests/fake_esi.py`). Live calls happen only in explicitly
  marked manual tests or operator-run commands.

### 11a. zKillboard policy

Binding for every request to zKillboard by this project, including one-off
scripts, as section 11 is for ESI. It follows zKillboard's API documentation
(https://zkillboard.com/api/docs/, checked 2026-10-11), which is checked
again before the client changes:

- "Send a descriptive `User-Agent` with a maintainer or project URL": the
  project name and version, `EVEDW_ESI_CONTACT` and the repository URL.
- "Send `Accept-Encoding: gzip`": the client asks for gzip.
- One request in flight holds across the process: every zKillboard client
  the service builds, the live follower's included, shares one gate that
  admits one request at a time and spaces starts (decided 2026-10-12, M9).
- "Cache responses locally and space repeated requests out": one request in
  flight; requests start at least `EVEDW_ZKILLBOARD_SPACING` (0.2 s) apart
  and daily history files at least `EVEDW_ZKILLBOARD_DOWNLOAD_SPACING`
  (1 s) apart, so at most 5 requests a second, a third of R2Z2's "up to 15
  requests per second per IP". zKillboard names no spacing; these values
  are ours (5 s and 0.5 s until 2026-10-11, relaxed the same day: a
  compressed day file already takes a second or two to transfer).
- History files have a one-day cache: `totals.json` is a conditional GET, a
  day is downloaded again only when its count or its file's headers
  changed ("identify missing or changed daily files"), and each day's
  compact index is fetched with the day file it belongs to.
- The live feed (M9, checked again 2026-10-12): "Increment by one after
  each successful response", 100 ms after a success (and the gate's
  spacing), "After a 404, wait at least six seconds before trying again"
  (6 s); files are kept "at least 24 hours"; "A reprocessed killmail may
  appear again under a new sequence ID"; "The pointer updates every 51
  killmails". `sequence.json` is read at start and at most once a minute
  while the feed answers 404. A paused or stopped zKillboard leaves the
  follower waiting, checking the local policy file once a minute, with no
  request sent. At the gate's 5 requests a second the follower drains a
  backlog far faster than zKillboard's typical rate of about one killmail
  every few seconds.
- A 403 or 429 is not retried: every zKillboard request stops for an hour,
  logged at warning level and shown by `evedw zkillboard status`; the third
  in a UTC day stops zKillboard work until an operator runs `evedw
  zkillboard resume`. State lives in `data/zkillboard/policy.json`. The
  policy is checked, and a refusal recorded, inside the gate's turn, so a
  request waiting behind a refused one is not sent (until 2026-11-29 the
  check came before the turn). A sync stops its imports at the first
  refusal; the refused day and the remaining ones keep their status, since
  a pause of the source is no fault of a day.
- No polling of `/cache/bypass/healthcheck/`; no query strings on API paths.

### 11b. eve-kill policy

Binding for every request to eve-kill by this project, including one-off
scripts (decided 2026-10-13, M10). It follows the "Responsible use" section
of eve-kill's OpenAPI document (section 2.3, checked 2026-10-14), which is
checked again before the client changes; that section sets no rate limit,
so the pacing is ours, and gentle:

- "Every /api request must send an identifying User-Agent; use an
  application name and a way to contact its operator": the User-Agent of
  section 11a, the project name and version, its URL and
  `EVEDW_ESI_CONTACT`; `Accept-Encoding: gzip`.
- "Reuse responses according to their cache headers": responses are cached
  30 s, and no page is asked for twice within that; the only repeated
  request is the hourly one past the highest id.
- One request in flight across the process: every eve-kill client the
  service builds shares one gate, and requests start at least
  `EVEDW_EVEKILL_SPACING` (1 s) apart, so the full walk takes about six hours
  spread over a day and a half of hourly slices.
- Pages of 1,000, the largest the API offers, so a walk sends as few requests
  as it can.
- A 429 waits for `Retry-After`, at least 30 s, doubling per attempt; 5xx and
  transport errors retry with backoff. A 403 is not retried: the job fails and
  logs a warning, and the next scheduled run is the only retry.
- Nothing eve-kill returns is stored; it only names what ESI is asked for.

## 12. Verification

`evedw verify [--dataset] [--from --to]`, also scheduled weekly:

- Every `source_object` with a current revision has a readable Parquet
  partition whose row count equals the revision's `observed_count`.
- Every current revision's raw file exists and its sha256 matches; not for
  `market_orders`, which keeps none (section 4).
- `market_orders`: every imported snapshot's time is in its day partition,
  and the book rebuilt at that time holds `observed_count` orders; a
  partition snapshot no registry row accounts for is an issue. A snapshot
  gone upstream still accounts for its rows and is listed as a note.
- `observed_count` versus `expected_count` from a fresh totals.json;
  mismatches listed with the gap. Unless offline, each mismatched file gets
  one HEAD (decided 2026-10-24): when upstream serves another etag than the
  imported revision's, totals.json is counting a newer file the next sync
  will import, and the gap is an `upstream_ahead` note, not an issue. An
  unchanged etag, or a failed HEAD, keeps it an `expected_count` issue. On
  2026-10-19 the weekly verify failed on 18 killmail days 1 to 8 short;
  each day's matching archive had been built 7 to 11 hours before verify
  ran, and its own count equalled what the next sync imported.
- Partitions on disk with no registry row, and the reverse. An object
  with a current revision accounts for its partition whatever its status:
  gone upstream, changed and awaiting re-import, or failed since, and its
  partition, row count and raw file are checked like an imported one's;
  only an imported object's count is compared with totals.json.
- Unknown JSON keys recorded by imports.
- Raw files the warehouse stores gzip-compressed (zKillboard's day files)
  are hashed decompressed, because their sha256 is of the file as served.
- Provisional objects (section 6) are checked like imported ones and listed
  as notes, with no count check against totals.json: their copy is older
  than the one totals.json counts.
- Killmails across sources (section 7.1): no `killmail_id` twice in the
  merged layer; per UTC day of `killmail_time`, the merged count at least
  each source's count of distinct killmails of that day; days a source
  lacks while the other has killmails, listed per source. The live feed
  counts in the "at least each source" check but never as lacking a day:
  it covers only the days since it started.

Output is a text table or JSON. It never writes.

## 13. Configuration

`pydantic-settings`, prefix `EVEDW_`, loaded from environment and `.env`.
Both are anchored to a home directory (decided 2026-10-08), so `evedw` works
from any directory once installed with `uv tool install --editable .`: the
home is `EVEDW_HOME` if set, else the source checkout the package runs from,
else the current directory. `.env` is read from the home, and a relative
`DATA_DIR` from it or the environment resolves against the home; `--data-dir`
resolves against the current directory, where it was typed.
Keys: `DATA_DIR`, `BIND`, `MIN_FREE_GB`, `ESI_CONTACT`, `ESI_DAILY_BUDGET`, `ESI_SPACING`,
`ESI_COMPATIBILITY_DATE`, `ESI_REFRESH_INTERVAL`, `ESI_RECENT_DAYS`,
`EVEREF_BASE_URL`, `EVEREF_SPACING`, `ESI_BASE_URL`, `SYNC_INTERVAL_KILLMAILS`,
`SYNC_INTERVAL_MARKET`, `SWEEP_INTERVAL`, `SWEEP_KILLMAILS`, `REFRESH_INTERVAL`, `REFRESH_SLICE`,
`SWEEP_SLICE`, `SWEEP_CONTINUE`, `EXPORT_INTERVAL`, `SEED_INTERVAL`, `ALLIANCE_SWEEP_INTERVAL`,
`AFFILIATION_CYCLE`, `VERIFY_INTERVAL`, `HEAD_DAYS`, `LOG_LEVEL`,
`ZKILLBOARD_BASE_URL`, `ZKILLBOARD_SPACING`, `ZKILLBOARD_DOWNLOAD_SPACING`,
`ZKILLBOARD_SYNC_MAX`, `SYNC_INTERVAL_ZKILLBOARD`, `ZKILLBOARD_LIVE`,
`LIVE_FLUSH_INTERVAL`, `EVEKILL_BASE_URL`, `EVEKILL_SPACING`, `DISCOVER_INTERVAL`,
`DISCOVER_FULL_PAGES`, `SYNC_INTERVAL_MARKET_ORDERS`, `MARKET_ORDERS_FULL_FROM`,
`MARKET_ORDERS_SYNC_MAX`, `MARKET_ORDERS_RECHECK`.
Intervals are seconds in the environment. Base URLs are overridable so tests
can point at a local fixture server. `HEAD_DAYS` defaults to 30 (section 6).

## 14. Tooling

- Python 3.13 or newer. `uv` for environments and locking, `ruff` for lint
  and format, `pyright` strict for types, `pytest` with `respx` for HTTP
  mocks.
- Runtime dependencies: `duckdb`, `pyarrow`, `httpx`, `pydantic`,
  `pydantic-settings`, `fastapi`, `uvicorn`, `typer`.
- Measured on this machine: duckdb 1.5.6 and pyarrow 25 install on Python
  3.14.
- Logging through the standard library with a key-value formatter. Every log
  line from a job carries `run_id`, `dataset` and `object_key` where known.
- Fixtures: one real day of each dataset, trimmed to about 50 killmails and
  a few hundred market rows, committed under `tests/fixtures/`.

## 15. Deferred decisions

- zKillboard metadata dataset. Add as `zkb` with its own object type when
  someone needs `fitted_value`, `solo` or `npc` flags.
- Second store backend. Not started until a consumer needs server-side SQL;
  the contract tests exist from M1 so it stays possible.
- Reference data (types, groups, systems) is not a warehouse dataset.
  Consumers load the SDE themselves; revisit if three consumers duplicate it.
