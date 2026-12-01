# job-ingestor

Source registry and crawler for [JobMatcher](https://github.com/Rauden0/job-matcher). It keeps a
list of job sources in a database, decides when each one is due, crawls it and publishes only new
or changed postings to RabbitMQ. The repeater forwards them from there to JobMatcher's HTTP API,
slowly enough that it never overwhelms JobMatcher.

```mermaid
flowchart LR
    API[api<br/>register · discover · enable] --> DB[(database<br/>source · posting_fingerprint · adapter_setting)]
    PL[planner] -->|lease due sources| DB
    PL -->|crawl.requested| MQ[(RabbitMQ)]
    MQ --> CR[crawler xN]
    CR -->|fetch| SRC[ATS APIs · job boards · feeds · JSON-LD]
    CR -->|fingerprints, schedule| DB
    CR -->|job.discovered · source.crawled| MQ
    MQ --> RP[repeater]
    RP -->|POST /ingest/postings · /ingest/listings| JM[JobMatcher API]
```

## Services

| Command | Role |
|---|---|
| `job-ingestor api` | REST API for the source registry (`:8001`, docs at `/docs`). |
| `job-ingestor planner` | Leases due sources (`FOR UPDATE SKIP LOCKED`) and publishes `crawl.requested`. |
| `job-ingestor crawler` | Consumes `crawl.requested`, fetches the source, publishes changed postings. Scale horizontally. |
| `job-ingestor repeater` | Forwards `job.discovered` and `source.crawled` to JobMatcher over HTTP, throttled. Run one. |
| `job-ingestor dlq list\|replay --queue crawl\|postings\|listings` | Shows or replays messages that kept failing. |
| `job-ingestor seed sources.yaml` | Registers sources from a YAML file; existing ones are skipped. |

## Sources

| Kind | Endpoint | Notes |
|---|---|---|
| `greenhouse` | `boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true` | |
| `lever` | `api.lever.co/v0/postings/{slug}?mode=json` | `location` lists `allLocations` (`; `), so `location_filter` matches any of them. |
| `ashby` | `api.ashbyhq.com/posting-api/job-board/{slug}` | `location` lists the primary and `secondaryLocations` (`; `), so `location_filter` matches any of them. |
| `workday` | `{host}/wday/cxs/{slug}/{site}/jobs` + detail | Needs `host`, `site`; paged, capped by `max_pages`. A posting's `location` lists all its locations (`; `), so `location_filter` matches any of them. |
| `smartrecruiters` | `api.smartrecruiters.com/v1/companies/{slug}/postings` + detail | Paged. |
| `workable` | `apply.workable.com/api/v1/widget/accounts/{slug}?details=true` | |
| `recruitee` | `{slug}.recruitee.com/api/offers/` | |
| `personio` | `{slug}.jobs.personio.de/xml` | XML feed. |
| `jobscz` | `www.jobs.cz/prace/{locality}/` + `/rpd/{id}/` | HTML, 1 request/s. Uses only paths its robots.txt allows (checked by hand, not at runtime). Complete only up to a page its pagination shows as the last, a single short page, or jobs.cz's "no offers" notice; a page without cards otherwise (a bot check) fails the crawl on page 1 and leaves the listing incomplete later. A detail page on jobs.cz without the description block is left out (listing incomplete); only an ad that redirects to the employer's own site keeps the card text, and that site is not requested. |
| `remotive` | `remotive.com/api/remote-jobs` | Optional `category`. Only the newest jobs, so never complete. |
| `remoteok` | `remoteok.com/api` | Their terms ask for a link back to Remote OK. The 100 newest jobs, so never complete. |
| `arbeitnow` | `www.arbeitnow.com/api/job-board-api` | Paged. |
| `rss` | any RSS 2.0 / Atom feed | Needs `feed_url`. A feed shows its newest items, so never complete. |
| `jsonld` | any page with `schema.org/JobPosting` JSON-LD | Needs `page_urls`. |
| `bamboohr` | `{slug}.bamboohr.com/careers/list` + `/careers/{id}/detail` | Undocumented public JSON. |
| `teamtailor` | `{slug}.teamtailor.com/jobs.rss` or `{host}/jobs.rss` | Paged RSS, 100 per page. |
| `breezy` | `{slug}.breezy.hr/json` + each posting page | Undocumented public JSON without descriptions; each one comes from its posting page's JobPosting JSON-LD (a page without it leaves the posting out, listing incomplete). |
| `pinpoint` | `{slug}.pinpointhq.com/postings.json` | The description is followed by the responsibilities, skills and benefits sections, each under its header. |
| `sitemap` | any sitemap (or sitemap index) of job pages with JSON-LD | Needs `sitemap_url`; `url_pattern` picks job pages, the robots.txt of every page host is respected as RFC 9309 reads it, with `*` and `$` wildcards and the longest matching rule winning (`infrastructure/robots.py`, not the stdlib parser, which differs between Python versions); an unreadable one fails the crawl, capped by `max_pages` (default 200), which keeps the pages with the newest `lastmod` (child sitemaps likewise). Used for StartupJobs. |

`POST /sources/discover {"url": "https://company.com/careers"}` fetches a careers page, detects
links to Greenhouse, Lever, Ashby, Workday, SmartRecruiters, Workable, Recruitee, Personio,
BambooHR, Teamtailor, Breezy or Pinpoint boards and registers every one it finds.

A posting's `location` is written the same way for every kind: the place, then ` (remote)` or
` (hybrid)` when the source says so (`Remote` or `Hybrid` alone without a place).

Every source can set `location_filter` (case-insensitive regex) and `crawl_interval_s`
(default 6 h, between 15 minutes and 30 days). Failures back off exponentially from 5 minutes
up to the interval; after a 429 the next crawl also waits out its `Retry-After`: at most 30
days when the source's own API, feed or sitemap host sent it, at most the interval when another
host did (a page elsewhere, a redirect target). `location_filter` and the sitemap's `url_pattern` must be
[RE2 syntax](https://github.com/google/re2/wiki/Syntax) (no backreferences or lookarounds,
checked when the source is registered); both are matched with RE2, in time linear in the
crawled text. Under RE2 `\b`, `\B`, `\w` and `\W` know only ASCII letters (`\bplzeň\b`
would never match "Plzeň"), so a `location_filter` that uses one is refused; write
`[\pL\pN_]` for a letter of any language.

`POST /sources/{id}/crawl` makes a source due now. While the planner's lease on it is out
(`leased_until` in the response) a crawl is already running, and the request answers `409
CrawlInProgress` instead of starting a second one.

Sources live in the `source` table; `sources.yaml` is only the initial seed. Every crawl records
`last_attempt_at`, `last_success_at`, `last_failure_at`, `last_error`, `consecutive_failures` and
`last_listed`, and the API derives a health state from them:

| Health | Meaning |
|---|---|
| `healthy` | last crawl succeeded and listed postings |
| `pending` | never crawled yet |
| `empty` | last crawl succeeded but listed nothing (often a wrong slug or filter) |
| `degraded` | one or two failures in a row |
| `failing` | three or more failures in a row |
| `stale` | no success for three crawl intervals |
| `disabled` | switched off |

`GET /sources?health=failing` lists the broken ones, `GET /sources/health` counts each state.

`GET /healthz` answers as long as the process runs; `GET /readyz` also checks the database and
answers `503` when it is unreachable. The compose files health-check the api on `/readyz`.

## Fetching

Every request the crawler and `POST /sources/discover` make goes through one HTTP client:

- Only `http` and `https`. The host is resolved first and the request refused when any of its
  addresses is not public (loopback, private, link-local such as `169.254.169.254`, CGNAT,
  multicast, reserved). Redirects are followed by hand, at most 5, and every hop is checked
  the same way, so a public URL cannot redirect into the internal network. Only the ports 80,
  443, 8080 and 8443 are allowed. `HTTP_ALLOW_PRIVATE_NETWORKS=true` turns the address and
  port checks off for local testing. The check
  runs again inside the HTTP client's network backend (`PinnedBackend`) at connect time: it
  resolves the name, refuses unless every address is public, and connects to one of the
  addresses it checked, so httpx never resolves the name a second time and a short-TTL record
  cannot swap in an internal address after the check (DNS rebinding). TLS still uses the
  hostname for SNI and certificate checks. Environment proxy variables are ignored by the
  crawler's client. Crawlers still run on a network of their own in deploy (see
  `deploy/README.md`).
- Bodies are read raw and inflated by the crawler itself, never more than
  `HTTP_MAX_RESPONSE_BYTES` (default 10 MiB) at a time; the fetch fails once more than that
  arrives, counted both on the wire and after decompression. Only a single `gzip` or
  `deflate` layer is decoded; stacked (`gzip, gzip`) or other encodings fail the fetch,
  whatever the server sends regardless of `Accept-Encoding`, and so does a compressed body
  that ends before its stream does. Cookies are neither stored nor sent. A request including redirects and body must finish within `HTTP_DEADLINE_S`
  (default 120 s).
- Sitemaps are limited by `HTTP_MAX_SITEMAP_BYTES` (default 50 MiB) instead, and one that is a
  gzip file (`.xml.gz`) is inflated under the same limit.
- Requests to one host are spaced by `HOST_MIN_INTERVAL_S` (default 0.5 s), or the per-host
  value in `HOST_INTERVALS_S`. A host listed there keeps its interval across all processes
  (every crawler replica), through its row in the database; any other host is spaced per
  process. When the database cannot be asked, each process spaces its own requests.
- Text is decoded as browsers decode HTML: a byte order mark, else the `Content-Type`
  charset, else `<meta charset>` in the first 1024 bytes, else UTF-8. Feeds and sitemaps
  (`fetch_xml`) are decoded by a byte order mark, else their XML declaration, which wins over
  a header charset that is often only the server's default.

## Adapter settings

Adapter configuration (endpoint URL templates, page sizes, default page limits) lives only in the
`adapter_setting` table. Code declares what each adapter needs (a `...Settings` dataclass: setting
names, types and the placeholders a template may use); migration `0004` seeds the values that used
to be hardcoded. The crawler loads a kind's settings from the database on every crawl, so a change
applies to the next crawl without a restart. When a required setting is missing or invalid, the
adapter is not built: the crawl fails with `InvalidAdapterSetting`, is logged as an error and the
source backs off like any other failure.

| Request | Effect |
|---|---|
| `GET /adapters` | settings, required settings and `usable`/`problem` for every kind |
| `GET /adapters/{kind}` | the same for one kind |
| `PATCH /adapters/{kind}` | `{"api_url": "https://{slug}.example/json"}` sets one or more values |

Counts must be positive integers; a URL template may only use the placeholders the adapter fills
in (`{slug}`, `{host}`, ...).

Every request that changes something (`POST /sources`, `/sources/discover`,
`/sources/{id}/enable|disable|crawl`, `PATCH /adapters/{kind}`) needs `ADMIN_API_KEY` in the
`X-API-Key` header; reads and health checks stay open. The API fails closed: it refuses to
start when the key is unset, empty, shorter than 32 characters or a placeholder such as
`change-me`, and without a key every changing request gets 401. Only
`ADMIN_AUTH_DISABLED=true` opens those endpoints without a key; the dev `.env.example` sets it,
the deploy one does not.

## Database

Table definitions: [`src/job_ingestor/infrastructure/db/tables.py`](src/job_ingestor/infrastructure/db/tables.py).
Schema changes: [`alembic/versions/`](alembic/versions). Each must leave the schema usable by the release before it, so a rollback works (see "Migrations and rollback" in [`deploy/README.md`](deploy/README.md)).

**`source`**: one row per registered job source, including its crawl schedule.

| Column | Meaning |
|---|---|
| `id` | primary key |
| `kind`, `slug` | adapter kind and company identifier, unique together (`greenhouse` / `jamf`) |
| `settings` | per-source options as JSON (`location_filter`, `host`, `max_pages`, ...) |
| `crawl_interval_s` | how often the source is crawled when healthy |
| `enabled` | disabled sources are never planned; a crawl request still queued for one is skipped |
| `next_crawl_at` | when the planner picks it up next; also moved forward as a lease while crawling |
| `leased_until` | end of the planner's lease while a crawl runs, cleared when the crawl records its result |
| `lease_token` | counts the planner's leases; a crawl request carries the one it was published for |
| `last_success_at`, `last_attempt_at`, `last_failure_at` | crawl timestamps |
| `consecutive_failures`, `last_error` | drive the back-off and the health status |
| `last_listed` | postings seen in the last successful crawl |
| `created_at` | registration time |

**`posting_fingerprint`**: what was already published, so a crawl sends only new or changed
postings. Read and written through `FingerprintStore`. A crawl writes the fingerprints just
before it publishes the postings and deletes them again when the publish fails. The repeater
deletes the fingerprint of a posting it dead-letters, from every source of that kind that
publishes under the posting's `source`, so the next crawl that lists the posting sends it again
instead of leaving it only in the dead-letter queue. Postings lost without a dead letter (a
broker recreated with its queues) are not sent again until they change.

| Column | Meaning |
|---|---|
| `source_id`, `external_id` | primary key: the posting's id within its source |
| `fingerprint` | SHA-256 of title, company, location, URL and description |
| `last_seen_at` | last time the posting was published (new or changed), not every crawl that lists it |

**`host_slot`**: one row per host of `HOST_INTERVALS_S` that was requested, so that every
process keeps that host's interval (see [Fetching](#fetching)).

| Column | Meaning |
|---|---|
| `host` | primary key: the hostname |
| `next_request_at` | when the next request to it may start, by the database's clock |

**`adapter_setting`**: adapter configuration (see [Adapter settings](#adapter-settings)).

| Column | Meaning |
|---|---|
| `kind`, `name` | primary key: adapter kind and setting name (`breezy` / `api_url`) |
| `value` | the setting as JSON: a URL template or a number |
| `updated_at` | last change |

## Messages

Published to the `jobs` topic exchange shared with JobMatcher:

- `job.discovered` — the same body as JobMatcher's `RawPosting`
  (`kind, company, source, external_id, url, title, location, description_html`), so the
  repeater forwards it unchanged to `POST /ingest/postings`. Sent only for postings whose
  fingerprint changed since the last crawl, or that JobMatcher never accepted (dead-lettered).
  `company` is the employer's name where the source gives one (Greenhouse, SmartRecruiters,
  Workable, Recruitee, Breezy and the aggregators), otherwise the source's slug.
- `source.crawled` — `{kind, source, scope, external_ids, complete}` after every successful
  crawl, forwarded to `POST /ingest/listings`. `source` is the shared `source_key` (all jobs.cz
  searches send `jobs.cz`), `scope` the slug of the source that crawled (`lekar-brno`).
  JobMatcher closes a posting only when no scope of its source lists it any more, and only from
  listings with `complete` true: listings cut by `max_pages`, by the fetch deadline or by
  partial page failures are marked incomplete, and so is every listing of `remotive`,
  `remoteok` and `rss`, which show only their newest jobs. Without `scope` JobMatcher takes it
  to be `source`. `external_ids` also holds the postings an adapter did not fetch again because
  the crawl already has them (`Listing.unchanged`). A complete listing that is empty closes
  nothing, and the crawl then keeps the source's fingerprints.

An adapter that fetches page after page or item after item (`collect_pages`, `collect_each`)
stops at the fetch deadline, and the crawl publishes what it collected as an incomplete
listing. Any other adapter still running a tenth of the lease later is cancelled and the crawl
fails. Adapters read the deadline and the ids the crawl already has fingerprints for from
`crawl_budget()` (`application/budget.py`); jobs.cz can use the ids to fetch detail pages only
for new ads.

Both also carry the envelope fields of JobMatcher's contract:

| Field | Value |
|---|---|
| `schema_version` | `1` |
| `event_id` | a new UUID per event, also the AMQP `message_id`; kept through retries and replays |
| `crawled_at` | UTC time the crawl started fetching the source, the same for every message of one crawl |

JobMatcher orders events by `crawled_at`: a stale retry of a posting does not overwrite a newer
one, and a listing only closes postings crawled before it. The schemas live in
[`contracts/`](contracts/) and `tests/unit/infrastructure/test_contracts.py` checks
produced messages against them.

Bodies over 1 KB are gzipped and sent with `content-encoding: gzip`; posting HTML shrinks about
five times. Consumers accept both plain and gzipped bodies, so JobMatcher must be updated
before the ingestor.

`crawl.requested` (`{source_id, lease_token, requested_at}`) goes through the `ingestor`
exchange to the quorum queue `ingestor.crawl.requested`. The crawler starts a request only while
its lease is still out: it renews the lease to a full `CRAWL_LEASE_S` from the start of the
crawl, atomically and only if `lease_token` still matches. A request whose lease the planner has
replaced (it waited out the lease in the queue or in a retry queue) or whose crawl has finished
is acked and skipped. Fetching stops 1/5 of the lease before `leased_until`, leaving the rest to
publish. A request without `lease_token`, from before it existed, counts as token 0, which
matches only a source the planner has not leased since the migration.

### Repeater

`job-ingestor repeater` consumes two quorum queues bound to the `jobs` exchange and sends each
event, gunzipped, as plain JSON to JobMatcher (`JOBMATCHER_URL`, with `X-Ingest-Token` when
`JOBMATCHER_INGEST_TOKEN` is set):

| Queue | Routing key | Request |
|---|---|---|
| `repeater.job.discovered` | `job.discovered` | `POST /ingest/postings` |
| `repeater.source.crawled` | `source.crawled` | `POST /ingest/listings` |

The crawler declares these queues too, so events published before the repeater first starts wait
in them. JobMatcher indexes postings with an LLM, so the repeater adds friction:

- **Concurrency**: at most `REPEATER_CONCURRENCY` requests at once across both queues (default
  1). Each queue is consumed on a channel of its own with that prefetch: quorum queues refuse a
  channel-wide (global) prefetch, so up to twice as many events can be delivered as sent at
  once. Requests time out after `REPEATER_TIMEOUT_S` (default 180 s).
- **Contract check**: a body that does not match JobMatcher's contract (`contracts/`:
  the fields, their types, a known `kind`, schema version 1, an http(s) `url`, no unknown
  fields) is dead-lettered without being sent, so nothing else published to `jobs` goes out
  with the ingest token.
- **Rate limit**: at most `REPEATER_RATE_PER_S` requests per second across both queues (default 2).
- **Circuit breaker**: any failed delivery other than 400, 413 and 422 (timeout, connection
  error, 404 for a wrong `JOBMATCHER_URL`, 408, 409, 429, 5xx, ...) opens it and pauses all
  forwarding. The pause starts at 5 s and doubles on every failure, of a probe or of a POST, up
  to 5 minutes; a longer `Retry-After` wins, up to those 5 minutes (JobMatcher sends one with
  every 503 from
  `/ingest/*`). After the pause the breaker is half-open and probes `GET /ingest/ready` with
  the ingest token, which JobMatcher answers `200` only while its database and embedder are up
  and the token is right; only a `200` closes it and forwarding resumes. The back-off starts
  over only once JobMatcher accepts an event, so an outage its probe does not see still backs
  off.
- **Refused token**: a `401` or `403`, from the probe or from a POST, stops forwarding: the
  breaker opens, logs an error, and stays open until `/ingest/ready` accepts the token. No
  event is retried or dead-lettered for it.
- **Holding**: an event whose failure is not its own (a refused token, or any failure before
  JobMatcher accepted an event again after the breaker opened) is held and sent again once the
  breaker closes, so waiting out an outage does not use up its retries. The hold starts when
  the event is delivered, so waiting for a free request slot or for the rate limit counts
  towards it. If it is held for
  `REPEATER_MAX_HOLD_S` (default 15 min, below RabbitMQ's 30 min consumer timeout), it is
  published again unchanged (same headers and `message_id`) to the back of its queue and the
  original acked, so it is picked up again. A nack with requeue would count towards the quorum
  queue's delivery limit (20) and send events held through a long outage to the dead-letter
  queue.

JobMatcher must serve `GET /ingest/ready` before this version of the repeater runs: without it
the probe gets a 404 and forwarding stays paused.

Every state change of the breaker and every non-2xx answer from JobMatcher (status and the start
of the response body) is logged: `docker compose logs -f repeater`.

| JobMatcher answers | Outcome |
|---|---|
| 2xx | acked |
| 400, 413, 422 | dead-lettered with `JobMatcher <status>: <body>`; a posting's fingerprint is forgotten |
| 401, 403 | breaker stays open, error logged, event held and handed back |
| other failure (see above), JobMatcher accepted the last event | breaker opens, event retried after 30 s / 5 min / 30 min, then dead-lettered (a posting's fingerprint forgotten) |
| other failure while the breaker is recovering | event held and sent again after the next probe, or handed back |
| body that cannot be gunzipped | dead-lettered |
| repeater crash | retried |

### Retries and dead letters

Every work queue `Q` (`ingestor.crawl.requested`, `repeater.job.discovered`,
`repeater.source.crawled`) has its own retry chain:

```
[Q] --fails--> <retry exchange> --Q.n--> [Q.retry.n] (TTL 30 s / 5 min / 30 min)
 ^                                               |
 └─── TTL expires, dead-lettered via the default exchange straight back to Q
after the third retry, or for a message that can never succeed --> [Q.dlq]
```

The retry exchange is `ingestor.retry` for crawl requests and `repeater.retry` for the repeater.
A retried message returns only to its own queue, never through the `jobs` topic exchange, so
other consumers of `jobs` do not see it twice. Each failure adds `x-attempt`, `x-error` and
`x-failed-at` headers.

- Crawl requests: our own database or RabbitMQ failing, or the crawler crashing, is retried. A
  source failing (down, rate limited, changed format) is not retried here: the crawl already
  records the failure and the planner schedules the source again with back-off. A malformed
  message goes straight to the dead-letter queue.
- Repeater events: see the outcome table above. A dead-lettered `job.discovered` is sent again
  by the next crawl of its source, so replaying it is only needed to deliver it sooner.

On `SIGTERM` the planner, crawler and repeater take no further work, wait up to
`SHUTDOWN_TIMEOUT_S` (30 s) for what they have begun, cancel the rest (its message goes back
to its queue) and close their connections. The compose files give them 45 s before `SIGKILL`.
They touch `/tmp/job-ingestor.heartbeat` while their broker channels are open, which the
deploy compose file reads as their health check.

```bash
job-ingestor dlq list                     # crawl requests: what failed, when and why; messages stay
job-ingestor dlq list --queue postings    # repeater.job.discovered.dlq
job-ingestor dlq replay --queue listings  # move them back to repeater.source.crawled, x-attempt 0
```

`--queue` is `crawl` (default), `postings` or `listings`. Replay publishes through the default
exchange straight to the original queue. In a deployed stack:
`docker compose run --rm repeater job-ingestor dlq list --queue postings` (the api has neither
the broker's network nor its URL).

## Layout

```
src/job_ingestor/
  domain/          Result, typed errors, Source, Posting, scheduling and detection rules
  application/     use cases, ports (Protocols), forwarding friction (breaker, rate limit)
  infrastructure/  http client, JobMatcher client, source adapters, db (tables, repositories), RabbitMQ, settings, DI container
  entrypoints/     FastAPI app, planner, crawler, repeater, dead letters, seed, cli
```

## Run

```bash
cp .env.example .env
docker compose up --build
docker compose exec api job-ingestor seed sources.yaml
```

RabbitMQ is shared with JobMatcher; `AMQP_URL` points at the one its compose file starts.
`.env.example` lists every setting; `LOG_FORMAT=json` writes one JSON object per log line.

Staging and production deploys run from GitHub Actions; see [deploy/README.md](deploy/README.md).

## Branches

| Branch | Role |
|---|---|
| `dev` | day-to-day work; feature branches merge here |
| `release/x.y` | cut from `dev` for staging; only fixes land here |
| `master` | production; a release branch merges here and is tagged `vx.y.z` |

Fixes made on a release branch are merged back into `dev`.

## Develop

```bash
pip install -e ".[dev]"
ruff check src tests && ruff format --check src tests
mypy src tests
pytest -q                     # unit tests only (the default), a few seconds
pytest -q --cov               # unit tests with a coverage report
```

The image and CI install only what the lock files pin (`pip install --require-hashes --no-deps`),
so a dependency added or changed in `pyproject.toml` reaches neither until the locks name it.
Run `deploy/lock.sh` (it needs [uv](https://docs.astral.sh/uv/)) and commit
`requirements.lock` and `requirements-dev.lock` together with the change.
`UPGRADE=1 deploy/lock.sh` moves every pin to a newer version.

Tests come in three levels, selected by pytest markers; everything under `tests/integration`
is marked `integration` and everything under `tests/e2e` is marked `e2e` automatically.

| Level | Command | Needs |
|---|---|---|
| unit | `pytest -q` | nothing |
| integration | `pytest -q -m integration` | Docker |
| e2e | `pytest -q -m e2e` | Docker |
| all | `pytest -q -m "" --cov` | Docker |

- **integration**: repositories, `FingerprintStore`, readiness and Alembic upgrade/downgrade
  (including a check that `tables.py` matches the migrations) against Postgres 16; topology,
  publisher, retry chain, dead-lettering and `dlq list/replay` against RabbitMQ. CI runs them
  twice: on the deployed 3.13 image and on RabbitMQ 4.
- **e2e**: registers a Greenhouse and a Lever source, serves their recorded API responses
  (`tests/e2e/fixtures/`) through httpx `MockTransport`, runs planner, crawler and repeater
  against real Postgres and RabbitMQ and checks what a local fake JobMatcher receives; a second
  crawl of unchanged postings must send listings only. Nothing touches the internet.

Postgres and RabbitMQ are started per test session with
[testcontainers](https://testcontainers-python.readthedocs.io/) on random host ports, so they
never clash with JobMatcher's stack, and are removed when the session ends. To use existing
servers instead (CI does this with service containers), point the tests at them; the tests
create their own databases and purge the ingestor queues, so never use a shared broker:

```bash
TEST_DATABASE_URL=postgresql+asyncpg://ingestor:ingestor@localhost:5432/ingestor TEST_AMQP_URL=amqp://ingestor:ingestor@localhost:5672/ pytest -q -m "integration or e2e"
```
