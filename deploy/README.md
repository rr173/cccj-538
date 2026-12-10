# Online East → West relocation for `PublishDB`

This directory contains the field deployment and acceptance tooling for the
online migration feature implemented in `tinydb/migration.py` and the shared
multi-station service in `tinydb/service.py`.

## What the feature guarantees

- Each station (East `east`, West `west`) is an independent `PublishDB` with
  its own journal, table names, document IDs, workstation/request receipts,
  acknowledgment watermarks and **publish-version sequence**. Identical
  `(table, doc_id)` or `(workstation, seq)` values at the two stations never
  collide because every API call is explicitly scoped by site id.
- Migration is **online**: the East source keeps serving publishes while a
  consistent checkpoint (~24 MiB of instrument documents in the representative
  scenario) is transferred and the tail of journal events is replicated.
- The cutover is a barrier: the East source write fence is set under its
  database lock, the final events and a SHA-256 state digest are captured,
  the West replica applies the tail and verifies the digest, and only then is
  the `east` site registered on the shared West entry.
- All existing semantics survive: East's already-acknowledged `bench-1/42`
  still reads `acked`; an unacknowledged identical resend returns the original
  version; a different-content resend raises `PublishConflict` with that
  version; a batch read returns one consistent committed group.
- Requests crossing the switch are safe because clients re-send the same
  idempotent `(site, workstation, seq, items)` on retry; a committed request
  is replicated with its original receipt, while a request that never
  committed is applied once on the West replica.
- After cutover the old East container can be stopped immediately; reloading
  the clients' access configuration points the original East site id at the
  same West address that already serves West. The West journals are
  self-contained checkpoints and reopen independently.

## HTTP API (one shared entry, site in the path/body)

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/api/v1/sites/{site}/publish` | Batch publish `{workstation, seq, items:[[table,doc_id,value],...]}` |
| `GET` | `/api/v1/sites/{site}/receipts/{workstation}/{seq}` | Receipt lookup |
| `POST` | `/api/v1/sites/{site}/acknowledge` | `{workstation, upper}` watermark |
| `POST` | `/api/v1/sites/{site}/read` | `{targets:[[table,doc_id],...]}` or `{table, doc_ids}` |
| `GET` | `/api/v1/sites` | Sites and current per-site versions |
| `POST` | `/api/v1/migration/sessions` | Source-side: begin migration session (returns checkpoint) |
| `GET` | `/api/v1/migration/sessions/{id}/events?after=N&wait=0.05` | Tail event stream |
| `POST` | `/api/v1/migration/sessions/{id}/cutover` | Barrier + final tail + digest + fence |
| `POST` | `/api/v1/admin/migrations` | West-side: start a pulled migration `{site, source_url, target_journal, rate}` |
| `GET` | `/api/v1/admin/migrations/{job_id}` | Progress/report |
| `POST` | `/api/v1/admin/migrations/{job_id}/cutover` | Cut over and register the site |

Error mapping: `400 invalid_request/duplicate_target`, `404 missing_target/
unknown_site/unknown_session`, `409 publish_conflict/migration_error`,
`503 site_fenced` (retryable), `502 migration_transport` (retryable).

The stdlib-only server is started with:

```bash
python -m tinydb.service --config deploy/config/west.json
# or the single-site quick mode:
python -m tinydb.service --site east --journal /data/east/pub.log \
    --source-json /data/east/base.json --port 8080
```

## Representative acceptance scenario (no Docker needed)

`benchmark_migration.py` at the repository root reproduces the exact numbers
from the field statement and asserts every acceptance condition:

```bash
python3 -I -B benchmark_migration.py --mode local
# real subprocess services + HTTP migration:
python3 -I -B benchmark_migration.py --mode http
```

It seeds ~24 MiB of incompressible East documents (2048 x 12 KiB), paces the
migration link at 4 MiB/s with a token bucket, runs two load groups at ~5
publishes/s per station with two <=4 KiB documents per batch from before
migration start through cutover/stop/config-reload, watches for any >=2 s
success gap, reconciles every sequence/version and the final documents,
checks ack/retry/conflict semantics and cross-site isolation, and reopens
both West journals. The last run in this environment reported
`RESULT: PASS` with max success gaps below 1.2 s on both stations.

## Container topology (docker compose)

```bash
# Build the image and start seeders + both backends + both load clients.
docker compose -f deploy/docker-compose.yml up -d --build

# Let the clients run for ~10 s, then initiate + complete the East migration
# from the West admin API (the West container pulls East over the network and
# writes the East journal into the west-data volume).
docker compose -f deploy/docker-compose.yml run --rm migrate

# The report is printed as JSON. Then retire the East container and reload the
# East client access file (the load_client watches mtime and swaps URLs).
docker compose -f deploy/docker-compose.yml stop east
cp deploy/config/access-east-after.json deploy/config/access-east.json

# Verify both stations through the single West entry.
curl -s http://localhost:8082/api/v1/sites
curl -s http://localhost:8082/api/v1/sites/east/receipts/bench-1/42
curl -s -X POST http://localhost:8082/api/v1/sites/east/read \
  -H 'Content-Type: application/json' \
  -d '{"targets":[["instruments",17],["instruments",18]]}'
```

The compose project uses separate `east-data` and `west-data` named volumes
and never mounts one backend's data directory into the other. The migration
rate (`--rate 4MiB/s`) shapes the bootstrap transfer at the application
layer; `shape-link.sh` can additionally apply a real `tc` rate limit.

## Programmatic use

```python
from tinydb import PublishDB, PublishHub
from tinydb.migration import MigrationJob, LocalMigrationSource, RateLimiter

east = PublishDB('/data/east/pub.log', source_json='/data/east/base.json')
west_hub = PublishHub({'west': PublishDB('/data/west/pub.log', ...)})
east_replica = PublishDB('/data/west/sites/east/pub.log')

job = MigrationJob(
    LocalMigrationSource(east, 'east'), east_replica,
    site_id='east', limiter=RateLimiter('4MiB/s'),
)
job.start()
job.wait_bootstrap()
report = job.cutover()          # barrier, tail drain, digest verification
assert report.verified
west_hub.add_site('east', east_replica)   # shared entry now serves both
```

For a networked source use `HttpMigrationSource('http://east:8080',
site_id='east', rate_limiter=RateLimiter('4MiB/s'))`; the West service's
admin API wraps exactly this flow in `MigrationManager`.
