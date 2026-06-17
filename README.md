# Distributed CSV Ingestion Service

Horizontally-scalable CSV → Postgres ingestion. An **Orchestrator** discovers a CSV on a
shared volume, splits it into logical line-range chunks, and persists them. Three stateless
**Ingestion** workers compete to claim chunks via Postgres `SELECT ... FOR UPDATE SKIP
LOCKED` (so no chunk is ever processed twice), run a Spring Batch job per chunk, write to
the `account` table, and record bad rows in `skipped_row`. Crashed pods are recovered via a
worker heartbeat + reaper.

- **Stack:** Spring Boot 4 / Spring Batch 6 / Java 21 / Postgres 16, all in Docker.
- **Two apps:** `orchestrator/` (owns the DB schema via Flyway) and `ingestion/` (the worker, run x3).

## Architecture

```
            ┌──────────────┐   discovers + partitions      ┌──────────────────────┐
  CSV  ───► │ Orchestrator │ ────────────────────────────► │  Postgres            │
 (volume)   │  - discovery │   writes file_manifest +       │  file_manifest        │
            │  - partition │   ingestion_chunk (PENDING)    │  ingestion_chunk      │
            │  - reaper    │ ◄───── heartbeat / reaper ───► │  worker_heartbeat     │
            └──────────────┘                                │  skipped_row, account │
                                                            └──────────┬───────────┘
   ┌───────────┐  ┌───────────┐  ┌───────────┐   claim via SKIP LOCKED │
   │ ingestion │  │ ingestion │  │ ingestion │ ◄──────────────────────┘
   │  pod 1    │  │  pod 2    │  │  pod 3    │   one Spring Batch job per claimed chunk
   └───────────┘  └───────────┘  └───────────┘
```

## Quick start

```bash
# 1. Start Postgres
docker compose up -d postgres

# 2. Generate the synthetic 100k-row CSV (one time) -> ./data/accounts.csv
docker compose run --rm -e SPRING_PROFILES_ACTIVE=datagen orchestrator

# 3. Start the orchestrator (runs Flyway, discovers + partitions the file)
docker compose up -d orchestrator

# 4. Start 3 ingestion workers
docker compose up -d --scale ingestion=3 ingestion

# 5. Watch them work
docker compose logs -f ingestion
```

## Verify

```bash
# psql helper
alias pg='docker compose exec -T postgres psql -U ingest -d ingestion -c'

pg "SELECT state, count(*) FROM ingestion_chunk GROUP BY state;"      # all COMPLETED
pg "SELECT count(*) FROM account;"                                     # ~97-98k
pg "SELECT count(*) - count(DISTINCT account_id) AS dupes FROM account;" # 0
pg "SELECT reason, count(*) FROM skipped_row GROUP BY reason ORDER BY 2 DESC;"
pg "SELECT worker_id, status, last_heartbeat FROM worker_heartbeat;"
```

### Heartbeat / reaper recovery test

```bash
# Kill one worker mid-run; the orchestrator reaper marks it DEAD on stale heartbeat
# and bulk-requeues its IN_PROGRESS chunks. Survivors finish them; counts stay correct.
docker compose kill <ingestion-container-id>
```

## REST endpoints

Orchestrator (`http://localhost:8080`):
- `POST /api/orchestrator/scan` — manually discover + partition any new file in `/data`
- `GET  /api/orchestrator/manifests/{id}` — manifest status + chunk breakdown
- `GET  /api/orchestrator/workers` — live/dead worker view

Ingestion (per pod, port 8080 inside the container — use `docker compose exec ingestion curl ...`):
- `POST /api/ingestion/start`  — start draining now on this pod
- `POST /api/ingestion/stop`   — graceful stop (halts claim loop + stops in-flight Batch job)
- `POST /api/ingestion/resume` — clear stop flag, restart stopped executions, resume
- `GET  /api/ingestion/status` — worker id, running flag, in-flight chunk, last metrics

## Adding a new CSV type

1. Add a POJO (e.g. `Customer`) and a target table migration.
2. Subclass `AbstractIngestionJob<Customer>` implementing the mapping/validation/insert.
3. Register it in `IngestionJobRegistry` keyed by the `file_type` value.

No changes to the claiming, scheduling, or recovery machinery are needed.

## Notes

- Build happens inside Docker (the Dockerfiles use the `maven:3.9-eclipse-temurin-21`
  image), so a local Maven/JDK install is not required.
- The orchestrator owns the schema (Flyway). Ingestion has Flyway and Batch schema
  init disabled.
