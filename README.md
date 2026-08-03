# Distributed File Ingestion Service

Horizontally-scalable flat-file → Oracle ingestion. An **Orchestrator** discovers a data file on
a shared volume, validates it against its control file, splits it into logical line-range chunks,
and persists them. Three stateless **Ingestion** workers compete to claim chunks via Oracle
`SELECT ... FOR UPDATE SKIP LOCKED` (so no chunk is ever processed twice), run a Spring Batch job
per chunk, write to the target table, and record bad rows in `skipped_row`. Crashed pods are
recovered via a worker heartbeat + reaper.

- **Stack:** Spring Boot 4 / Spring Batch 6 / Java 21 / Oracle (Free 23ai / 19c-compatible).
- **Two apps:** `orchestrator/` (owns the DB schema via Flyway) and `ingestion/` (the worker, run x3).

## Input file format

Every delivery is a **pair of files sharing a basename**:

```
data/
  transactions_20260618.dat     # data file  — delimited with |^|, NO header, NO trailer
  transactions_20260618.ctl     # control file — pipe-delimited, one line
```

```
20260618|200000|3f9a2c1b…e7f8
   ▲        ▲         ▲
  date   records   SHA-256 of the .dat
```

The control file is written **last** by the producer, so its presence is what marks the delivery
complete: a `.dat` with no `.ctl` yet is skipped and retried on the next scan. Before any chunk is
dispatched the orchestrator checks the declared checksum and record count against the data file —
a mismatch marks the manifest `FAILED` and produces no work, because ingesting half a truncated
file is worse than ingesting none of it.

Fields are `|^|`-delimited, which avoids quoting for ordinary `|` characters, and RFC-4180 quoting
still applies for fields that need it (a quoted field may contain the delimiter or a newline).
Delimiter, control extension and control field positions are all configurable under
`ingestion.orchestrator.*` — a change in the upstream layout is a YAML edit, not a code change.

## Architecture

```
            ┌──────────────┐   discovers + partitions      ┌──────────────────────┐
  CSV  ───► │ Orchestrator │ ────────────────────────────► │  Oracle              │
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

## Quick start (Docker Compose)

```bash
# 1. Start Oracle (first boot creates the DB — can take 1-2 min to become healthy)
docker compose up -d oracle

# 2. Generate a synthetic .dat + .ctl pair (one time) -> ./data/
docker compose run --rm -e SPRING_PROFILES_ACTIVE=datagen-transactions orchestrator

# 3. Start the orchestrator (runs Flyway, discovers + partitions the file)
docker compose up -d orchestrator

# 4. Start 3 ingestion workers
docker compose up -d --scale ingestion=3 ingestion

# 5. Watch them work
docker compose logs -f ingestion
```

## Running locally without containers

`run-local\` runs the orchestrator and workers as plain JVM processes on Windows — fast restarts
and a debugger you can attach. Only the database still comes from a container (or point at a real
Oracle instead, see below).

The scripts pin the toolchain themselves: JDK 21 and IntelliJ's bundled Maven, because the
machine's `JAVA_HOME`/`PATH` Java are older and `mvn` is not on `PATH`. Adjust the two paths at
the top of `run-local\env.ps1` if yours differ.

```powershell
docker compose up -d oracle              # the only container; provides localhost:1521/FREEPDB1

.\run-local\build.ps1                    # builds both modules (-Test to run unit tests too)
.\run-local\datagen.ps1 -Type transactions   # writes data\transactions_*.dat + .ctl (no DB needed)

.\run-local\orchestrator.ps1                     # terminal 1 — http://localhost:8088
.\run-local\worker.ps1 -WorkerId w1 -Port 8081   # terminal 2
.\run-local\worker.ps1 -WorkerId w2 -Port 8082   # terminal 3
```

`-WorkerId` matters as much as `-Port`: without it every local JVM falls back to the hostname and
all workers share one `worker_heartbeat` row, which is what the reaper reads to detect dead
workers.

**Pointing at a real Oracle.** `config\application-local.yml` (git-ignored) overlays both apps —
uncomment the `spring.datasource` block there and nothing else changes. That user needs
`CREATE TABLE`/`CREATE SEQUENCE` and a quota, since the orchestrator runs Flyway `V1`–`V5` on
startup and will create the `BATCH_*` and application tables.

**Fully container-free.** Oracle Database 23ai Free's native Windows installer also creates
`FREEPDB1` on port 1521, so the same scripts work unchanged once you create the `ingest` user.

## Verify

```bash
# sqlplus helper (pipe SQL in; ';' terminates each statement)
sql() { echo "$1;" | docker compose exec -T oracle sqlplus -s ingest/ingest@//localhost:1521/FREEPDB1; }

sql "SELECT state, count(*) FROM ingestion_chunk GROUP BY state"       # all COMPLETED
sql "SELECT count(*) FROM account"                                      # ~97-98k
sql "SELECT count(*) - count(DISTINCT account_id) AS dupes FROM account"  # 0
sql "SELECT reason, count(*) FROM skipped_row GROUP BY reason ORDER BY 2 DESC"
sql "SELECT worker_id, status, last_heartbeat FROM worker_heartbeat"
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

A new type is just new files plus one config entry — no changes to the claiming,
scheduling, or recovery machinery:

1. **DB migration** — add a Flyway migration for the target table
   (`orchestrator/src/main/resources/db/migration/Vn__customer_schema.sql`).
2. **POJO + job** — add the POJO (e.g. `Customer`) and a `@Component` subclass
   `CustomerIngestionJob extends AbstractIngestionJob<Customer>` whose `fileType()` returns
   `"CUSTOMER"`. **It registers itself automatically** — `IngestionJobRegistry` injects every
   `AbstractIngestionJob` bean and maps it by `fileType()`, so you never edit the registry.
3. **Route the file** — add an entry under `ingestion.orchestrator.file-types` in the
   orchestrator `application.yml`, e.g. `{ glob: "customers*.dat", type: CUSTOMER }`. The glob
   matches the **data** file, and the `type` must match the job's `fileType()`. This is what makes
   the orchestrator stamp the discovered file with `file_type=CUSTOMER`.
4. *(optional)* add a profile-gated `CustomerCsvGenerator` for synthetic test data — use
   `ControlledOutput.write(...)` so it emits the `.dat` + `.ctl` pair.

Any new orchestrator bean that touches the database must be annotated `@RequiresDatabase`, or the
datagen profiles (which run with no DataSource at all) will fail at startup.

## Notes

- Build happens inside Docker (the Dockerfiles use the `maven:3.9-eclipse-temurin-21`
  image), so a local Maven/JDK install is not required for the Compose path. The `run-local\`
  scripts build natively instead — see *Running locally without containers*.
- The orchestrator owns the schema (Flyway). Ingestion has Flyway and Batch schema
  init disabled.
- **Orchestrator HA (single active instance):** the orchestrator is not leader-elected, so
  exactly one instance must run discovery/partition/reaper at a time. Run it at `replicas: 1`
  with a **Recreate** deploy strategy (or `maxSurge: 0`) under OpenShift so a rollout never
  briefly runs two active orchestrators (which would double-run the reaper). Workers scale
  freely; only the orchestrator is constrained.
- Field parsing is RFC-4180 aware (quoted delimiters, embedded newlines, escaped quotes) in both
  the orchestrator indexer and the worker reader/mapper, and the delimiter is handled as a
  **string** end to end so multi-character delimiters like `|^|` split correctly.
- **File source is pluggable** via `FILE_SOURCE` = `LOCAL` (shared volume, default), `COS`
  (IBM Cloud Object Storage), or `AWS` (AWS S3). Set it plus the matching creds in a git-ignored
  `.env` (copy `.env.example`); Docker Compose reads `.env` automatically, so no image rebuild:
  ```
  FILE_SOURCE=AWS
  AWS_BUCKET=my-bucket
  AWS_REGION=us-east-1
  AWS_ACCESS_KEY=...
  AWS_SECRET_KEY=...
  ```
  then `docker compose up -d`. Leave `AWS_ENDPOINT` blank for real AWS; set it for a local S3
  emulator (LocalStack/MinIO) along with `AWS_PATH_STYLE=true`.

## Deferred production hardening (not yet implemented)

A production gap analysis was performed and the high-blast-radius items were fixed (RFC-4180
parsing, percentage-based skip-limit, transient-fault retry/backoff, single-pass discovery,
bounded-memory indexer, dedicated scheduler pool). **B2** (no file-stability gate — discovery
could pick up a file still being uploaded) is now closed by the control-file contract: the `.ctl`
is the producer-written completeness marker, and its declared checksum is verified before any
chunk is dispatched. The items below were consciously **deferred**
— revisit before the corresponding scenario becomes real. Full detail with file:line evidence
lives in the plan file `~/.claude/plans/tech-stack-spring-abstract-karp.md`.

| Item | Gap | Why deferred / trigger to revisit                                                                                                                                                                                                          |
|------|-----|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **H1** | Inserts use `MERGE ... WHEN NOT MATCHED THEN INSERT` (dup PK silently skipped), so reprocessing a *corrected* file with the same PKs silently keeps the old values. | Fine for append-only daily loads. Add a `WHEN MATCHED THEN UPDATE` branch only if data corrections become a requirement (a business-semantics decision).  What happens if there are multiple records with same PK -- currently it silently drops |
| **M1** | A worker paused by a >`heartbeat-timeout` GC pause can have its chunk requeued and processed by another worker (duplicate *work*). | Data stays correct (dup PK ignored on insert); only wasted reprocessing + an inflated `records_written` metric. Mitigate by sizing `heartbeat-timeout-seconds` above worst-case GC.                                                        |
| **M4** | `created_at` parsed as naive `LocalDateTime` into `TIMESTAMP WITH TIME ZONE`; numeric parsing is US-format only (`1,234.56`/`$`/EU decimals are skipped). | Acceptable while inputs are UTC + plain numerics. Define a canonical CSV timestamp/number format and parse explicitly when locales vary.                                                                                                   |
| **M5** | No metrics/health endpoint — observability is INFO log lines only (no Actuator/Micrometer/Prometheus, no structured logs). | Add `spring-boot-starter-actuator` + Micrometer when a monitoring stack is wired up.                                                                                                                                                       |
| **M6** | No retention/purge — `BATCH_JOB_*`, `ingestion_chunk`, `skipped_row`, `file_manifest` grow unbounded. | Add a scheduled purge of terminal Batch metadata and aged audit history before long-term/high-volume operation.                                                                                                                            |
| **B3** | COS object listing ignores pagination (`>1000` objects silently dropped) and lists the whole bucket (no prefix). | Only matters once IBM COS is actually adopted; gate behind the MinIO smoke test. The COS path is currently unverified against a live bucket.                                                                                               |
