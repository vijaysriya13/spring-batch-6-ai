# Distributed CSV Ingestion — Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                                                                         │
│  Data Volume ──► ORCHESTRATOR ──► Oracle     ──◄── INGESTION WORKER (×3)                │
│   (NFS/COS)      (singleton)       (state       (stateless, compete via                 │
│                                    + claims)     SKIP LOCKED)                           │
│                                                                                         │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

## Core Components

```
┌──────────────────────────────────────────────────────────────────────────────────────┐
│ ORCHESTRATOR (port 8088)                       INGESTION WORKER (port 8080, ×3)      │
│                                                 (docker compose --scale ingestion=3) │
│  FileDiscoveryService                              IngestionScheduler                 │
│    └─ Scans /data/*.dat (+ .ctl) or bucket          └─ Polls PENDING chunks (15s)    │
│    └─ SHA-256 dedup → file_manifest                                                   │
│                                                  ChunkClaimService                   │
│  PartitionService + CsvLineIndexer                 └─ SELECT ... SKIP LOCKED          │
│    └─ Line-by-line byte-offset index             └─ claim() → IN_PROGRESS            │
│    └─ Split into N-row chunks (default 5000)                                         │
│    └─ INSERT ingestion_chunk (PENDING)           HeartbeatService                    │
│                                                     └─ UPSERT every 10s              │
│  ReaperService (every 15s)                         └─ Worker ALIVE/DEAD tracking     │
│    └─ Stale heartbeat → DEAD                                                         │
│    └─ Requeue IN_PROGRESS chunks                 LeaseRenewer                        │
│    └─ Orphaned lease → reclaim                     └─ Extend lease ~20s / 60s dur    │
│    └─ Manifest COMPLETED/FAILED rollup                                               │
│                                                  IngestionRunner                     │
│  Databases:                                         └─ drain() loop:                  │
│    └─ file_manifest                                     claim chunk → Spring Batch   │
│    └─ ingestion_chunk                                   buildJob() → read/process →  │
│    └─ worker_heartbeat                                  record outcome (COMPLETE/    │
│    └─ skipped_row                                      retry/FINAL fail)             │
│    └─ account (target)                                                               │
│    └─ BATCH_* (Spring Batch meta)                  ControlState                      │
│                                                       └─ Atomic: RUNNING/STOPPED/    │
│  ┌──────────────────────────────┐                       DRAINING                     │
│  │  Controllers                 │                                                     │
│  │  POST /scan   GET /manifests │                  ┌──────────────────────────────┐  │
│  │  GET /workers               │                  │  Controllers (per pod)        │  │
│  └──────────────────────────────┘                  │  POST /start  /stop          │  │
│                                                    │  POST /resume  GET /status   │  │
│                                                    └──────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────────────────┘
```

## Per-Chunk Spring Batch Job

```
┌───────────────────────────────────────────────────────────────────────────────────┐
│  AbstractIngestionJob<T>.buildJob()                                               │
│                                                                                    │
│  ChunkAwareLineReader ──► (ItemProcessor) ──► JdbcBatchItemWriter                 │
│  (skip to byte offset,   │  mapAndValidate()    INSERT INTO account               │
│   read chunk rows)       │  parse 36 fields      MERGE (insert if absent)         │
│                           │  or throw                                             │
│                           ▼                      SkipRowListener                  │
│                          RowValidationException ──► INSERT INTO skipped_row       │
│                                                                                    │
│  MetricsListener: log throughput (rows/sec)                                       │
└───────────────────────────────────────────────────────────────────────────────────┘
```

## State Machines

```
File Manifest:   DISCOVERED ──► PARTITIONED ──► PROCESSING ──► COMPLETED
                                                              └──► FAILED

Ingestion Chunk: PENDING ──► IN_PROGRESS ──► COMPLETED
                     │            │
                     │            ├──► PENDING (requeued, attempts < max)
                     │            ├──► FAILED (attempts >= max)
                     │            └──► PENDING (reaper: stale heartbeat/expired lease)
                     └──► FAILED (no retries)

Worker Heartbeat:  ALIVE ──► DEAD (reaper, heartbeat stale > timeout)
                     └──► (purged after 24h)
```

## End-to-End Flow

```
1. Orchestrator scans the data volume → pairs each .dat with its sibling .ctl (no .ctl = delivery
   still in flight, skip) → SHA-256 dedup on the declared checksum → file_manifest (DISCOVERED)
1a. Control totals verified: declared SHA-256 and record count vs. the data file.
    Mismatch → manifest FAILED, zero chunks dispatched.
2. CsvLineIndexer scans record byte offsets → split into chunks → INSERT chunks (PENDING)
3. Workers poll → SELECT PENDING chunk with SKIP LOCKED → claim → IN_PROGRESS
4. Per chunk: build Spring Batch job → read → parse → validate → INSERT into account
5. On success → chunk COMPLETED; on failure → retry or FAILED (if max attempts)
6. Reaper (every 15s) recovers: stale heartbeat → DEAD + requeue orphaned chunks
7. When all chunks terminal → manifest COMPLETED or FAILED
```

## Key Design Decisions

| Decision | Rationale |
|----------|-----------|
| **SKIP LOCKED** for chunk claiming | No distributed lock service; Oracle-native (locking SELECT + UPDATE in one txn), safe under concurrent workers |
| **Spring Batch per chunk** | Built-in retry/skip/transaction semantics + restartability |
| **Byte-offset chunking** | Workers read only their byte range; no shared file pointer |
| **Heartbeat + lease** | Two-tier crash detection: pod-level (heartbeat) + chunk-level (lease expiry) |
| **Stateless workers** | No worker coordination; scale up/down freely |
| **Orchestrator singleton** | Schema owner + reaper; not leader-elected, so constraint to 1 replica |
| **Pluggable file source** | `file-source` = LOCAL \| COS \| AWS selects the read backend via `@ConditionalOnProperty` (shared volume, IBM COS, or AWS S3); core logic is source-agnostic |

## Adding a New CSV Type

1. Add POJO + Flyway migration for target table
2. Subclass `AbstractIngestionJob<T>` as a `@Component` — implement mapping, validation,
   insert SQL; `fileType()` returns the type string. **Auto-registers**: `IngestionJobRegistry`
   injects all `AbstractIngestionJob` beans and maps them by `fileType()` — no manual registration.
3. Add a `file-types` entry in the orchestrator config (`glob` → `type`) so discovered files are
   stamped with that `file_type`; the `type` must equal the job's `fileType()`.

No changes to claiming, scheduling, or recovery machinery.
