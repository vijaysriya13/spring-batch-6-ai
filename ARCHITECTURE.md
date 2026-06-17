# Distributed CSV Ingestion — Architecture

## 1. System Context (C4 Level 1)

┌─────────────────────────────────────────────────────────────────────────────┐
│                        DISTRIBUTED CSV INGESTION SYSTEM                     │
│                                                                             │
│  ┌──────────┐   ┌──────────────────┐   ┌────────────────────────────────┐  │
│  │  CSV     │──▶│  Orchestrator    │──▶│  PostgreSQL                    │  │
│  │  Volume  │   │  (singleton)     │   │  • file_manifest               │  │
│  └──────────┘   │                  │   │  • ingestion_chunk             │  │
│                 │  Discovers CSV   │   │  • worker_heartbeat            │  │
│                 │  Partitions into │   │  • skipped_row                 │  │
│                 │  chunks          │   │  • account (target)            │  │
│                 │  Reaps dead      │   │  • BATCH_* (Spring Batch)      │  │
│                 │  workers         │   └──────────┬─────────────────────┘  │
│                 └──────────────────┘              │                        │
│                                                   │ claim via              │
│                                                   │ SKIP LOCKED            │
│                          ┌────────────────────────┼────────────────────┐   │
│                          │                        │                    │   │
│                   ┌──────▼──────┐          ┌──────▼──────┐    ┌──────▼──────┐
│                   │  Worker 1   │          │  Worker 2   │    │  Worker 3   │
│                   │  (stateless)│          │  (stateless)│    │  (stateless)│
│                   └─────────────┘          └─────────────┘    └─────────────┘
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘

## 2. Container Diagram (C4 Level 2)

┌───────────────────────────────────────────────────────────────────────────────────┐
│ ORCHESTRATOR (Spring Boot 4, port 8080)                                           │
│                                                                                   │
│  ┌─────────────────────┐  ┌─────────────────────────┐  ┌──────────────────────┐  │
│  │ OrchestratorController│  │ OrchestratorScheduler   │  │ FileDiscoveryService │  │
│  │  POST /scan          │  │  @Scheduled discovery   │  │  Scans /data/*.csv   │  │
│  │  GET /manifests/{id} │  │  @Scheduled reaper      │  │  SHA-256 dedup       │  │
│  │  GET /workers        │  │  @Scheduled cleanup     │  │  Registers manifest  │─┼──┐
│  └─────────────────────┘  └─────────────────────────┘  └──────────────────────┘  │  │
│                                                           │                      │  │
│                                                           ▼                      │  │
│  ┌─────────────────────┐  ┌─────────────────────────┐  ┌──────────────────────┐  │  │
│  │ ReaperService       │  │ HeartbeatCleanupService │  │ PartitionService     │  │  │
│  │  Two-tier recovery  │  │  Purge DEAD >24h        │  │  CsvLineIndexer      │  │  │
│  │  Pod-level + chunk  │  │  with no active chunks  │  │  Chunk rows          │──┼──┤
│  │  Rollup manifest    │  │                         │  │  (PENDING)           │  │  │
│  └─────────────────────┘  └─────────────────────────┘  └──────────────────────┘  │  │
│                                                                                   │  │
│  ┌──────────────────────────────────────────────────────────────────────────────┐ │  │
│  │ Repositories (Spring Data JPA)                                              │ │  │
│  │  FileManifestRepository  │  IngestionChunkRepository  │  WorkerHeartbeatRepo │ │  │
│  └──────────────────────────────────────────────────────────────────────────────┘ │  │
└───────────────────────────────────────────────────────────────────────────────────┘  │
                                                                                       │
┌───────────────────────────────────────────────────────────────────────────────────┐  │
│ INGESTION WORKER (Spring Boot 4, port 8080, ×3 replicas)                          │  │
│                                                                                   │  │
│  ┌────────────────────┐  ┌──────────────────────┐  ┌──────────────────────────┐  │  │
│  │ IngestionController│  │ IngestionScheduler   │  │ IngestionRunner          │  │  │
│  │  POST /start       │  │  poll fixedDelay 15s │──│  drain() loop            │  │  │
│  │  POST /stop        │  │  looks for PENDING   │  │  claim → build job → run │  │  │
│  │  POST /resume      │  │  chunks              │  │  → record outcome        │  │  │
│  │  GET /status       │  └──────────────────────┘  └──────────────────────────┘  │  │
│  └────────────────────┘                                 │                        │  │
│                                                          │                        │  │
│                    ┌─────────────────────────────────────┼──────────────────┐     │  │
│                    │          Spring Batch (per chunk)   │                  │     │  │
│                    │                                     ▼                  │     │  │
│                    │  ┌──────────────────────────────────────────────────┐  │     │  │
│                    │  │ AbstractIngestionJob<T>.buildJob()              │  │     │  │
│                    │  │  ┌──────────────────┐  ┌───────────────────┐   │  │     │  │
│                    │  │  │ ChunkAwareLineRdr │─▶│ ItemProcessor     │───┼──┼─────┼──┤
│                    │  │  │ (skip to chunk)   │  │ (mapAndValidate)  │   │  │     │  │
│                    │  │  └──────────────────┘  └───────────────────┘   │  │     │  │
│                    │  │                             │                  │  │     │  │
│                    │  │                             ▼                  │  │     │  │
│                    │  │  ┌──────────────────────────────────────────┐  │  │     │  │
│                    │  │  │ JdbcBatchItemWriter                      │──┼──┼─────┼──┤
│                    │  │  │ INSERT INTO account ON CONFLICT DO NOTHNG│  │  │     │  │
│                    │  │  └──────────────────────────────────────────┘  │  │     │  │
│                    │  └──────────────────────────────────────────────────┘  │     │  │
│                    │                                                         │     │  │
│                    │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  │     │  │
│                    │  │SkipRowListener│  │MetricsListener│  │ BatchConfig  │  │     │  │
│                    │  │ (bad rows→DB)│  │ (throughput)  │  │ (JDBC repo)  │  │     │  │
│                    │  └──────────────┘  └──────────────┘  └──────────────┘  │     │  │
│                    └─────────────────────────────────────────────────────────┘     │  │
│                                                                                   │  │
│  ┌────────────────────┐  ┌──────────────────────┐  ┌──────────────────────────┐  │  │
│  │ ChunkClaimService  │  │ HeartbeatService     │  │ LeaseRenewer             │  │  │
│  │  SKIP LOCKED claim │  │  Upsert every 10s    │  │  Extend lease ~1/3 dur   │  │  │
│  │  Mark COMPLETED    │  │  registerOnStartup() │  │  Every ~20s              │  │  │
│  │  Requeue / Fail    │  └──────────────────────┘  └──────────────────────────┘  │  │
│  └────────────────────┘                                                           │  │
│                                                                                   │  │
│  ┌─────────────────────────┐  ┌─────────────────────┐  ┌──────────────────────┐  │  │
│  │ ControlState            │  │ WorkerIdentity      │  │ IngestionProperties  │  │  │
│  │  Atomic state per pod   │  │  WORKER_ID / hostname│  │  @ConfigurationProps │  │  │
│  │  stop/drain/current     │  └─────────────────────┘  └──────────────────────┘  │  │
│  └─────────────────────────┘                                                      │  │
└───────────────────────────────────────────────────────────────────────────────────┘  │
                                                                                       │
                                         ┌────────────────────────────────────────────┘
                                         ▼
                          ┌─────────────────────────────┐
                          │  PostgreSQL 16              │
                          │                             │
                          │  Core tables:               │
                          │  ┌──────────────────────┐   │
                          │  │ file_manifest        │   │
                          │  │ id, filename, sha256,│   │
                          │  │ file_size, status,   │   │
                          │  │ total_chunks, ...    │   │
                          │  └──────────────────────┘   │
                          │  ┌──────────────────────┐   │
                          │  │ ingestion_chunk      │   │
                          │  │ id, manifest_id,     │   │
                          │  │ chunk_index, state   │   │
                          │  │ start_line, end_line,│   │
                          │  │ claimed_by,          │   │
                          │  │ lease_expires_at,    │   │
                          │  │ attempts, ...        │   │
                          │  └──────────────────────┘   │
                          │  ┌──────────────────────┐   │
                          │  │ worker_heartbeat     │   │
                          │  │ worker_id, status,   │   │
                          │  │ last_heartbeat, ...  │   │
                          │  └──────────────────────┘   │
                          │  ┌──────────────────────┐   │
                          │  │ skipped_row          │   │
                          │  │ chunk_id, line_number│   │
                          │  │ raw_text, reason     │   │
                          │  └──────────────────────┘   │
                          │  ┌──────────────────────┐   │
                          │  │ account              │   │
                          │  │ account_id, ...      │   │
                          │  │ (36 fields)          │   │
                          │  └──────────────────────┘   │
                          │  ┌──────────────────────┐   │
                          │  │ BATCH_* (Spring Btch)│   │
                          │  │ job_instance,        │   │
                          │  │ job_execution,       │   │
                          │  │ step_execution, ...  │   │
                          │  └──────────────────────┘   │
                          └─────────────────────────────┘

## 3. State Machines

### File Manifest Lifecycle

  DISCOVERED ──► PARTITIONED ──► PROCESSING ──► COMPLETED
                     │                              │
                     │                              ├──► FAILED (all chunks failed)
                     │                              │
                     ▼                              ▼
               (partition creates           (reaper rollup
                PENDING chunks)              when all terminal)

### Ingestion Chunk Lifecycle

  PENDING ──► IN_PROGRESS ──► COMPLETED
     │              │
     │              ├──► PENDING (requeued, attempts < max)
     │              │
     │              ├──► FAILED (attempts >= max)
     │              │
     │              └──► PENDING (orphaned, reaper detects
     │                           stale heartbeat / expired lease)
     │
     └──► FAILED (no more retries)

### Worker Heartbeat Lifecycle

  ALIVE ──► DEAD (reaper, heartbeat stale > timeout)
     │
     └──► (purged after 24h if no active chunks)

## 4. Key Data Flow (End-to-End)

  CSV on volume
       │
       ▼
  ┌────────────────────────────────────────────────────────────────┐
  │ 1. Orchestrator: FileDiscoveryService                          │
  │    • Scan /data/*.csv                                         │
  │    • SHA-256 hash → compare with known manifests              │
  │    • INSERT file_manifest (DISCOVERED)                        │
  │    • Call PartitionService                                    │
  └────────────────────────────────────────────────────────────────┘
       │
       ▼
  ┌────────────────────────────────────────────────────────────────┐
  │ 2. Orchestrator: PartitionService + CsvLineIndexer             │
  │    • Scan CSV for line byte offsets                            │
  │    • Divide into chunks of N rows (default 5000)              │
  │    • INSERT ingestion_chunk (PENDING) per chunk               │
  │    • UPDATE file_manifest → PROCESSING                        │
  └────────────────────────────────────────────────────────────────┘
       │
       ▼
  ┌────────────────────────────────────────────────────────────────┐
  │ 3. Worker: IngestionScheduler (polls every 15s)                │
  │    • SELECT EXISTS(PENDING chunks)                             │
  │    • Start IngestionRunner.drain()                             │
  └────────────────────────────────────────────────────────────────┘
       │
       ▼
  ┌────────────────────────────────────────────────────────────────┐
  │ 4. Worker: IngestionRunner.drain() loop                        │
  │    ┌──────────────────────────────────────────────────────┐   │
  │    │ 4a. ChunkClaimService.claim()                        │   │
  │    │    • UPDATE ingestion_chunk SET state='IN_PROGRESS'  │   │
  │    │      WHERE id = (SELECT id FROM ingestion_chunk      │   │
  │    │      WHERE state='PENDING' AND manifest in PROCESSING│   │
  │    │      ORDER BY ... FOR UPDATE SKIP LOCKED LIMIT 1)    │   │
  │    │      RETURNING *                                     │   │
  │    │    • Set claimed_by = worker_id, lease_expires_at    │   │
  │    └──────────────────────────────────────────────────────┘   │
  │    │                                                          │
  │    └──────────────────────────────────────────────────────┐   │
  │    │ 4b. Clear prior skipped rows for this chunk           │   │
  │    └──────────────────────────────────────────────────────┘   │
  │    │                                                          │
  │    └──────────────────────────────────────────────────────┐   │
  │    │ 4c. Build & run Spring Batch Job                      │   │
  │    │    Reader:  ChunkAwareLineReader                      │   │
  │    │             (skip header + preceding chunks)          │   │
  │    │    Processor: AccountIngestionJob.mapAndValidate()    │   │
  │    │              (parse 36 fields, validate,              │   │
  │    │               throw RowValidationException on bad)    │   │
  │    │    Writer:   JdbcBatchItemWriter                      │   │
  │    │              INSERT INTO account (...) VALUES (...)   │   │
  │    │              ON CONFLICT (account_id) DO NOTHING      │   │
  │    │    Skip:     SkipRowListener → INSERT skipped_row    │   │
  │    │    Metrics:  MetricsListener → log throughput        │   │
  │    └──────────────────────────────────────────────────────┘   │
  │    │                                                          │
  │    └──────────────────────────────────────────────────────┐   │
  │    │ 4d. Record outcome                                    │   │
  │    │    COMPLETED → UPDATE chunk state='COMPLETED'         │   │
  │    │    STOPPED   → UPDATE chunk state='PENDING' (retry)   │   │
  │    │    FAILED    → attempts++                             │   │
  │    │               < maxAttempts → PENDING (retry)        │   │
  │    │               >= maxAttempts → FAILED (terminal)     │   │
  │    └──────────────────────────────────────────────────────┘   │
  └────────────────────────────────────────────────────────────────┘
       │
       ▼ (concurrent with step 4)
  ┌────────────────────────────────────────────────────────────────┐
  │ 5. Worker: HeartbeatService (every 10s)                        │
  │    • UPSERT worker_heartbeat SET last_heartbeat = NOW()       │
  └────────────────────────────────────────────────────────────────┘
       │
       ▼ (concurrent with step 4)
  ┌────────────────────────────────────────────────────────────────┐
  │ 6. Worker: LeaseRenewer (every ~20s)                          │
  │    • UPDATE ingestion_chunk SET lease_expires_at = NOW()+dur  │
  │      WHERE claimed_by = worker_id AND state = 'IN_PROGRESS'   │
  └────────────────────────────────────────────────────────────────┘
       │
       ▼ (concurrent with step 4)
  ┌────────────────────────────────────────────────────────────────┐
  │ 7. Orchestrator: ReaperService (every 15s)                     │
  │    • Pod-level:                                                │
  │      - Find workers WHERE last_heartbeat < NOW() - timeout     │
  │      - Mark workers DEAD                                       │
  │      - Bulk requeue IN_PROGRESS chunks (attempts < max)        │
  │      - Bulk fail IN_PROGRESS chunks (attempts >= max)          │
  │    • Chunk-level (safety net):                                 │
  │      - Find chunks WHERE state='IN_PROGRESS'                   │
  │        AND lease_expires_at < NOW()                            │
  │        AND claimed_by NOT IN (ALIVE workers)                   │
  │      - Requeue or fail based on attempts                       │
  │    • Manifest rollup:                                          │
  │      - If all chunks COMPLETED → manifest COMPLETED            │
  │      - If any chunk FAILED and no retries left → FAILED        │
  └────────────────────────────────────────────────────────────────┘

## 5. Component Dependency (package-level)

  ORCHESTRATOR              INGESTION
  ┌─────────────┐           ┌─────────────┐
  │ controller  │           │ controller  │
  └──────┬──────┘           └──────┬──────┘
         │                         │
  ┌──────▼──────┐           ┌──────▼──────┐
  │  service    │           │  service    │
  └──────┬──────┘           └──────┬──────┘
         │                         │
  ┌──────▼──────┐           ┌──────▼──────┐
  │ repository  │           │    job      │
  └──────┬──────┘           └──────┬──────┘
         │                         │
  ┌──────▼──────┐           ┌──────▼──────┐
  │   domain    │           │  scheduler  │
  │  (JPA ent.) │           └──────┬──────┘
  └─────────────┘                  │
                            ┌──────▼──────┐
                            │    util     │
                            └─────────────┘
         ▲                              ▲
         │         PostgreSQL           │
         └──────────────────────────────┘
