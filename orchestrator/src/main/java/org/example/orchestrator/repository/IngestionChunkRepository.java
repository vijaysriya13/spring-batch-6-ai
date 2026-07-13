package org.example.orchestrator.repository;

import org.example.orchestrator.domain.ChunkState;
import org.example.orchestrator.domain.IngestionChunk;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

public interface IngestionChunkRepository extends JpaRepository<IngestionChunk, Long> {

    long countByManifestId(Long manifestId);

    long countByManifestIdAndState(Long manifestId, ChunkState state);

    List<IngestionChunk> findByManifestIdOrderByChunkIndex(Long manifestId);

    // ---- Reaper: pod-level recovery (dead workers) ----

    /** Mark workers whose heartbeat is stale as DEAD. Returns rows affected. */
    @Modifying(clearAutomatically = true)
    @Transactional
    @Query(value = """
            UPDATE worker_heartbeat
               SET status = 'DEAD'
             WHERE status = 'ALIVE'
               AND last_heartbeat < :threshold
            """, nativeQuery = true)
    int markStaleWorkersDead(@Param("threshold") Instant threshold);

    /** Requeue (PENDING) in-progress chunks held by DEAD workers that still have retries left. */
    @Modifying(clearAutomatically = true)
    @Transactional
    @Query(value = """
            UPDATE ingestion_chunk
               SET state = 'PENDING', claimed_by = NULL, lease_expires_at = NULL
             WHERE state = 'IN_PROGRESS'
               AND attempts < :maxAttempts
               AND claimed_by IN (SELECT worker_id FROM worker_heartbeat WHERE status = 'DEAD')
            """, nativeQuery = true)
    int requeueChunksOfDeadWorkers(@Param("maxAttempts") int maxAttempts);

    /** Fail in-progress chunks held by DEAD workers that have exhausted retries. */
    @Modifying(clearAutomatically = true)
    @Transactional
    @Query(value = """
            UPDATE ingestion_chunk
               SET state = 'FAILED', completed_at = SYSTIMESTAMP,
                   error_message = 'max attempts exceeded (worker died)'
             WHERE state = 'IN_PROGRESS'
               AND attempts >= :maxAttempts
               AND claimed_by IN (SELECT worker_id FROM worker_heartbeat WHERE status = 'DEAD')
            """, nativeQuery = true)
    int failChunksOfDeadWorkers(@Param("maxAttempts") int maxAttempts);

    // ---- Reaper: chunk-level safety net (expired lease, worker not yet flagged dead) ----

    @Modifying(clearAutomatically = true)
    @Transactional
    @Query(value = """
            UPDATE ingestion_chunk
               SET state = 'PENDING', claimed_by = NULL, lease_expires_at = NULL
             WHERE state = 'IN_PROGRESS'
               AND lease_expires_at < SYSTIMESTAMP
               AND attempts < :maxAttempts
            """, nativeQuery = true)
    int requeueExpiredLeases(@Param("maxAttempts") int maxAttempts);

    @Modifying(clearAutomatically = true)
    @Transactional
    @Query(value = """
            UPDATE ingestion_chunk
               SET state = 'FAILED', completed_at = SYSTIMESTAMP,
                   error_message = 'max attempts exceeded (lease expired)'
             WHERE state = 'IN_PROGRESS'
               AND lease_expires_at < SYSTIMESTAMP
               AND attempts >= :maxAttempts
            """, nativeQuery = true)
    int failExpiredLeases(@Param("maxAttempts") int maxAttempts);
}
