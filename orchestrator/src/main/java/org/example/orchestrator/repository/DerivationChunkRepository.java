package org.example.orchestrator.repository;

import org.example.orchestrator.domain.ChunkState;
import org.example.orchestrator.domain.DerivationChunk;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface DerivationChunkRepository extends JpaRepository<DerivationChunk, Long> {

    long countByRunId(Long runId);

    long countByRunIdAndState(Long runId, ChunkState state);

    /**
     * A worker died mid-rebuild: its transaction rolled back, so the range still holds its old
     * values and the chunk can simply be re-offered. Mirrors {@code requeueExpiredLeases} on
     * ingestion_chunk.
     */
    @Modifying
    @Query(value = """
            UPDATE derivation_chunk
               SET state = 'PENDING', claimed_by = NULL, lease_expires_at = NULL,
                   error_message = 'lease expired; requeued'
             WHERE state = 'IN_PROGRESS'
               AND lease_expires_at < SYSTIMESTAMP
               AND attempts < :max
            """, nativeQuery = true)
    int requeueExpiredLeases(@Param("max") int max);

    @Modifying
    @Query(value = """
            UPDATE derivation_chunk
               SET state = 'FAILED', completed_at = SYSTIMESTAMP, lease_expires_at = NULL,
                   error_message = 'lease expired; attempts exhausted'
             WHERE state = 'IN_PROGRESS'
               AND lease_expires_at < SYSTIMESTAMP
               AND attempts >= :max
            """, nativeQuery = true)
    int failExpiredLeases(@Param("max") int max);
}
