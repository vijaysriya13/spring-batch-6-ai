package org.example.orchestrator.repository;

import org.example.orchestrator.domain.WorkerHeartbeat;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

public interface WorkerHeartbeatRepository extends JpaRepository<WorkerHeartbeat, String> {

    /**
     * Purge DEAD worker rows older than the retention threshold that no longer hold any
     * in-progress chunk. Returns rows deleted.
     */
    @Modifying(clearAutomatically = true)
    @Transactional
    @Query(value = """
            DELETE FROM worker_heartbeat w
             WHERE w.status = 'DEAD'
               AND w.last_heartbeat < :threshold
               AND NOT EXISTS (
                     SELECT 1 FROM ingestion_chunk c
                      WHERE c.state = 'IN_PROGRESS' AND c.claimed_by = w.worker_id)
            """, nativeQuery = true)
    int purgeStaleDeadWorkers(@Param("threshold") Instant threshold);
}
