package org.example.ingestion.service;

import org.example.ingestion.configuration.IngestionProperties;
import org.example.ingestion.configuration.WorkerIdentity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Upserts this pod's heartbeat row on a fixed interval — the primary liveness signal the
 * orchestrator's reaper uses to detect dead pods. {@code active_chunks} reflects whether
 * this worker currently holds a chunk (for observability).
 */
@Service
public class  HeartbeatService {

    private static final Logger log = LoggerFactory.getLogger(HeartbeatService.class);

    private static final String UPSERT_SQL = """
            MERGE INTO worker_heartbeat wh
            USING (SELECT ? AS worker_id, ? AS active_chunks FROM dual) src
               ON (wh.worker_id = src.worker_id)
             WHEN MATCHED THEN UPDATE
                    SET status = 'ALIVE', last_heartbeat = SYSTIMESTAMP, active_chunks = src.active_chunks
             WHEN NOT MATCHED THEN
                    INSERT (worker_id, status, last_heartbeat, started_at, active_chunks)
                    VALUES (src.worker_id, 'ALIVE', SYSTIMESTAMP, SYSTIMESTAMP, src.active_chunks)
            """;

    private final JdbcTemplate jdbc;
    private final WorkerIdentity identity;
    private final ControlState controlState;

    public HeartbeatService(JdbcTemplate jdbc, WorkerIdentity identity,
                            ControlState controlState, IngestionProperties props) {
        this.jdbc = jdbc;
        this.identity = identity;
        this.controlState = controlState;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void registerOnStartup() {
        beat();
    }

    @Scheduled(fixedDelayString = "#{${ingestion.worker.heartbeat-seconds} * 1000}")
    public void beat() {
        try {
            int active = controlState.getCurrentChunkId() != null ? 1 : 0;
            jdbc.update(UPSERT_SQL, identity.get(), active);
        } catch (Exception e) {
            log.warn("Heartbeat upsert failed: {}", e.getMessage());
        }
    }
}
