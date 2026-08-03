package org.example.orchestrator.service;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.configuration.RequiresDatabase;
import org.example.orchestrator.repository.WorkerHeartbeatRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * Bounds the worker_heartbeat table: deletes DEAD workers older than the retention window
 * that no longer hold any in-progress chunk. Combined with stable worker ids (restarts
 * reuse a row), this keeps the table small.
 */
@Service
@RequiresDatabase
public class HeartbeatCleanupService {

    private static final Logger log = LoggerFactory.getLogger(HeartbeatCleanupService.class);

    private final OrchestratorProperties props;
    private final WorkerHeartbeatRepository heartbeatRepo;

    public HeartbeatCleanupService(OrchestratorProperties props, WorkerHeartbeatRepository heartbeatRepo) {
        this.props = props;
        this.heartbeatRepo = heartbeatRepo;
    }

    public void cleanup() {
        Instant threshold = Instant.now().minus(props.getHeartbeatRetentionHours(), ChronoUnit.HOURS);
        int purged = heartbeatRepo.purgeStaleDeadWorkers(threshold);
        if (purged > 0) {
            log.info("Heartbeat cleanup: purged {} stale DEAD worker row(s)", purged);
        }
    }
}
