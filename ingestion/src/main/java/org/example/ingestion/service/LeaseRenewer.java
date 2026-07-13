package org.example.ingestion.service;

import org.example.ingestion.configuration.IngestionProperties;
import org.example.ingestion.configuration.WorkerIdentity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Extends the lease on this worker's in-progress chunks so a long-running chunk is not
 * reaped by the chunk-level safety net. Secondary to the heartbeat. Runs at roughly a
 * third of the lease duration.
 */
@Service
public class LeaseRenewer {

    private static final Logger log = LoggerFactory.getLogger(LeaseRenewer.class);

    private static final String RENEW_SQL = """
            UPDATE ingestion_chunk
               SET lease_expires_at = SYSTIMESTAMP + NUMTODSINTERVAL(?, 'SECOND')
             WHERE state = 'IN_PROGRESS' AND claimed_by = ?
            """;

    private final JdbcTemplate jdbc;
    private final WorkerIdentity identity;
    private final IngestionProperties props;

    public LeaseRenewer(JdbcTemplate jdbc, WorkerIdentity identity, IngestionProperties props) {
        this.jdbc = jdbc;
        this.identity = identity;
        this.props = props;
    }

    @Scheduled(fixedDelayString = "#{${ingestion.worker.lease-seconds} * 1000 / 3}")
    public void renew() {
        try {
            int renewed = jdbc.update(RENEW_SQL, props.getLeaseSeconds(), identity.get());
            if (renewed > 0) {
                log.debug("Renewed lease on {} chunk(s)", renewed);
            }
        } catch (Exception e) {
            log.warn("Lease renewal failed: {}", e.getMessage());
        }
    }
}
