package org.example.ingestion.service;

import org.example.ingestion.configuration.IngestionProperties;
import org.example.ingestion.configuration.WorkerIdentity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Extends the lease on this worker's in-progress work so a long-running unit is not reaped by
 * the chunk-level safety net. Secondary to the heartbeat. Runs at roughly a third of the lease
 * duration.
 *
 * <p>Covers both ingestion chunks and derivation chunks. A derivation chunk rebuilds a whole key
 * range in one transaction, so it can easily outlive a lease on a wide range — without renewal
 * the reaper would requeue it while it is still running, and a second worker would redo work
 * that was about to commit.
 */
@Service
public class LeaseRenewer {

    private static final Logger log = LoggerFactory.getLogger(LeaseRenewer.class);

    private static final String RENEW_SQL = """
            UPDATE ingestion_chunk
               SET lease_expires_at = SYSTIMESTAMP + NUMTODSINTERVAL(?, 'SECOND')
             WHERE state = 'IN_PROGRESS' AND claimed_by = ?
            """;

    private static final String RENEW_DERIVATION_SQL = """
            UPDATE derivation_chunk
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
        int lease = props.getLeaseSeconds();
        String worker = identity.get();
        try {
            int renewed = jdbc.update(RENEW_SQL, lease, worker);
            if (renewed > 0) {
                log.debug("Renewed lease on {} ingestion chunk(s)", renewed);
            }
        } catch (Exception e) {
            log.warn("Lease renewal failed: {}", e.getMessage());
        }
        // Separate try so a failure on one table cannot starve the other of renewals.
        try {
            int renewed = jdbc.update(RENEW_DERIVATION_SQL, lease, worker);
            if (renewed > 0) {
                log.debug("Renewed lease on {} derivation chunk(s)", renewed);
            }
        } catch (Exception e) {
            log.warn("Derivation lease renewal failed: {}", e.getMessage());
        }
    }
}
