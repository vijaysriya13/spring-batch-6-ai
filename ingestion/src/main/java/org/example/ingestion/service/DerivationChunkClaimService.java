package org.example.ingestion.service;

import org.example.ingestion.derivation.DerivationWork;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Date;
import java.sql.PreparedStatement;
import java.util.List;
import java.util.Optional;

/**
 * Claims derivation chunks, using the same mechanism as {@link ChunkClaimService}: a locking
 * {@code SELECT … FOR UPDATE SKIP LOCKED} limited to one row, followed by an UPDATE flipping it
 * to IN_PROGRESS, both inside one transaction so the row lock is held across the pair.
 *
 * <p>That is what makes derivations safe under any number of worker pods — two workers can never
 * claim the same key range, so their archive/clear/insert never collide.
 */
@Service
public class DerivationChunkClaimService {

    // Filtering the run via IN (…) rather than a JOIN keeps FOR UPDATE from also locking the
    // shared derivation_run row, which would serialise sibling chunks of the same run.
    private static final String LOCK_SQL = """
            SELECT id, run_id, range_start, range_end, attempts
              FROM derivation_chunk
             WHERE state = 'PENDING'
               AND run_id IN (SELECT id FROM derivation_run WHERE state = 'PROCESSING')
             ORDER BY run_id, chunk_index
             FOR UPDATE SKIP LOCKED
            """;

    private static final String MARK_INPROGRESS_SQL = """
            UPDATE derivation_chunk
               SET state = 'IN_PROGRESS',
                   claimed_by = ?,
                   lease_expires_at = SYSTIMESTAMP + NUMTODSINTERVAL(?, 'SECOND'),
                   attempts = attempts + 1
             WHERE id = ?
            """;

    private static final String RUN_SQL =
            "SELECT name, biz_date FROM derivation_run WHERE id = ?";

    private static final String HAS_WORK_SQL = """
            SELECT CASE WHEN EXISTS(
                SELECT 1 FROM derivation_chunk c
                  JOIN derivation_run r ON r.id = c.run_id
                 WHERE c.state = 'PENDING' AND r.state = 'PROCESSING')
            THEN 1 ELSE 0 END FROM dual
            """;

    private static final String COMPLETE_SQL = """
            UPDATE derivation_chunk
               SET state = 'COMPLETED', rows_archived = ?, rows_written = ?,
                   completed_at = SYSTIMESTAMP, lease_expires_at = NULL, error_message = NULL
             WHERE id = ?
            """;

    private static final String REQUEUE_SQL = """
            UPDATE derivation_chunk
               SET state = 'PENDING', claimed_by = NULL, lease_expires_at = NULL, error_message = ?
             WHERE id = ?
            """;

    private static final String FAIL_SQL = """
            UPDATE derivation_chunk
               SET state = 'FAILED', completed_at = SYSTIMESTAMP, lease_expires_at = NULL,
                   error_message = ?
             WHERE id = ?
            """;

    private final JdbcTemplate jdbc;

    public DerivationChunkClaimService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Cheap existence check so a quiet tick does not open a transaction. */
    public boolean hasClaimableWork() {
        return Integer.valueOf(1).equals(jdbc.queryForObject(HAS_WORK_SQL, Integer.class));
    }

    /**
     * Atomically claim the next available chunk, or empty if none. One transaction, so the
     * FOR UPDATE lock survives until the IN_PROGRESS update commits.
     */
    @Transactional
    public Optional<DerivationWork> claim(String workerId, int leaseSeconds) {
        List<Object[]> locked = jdbc.query(
                con -> {
                    PreparedStatement ps = con.prepareStatement(LOCK_SQL);
                    // Lock exactly the one row we consume, so SKIP LOCKED hands the next pod a
                    // different one.
                    ps.setFetchSize(1);
                    ps.setMaxRows(1);
                    return ps;
                },
                (rs, n) -> new Object[]{
                        rs.getLong("id"), rs.getLong("run_id"),
                        rs.getString("range_start"), rs.getString("range_end"),
                        rs.getInt("attempts")});
        if (locked.isEmpty()) {
            return Optional.empty();
        }

        Object[] c = locked.get(0);
        long chunkId = (Long) c[0];
        long runId = (Long) c[1];

        jdbc.update(MARK_INPROGRESS_SQL, workerId, leaseSeconds, chunkId);
        int attemptsAfter = (Integer) c[4] + 1;

        Object[] run;
        try {
            run = jdbc.queryForObject(RUN_SQL,
                    (rs, n) -> new Object[]{rs.getString("name"), rs.getDate("biz_date")}, runId);
        } catch (EmptyResultDataAccessException e) {
            return Optional.empty();
        }
        return Optional.of(new DerivationWork(
                chunkId, runId, (String) run[0], ((Date) run[1]).toLocalDate(),
                (String) c[2], (String) c[3], attemptsAfter));
    }

    public void markCompleted(long chunkId, long archived, long written) {
        jdbc.update(COMPLETE_SQL, archived, written, chunkId);
    }

    /** Requeue for retry if attempts remain, else fail terminally. */
    public void markFailedOrRequeue(long chunkId, int attempts, int maxAttempts, String error) {
        if (attempts >= maxAttempts) {
            jdbc.update(FAIL_SQL, truncate(error), chunkId);
        } else {
            jdbc.update(REQUEUE_SQL, truncate(error), chunkId);
        }
    }

    private static String truncate(String s) {
        if (s == null) {
            return null;
        }
        return s.length() > 1000 ? s.substring(0, 1000) : s;
    }
}
