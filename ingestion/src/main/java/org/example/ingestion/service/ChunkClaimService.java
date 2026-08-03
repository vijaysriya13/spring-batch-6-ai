package org.example.ingestion.service;

import org.example.ingestion.job.ChunkWork;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.PreparedStatement;
import java.util.List;
import java.util.Optional;

/**
 * Claims and updates chunks. The claim locks a single PENDING chunk with
 * {@code FOR UPDATE SKIP LOCKED} so that concurrent worker pods never grab the same chunk —
 * this is the duplicate-prevention mechanism.
 *
 * <p>Oracle cannot combine a row-limit ({@code FETCH FIRST}/{@code LIMIT}) with
 * {@code FOR UPDATE}, and JdbcTemplate cannot read a result set out of {@code UPDATE …
 * RETURNING} the way Postgres allows. So the claim is split into two statements inside one
 * transaction: a locking {@code SELECT … FOR UPDATE SKIP LOCKED} that fetches exactly one
 * row (via {@code maxRows}/{@code fetchSize} = 1, so only that row is locked), followed by
 * an {@code UPDATE} that flips it to IN_PROGRESS. The {@code @Transactional} boundary keeps
 * the row lock held between the two statements — that is what makes the claim atomic.
 */
@Service
public class ChunkClaimService {

    // Locks a single available chunk. Filtering the manifest via IN (…) rather than a JOIN
    // keeps FOR UPDATE from also locking the shared file_manifest row (which would serialise
    // sibling chunks of the same file). maxRows/fetchSize = 1 in Java ensures SKIP LOCKED
    // locks exactly the one row we consume.
    private static final String LOCK_SQL = """
            SELECT id, manifest_id, chunk_index, start_line, line_count, attempts, start_byte, end_byte
              FROM ingestion_chunk
             WHERE state = 'PENDING'
               AND manifest_id IN (SELECT id FROM file_manifest WHERE status = 'PROCESSING')
             ORDER BY manifest_id, chunk_index
             FOR UPDATE SKIP LOCKED
            """;

    private static final String MARK_INPROGRESS_SQL = """
            UPDATE ingestion_chunk
               SET state = 'IN_PROGRESS',
                   claimed_by = ?,
                   lease_expires_at = SYSTIMESTAMP + NUMTODSINTERVAL(?, 'SECOND'),
                   attempts = attempts + 1,
                   started_at = SYSTIMESTAMP
             WHERE id = ?
            """;

    private static final String
            MANIFEST_SQL =
            "SELECT file_path, file_type, delimiter FROM file_manifest WHERE id = ?";

    private static final String HAS_WORK_SQL = """
            SELECT CASE WHEN EXISTS(
                SELECT 1 FROM ingestion_chunk c
                  JOIN file_manifest m ON m.id = c.manifest_id
                 WHERE c.state = 'PENDING' AND m.status = 'PROCESSING')
            THEN 1 ELSE 0 END FROM dual
            """;

    private static final String COMPLETE_SQL = """
            UPDATE ingestion_chunk
               SET state = 'COMPLETED', records_read = ?, records_written = ?, records_skipped = ?,
                   batch_job_execution_id = ?, completed_at = SYSTIMESTAMP, lease_expires_at = NULL,
                   error_message = NULL
             WHERE id = ?
            """;

    private static final String REQUEUE_SQL = """
            UPDATE ingestion_chunk
               SET state = 'PENDING', claimed_by = NULL, lease_expires_at = NULL, error_message = ?
             WHERE id = ?
            """;

    private static final String FAIL_SQL = """
            UPDATE ingestion_chunk
               SET state = 'FAILED', completed_at = SYSTIMESTAMP, lease_expires_at = NULL, error_message = ?
             WHERE id = ?
            """;

    private final JdbcTemplate jdbc;

    public ChunkClaimService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public boolean hasClaimableWork() {
        return Integer.valueOf(1).equals(jdbc.queryForObject(HAS_WORK_SQL, Integer.class));
    }

    /**
     * Atomically claim the next available chunk, or empty if none. Runs in one transaction so
     * the FOR UPDATE lock taken by the locking SELECT is held through the IN_PROGRESS UPDATE.
     */
    @Transactional
    public Optional<ChunkWork> claim(String workerId, int leaseSeconds) {
        List<long[]> locked = jdbc.query(
                con -> {
                    PreparedStatement ps = con.prepareStatement(LOCK_SQL);
                    // Fetch/lock exactly one row under SKIP LOCKED.
                    ps.setFetchSize(1);
                    ps.setMaxRows(1);
                    return ps;
                },
                (rs, n) -> new long[]{
                        rs.getLong("id"), rs.getLong("manifest_id"), rs.getLong("chunk_index"),
                        rs.getLong("start_line"), rs.getLong("line_count"), rs.getLong("attempts"),
                        rs.getLong("start_byte"), rs.getLong("end_byte")});
        if (locked.isEmpty()) {
            return Optional.empty();
        }
        long[] c = locked.get(0);
        long chunkId = c[0];
        long manifestId = c[1];

        jdbc.update(MARK_INPROGRESS_SQL, workerId, leaseSeconds, chunkId);
        long attemptsAfter = c[5] + 1;   // matches the old RETURNING (post-increment) value

        String[] manifest;
        try {
            manifest = jdbc.queryForObject(MANIFEST_SQL,
                    (rs, n) -> new String[]{
                            rs.getString("file_path"), rs.getString("file_type"), rs.getString("delimiter")},
                    manifestId);
        } catch (EmptyResultDataAccessException e) {
            return Optional.empty();
        }
        return Optional.of(new ChunkWork(
                chunkId, manifestId, (int) c[2], manifest[0], manifest[1],
                c[3], (int) c[4], (int) attemptsAfter, c[6], c[7], manifest[2]));
    }

    /** Remove any skipped-row records from a previous attempt so a retry starts clean. */
    public void clearSkippedRows(long chunkId) {
        jdbc.update("DELETE FROM skipped_row WHERE chunk_id = ?", chunkId);
    }

    public void markCompleted(long chunkId, long read, long written, long skipped, Long jobExecutionId) {
        jdbc.update(COMPLETE_SQL, read, written, skipped, jobExecutionId, chunkId);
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
