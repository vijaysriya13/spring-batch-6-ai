package org.example.ingestion.service;

import org.example.ingestion.job.ChunkWork;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Optional;

/**
 * Claims and updates chunks. The claim uses {@code FOR UPDATE ... SKIP LOCKED} so that
 * concurrent worker pods never grab the same chunk — this is the duplicate-prevention
 * mechanism.
 */
@Service
public class ChunkClaimService {

    private static final String CLAIM_SQL = """
            UPDATE ingestion_chunk
               SET state = 'IN_PROGRESS',
                   claimed_by = ?,
                   lease_expires_at = now() + (? * interval '1 second'),
                   attempts = attempts + 1,
                   started_at = now()
             WHERE id = (
                   SELECT c.id
                     FROM ingestion_chunk c
                     JOIN file_manifest m ON m.id = c.manifest_id
                    WHERE c.state = 'PENDING'
                      AND m.status = 'PROCESSING'
                    ORDER BY c.manifest_id, c.chunk_index
                    FOR UPDATE OF c SKIP LOCKED
                    LIMIT 1)
            RETURNING id, manifest_id, chunk_index, start_line, line_count, attempts, start_byte, end_byte
            """;

    private static final String MANIFEST_SQL =
            "SELECT file_path, file_type FROM file_manifest WHERE id = ?";

    private static final String HAS_WORK_SQL = """
            SELECT EXISTS(
                SELECT 1 FROM ingestion_chunk c
                  JOIN file_manifest m ON m.id = c.manifest_id
                 WHERE c.state = 'PENDING' AND m.status = 'PROCESSING')
            """;

    private static final String COMPLETE_SQL = """
            UPDATE ingestion_chunk
               SET state = 'COMPLETED', records_read = ?, records_written = ?, records_skipped = ?,
                   batch_job_execution_id = ?, completed_at = now(), lease_expires_at = NULL,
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
               SET state = 'FAILED', completed_at = now(), lease_expires_at = NULL, error_message = ?
             WHERE id = ?
            """;

    private final JdbcTemplate jdbc;

    public ChunkClaimService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public boolean hasClaimableWork() {
        return Boolean.TRUE.equals(jdbc.queryForObject(HAS_WORK_SQL, Boolean.class));
    }

    /** Atomically claim the next available chunk, or empty if none. */
    public Optional<ChunkWork> claim(String workerId, int leaseSeconds) {
        List<long[]> claimed = jdbc.query(CLAIM_SQL,
                (rs, n) -> new long[]{
                        rs.getLong("id"), rs.getLong("manifest_id"), rs.getLong("chunk_index"),
                        rs.getLong("start_line"), rs.getLong("line_count"), rs.getLong("attempts"),
                        rs.getLong("start_byte"), rs.getLong("end_byte")},
                workerId, leaseSeconds);
        if (claimed.isEmpty()) {
            return Optional.empty();
        }
        long[] c = claimed.get(0);
        long manifestId = c[1];
        String[] manifest;
        try {
            manifest = jdbc.queryForObject(MANIFEST_SQL,
                    (rs, n) -> new String[]{rs.getString("file_path"), rs.getString("file_type")},
                    manifestId);
        } catch (EmptyResultDataAccessException e) {
            return Optional.empty();
        }
        return Optional.of(new ChunkWork(
                c[0], manifestId, (int) c[2], manifest[0], manifest[1], c[3], (int) c[4], (int) c[5], c[6], c[7]));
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
