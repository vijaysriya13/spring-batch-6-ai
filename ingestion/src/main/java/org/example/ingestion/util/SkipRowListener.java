package org.example.ingestion.util;

import org.example.ingestion.job.RawRow;
import org.example.ingestion.job.RowValidationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.batch.core.listener.SkipListener;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Persists every skipped row to {@code skipped_row} with its reason, line number, raw text,
 * and the owning job execution. Constructed per chunk.
 */
public class SkipRowListener implements SkipListener<RawRow, Object>, StepExecutionListener {

    private static final Logger log = LoggerFactory.getLogger(SkipRowListener.class);

    private static final String INSERT_SQL = """
            INSERT INTO skipped_row
                (manifest_id, chunk_id, batch_job_execution_id, line_number, raw_line, reason)
            VALUES (?, ?, ?, ?, ?, ?)
            """;

    private final JdbcTemplate jdbc;
    private final long manifestId;
    private final long chunkId;
    private Long jobExecutionId;

    public SkipRowListener(JdbcTemplate jdbc, long manifestId, long chunkId) {
        this.jdbc = jdbc;
        this.manifestId = manifestId;
        this.chunkId = chunkId;
    }

    @Override
    public void beforeStep(StepExecution stepExecution) {
        this.jobExecutionId = stepExecution.getJobExecutionId();
    }

    @Override
    public void onSkipInProcess(RawRow item, Throwable t) {
        record(item.lineNumber(), item.rawLine(), reasonOf(t));
    }

    @Override
    public void onSkipInRead(Throwable t) {
        record(null, null, reasonOf(t));
    }

    @Override
    public void onSkipInWrite(Object item, Throwable t) {
        record(null, String.valueOf(item), reasonOf(t));
    }

    private void record(Long lineNumber, String rawLine, String reason) {
        try {
            jdbc.update(INSERT_SQL, manifestId, chunkId, jobExecutionId, lineNumber, rawLine, reason);
        } catch (Exception e) {
            log.error("Failed to record skipped row (chunk {}, line {}): {}", chunkId, lineNumber, e.getMessage());
        }
    }

    private static String reasonOf(Throwable t) {
        if (t instanceof RowValidationException rve) {
            return rve.getReason();
        }
        Throwable cause = t.getCause();
        if (cause instanceof RowValidationException rve) {
            return rve.getReason();
        }
        return t.getClass().getSimpleName();
    }
}
