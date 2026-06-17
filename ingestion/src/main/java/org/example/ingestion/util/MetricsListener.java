package org.example.ingestion.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.batch.core.listener.StepExecutionListener;

/**
 * Logs per-chunk throughput metrics when the step finishes: records read, written, skipped,
 * duration, and rows/second. Constructed per chunk. Persistence of these metrics to the
 * chunk row is done by the IngestionRunner from the returned JobExecution.
 */
public class MetricsListener implements StepExecutionListener {

    private static final Logger log = LoggerFactory.getLogger(MetricsListener.class);

    private final long chunkId;
    private final long manifestId;
    private final int chunkIndex;

    public MetricsListener(long manifestId, long chunkId, int chunkIndex) {
        this.manifestId = manifestId;
        this.chunkId = chunkId;
        this.chunkIndex = chunkIndex;
    }

    @Override
    public ExitStatus afterStep(StepExecution se) {
        long durationMs = 0;
        if (se.getStartTime() != null && se.getEndTime() != null) {
            durationMs = java.time.Duration.between(se.getStartTime(), se.getEndTime()).toMillis();
        }
        long written = se.getWriteCount();
        double seconds = durationMs / 1000.0;
        long throughput = seconds > 0 ? Math.round(written / seconds) : written;

        log.info("manifest={} chunk={} index={} read={} written={} skipped={} durationMs={} throughput={} rec/s",
                manifestId, chunkId, chunkIndex,
                se.getReadCount(), written, se.getSkipCount(), durationMs, throughput);
        return se.getExitStatus();
    }
}
