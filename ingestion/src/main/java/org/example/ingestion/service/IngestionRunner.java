package org.example.ingestion.service;

import org.example.ingestion.configuration.IngestionProperties;
import org.example.ingestion.configuration.WorkerIdentity;
import org.example.ingestion.job.AbstractIngestionJob;
import org.example.ingestion.job.ChunkWork;
import org.example.ingestion.job.IngestionJobRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Drains claimable chunks: claim -> resolve the job for the file type -> run a Spring Batch
 * job scoped to the chunk -> record the outcome. Honors the stop flag between chunks and
 * runs at most one drain at a time per pod.
 */
@Service
public class IngestionRunner {

    private static final Logger log = LoggerFactory.getLogger(IngestionRunner.class);

    private final ChunkClaimService claimService;
    private final IngestionJobRegistry registry;
    private final JobOperator jobOperator;
    private final ControlState control;
    private final WorkerIdentity identity;
    private final IngestionProperties props;
    private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "ingestion-drain");
        t.setDaemon(true);
        return t;
    });

    public IngestionRunner(ChunkClaimService claimService,
                           IngestionJobRegistry registry,
                           JobOperator jobOperator,
                           ControlState control,
                           WorkerIdentity identity,
                           IngestionProperties props) {
        this.claimService = claimService;
        this.registry = registry;
        this.jobOperator = jobOperator;
        this.control = control;
        this.identity = identity;
        this.props = props;
    }

    /** Run a drain asynchronously (used by the REST /start and the poll scheduler). */
    public void drainAsync() {
        executor.submit(this::drain);
    }

    /** Claim and process chunks until none remain or a stop is requested. */
    public void drain() {
        if (control.isStopped()) {
            return;
        }
        if (!control.beginDrain()) {
            return; // another drain is already running on this pod
        }
        int processed = 0;
        try {
            while (!control.isStopped()) {
                Optional<ChunkWork> claimed = claimService.claim(identity.get(), props.getLeaseSeconds());
                if (claimed.isEmpty()) {
                    break;
                }
                process(claimed.get());
                processed++;
            }
        } catch (Exception e) {
            log.error("Drain loop aborted: {}", e.getMessage(), e);
        } finally {
            control.endDrain();
            if (processed > 0) {
                log.info("Drain finished; processed {} chunk(s)", processed);
            }
        }
    }

    private void process(ChunkWork work) {
        control.setCurrentChunkId(work.chunkId());
        try {
            AbstractIngestionJob<?> jobDef = registry.forFileType(work.fileType())
                    .orElseThrow(() -> new IllegalStateException("No job registered for file_type " + work.fileType()));

            // A retry of this chunk should not double-record skips from a prior attempt.
            claimService.clearSkippedRows(work.chunkId());

            Job job = jobDef.buildJob(work);
            JobParameters params = new JobParametersBuilder()
                    .addLong("chunkId", work.chunkId())
                    .addLong("runId", System.nanoTime())
                    .addString("filePath", work.filePath())
                    .addString("workerId", identity.get())
                    .toJobParameters();

            log.info("Processing chunk {} (manifest {}, index {}, lines {}..{})",
                    work.chunkId(), work.manifestId(), work.chunkIndex(),
                    work.startLine(), work.startLine() + work.lineCount() - 1);

            JobExecution exec = jobOperator.start(job, params);
            control.setCurrentJobExecutionId(exec.getId());
            handleResult(work, exec);
        } catch (Exception e) {
            log.error("Chunk {} failed to run: {}", work.chunkId(), e.getMessage(), e);
            claimService.markFailedOrRequeue(work.chunkId(), work.attempts(), props.getMaxAttempts(), e.toString());
        } finally {
            control.setCurrentJobExecutionId(null);
            control.setCurrentChunkId(null);
        }
    }

    private void handleResult(ChunkWork work, JobExecution exec) {
        StepExecution se = exec.getStepExecutions().stream().findFirst().orElse(null);
        long read = se != null ? se.getReadCount() : 0;
        long written = se != null ? se.getWriteCount() : 0;
        long skipped = se != null ? se.getSkipCount() : 0;
        BatchStatus status = exec.getStatus();

        if (status == BatchStatus.COMPLETED) {
            claimService.markCompleted(work.chunkId(), read, written, skipped, exec.getId());
            control.setLastMetrics(String.format(
                    "chunk=%d read=%d written=%d skipped=%d", work.chunkId(), read, written, skipped));
        } else if (status == BatchStatus.STOPPED) {
            // Graceful stop: requeue so work resumes via a normal claim once resumed.
            control.setLastStoppedExecutionId(exec.getId());
            claimService.markFailedOrRequeue(work.chunkId(), 0, props.getMaxAttempts(), "stopped by operator");
            log.info("Chunk {} stopped by operator; requeued", work.chunkId());
        } else {
            String err = exec.getAllFailureExceptions().stream().findFirst()
                    .map(Throwable::toString).orElse("job ended with status " + status);
            claimService.markFailedOrRequeue(work.chunkId(), work.attempts(), props.getMaxAttempts(), err);
            log.warn("Chunk {} ended {}: {}", work.chunkId(), status, err);
        }
    }
}
