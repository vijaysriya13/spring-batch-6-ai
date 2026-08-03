package org.example.ingestion.job;

import org.example.ingestion.configuration.IngestionProperties;
import org.example.ingestion.service.FileSourceFactory;
import org.example.ingestion.util.ChunkAwareLineReader;
import org.example.ingestion.util.MetricsListener;
import org.example.ingestion.util.SkipRowListener;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.listener.SkipListener;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.FaultTolerantStepBuilder;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.batch.infrastructure.item.database.JdbcBatchItemWriter;
import org.springframework.batch.infrastructure.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.InputStream;

/**
 * Generic Spring Batch job skeleton for chunk-scoped CSV ingestion. Subclass per CSV type
 * and implement the type-specific mapping/validation and the target insert. A fresh
 * {@link Job} is built per claimed chunk, so readers/listeners hold no shared state.
 *
 * @param <T> the target domain type written to the database
 */
public abstract class AbstractIngestionJob<T> {

    protected final JobRepository jobRepository;
    protected final PlatformTransactionManager transactionManager;
    protected final DataSource dataSource;
    protected final JdbcTemplate jdbcTemplate;
    protected final IngestionProperties props;
    protected final FileSourceFactory fileSourceFactory;

    protected AbstractIngestionJob(JobRepository jobRepository,
                                   PlatformTransactionManager transactionManager,
                                   DataSource dataSource,
                                   JdbcTemplate jdbcTemplate,
                                   IngestionProperties props,
                                   FileSourceFactory fileSourceFactory) {
        this.jobRepository = jobRepository;
        this.transactionManager = transactionManager;
        this.dataSource = dataSource;
        this.jdbcTemplate = jdbcTemplate;
        this.props = props;
        this.fileSourceFactory = fileSourceFactory;
    }

    // ---- extension points ----

    /** The file_type this job handles (matches file_manifest.file_type). */
    public abstract String fileType();

    /** Base job name (a unique runId job parameter makes each chunk run a new instance). */
    public abstract String jobName();

    /** Positional idempotent upsert for the target table (Oracle MERGE ... WHEN NOT MATCHED). */
    protected abstract String insertSql();

    /** Binds a mapped item onto the INSERT statement. */
    protected abstract org.springframework.batch.infrastructure.item.database.ItemPreparedStatementSetter<T> preparedStatementSetter();

    /**
     * Parses and validates one raw row using the file type's {@code delimiter}; throws
     * {@link RowValidationException} to skip it.
     */
    protected abstract T mapAndValidate(RawRow row, String delimiter) throws RowValidationException;

    // ---- job assembly ----

    /** Builds a Spring Batch job scoped to a single claimed chunk. */
    public Job buildJob(ChunkWork work) {
        // Unique per chunk+attempt so each run is its own JobInstance (avoids
        // JobInstanceAlreadyComplete collisions; retries are fresh instances).
        String runKey = work.chunkId() + "-" + System.nanoTime();

        InputStream chunkStream;
        try {
            chunkStream = fileSourceFactory.openChunk(work.filePath(), work.startByte(), work.endByte());
        } catch (IOException e) {
            throw new IllegalStateException("Cannot open chunk " + work.chunkId(), e);
        }
        ChunkAwareLineReader reader = new ChunkAwareLineReader(chunkStream, work.lineCount(), work.startLine());

        // Field delimiter for this file type (from the manifest); default comma if unset. Kept as a
        // String: delimiters are multi-character (e.g. "|^|"), and narrowing to a char would split
        // every row on the first character and fail the whole file with WRONG_COLUMN_COUNT.
        String delimiter = (work.delimiter() != null && !work.delimiter().isEmpty())
                ? work.delimiter() : ",";
        ItemProcessor<RawRow, T> processor = row -> mapAndValidate(row, delimiter);

        JdbcBatchItemWriter<T> writer = new JdbcBatchItemWriterBuilder<T>()
                .dataSource(dataSource)
                .sql(insertSql())
                .itemPreparedStatementSetter(preparedStatementSetter())
                .assertUpdates(false)   // dup-ignore insert may affect 0 rows
                .build();
        writer.afterPropertiesSet();

        SkipRowListener skipListener = new SkipRowListener(jdbcTemplate, work.manifestId(), work.chunkId());
        MetricsListener metricsListener = new MetricsListener(work.manifestId(), work.chunkId(), work.chunkIndex());

        // H3: skip budget is a percentage of this chunk's row count, not a fixed huge number.
        // >this fraction of invalid rows => the file is structurally broken => fail the chunk fast.
        int skipLimit = Math.max(1,
                (int) Math.ceil(work.lineCount() * props.getSkipLimitPercent() / 100.0));

        // H2: retry transient DB faults (deadlock, connection blip) in-place with exponential
        // backoff instead of immediately burning a whole-chunk attempt. Validation failures are
        // skipped (bad data), not retried; everything else still fails the chunk -> requeue.
        ExponentialBackOffPolicy backOff = new ExponentialBackOffPolicy();
        backOff.setInitialInterval(200);     // 200ms
        backOff.setMultiplier(5.0);          // 200ms -> 1s -> 5s
        backOff.setMaxInterval(5_000);

        FaultTolerantStepBuilder<RawRow, T> stepBuilder = new StepBuilder(jobName() + "-step-" + runKey, jobRepository)
                .<RawRow, T>chunk(props.getChunkCommitInterval(), transactionManager)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                .faultTolerant()
                .skip(RowValidationException.class)
                .skipLimit(skipLimit)
                .retry(TransientDataAccessException.class)
                .retryLimit(props.getRetryLimit())
                .backOffPolicy(backOff);
        // Register via typed overloads: the generic listener(Object) does not wire the
        // SkipListener role. SkipRowListener fills both roles (skip callback + beforeStep).
        stepBuilder.listener((SkipListener<RawRow, Object>) skipListener);
        stepBuilder.listener((StepExecutionListener) skipListener);
        stepBuilder.listener((StepExecutionListener) metricsListener);
        Step step = stepBuilder.build();

        return new JobBuilder(jobName() + "-" + runKey, jobRepository)
                .start(step)
                .build();
    }
}
