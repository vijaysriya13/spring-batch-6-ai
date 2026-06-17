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
import org.springframework.jdbc.core.JdbcTemplate;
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

    /** Positional INSERT for the target table; should be idempotent (ON CONFLICT DO NOTHING). */
    protected abstract String insertSql();

    /** Binds a mapped item onto the INSERT statement. */
    protected abstract org.springframework.batch.infrastructure.item.database.ItemPreparedStatementSetter<T> preparedStatementSetter();

    /** Parses and validates one raw row; throws {@link RowValidationException} to skip it. */
    protected abstract T mapAndValidate(RawRow row) throws RowValidationException;

    /** Whether input files carry a header line (skipped by the reader). */
    protected boolean hasHeader() {
        return true;
    }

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

        ItemProcessor<RawRow, T> processor = this::mapAndValidate;

        JdbcBatchItemWriter<T> writer = new JdbcBatchItemWriterBuilder<T>()
                .dataSource(dataSource)
                .sql(insertSql())
                .itemPreparedStatementSetter(preparedStatementSetter())
                .assertUpdates(false)   // ON CONFLICT DO NOTHING may affect 0 rows
                .build();
        writer.afterPropertiesSet();

        SkipRowListener skipListener = new SkipRowListener(jdbcTemplate, work.manifestId(), work.chunkId());
        MetricsListener metricsListener = new MetricsListener(work.manifestId(), work.chunkId(), work.chunkIndex());

        FaultTolerantStepBuilder<RawRow, T> stepBuilder = new StepBuilder(jobName() + "-step-" + runKey, jobRepository)
                .<RawRow, T>chunk(props.getChunkCommitInterval(), transactionManager)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                .faultTolerant()
                .skip(RowValidationException.class)
                .skipLimit(props.getSkipLimit());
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
