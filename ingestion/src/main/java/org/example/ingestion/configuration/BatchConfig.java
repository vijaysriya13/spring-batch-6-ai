package org.example.ingestion.configuration;

import org.springframework.batch.core.configuration.support.DefaultBatchConfiguration;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.repository.support.JobRepositoryFactoryBean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;

/**
 * Owns the Spring Batch infrastructure. Boot 4's {@code BatchAutoConfiguration} is excluded
 * (see application.yml) because it unconditionally registers an in-memory
 * {@code ResourcelessJobRepository} that only retains one execution per JVM and rejects the
 * second job run on a pod ({@code JobInstanceAlreadyCompleteException}).
 *
 * <p>By extending {@link DefaultBatchConfiguration} and overriding {@link #jobRepository()}
 * we get a JDBC-backed, shared repository plus an inherited {@code JobOperator} built on it.
 * The metadata tables are created by the orchestrator's Flyway migration (V2).
 */
@Configuration
public class BatchConfig extends DefaultBatchConfiguration {

    private final DataSource dataSource;
    private final PlatformTransactionManager transactionManager;

    public BatchConfig(DataSource dataSource) {
        this.dataSource = dataSource;
        this.transactionManager = new DataSourceTransactionManager(dataSource);
    }

    @Override
    protected PlatformTransactionManager getTransactionManager() {
        return transactionManager;
    }

    @Override
    public JobRepository jobRepository() {
        try {
            JobRepositoryFactoryBean factory = new JobRepositoryFactoryBean();
            factory.setDataSource(dataSource);
            factory.setTransactionManager(transactionManager);
            factory.setDatabaseType("POSTGRES");
            factory.afterPropertiesSet();
            return factory.getObject();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to build JDBC JobRepository", e);
        }
    }
}
