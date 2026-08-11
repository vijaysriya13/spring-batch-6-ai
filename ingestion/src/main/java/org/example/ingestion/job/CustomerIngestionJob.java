package org.example.ingestion.job;

import org.example.ingestion.configuration.IngestionProperties;
import org.example.ingestion.service.FileSourceFactory;
import org.example.ingestion.util.CsvFields;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.infrastructure.item.database.ItemPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.sql.PreparedStatement;
import java.time.LocalDate;

/**
 * Ingestion job for CUSTOMER files: a 6-field delivery into the append-only {@code customer}
 * table, keyed {@code (customer_nbr, biz_date)}.
 */
@Component
public class CustomerIngestionJob extends AbstractIngestionJob<Customer> {

    private static final int FIELD_COUNT = 6;

    // Insert-only is CORRECT for this table. The key includes biz_date, so each feed date is a
    // new row and a retried chunk re-inserting the same (customer, date) is a no-op. Deferred
    // item H1 — an insert-only MERGE silently discarding updates — cannot apply to a table that
    // is never updated in place.
    private static final String INSERT_SQL = """
            MERGE INTO customer t
            USING (SELECT ? AS customer_nbr, ? AS first_name, ? AS middle_name,
                          ? AS last_name, ? AS full_name, ? AS biz_date
                   FROM dual) s
               ON (t.customer_nbr = s.customer_nbr AND t.biz_date = s.biz_date)
            WHEN NOT MATCHED THEN INSERT (
                customer_nbr, first_name, middle_name, last_name, full_name, biz_date)
            VALUES (
                s.customer_nbr, s.first_name, s.middle_name, s.last_name,
                s.full_name, s.biz_date)
            """;

    public CustomerIngestionJob(JobRepository jobRepository,
                                PlatformTransactionManager transactionManager,
                                DataSource dataSource,
                                JdbcTemplate jdbcTemplate,
                                IngestionProperties props,
                                FileSourceFactory fileSourceFactory) {
        super(jobRepository, transactionManager, dataSource, jdbcTemplate, props, fileSourceFactory);
    }

    @Override
    public String fileType() { return "CUSTOMER"; }

    @Override
    public String jobName() { return "customerIngestionJob"; }

    @Override
    protected String insertSql() { return INSERT_SQL; }

    @Override
    protected Customer mapAndValidate(RawRow row, String delimiter) {
        String[] t = CsvFields.parse(row.rawLine(), delimiter);
        if (t.length != FIELD_COUNT) {
            throw new RowValidationException("WRONG_COLUMN_COUNT");
        }
        if (isBlank(t[0])) throw new RowValidationException("EMPTY_CUSTOMER_NBR");

        Customer c = new Customer();
        c.setCustomerNbr(t[0]);
        c.setFirstName(emptyToNull(t[1]));
        c.setMiddleName(emptyToNull(t[2]));
        c.setLastName(emptyToNull(t[3]));
        // Stored raw: salutations and punctuation are cleansed by the derivation, not here.
        c.setFullName(emptyToNull(t[4]));
        c.setBizDate(date(t[5], "BAD_BIZ_DATE"));
        return c;
    }

    @Override
    protected ItemPreparedStatementSetter<Customer> preparedStatementSetter() {
        return (c, ps) -> {
            int i = 1;
            ps.setObject(i++, c.getCustomerNbr());
            ps.setObject(i++, c.getFirstName());
            ps.setObject(i++, c.getMiddleName());
            ps.setObject(i++, c.getLastName());
            ps.setObject(i++, c.getFullName());
            setDate(ps, i, c.getBizDate());
        };
    }

    // ---- parsing helpers ----

    private static boolean isBlank(String s) { return s == null || s.isBlank(); }

    private static String emptyToNull(String s) { return isBlank(s) ? null : s; }

    /** biz_date is mandatory — it is the key the derivation gate keys off. */
    private static LocalDate date(String s, String reason) {
        if (isBlank(s)) {
            throw new RowValidationException(reason);
        }
        try {
            return LocalDate.parse(s.trim());
        } catch (Exception e) {
            throw new RowValidationException(reason, e);
        }
    }

    private static void setDate(PreparedStatement ps, int idx, LocalDate v) throws java.sql.SQLException {
        if (v == null) ps.setNull(idx, java.sql.Types.DATE);
        else ps.setObject(idx, v);
    }
}
