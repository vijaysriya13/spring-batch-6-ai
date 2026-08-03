package org.example.ingestion.job;

import org.example.ingestion.configuration.IngestionProperties;
import org.example.ingestion.service.FileSourceFactory;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.infrastructure.item.database.ItemPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Set;

/**
 * Ingestion job for TRANSACTION files. 13-column CSV → {@code financial_transaction} table.
 * Adding this class (plus YAML entry + Flyway migration) is the entire cost of adding
 * a new file type — no changes to any core orchestration or claiming code.
 */
@Component
public class TransactionIngestionJob extends AbstractIngestionJob<Transaction> {

    private static final int FIELD_COUNT = 13;
    private static final Set<String> VALID_STATUSES =
            Set.of("PENDING", "COMPLETED", "FAILED", "REVERSED");

    // Table is `financial_transaction` (`transaction` is an Oracle reserved word). MERGE ...
    // WHEN NOT MATCHED THEN INSERT gives idempotent re-processing (formerly ON CONFLICT
    // (transaction_id) DO NOTHING) and is safe under Spring Batch's array/batch inserts. The
    // 13 bind parameters in the USING clause match preparedStatementSetter()'s column order.
    private static final String INSERT_SQL = """
            MERGE INTO financial_transaction t
            USING (SELECT ? AS transaction_id, ? AS account_id, ? AS transaction_date, ? AS transaction_type,
                          ? AS amount, ? AS currency, ? AS merchant_name, ? AS merchant_category,
                          ? AS description, ? AS reference_number, ? AS status, ? AS channel, ? AS created_at
                   FROM dual) s
               ON (t.transaction_id = s.transaction_id)
            WHEN NOT MATCHED THEN INSERT (
                transaction_id, account_id, transaction_date, transaction_type,
                amount, currency, merchant_name, merchant_category,
                description, reference_number, status, channel, created_at)
            VALUES (
                s.transaction_id, s.account_id, s.transaction_date, s.transaction_type,
                s.amount, s.currency, s.merchant_name, s.merchant_category,
                s.description, s.reference_number, s.status, s.channel, s.created_at)
            """;

    public TransactionIngestionJob(JobRepository jobRepository,
                                   PlatformTransactionManager transactionManager,
                                   DataSource dataSource,
                                   JdbcTemplate jdbcTemplate,
                                   IngestionProperties props,
                                   FileSourceFactory fileSourceFactory) {
        super(jobRepository, transactionManager, dataSource, jdbcTemplate, props, fileSourceFactory);
    }

    @Override
    public String fileType() { return "TRANSACTION"; }

    @Override
    public String jobName() { return "transactionIngestionJob"; }

    @Override
    protected String insertSql() { return INSERT_SQL; }

    @Override
    protected Transaction mapAndValidate(RawRow row, String delimiter) {
        String[] t = org.example.ingestion.util.CsvFields.parse(row.rawLine(), delimiter);
        if (t.length != FIELD_COUNT) {
            throw new RowValidationException("WRONG_COLUMN_COUNT");
        }
        if (isBlank(t[0])) throw new RowValidationException("EMPTY_TRANSACTION_ID");
        if (isBlank(t[1])) throw new RowValidationException("EMPTY_ACCOUNT_ID");
        if (!VALID_STATUSES.contains(t[10])) throw new RowValidationException("INVALID_STATUS");

        Transaction tx = new Transaction();
        tx.setTransactionId(t[0]);
        tx.setAccountId(t[1]);
        tx.setTransactionDate(date(t[2], "BAD_TRANSACTION_DATE", false));
        tx.setTransactionType(emptyToNull(t[3]));
        tx.setAmount(decimal(t[4], "NON_NUMERIC_AMOUNT"));
        tx.setCurrency(emptyToNull(t[5]));
        tx.setMerchantName(emptyToNull(t[6]));
        tx.setMerchantCategory(emptyToNull(t[7]));
        tx.setDescription(emptyToNull(t[8]));
        tx.setReferenceNumber(emptyToNull(t[9]));
        tx.setStatus(t[10]);
        tx.setChannel(emptyToNull(t[11]));
        tx.setCreatedAt(dateTime(t[12], "BAD_CREATED_AT", true));
        return tx;
    }

    @Override
    protected ItemPreparedStatementSetter<Transaction> preparedStatementSetter() {
        return (tx, ps) -> {
            int i = 1;
            ps.setObject(i++, tx.getTransactionId());
            ps.setObject(i++, tx.getAccountId());
            setDate(ps, i++, tx.getTransactionDate());
            ps.setObject(i++, tx.getTransactionType());
            setBigDecimal(ps, i++, tx.getAmount());
            ps.setObject(i++, tx.getCurrency());
            ps.setObject(i++, tx.getMerchantName());
            ps.setObject(i++, tx.getMerchantCategory());
            ps.setObject(i++, tx.getDescription());
            ps.setObject(i++, tx.getReferenceNumber());
            ps.setObject(i++, tx.getStatus());
            ps.setObject(i++, tx.getChannel());
            setDateTime(ps, i, tx.getCreatedAt());
        };
    }

    // ---- parsing helpers (same pattern as AccountIngestionJob) ----

    private static boolean isBlank(String s) { return s == null || s.isBlank(); }

    private static String emptyToNull(String s) { return isBlank(s) ? null : s; }

    private static BigDecimal decimal(String s, String reason) {
        if (isBlank(s)) return null;
        try { return new BigDecimal(s.trim()); }
        catch (NumberFormatException e) { throw new RowValidationException(reason, e); }
    }

    private static LocalDate date(String s, String reason, boolean nullable) {
        if (isBlank(s)) {
            if (nullable) return null;
            throw new RowValidationException(reason);
        }
        try { return LocalDate.parse(s.trim()); }
        catch (Exception e) { throw new RowValidationException(reason, e); }
    }

    private static LocalDateTime dateTime(String s, String reason, boolean nullable) {
        if (isBlank(s)) {
            if (nullable) return null;
            throw new RowValidationException(reason);
        }
        try { return LocalDateTime.parse(s.trim()); }
        catch (Exception e) { throw new RowValidationException(reason, e); }
    }

    private static void setBigDecimal(PreparedStatement ps, int idx, BigDecimal v) throws java.sql.SQLException {
        if (v == null) ps.setNull(idx, java.sql.Types.NUMERIC);
        else ps.setBigDecimal(idx, v);
    }

    private static void setDate(PreparedStatement ps, int idx, LocalDate v) throws java.sql.SQLException {
        if (v == null) ps.setNull(idx, java.sql.Types.DATE);
        else ps.setObject(idx, v);
    }

    private static void setDateTime(PreparedStatement ps, int idx, LocalDateTime v) throws java.sql.SQLException {
        if (v == null) ps.setNull(idx, java.sql.Types.TIMESTAMP);
        else ps.setObject(idx, v);
    }
}
