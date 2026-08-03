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
 * Ingestion job for PURCHASE files. 12-column CSV → {@code purchase} table.
 */
@Component
public class PurchaseIngestionJob extends AbstractIngestionJob<Purchase> {

    private static final int FIELD_COUNT = 12;
    private static final Set<String> VALID_PAYMENT_METHODS = Set.of("CARD", "WALLET", "BANK_TRANSFER");

    // MERGE ... WHEN NOT MATCHED THEN INSERT gives idempotent re-processing (formerly
    // ON CONFLICT (purchase_id) DO NOTHING) and is safe under Spring Batch's array/batch
    // inserts. The 12 bind parameters match preparedStatementSetter()'s column order.
    private static final String INSERT_SQL = """
            MERGE INTO purchase t
            USING (SELECT ? AS purchase_id, ? AS account_id, ? AS product_id, ? AS product_name,
                          ? AS category, ? AS quantity, ? AS unit_price, ? AS total_amount,
                          ? AS purchase_date, ? AS payment_method, ? AS status, ? AS created_at
                   FROM dual) s
               ON (t.purchase_id = s.purchase_id)
            WHEN NOT MATCHED THEN INSERT (
                purchase_id, account_id, product_id, product_name,
                category, quantity, unit_price, total_amount,
                purchase_date, payment_method, status, created_at)
            VALUES (
                s.purchase_id, s.account_id, s.product_id, s.product_name,
                s.category, s.quantity, s.unit_price, s.total_amount,
                s.purchase_date, s.payment_method, s.status, s.created_at)
            """;

    public PurchaseIngestionJob(JobRepository jobRepository,
                                PlatformTransactionManager transactionManager,
                                DataSource dataSource,
                                JdbcTemplate jdbcTemplate,
                                IngestionProperties props,
                                FileSourceFactory fileSourceFactory) {
        super(jobRepository, transactionManager, dataSource, jdbcTemplate, props, fileSourceFactory);
    }

    @Override
    public String fileType() { return "PURCHASE"; }

    @Override
    public String jobName() { return "purchaseIngestionJob"; }

    @Override
    protected String insertSql() { return INSERT_SQL; }

    @Override
    protected Purchase mapAndValidate(RawRow row, String delimiter) {
        String[] t = org.example.ingestion.util.CsvFields.parse(row.rawLine(), delimiter);
        if (t.length != FIELD_COUNT) {
            throw new RowValidationException("WRONG_COLUMN_COUNT");
        }
        if (isBlank(t[0])) throw new RowValidationException("EMPTY_PURCHASE_ID");
        if (isBlank(t[2])) throw new RowValidationException("EMPTY_PRODUCT_ID");

        Integer qty = integer(t[5], "NON_NUMERIC_QUANTITY");
        if (qty != null && qty <= 0) throw new RowValidationException("ZERO_QUANTITY");

        if (!isBlank(t[9]) && !VALID_PAYMENT_METHODS.contains(t[9])) {
            throw new RowValidationException("INVALID_PAYMENT_METHOD");
        }

        Purchase p = new Purchase();
        p.setPurchaseId(t[0]);
        p.setAccountId(t[1]);
        p.setProductId(t[2]);
        p.setProductName(emptyToNull(t[3]));
        p.setCategory(emptyToNull(t[4]));
        p.setQuantity(qty);
        p.setUnitPrice(decimal(t[6], "NON_NUMERIC_UNIT_PRICE"));
        p.setTotalAmount(decimal(t[7], "NON_NUMERIC_TOTAL_AMOUNT"));
        p.setPurchaseDate(date(t[8], "BAD_PURCHASE_DATE", false));
        p.setPaymentMethod(emptyToNull(t[9]));
        p.setStatus(emptyToNull(t[10]));
        p.setCreatedAt(dateTime(t[11], "BAD_CREATED_AT", true));
        return p;
    }

    @Override
    protected ItemPreparedStatementSetter<Purchase> preparedStatementSetter() {
        return (p, ps) -> {
            int i = 1;
            ps.setObject(i++, p.getPurchaseId());
            ps.setObject(i++, p.getAccountId());
            ps.setObject(i++, p.getProductId());
            ps.setObject(i++, p.getProductName());
            ps.setObject(i++, p.getCategory());
            setInt(ps, i++, p.getQuantity());
            setBigDecimal(ps, i++, p.getUnitPrice());
            setBigDecimal(ps, i++, p.getTotalAmount());
            setDate(ps, i++, p.getPurchaseDate());
            ps.setObject(i++, p.getPaymentMethod());
            ps.setObject(i++, p.getStatus());
            setDateTime(ps, i, p.getCreatedAt());
        };
    }

    // ---- parsing helpers ----

    private static boolean isBlank(String s) { return s == null || s.isBlank(); }

    private static String emptyToNull(String s) { return isBlank(s) ? null : s; }

    private static BigDecimal decimal(String s, String reason) {
        if (isBlank(s)) return null;
        try { return new BigDecimal(s.trim()); }
        catch (NumberFormatException e) { throw new RowValidationException(reason, e); }
    }

    private static Integer integer(String s, String reason) {
        if (isBlank(s)) return null;
        try { return Integer.valueOf(s.trim()); }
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

    private static void setInt(PreparedStatement ps, int idx, Integer v) throws java.sql.SQLException {
        if (v == null) ps.setNull(idx, java.sql.Types.INTEGER);
        else ps.setInt(idx, v);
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
