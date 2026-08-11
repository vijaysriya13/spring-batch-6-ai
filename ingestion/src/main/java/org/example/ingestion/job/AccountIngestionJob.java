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
 * Ingestion job for ACCOUNT files. Implements the 36-field parsing/validation and the
 * insert into the {@code account} table. Adding a new CSV type means adding a sibling of
 * this class — no changes to the claiming/scheduling/recovery machinery.
 */
@Component
public class AccountIngestionJob extends AbstractIngestionJob<Account> {

    private static final int FIELD_COUNT = 37;
    private static final Set<String> VALID_STATUSES = Set.of("ACTIVE", "INACTIVE", "CLOSED", "FROZEN");

    // MERGE ... WHEN NOT MATCHED THEN INSERT makes the load idempotent: a row whose key
    // already exists is silently skipped. Unlike the IGNORE_ROW_ON_DUPKEY_INDEX hint, MERGE is
    // safe under Spring Batch's array/batch inserts. The 37 bind parameters in the USING clause
    // are in the same column order as preparedStatementSetter().
    //
    // The ON clause MUST include biz_date. The table is append-only (one slice per feed date),
    // so matching on account_id alone would find day one's row on day two, insert nothing, and
    // leave the derivation gate waiting forever — a successful-looking load with no new data.
    private static final String INSERT_SQL = """
            MERGE INTO account t
            USING (SELECT ? AS account_id, ? AS customer_id, ? AS first_name, ? AS last_name,
                          ? AS email, ? AS phone, ? AS address_line1, ? AS address_line2,
                          ? AS city, ? AS state, ? AS postal_code, ? AS country,
                          ? AS account_type, ? AS account_status, ? AS currency, ? AS balance,
                          ? AS available_balance, ? AS credit_limit, ? AS interest_rate, ? AS open_date,
                          ? AS last_activity_date, ? AS close_date, ? AS branch_code, ? AS product_code,
                          ? AS risk_score, ? AS overdraft_limit, ? AS is_active, ? AS is_dormant,
                          ? AS kyc_status, ? AS tax_id, ? AS nationality, ? AS date_of_birth,
                          ? AS employment_status, ? AS annual_income, ? AS created_at, ? AS updated_at,
                          ? AS biz_date
                   FROM dual) s
               ON (t.account_id = s.account_id AND t.biz_date = s.biz_date)
            WHEN NOT MATCHED THEN INSERT (
                account_id, customer_id, first_name, last_name, email, phone,
                address_line1, address_line2, city, state, postal_code, country,
                account_type, account_status, currency, balance, available_balance,
                credit_limit, interest_rate, open_date, last_activity_date, close_date,
                branch_code, product_code, risk_score, overdraft_limit, is_active,
                is_dormant, kyc_status, tax_id, nationality, date_of_birth,
                employment_status, annual_income, created_at, updated_at, biz_date)
            VALUES (
                s.account_id, s.customer_id, s.first_name, s.last_name, s.email, s.phone,
                s.address_line1, s.address_line2, s.city, s.state, s.postal_code, s.country,
                s.account_type, s.account_status, s.currency, s.balance, s.available_balance,
                s.credit_limit, s.interest_rate, s.open_date, s.last_activity_date, s.close_date,
                s.branch_code, s.product_code, s.risk_score, s.overdraft_limit, s.is_active,
                s.is_dormant, s.kyc_status, s.tax_id, s.nationality, s.date_of_birth,
                s.employment_status, s.annual_income, s.created_at, s.updated_at, s.biz_date)
            """;

    public AccountIngestionJob(JobRepository jobRepository,
                               PlatformTransactionManager transactionManager,
                               DataSource dataSource,
                               JdbcTemplate jdbcTemplate,
                               IngestionProperties props,
                               FileSourceFactory fileSourceFactory) {
        super(jobRepository, transactionManager, dataSource, jdbcTemplate, props, fileSourceFactory);
    }

    @Override
    public String fileType() {
        return "ACCOUNT";
    }

    @Override
    public String jobName() {
        return "accountIngestionJob";
    }

    @Override
    protected String insertSql() {
        return INSERT_SQL;
    }

    @Override
    protected Account mapAndValidate(RawRow row, String delimiter) {
        String[] t = org.example.ingestion.util.CsvFields.parse(row.rawLine(), delimiter);
        if (t.length != FIELD_COUNT) {
            throw new RowValidationException("WRONG_COLUMN_COUNT");
        }
        if (isBlank(t[0])) {
            throw new RowValidationException("EMPTY_ACCOUNT_ID");
        }
        if (!VALID_STATUSES.contains(t[13])) {
            throw new RowValidationException("BAD_ACCOUNT_STATUS");
        }

        Account a = new Account();
        a.setAccountId(t[0]);
        a.setCustomerId(emptyToNull(t[1]));
        a.setFirstName(emptyToNull(t[2]));
        a.setLastName(emptyToNull(t[3]));
        a.setEmail(emptyToNull(t[4]));
        a.setPhone(emptyToNull(t[5]));
        a.setAddressLine1(emptyToNull(t[6]));
        a.setAddressLine2(emptyToNull(t[7]));
        a.setCity(emptyToNull(t[8]));
        a.setState(emptyToNull(t[9]));
        a.setPostalCode(emptyToNull(t[10]));
        a.setCountry(emptyToNull(t[11]));
        a.setAccountType(emptyToNull(t[12]));
        a.setAccountStatus(t[13]);
        a.setCurrency(emptyToNull(t[14]));
        a.setBalance(decimal(t[15], "NON_NUMERIC_BALANCE"));
        a.setAvailableBalance(decimal(t[16], "NON_NUMERIC_AVAILABLE_BALANCE"));
        a.setCreditLimit(decimal(t[17], "NON_NUMERIC_CREDIT_LIMIT"));
        a.setInterestRate(decimal(t[18], "NON_NUMERIC_INTEREST_RATE"));
        a.setOpenDate(date(t[19], "BAD_OPEN_DATE", false));
        a.setLastActivityDate(date(t[20], "BAD_LAST_ACTIVITY_DATE", true));
        a.setCloseDate(date(t[21], "BAD_CLOSE_DATE", true));
        a.setBranchCode(emptyToNull(t[22]));
        a.setProductCode(emptyToNull(t[23]));
        Integer risk = integer(t[24], "RISK_SCORE_NOT_NUMERIC");
        if (risk != null && (risk < 0 || risk > 100)) {
            throw new RowValidationException("RISK_SCORE_OUT_OF_RANGE");
        }
        a.setRiskScore(risk);
        a.setOverdraftLimit(decimal(t[25], "NON_NUMERIC_OVERDRAFT_LIMIT"));
        a.setIsActive(bool(t[26]));
        a.setIsDormant(bool(t[27]));
        a.setKycStatus(emptyToNull(t[28]));
        a.setTaxId(emptyToNull(t[29]));
        a.setNationality(emptyToNull(t[30]));
        a.setDateOfBirth(date(t[31], "BAD_DATE_OF_BIRTH", true));
        a.setEmploymentStatus(emptyToNull(t[32]));
        a.setAnnualIncome(decimal(t[33], "NON_NUMERIC_ANNUAL_INCOME"));
        a.setCreatedAt(dateTime(t[34], "BAD_CREATED_AT", true));
        a.setUpdatedAt(dateTime(t[35], "BAD_UPDATED_AT", true));
        // Mandatory: biz_date is both the partition key and what the derivation gate keys off.
        a.setBizDate(date(t[36], "BAD_BIZ_DATE", false));
        return a;
    }

    @Override
    protected ItemPreparedStatementSetter<Account> preparedStatementSetter() {
        return (a, ps) -> {
            int i = 1;
            ps.setObject(i++, a.getAccountId());
            ps.setObject(i++, a.getCustomerId());
            ps.setObject(i++, a.getFirstName());
            ps.setObject(i++, a.getLastName());
            ps.setObject(i++, a.getEmail());
            ps.setObject(i++, a.getPhone());
            ps.setObject(i++, a.getAddressLine1());
            ps.setObject(i++, a.getAddressLine2());
            ps.setObject(i++, a.getCity());
            ps.setObject(i++, a.getState());
            ps.setObject(i++, a.getPostalCode());
            ps.setObject(i++, a.getCountry());
            ps.setObject(i++, a.getAccountType());
            ps.setObject(i++, a.getAccountStatus());
            ps.setObject(i++, a.getCurrency());
            setBigDecimal(ps, i++, a.getBalance());
            setBigDecimal(ps, i++, a.getAvailableBalance());
            setBigDecimal(ps, i++, a.getCreditLimit());
            setBigDecimal(ps, i++, a.getInterestRate());
            setDate(ps, i++, a.getOpenDate());
            setDate(ps, i++, a.getLastActivityDate());
            setDate(ps, i++, a.getCloseDate());
            ps.setObject(i++, a.getBranchCode());
            ps.setObject(i++, a.getProductCode());
            setInt(ps, i++, a.getRiskScore());
            setBigDecimal(ps, i++, a.getOverdraftLimit());
            setBool(ps, i++, a.getIsActive());
            setBool(ps, i++, a.getIsDormant());
            ps.setObject(i++, a.getKycStatus());
            ps.setObject(i++, a.getTaxId());
            ps.setObject(i++, a.getNationality());
            setDate(ps, i++, a.getDateOfBirth());
            ps.setObject(i++, a.getEmploymentStatus());
            setBigDecimal(ps, i++, a.getAnnualIncome());
            setDateTime(ps, i++, a.getCreatedAt());
            setDateTime(ps, i++, a.getUpdatedAt());
            setDate(ps, i, a.getBizDate());
        };
    }

    // ---- parsing helpers ----

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static String emptyToNull(String s) {
        return isBlank(s) ? null : s;
    }

    private static BigDecimal decimal(String s, String reason) {
        if (isBlank(s)) {
            return null;
        }
        try {
            return new BigDecimal(s.trim());
        } catch (NumberFormatException e) {
            throw new RowValidationException(reason, e);
        }
    }

    private static Integer integer(String s, String reason) {
        if (isBlank(s)) {
            return null;
        }
        try {
            return Integer.valueOf(s.trim());
        } catch (NumberFormatException e) {
            throw new RowValidationException(reason, e);
        }
    }

    private static LocalDate date(String s, String reason, boolean nullable) {
        if (isBlank(s)) {
            if (nullable) {
                return null;
            }
            throw new RowValidationException(reason);
        }
        try {
            return LocalDate.parse(s.trim());
        } catch (Exception e) {
            throw new RowValidationException(reason, e);
        }
    }

    private static LocalDateTime dateTime(String s, String reason, boolean nullable) {
        if (isBlank(s)) {
            if (nullable) {
                return null;
            }
            throw new RowValidationException(reason);
        }
        try {
            return LocalDateTime.parse(s.trim());
        } catch (Exception e) {
            throw new RowValidationException(reason, e);
        }
    }

    private static Boolean bool(String s) {
        return isBlank(s) ? null : Boolean.valueOf(s.trim());
    }

    private static void setBigDecimal(PreparedStatement ps, int idx, BigDecimal v) throws java.sql.SQLException {
        if (v == null) {
            ps.setNull(idx, java.sql.Types.NUMERIC);
        } else {
            ps.setBigDecimal(idx, v);
        }
    }

    private static void setInt(PreparedStatement ps, int idx, Integer v) throws java.sql.SQLException {
        if (v == null) {
            ps.setNull(idx, java.sql.Types.INTEGER);
        } else {
            ps.setInt(idx, v);
        }
    }

    // The boolean columns are NUMBER(1) in Oracle; setBoolean against a NUMBER column is not
    // reliably supported, so write 1/0 explicitly.
    private static void setBool(PreparedStatement ps, int idx, Boolean v) throws java.sql.SQLException {
        if (v == null) {
            ps.setNull(idx, java.sql.Types.NUMERIC);
        } else {
            ps.setInt(idx, v ? 1 : 0);
        }
    }

    private static void setDate(PreparedStatement ps, int idx, LocalDate v) throws java.sql.SQLException {
        if (v == null) {
            ps.setNull(idx, java.sql.Types.DATE);
        } else {
            ps.setObject(idx, v);
        }
    }

    private static void setDateTime(PreparedStatement ps, int idx, LocalDateTime v) throws java.sql.SQLException {
        if (v == null) {
            ps.setNull(idx, java.sql.Types.TIMESTAMP);
        } else {
            ps.setObject(idx, v);
        }
    }
}
