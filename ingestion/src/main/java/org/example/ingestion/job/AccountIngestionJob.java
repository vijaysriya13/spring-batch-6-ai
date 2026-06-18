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

    private static final int FIELD_COUNT = 36;
    private static final Set<String> VALID_STATUSES = Set.of("ACTIVE", "INACTIVE", "CLOSED", "FROZEN");

    private static final String INSERT_SQL = """
            INSERT INTO account (
                account_id, customer_id, first_name, last_name, email, phone,
                address_line1, address_line2, city, state, postal_code, country,
                account_type, account_status, currency, balance, available_balance,
                credit_limit, interest_rate, open_date, last_activity_date, close_date,
                branch_code, product_code, risk_score, overdraft_limit, is_active,
                is_dormant, kyc_status, tax_id, nationality, date_of_birth,
                employment_status, annual_income, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (account_id) DO NOTHING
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
    protected Account mapAndValidate(RawRow row) {
        String[] t = org.example.ingestion.util.CsvFields.parse(row.rawLine());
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
            setDateTime(ps, i, a.getUpdatedAt());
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

    private static void setBool(PreparedStatement ps, int idx, Boolean v) throws java.sql.SQLException {
        if (v == null) {
            ps.setNull(idx, java.sql.Types.BOOLEAN);
        } else {
            ps.setBoolean(idx, v);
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
