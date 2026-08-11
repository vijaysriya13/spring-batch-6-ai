package org.example.ingestion.derivation;

import org.example.ingestion.util.FieldCleansers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Date;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

/**
 * Rebuilds {@code customer_name} — one row per customer/account pair — from the day's
 * {@code customer} and {@code account} partitions, cleansing name fields on the way in.
 *
 * <p>Archive, clear and insert all happen for the chunk's own key range inside one transaction.
 * That keeps the table complete at all times (un-rebuilt ranges hold yesterday's values rather
 * than nothing) and makes a failed chunk roll back cleanly for the reaper to requeue.
 */
@Component
public class CustomerNameDerivation implements Derivation {

    private static final Logger log = LoggerFactory.getLogger(CustomerNameDerivation.class);

    private static final int BATCH = 1_000;

    // Clearing this range's archive first is what makes a re-triggered run idempotent rather
    // than a primary-key violation on (customer_nbr, account_number, processing_date).
    private static final String PURGE_ARCHIVE = """
            DELETE FROM archival_customer_name
             WHERE processing_date = :d
               AND customer_nbr >= :lo AND (:hi IS NULL OR customer_nbr < :hi)
            """;

    private static final String ARCHIVE = """
            INSERT INTO archival_customer_name
                   (customer_nbr, account_number, first_name, middle_name,
                    last_name, full_name, processing_date)
            SELECT  customer_nbr, account_number, first_name, middle_name,
                    last_name, full_name, :d
              FROM  customer_name
             WHERE  customer_nbr >= :lo AND (:hi IS NULL OR customer_nbr < :hi)
            """;

    private static final String CLEAR = """
            DELETE FROM customer_name
             WHERE customer_nbr >= :lo AND (:hi IS NULL OR customer_nbr < :hi)
            """;

    // Both sides carry biz_date, so both are pruned to the day's partition. The JOIN (not
    // LEFT JOIN) means a customer with no account produces no row — account_number is part of
    // the target primary key and so cannot be null.
    private static final String SOURCE = """
            SELECT c.customer_nbr, a.account_id AS account_number,
                   c.first_name, c.middle_name, c.last_name, c.full_name
              FROM customer c
              JOIN account a ON a.customer_id = c.customer_nbr AND a.biz_date = c.biz_date
             WHERE c.biz_date = :d
               AND c.customer_nbr >= :lo AND (:hi IS NULL OR c.customer_nbr < :hi)
            """;

    private static final String INSERT = """
            INSERT INTO customer_name
                   (customer_nbr, account_number, first_name, middle_name, last_name, full_name)
            VALUES (?, ?, ?, ?, ?, ?)
            """;

    private final NamedParameterJdbcTemplate jdbc;

    public CustomerNameDerivation(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public String name() {
        return "customer_name";
    }

    @Override
    @Transactional
    public Result rebuild(DerivationWork w) {
        // rangeEnd is null on the final chunk, so the type must be explicit or the
        // ":hi IS NULL" comparison cannot bind.
        MapSqlParameterSource p = new MapSqlParameterSource()
                .addValue("d", Date.valueOf(w.bizDate()))
                .addValue("lo", w.rangeStart())
                .addValue("hi", w.rangeEnd(), Types.VARCHAR);

        jdbc.update(PURGE_ARCHIVE, p);
        long archived = jdbc.update(ARCHIVE, p);
        jdbc.update(CLEAR, p);

        List<Object[]> batch = new ArrayList<>(BATCH);
        long[] written = {0};

        // Streamed rather than materialised: the row set is bounded by the batch, not the range.
        jdbc.query(SOURCE, p, rs -> {
            batch.add(new Object[]{
                    rs.getString("customer_nbr"),
                    rs.getString("account_number"),
                    FieldCleansers.cleanName(rs.getString("first_name")),
                    FieldCleansers.cleanName(rs.getString("middle_name")),
                    FieldCleansers.cleanName(rs.getString("last_name")),
                    FieldCleansers.cleanName(rs.getString("full_name"))
            });
            if (batch.size() == BATCH) {
                written[0] += flush(batch);
            }
        });
        written[0] += flush(batch);

        log.debug("customer_name [{}, {}) @ {}: archived {}, wrote {}",
                w.rangeStart(), w.rangeEnd(), w.bizDate(), archived, written[0]);
        return new Result(archived, written[0]);
    }

    private long flush(List<Object[]> batch) {
        if (batch.isEmpty()) {
            return 0;
        }
        int n = jdbc.getJdbcTemplate().batchUpdate(INSERT, batch).length;
        batch.clear();
        return n;
    }
}
