package org.example.orchestrator.datagen;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Random;
import java.util.StringJoiner;

/**
 * One-time synthetic data generator (active under the {@code datagen} profile). Writes a
 * 100k-row, 36-field account CSV with a configurable percentage of deliberately invalid
 * rows so the worker's skip logic can be exercised. Each defect class is distinct so its
 * count is verifiable in the {@code skipped_row} table.
 */
@Component
@Profile("datagen")
public class AccountCsvGenerator implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(AccountCsvGenerator.class);

    private static final String[] HEADER = {
            "account_id", "customer_id", "first_name", "last_name", "email", "phone",
            "address_line1", "address_line2", "city", "state", "postal_code", "country",
            "account_type", "account_status", "currency", "balance", "available_balance",
            "credit_limit", "interest_rate", "open_date", "last_activity_date", "close_date",
            "branch_code", "product_code", "risk_score", "overdraft_limit", "is_active",
            "is_dormant", "kyc_status", "tax_id", "nationality", "date_of_birth",
            "employment_status", "annual_income", "created_at", "updated_at"
    };

    private static final String[] FIRST_NAMES = {"James", "Mary", "John", "Patricia", "Robert", "Jennifer", "Michael", "Linda", "David", "Elizabeth", "Priya", "Wei", "Mohammed", "Sofia", "Liam"};
    private static final String[] LAST_NAMES = {"Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Patel", "Chen", "Khan", "Nguyen", "Kim", "Singh", "Lopez"};
    private static final String[] CITIES = {"Springfield", "Riverside", "Franklin", "Greenville", "Bristol", "Clinton", "Fairview", "Salem", "Madison", "Georgetown"};
    private static final String[] STATES = {"CA", "TX", "NY", "FL", "IL", "PA", "OH", "GA", "NC", "MI"};
    private static final String[] COUNTRIES = {"US", "CA", "GB", "IN", "AU"};
    private static final String[] ACCOUNT_TYPES = {"CHECKING", "SAVINGS", "CREDIT", "LOAN"};
    private static final String[] ACCOUNT_STATUSES = {"ACTIVE", "INACTIVE", "CLOSED", "FROZEN"};
    private static final String[] CURRENCIES = {"USD", "EUR", "GBP", "INR", "AUD"};
    private static final String[] KYC = {"VERIFIED", "PENDING", "REJECTED"};
    private static final String[] EMPLOYMENT = {"EMPLOYED", "UNEMPLOYED", "SELF_EMPLOYED", "RETIRED", "STUDENT"};

    @Value("${ingestion.orchestrator.datagen.output-file:./data/accounts.csv}")
    private String outputFile;
    @Value("${ingestion.orchestrator.datagen.record-count:100000}")
    private int recordCount;
    @Value("${ingestion.orchestrator.datagen.bad-row-percent:3}")
    private int badRowPercent;
    @Value("${ingestion.orchestrator.datagen.seed:42}")
    private long seed;
    @Value("${ingestion.orchestrator.datagen.account.delimiter:,}")
    private String delimiter;
    @Value("${ingestion.orchestrator.datagen.include-trailer:true}")
    private boolean includeTrailer;

    @Override
    public void run(ApplicationArguments args) throws Exception {
        Random rnd = new Random(seed);
        Path out = Path.of(outputFile);
        if (out.getParent() != null) {
            Files.createDirectories(out.getParent());
        }

        long bad = 0;
        try (BufferedWriter w = Files.newBufferedWriter(out, StandardCharsets.UTF_8)) {
            w.write(String.join(delimiter, HEADER));
            w.newLine();
            for (int i = 1; i <= recordCount; i++) {
                boolean makeBad = rnd.nextInt(100) < badRowPercent;
                if (makeBad) {
                    bad++;
                    w.write(badRow(i, rnd));
                } else {
                    w.write(goodRow(i, rnd));
                }
                w.newLine();
            }
            if (includeTrailer) {
                // Trailer<delim>FileName<delim>RecordCount (data rows only).
                w.write("Trailer" + delimiter + out.getFileName() + delimiter + recordCount);
                w.newLine();
            }
        }
        log.info("Generated {} rows ({} valid, {} deliberately invalid){} -> {}",
                recordCount, recordCount - bad, bad,
                includeTrailer ? " + trailer" : "", out.toAbsolutePath());
    }

    private String goodRow(int i, Random rnd) {
        String[] f = baseFields(i, rnd);
        return join(f);
    }

    /** Produces a row with exactly one defect, chosen at random. */
    private String badRow(int i, Random rnd) {
        String[] f = baseFields(i, rnd);
        int defect = rnd.nextInt(6);
        switch (defect) {
            case 0 -> f[0] = "";                  // EMPTY_ACCOUNT_ID
            case 1 -> f[15] = "abc";              // NON_NUMERIC_BALANCE
            case 2 -> f[19] = "2026-13-45";       // BAD_OPEN_DATE
            case 3 -> f[13] = "ZZZ";              // BAD_ACCOUNT_STATUS
            case 4 -> f[24] = "999";              // RISK_SCORE_OUT_OF_RANGE
            case 5 -> {                           // WRONG_COLUMN_COUNT (extra field)
                String base = join(f);
                return base + delimiter + "EXTRA_FIELD";
            }
        }
        return join(f);
    }

    private String[] baseFields(int i, Random rnd) {
        String first = pick(FIRST_NAMES, rnd);
        String last = pick(LAST_NAMES, rnd);
        LocalDate openDate = LocalDate.of(2000 + rnd.nextInt(24), 1 + rnd.nextInt(12), 1 + rnd.nextInt(28));
        LocalDate lastActivity = openDate.plusDays(rnd.nextInt(2000));
        boolean closed = rnd.nextInt(10) == 0;
        double balance = round2(rnd.nextDouble() * 100_000);
        LocalDateTime now = LocalDateTime.of(2026, 6, 17, rnd.nextInt(24), rnd.nextInt(60), rnd.nextInt(60));

        return new String[]{
                "ACC" + String.format("%09d", i),                 // 1 account_id
                "CUST" + String.format("%08d", rnd.nextInt(900000) + 100000), // 2 customer_id
                first,                                            // 3 first_name
                last,                                             // 4 last_name
                (first + "." + last + i + "@example.com").toLowerCase(), // 5 email
                "+1" + (2000000000L + (long) (rnd.nextDouble() * 7999999999L)), // 6 phone
                (100 + rnd.nextInt(9899)) + " Main St",           // 7 address_line1
                rnd.nextInt(3) == 0 ? "Apt " + (1 + rnd.nextInt(50)) : "", // 8 address_line2
                pick(CITIES, rnd),                                // 9 city
                pick(STATES, rnd),                                // 10 state
                String.format("%05d", rnd.nextInt(100000)),       // 11 postal_code
                pick(COUNTRIES, rnd),                             // 12 country
                pick(ACCOUNT_TYPES, rnd),                         // 13 account_type
                pick(ACCOUNT_STATUSES, rnd),                      // 14 account_status
                pick(CURRENCIES, rnd),                            // 15 currency
                fmt(balance),                                     // 16 balance
                fmt(round2(balance * rnd.nextDouble())),          // 17 available_balance
                fmt(round2(rnd.nextDouble() * 50_000)),           // 18 credit_limit
                String.format("%.4f", rnd.nextDouble() * 0.2),    // 19 interest_rate
                openDate.toString(),                              // 20 open_date
                lastActivity.toString(),                          // 21 last_activity_date
                closed ? lastActivity.plusDays(rnd.nextInt(100)).toString() : "", // 22 close_date
                "BR" + String.format("%04d", rnd.nextInt(9999)),  // 23 branch_code
                "PRD" + String.format("%03d", rnd.nextInt(999)),  // 24 product_code
                String.valueOf(rnd.nextInt(101)),                 // 25 risk_score (0..100)
                fmt(round2(rnd.nextDouble() * 5_000)),            // 26 overdraft_limit
                String.valueOf(!closed),                          // 27 is_active
                String.valueOf(rnd.nextInt(5) == 0),              // 28 is_dormant
                pick(KYC, rnd),                                   // 29 kyc_status
                "TAX" + String.format("%09d", rnd.nextInt(1_000_000_000)), // 30 tax_id
                pick(COUNTRIES, rnd),                             // 31 nationality
                LocalDate.of(1950 + rnd.nextInt(55), 1 + rnd.nextInt(12), 1 + rnd.nextInt(28)).toString(), // 32 dob
                pick(EMPLOYMENT, rnd),                            // 33 employment_status
                fmt(round2(20_000 + rnd.nextDouble() * 180_000)), // 34 annual_income
                now.toString(),                                   // 35 created_at
                now.toString()                                    // 36 updated_at
        };
    }

    private String join(String[] fields) {
        StringJoiner sj = new StringJoiner(delimiter);
        for (String f : fields) {
            sj.add(f);
        }
        return sj.toString();
    }

    private static String pick(String[] arr, Random rnd) {
        return arr[rnd.nextInt(arr.length)];
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    private static String fmt(double v) {
        return String.format("%.2f", v);
    }
}
