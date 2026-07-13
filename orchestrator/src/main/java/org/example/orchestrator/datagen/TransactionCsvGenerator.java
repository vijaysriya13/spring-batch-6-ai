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
 * Generates a synthetic transaction CSV (active under the {@code datagen-transactions} profile).
 * Produces 200k rows with ~2% deliberately invalid rows, one per defect class, so the
 * worker skip logic can be verified against {@code skipped_row}.
 *
 * Run via: docker compose run --rm -e SPRING_PROFILES_ACTIVE=datagen-transactions orchestrator
 */
@Component
@Profile("datagen-transactions")
public class TransactionCsvGenerator implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(TransactionCsvGenerator.class);

    private static final String[] HEADER = {
            "transaction_id", "account_id", "transaction_date", "transaction_type",
            "amount", "currency", "merchant_name", "merchant_category",
            "description", "reference_number", "status", "channel", "created_at"
    };

    private static final String[] TRANSACTION_TYPES = {"DEBIT", "CREDIT", "TRANSFER", "WITHDRAWAL", "DEPOSIT"};
    private static final String[] STATUSES          = {"PENDING", "COMPLETED", "FAILED", "REVERSED"};
    private static final String[] CHANNELS          = {"ATM", "ONLINE", "POS", "MOBILE", "BRANCH"};
    private static final String[] CURRENCIES        = {"USD", "EUR", "GBP", "INR", "AUD"};
    private static final String[] CATEGORIES        = {"GROCERIES", "UTILITIES", "ENTERTAINMENT", "TRAVEL", "DINING", "HEALTH"};
    private static final String[] MERCHANTS         = {"MegaMart", "PowerGrid", "StreamFlix", "JetAir", "FoodCo", "HealthPlus"};

    @Value("${ingestion.orchestrator.datagen.transactions.output-file:${INGESTION_DATA_DIR:./data}/transactions_20260618.csv}")
    private String outputFile;
    @Value("${ingestion.orchestrator.datagen.transactions.record-count:200000}")
    private int recordCount;
    @Value("${ingestion.orchestrator.datagen.transactions.bad-row-percent:2}")
    private int badRowPercent;
    @Value("${ingestion.orchestrator.datagen.transactions.seed:99}")
    private long seed;
    @Value("${ingestion.orchestrator.datagen.transactions.delimiter:|}")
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
                w.write("Trailer" + delimiter + out.getFileName() + delimiter + recordCount);
                w.newLine();
            }
        }
        log.info("Generated {} transaction rows ({} valid, {} deliberately invalid){} -> {}",
                recordCount, recordCount - bad, bad,
                includeTrailer ? " + trailer" : "", out.toAbsolutePath());
    }

    private String goodRow(int i, Random rnd) {
        return join(baseFields(i, rnd));
    }

    private String badRow(int i, Random rnd) {
        String[] f = baseFields(i, rnd);
        // Six distinct defect classes, chosen round-robin (not random) so each class appears ~evenly.
        int defect = (i % 6);
        switch (defect) {
            case 0 -> f[0] = "";                        // EMPTY_TRANSACTION_ID
            case 1 -> f[1] = "";                        // EMPTY_ACCOUNT_ID
            case 2 -> f[4] = "not-a-number";            // NON_NUMERIC_AMOUNT
            case 3 -> f[2] = "9999-99-99";              // BAD_TRANSACTION_DATE
            case 4 -> f[10] = "INVALID_STATUS";         // INVALID_STATUS
            case 5 -> {                                  // WRONG_COLUMN_COUNT
                return join(f) + delimiter + "EXTRA";
            }
        }
        return join(f);
    }

    private String[] baseFields(int i, Random rnd) {
        LocalDate txDate = LocalDate.of(2024 + rnd.nextInt(3), 1 + rnd.nextInt(12), 1 + rnd.nextInt(28));
        LocalDateTime now = LocalDateTime.of(2026, 6, 18, rnd.nextInt(24), rnd.nextInt(60), rnd.nextInt(60));
        double amount = Math.round((rnd.nextDouble() * 9999.99 + 0.01) * 100.0) / 100.0;

        return new String[]{
                "TXN" + String.format("%011d", i),                     // transaction_id
                "ACC" + String.format("%09d", rnd.nextInt(900000) + 1),// account_id
                txDate.toString(),                                      // transaction_date
                pick(TRANSACTION_TYPES, rnd),                          // transaction_type
                String.format("%.4f", amount),                         // amount
                pick(CURRENCIES, rnd),                                  // currency
                pick(MERCHANTS, rnd),                                   // merchant_name
                pick(CATEGORIES, rnd),                                  // merchant_category
                "Transaction ref " + i,                                // description
                "REF" + String.format("%010d", rnd.nextInt(1_000_000_000)), // reference_number
                pick(STATUSES, rnd),                                    // status
                pick(CHANNELS, rnd),                                    // channel
                now.toString()                                          // created_at
        };
    }

    private String join(String[] fields) {
        StringJoiner sj = new StringJoiner(delimiter);
        for (String f : fields) sj.add(f);
        return sj.toString();
    }

    private static String pick(String[] arr, Random rnd) {
        return arr[rnd.nextInt(arr.length)];
    }
}
