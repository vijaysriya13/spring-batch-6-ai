package org.example.orchestrator.datagen;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Random;
import java.util.StringJoiner;

/**
 * Generates a synthetic transaction data file and its control file (active under the
 * {@code datagen-transactions} profile). Produces 200k rows with ~2% deliberately invalid rows,
 * one per defect class, so the worker skip logic can be verified against {@code skipped_row}.
 *
 * <p>Output is a {@code .dat} with no header and no trailer, plus a sibling {@code .ctl}.
 *
 * Run via: run-local\datagen.ps1 -Type transactions
 */
@Component
@Profile("datagen-transactions")
public class TransactionCsvGenerator implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(TransactionCsvGenerator.class);

    private static final String[] TRANSACTION_TYPES = {"DEBIT", "CREDIT", "TRANSFER", "WITHDRAWAL", "DEPOSIT"};
    private static final String[] STATUSES          = {"PENDING", "COMPLETED", "FAILED", "REVERSED"};
    private static final String[] CHANNELS          = {"ATM", "ONLINE", "POS", "MOBILE", "BRANCH"};
    private static final String[] CURRENCIES        = {"USD", "EUR", "GBP", "INR", "AUD"};
    private static final String[] CATEGORIES        = {"GROCERIES", "UTILITIES", "ENTERTAINMENT", "TRAVEL", "DINING", "HEALTH"};
    private static final String[] MERCHANTS         = {"MegaMart", "PowerGrid", "StreamFlix", "JetAir", "FoodCo", "HealthPlus"};

    @Value("${ingestion.orchestrator.datagen.transactions.output-file:${INGESTION_DATA_DIR:./data}/transactions_20260618.dat}")
    private String outputFile;
    @Value("${ingestion.orchestrator.datagen.transactions.record-count:200000}")
    private int recordCount;
    @Value("${ingestion.orchestrator.datagen.transactions.bad-row-percent:2}")
    private int badRowPercent;
    @Value("${ingestion.orchestrator.datagen.transactions.seed:99}")
    private long seed;
    @Value("${ingestion.orchestrator.delimiter:|^|}")
    private String delimiter;
    @Value("${ingestion.orchestrator.control-extension:.ctl}")
    private String controlExtension;
    @Value("${ingestion.orchestrator.control-delimiter:|}")
    private String controlDelimiter;

    @Override
    public void run(ApplicationArguments args) throws Exception {
        Random rnd = new Random(seed);
        Path out = Path.of(outputFile);

        long[] bad = {0};
        Path control = ControlledOutput.write(out, controlExtension, controlDelimiter, w -> {
            for (int i = 1; i <= recordCount; i++) {
                boolean makeBad = rnd.nextInt(100) < badRowPercent;
                if (makeBad) {
                    bad[0]++;
                    w.write(badRow(i, rnd));
                } else {
                    w.write(goodRow(i, rnd));
                }
                w.newLine();
            }
            return recordCount;
        });

        log.info("Generated {} transaction rows ({} valid, {} deliberately invalid) -> {} + {}",
                recordCount, recordCount - bad[0], bad[0],
                out.toAbsolutePath(), control.getFileName());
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
