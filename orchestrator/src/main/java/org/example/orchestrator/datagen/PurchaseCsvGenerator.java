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
 * Generates a synthetic purchase data file and its control file (active under the
 * {@code datagen-purchases} profile). Produces 50k rows with ~2% deliberately invalid rows, one
 * per defect class.
 *
 * <p>Output is a {@code .dat} with no header and no trailer, plus a sibling {@code .ctl}.
 *
 * Run via: run-local\datagen.ps1 -Type purchases
 */
@Component
@Profile("datagen-purchases")
public class PurchaseCsvGenerator implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(PurchaseCsvGenerator.class);

    private static final String[] PAYMENT_METHODS  = {"CARD", "WALLET", "BANK_TRANSFER"};
    private static final String[] STATUSES         = {"PENDING", "COMPLETED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"};
    private static final String[] CATEGORIES       = {"ELECTRONICS", "CLOTHING", "BOOKS", "HOME", "SPORTS", "FOOD"};
    private static final String[] PRODUCTS         = {"Laptop", "Shirt", "Novel", "Blender", "Racket", "Coffee Beans"};

    @Value("${ingestion.orchestrator.datagen.purchases.output-file:${INGESTION_DATA_DIR:./data}/purchases_20260618.dat}")
    private String outputFile;
    @Value("${ingestion.orchestrator.datagen.purchases.record-count:50000}")
    private int recordCount;
    @Value("${ingestion.orchestrator.datagen.purchases.bad-row-percent:2}")
    private int badRowPercent;
    @Value("${ingestion.orchestrator.datagen.purchases.seed:77}")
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

        log.info("Generated {} purchase rows ({} valid, {} deliberately invalid) -> {} + {}",
                recordCount, recordCount - bad[0], bad[0],
                out.toAbsolutePath(), control.getFileName());
    }

    private String goodRow(int i, Random rnd) {
        return join(baseFields(i, rnd));
    }

    private String badRow(int i, Random rnd) {
        String[] f = baseFields(i, rnd);
        int defect = (i % 6);
        switch (defect) {
            case 0 -> f[0] = "";                        // EMPTY_PURCHASE_ID
            case 1 -> f[2] = "";                        // EMPTY_PRODUCT_ID
            case 2 -> f[5] = "0";                       // ZERO_QUANTITY
            case 3 -> f[9] = "GIFT_CARD";               // INVALID_PAYMENT_METHOD
            case 4 -> f[8] = "2026-13-99";              // BAD_PURCHASE_DATE
            case 5 -> {                                  // WRONG_COLUMN_COUNT
                return join(f) + delimiter + "EXTRA";
            }
        }
        return join(f);
    }

    private String[] baseFields(int i, Random rnd) {
        int qty = 1 + rnd.nextInt(20);
        double unitPrice = Math.round((rnd.nextDouble() * 999.99 + 0.50) * 100.0) / 100.0;
        double total = Math.round(qty * unitPrice * 100.0) / 100.0;
        LocalDate purchaseDate = LocalDate.of(2024 + rnd.nextInt(3), 1 + rnd.nextInt(12), 1 + rnd.nextInt(28));
        LocalDateTime now = LocalDateTime.of(2026, 6, 18, rnd.nextInt(24), rnd.nextInt(60), rnd.nextInt(60));
        int prodIndex = rnd.nextInt(PRODUCTS.length);

        return new String[]{
                "PUR" + String.format("%011d", i),                     // purchase_id
                "ACC" + String.format("%09d", rnd.nextInt(900000) + 1),// account_id
                "PROD" + String.format("%07d", rnd.nextInt(9_000_000) + 1_000_000), // product_id
                PRODUCTS[prodIndex],                                    // product_name
                CATEGORIES[prodIndex],                                  // category
                String.valueOf(qty),                                    // quantity
                String.format("%.4f", unitPrice),                       // unit_price
                String.format("%.4f", total),                           // total_amount
                purchaseDate.toString(),                                // purchase_date
                pick(PAYMENT_METHODS, rnd),                             // payment_method
                pick(STATUSES, rnd),                                    // status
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
