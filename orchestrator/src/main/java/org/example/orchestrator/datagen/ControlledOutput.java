package org.example.orchestrator.datagen;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;

/**
 * Writes a data file plus its sibling control file — the delivery format the orchestrator expects.
 * Shared by every generator so the pairing rule lives in one place.
 *
 * <p>The SHA-256 is computed with a {@link DigestOutputStream} as the rows are written, so there is
 * no second pass over a file that may be hundreds of megabytes.
 *
 * <p>The control file is written <b>after</b> the data file is closed, deliberately mirroring how
 * upstream delivers: discovery treats the control file's presence as the signal that the data file
 * is complete, so generating them in this order also exercises that gate.
 */
public final class ControlledOutput {

    private static final DateTimeFormatter FILE_DATE = DateTimeFormatter.ofPattern("yyyyMMdd");

    private ControlledOutput() {
    }

    /** Writes the data rows and returns how many records were written. */
    @FunctionalInterface
    public interface RowWriter {
        long writeRows(BufferedWriter w) throws IOException;
    }

    /**
     * @param dataFile         the data file to write (e.g. {@code ./data/transactions_20260618.dat})
     * @param controlExtension extension of the sibling control file (e.g. {@code .ctl})
     * @param controlDelimiter field delimiter within the control file (e.g. {@code |})
     * @return the control file that was written
     */
    public static Path write(Path dataFile, String controlExtension, String controlDelimiter,
                             RowWriter rows) throws IOException {
        if (dataFile.getParent() != null) {
            Files.createDirectories(dataFile.getParent());
        }

        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }

        long recordCount;
        try (OutputStream raw = Files.newOutputStream(dataFile);
             DigestOutputStream dout = new DigestOutputStream(raw, digest);
             BufferedWriter w = new BufferedWriter(new OutputStreamWriter(dout, StandardCharsets.UTF_8))) {
            recordCount = rows.writeRows(w);
        }
        String checksum = HexFormat.of().formatHex(digest.digest());

        Path controlFile = controlFileFor(dataFile, controlExtension);
        String control = String.join(controlDelimiter,
                LocalDate.now().format(FILE_DATE), Long.toString(recordCount), checksum);
        Files.writeString(controlFile, control + System.lineSeparator(), StandardCharsets.UTF_8);
        return controlFile;
    }

    /** Same basename as the data file, control extension. */
    public static Path controlFileFor(Path dataFile, String controlExtension) {
        String name = dataFile.getFileName().toString();
        int dot = name.lastIndexOf('.');
        String base = (dot >= 0) ? name.substring(0, dot) : name;
        return dataFile.resolveSibling(base + controlExtension);
    }
}
