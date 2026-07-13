package org.example.ingestion.util;

import java.util.ArrayList;
import java.util.List;

/**
 * RFC-4180-aware splitter for a single CSV record into its fields.
 *
 * <p>Replaces the naive {@code line.split(",", -1)} used previously, which mis-parsed any field
 * containing a quoted comma (e.g. a merchant name {@code "Smith, Jr."} was wrongly seen as two
 * columns). The rules implemented here:
 * <ul>
 *   <li>A field may be wrapped in double quotes; commas and newlines inside the quotes are
 *       literal content, not delimiters.</li>
 *   <li>A doubled quote {@code ""} inside a quoted field is an escaped literal {@code "}.</li>
 *   <li>Surrounding quotes are stripped from the returned value (so the DB gets clean data).</li>
 *   <li>Unquoted fields are returned verbatim — so existing unquoted CSVs parse identically.</li>
 * </ul>
 *
 * <p>This must stay consistent with the orchestrator's {@code CsvLineIndexer} record-boundary
 * rule and {@code ChunkAwareLineReader}'s record assembly: all three treat {@code "} as the
 * quote char and {@code ""} as an escape.
 */
public final class CsvFields {

    private CsvFields() {
    }

    /** Split a record on commas (RFC-4180). Kept for callers/tests that assume comma delimiting. */
    public static String[] parse(String record) {
        return parse(record, ',');
    }

    /**
     * Split a record into fields on the given delimiter, honoring RFC-4180 quoting: a delimiter
     * (or newline) inside a quoted field is literal content, {@code ""} is an escaped quote, and
     * surrounding quotes are stripped.
     */
    public static String[] parse(String record, char delimiter) {
        List<String> fields = new ArrayList<>();
        StringBuilder field = new StringBuilder();
        boolean inQuotes = false;
        int n = record.length();

        for (int i = 0; i < n; i++) {
            char c = record.charAt(i);
            if (inQuotes) {
                if (c == '"') {
                    // A second quote means either an escaped "" (literal quote) or the closing quote.
                    if (i + 1 < n && record.charAt(i + 1) == '"') {
                        field.append('"');
                        i++; // consume the escaped pair
                    } else {
                        inQuotes = false; // closing quote
                    }
                } else {
                    field.append(c);
                }
            } else {
                if (c == '"') {
                    inQuotes = true; // opening quote (surrounding quotes are not appended)
                } else if (c == delimiter) {
                    fields.add(field.toString());
                    field.setLength(0);
                } else {
                    field.append(c);
                }
            }
        }
        fields.add(field.toString());
        return fields.toArray(new String[0]);
    }
}
