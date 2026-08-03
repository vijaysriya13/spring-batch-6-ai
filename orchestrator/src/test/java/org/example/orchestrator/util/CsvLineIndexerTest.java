package org.example.orchestrator.util;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies the indexer detects RFC-4180 record boundaries (B1) — a quoted delimiter, embedded
 * newlines, and escaped quotes must not create spurious chunk boundaries — and that only
 * chunk-boundary offsets are retained (M3). Data files have no header and no trailer, so every
 * record counts.
 */
class CsvLineIndexerTest {

    private final CsvLineIndexer indexer = new CsvLineIndexer();

    private CsvLineIndexer.Index index(String csv, int chunkSize) throws IOException {
        byte[] bytes = csv.getBytes(StandardCharsets.UTF_8);
        return indexer.index(new ByteArrayInputStream(bytes), chunkSize);
    }

    @Test
    void countsRecordsNotPhysicalLines_withQuotedNewlinesAndEscapes() throws IOException {
        // 4 records. Record 1 contains an embedded newline (spans 2 physical lines);
        // record 2 contains escaped quotes; record 0 a quoted delimiter.
        String csv = ""
                + "1|^|\"Smith|^|Jr.\"|^|ok\n"           // record 0 (quoted delimiter)
                + "2|^|\"multi\nline\"|^|ok\n"           // record 1 (embedded newline)
                + "3|^|\"he said \"\"hi\"\"\"|^|ok\n"    // record 2 (escaped quotes)
                + "4|^|plain|^|ok\n";                    // record 3

        CsvLineIndexer.Index idx = index(csv, 2);

        // 4 records despite 5 physical lines (the embedded newline).
        assertEquals(4, idx.recordCount());
        // chunkSize=2 over 4 records => 2 chunks => 2 boundary offsets (not one per record).
        assertEquals(2, idx.chunkBoundaryOffsets().size());

        byte[] bytes = csv.getBytes(StandardCharsets.UTF_8);
        // Boundary 0 must point at the start of record 0.
        assertTrue(startsWithAt(bytes, idx.chunkBoundaryOffsets().get(0), "1|^|\"Smith"));
        // Boundary 1 must point at the start of record 2 — proving the embedded newline in
        // record 1 did NOT shift the boundary.
        assertTrue(startsWithAt(bytes, idx.chunkBoundaryOffsets().get(1), "3|^|\"he said"));
    }

    @Test
    void handlesTrailingRecordWithoutNewline() throws IOException {
        String csv = "a|^|1\nb|^|2\nc|^|3";   // no trailing newline
        CsvLineIndexer.Index idx = index(csv, 5);
        assertEquals(3, idx.recordCount());
        assertEquals(1, idx.chunkBoundaryOffsets().size());
        assertEquals(0L, idx.chunkBoundaryOffsets().get(0));
        assertEquals(csv.getBytes(StandardCharsets.UTF_8).length, idx.fileLength());
    }

    @Test
    void firstRecordIsCountedNotSkippedAsAHeader() throws IOException {
        // Regression guard for the header-skipping that used to live here: with no header
        // concept, a 3-record file must index 3 records and start chunk 0 at byte 0.
        String csv = "1|^|a\n2|^|b\n3|^|c\n";
        CsvLineIndexer.Index idx = index(csv, 100);
        assertEquals(3, idx.recordCount());
        assertEquals(0L, idx.chunkBoundaryOffsets().get(0));
    }

    @Test
    void everyChunkSizeRecordsStartsANewBoundary() throws IOException {
        String csv = "1|^|a\n2|^|b\n3|^|c\n4|^|d\n5|^|e\n";
        CsvLineIndexer.Index idx = index(csv, 2);
        assertEquals(5, idx.recordCount());
        assertEquals(3, idx.chunkBoundaryOffsets().size());   // ceil(5/2)
    }

    @Test
    void emptyFileYieldsNoRecordsAndNoBoundaries() throws IOException {
        CsvLineIndexer.Index idx = index("", 100);
        assertEquals(0, idx.recordCount());
        assertEquals(0, idx.chunkBoundaryOffsets().size());
    }

    @Test
    void crlfTerminatorsDoNotCreateExtraRecords() throws IOException {
        String csv = "1|^|a\r\n2|^|b\r\n";
        CsvLineIndexer.Index idx = index(csv, 100);
        assertEquals(2, idx.recordCount());
    }

    private static boolean startsWithAt(byte[] bytes, long offset, String expected) {
        byte[] exp = expected.getBytes(StandardCharsets.UTF_8);
        if (offset + exp.length > bytes.length) {
            return false;
        }
        for (int i = 0; i < exp.length; i++) {
            if (bytes[(int) offset + i] != exp[i]) {
                return false;
            }
        }
        return true;
    }
}
