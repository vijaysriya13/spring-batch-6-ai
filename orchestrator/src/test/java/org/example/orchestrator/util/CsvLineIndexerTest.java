package org.example.orchestrator.util;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies the indexer detects RFC-4180 record boundaries (B1) — quoted commas, embedded
 * newlines, and escaped quotes must not create spurious chunk boundaries — and that only
 * chunk-boundary offsets are retained (M3).
 */
class CsvLineIndexerTest {

    private final CsvLineIndexer indexer = new CsvLineIndexer();

    private CsvLineIndexer.Index index(String csv, boolean hasHeader, int chunkSize) throws IOException {
        byte[] bytes = csv.getBytes(StandardCharsets.UTF_8);
        return indexer.index(new ByteArrayInputStream(bytes), hasHeader, chunkSize);
    }

    @Test
    void countsRecordsNotPhysicalLines_withQuotedCommasNewlinesAndEscapes() throws IOException {
        // 1 header + 4 data records. Record 1 contains an embedded newline (spans 2 physical
        // lines); record 2 contains escaped quotes; record 0 a quoted comma.
        String csv = ""
                + "id,name,note\n"                       // header
                + "1,\"Smith, Jr.\",ok\n"                // data 0 (quoted comma)
                + "2,\"multi\nline\",ok\n"               // data 1 (embedded newline)
                + "3,\"he said \"\"hi\"\"\",ok\n"        // data 2 (escaped quotes)
                + "4,plain,ok\n";                         // data 3

        CsvLineIndexer.Index idx = index(csv, true, 2);

        // 4 data records despite 5 physical data lines (the embedded newline).
        assertEquals(4, idx.recordCount());
        // chunkSize=2 over 4 records => 2 chunks => 2 boundary offsets (not one per record).
        assertEquals(2, idx.chunkBoundaryOffsets().size());

        byte[] bytes = csv.getBytes(StandardCharsets.UTF_8);
        // Boundary 0 must point at the start of data record 0 ("1,...").
        assertTrue(startsWithAt(bytes, idx.chunkBoundaryOffsets().get(0), "1,\"Smith"));
        // Boundary 1 must point at the start of data record 2 ("3,...") — proving the embedded
        // newline in record 1 did NOT shift the boundary.
        assertTrue(startsWithAt(bytes, idx.chunkBoundaryOffsets().get(1), "3,\"he said"));
    }

    @Test
    void handlesNoHeaderAndTrailingRecordWithoutNewline() throws IOException {
        String csv = "a,1\nb,2\nc,3";   // no header, no trailing newline
        CsvLineIndexer.Index idx = index(csv, false, 5);
        assertEquals(3, idx.recordCount());
        assertEquals(1, idx.chunkBoundaryOffsets().size());
        assertEquals(0L, idx.chunkBoundaryOffsets().get(0));
        assertEquals(csv.getBytes(StandardCharsets.UTF_8).length, idx.fileLength());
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
