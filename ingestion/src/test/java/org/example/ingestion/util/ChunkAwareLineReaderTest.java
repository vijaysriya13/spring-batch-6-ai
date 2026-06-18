package org.example.ingestion.util;

import org.example.ingestion.job.RawRow;
import org.junit.jupiter.api.Test;
import org.springframework.batch.infrastructure.item.ExecutionContext;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Verifies the reader assembles multi-physical-line records by quote balance (B1). */
class ChunkAwareLineReaderTest {

    @Test
    void assemblesRecordWithEmbeddedNewlineAsSingleRow() {
        // Record 1 spans two physical lines (quoted embedded newline); record 2 is normal.
        String chunk = "2,\"multi\nline\",ok\n3,plain,ok\n";
        ChunkAwareLineReader reader = new ChunkAwareLineReader(
                new ByteArrayInputStream(chunk.getBytes(StandardCharsets.UTF_8)), 2, 5);
        reader.open(new ExecutionContext());

        RawRow first = reader.read();
        assertEquals("2,\"multi\nline\",ok", first.rawLine());
        assertEquals(5, first.lineNumber());   // startLine carried through

        RawRow second = reader.read();
        assertEquals("3,plain,ok", second.rawLine());
        assertEquals(6, second.lineNumber());

        assertNull(reader.read());              // only lineCount records emitted
        reader.close();
    }

    @Test
    void stopsAfterLineCountRecords() {
        String chunk = "a,1\nb,2\nc,3\n";
        ChunkAwareLineReader reader = new ChunkAwareLineReader(
                new ByteArrayInputStream(chunk.getBytes(StandardCharsets.UTF_8)), 2, 1);
        reader.open(new ExecutionContext());
        assertEquals("a,1", reader.read().rawLine());
        assertEquals("b,2", reader.read().rawLine());
        assertNull(reader.read());              // 3rd record not read (lineCount=2)
        reader.close();
    }
}
