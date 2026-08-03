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

    @Test
    void assemblesRecordSpanningManyPhysicalLines() {
        // One quoted address field with four embedded newlines: five physical lines, one record.
        String chunk = "7,\"line1\nline2\nline3\nline4\nline5\",ok\n8,plain,ok\n";
        ChunkAwareLineReader reader = new ChunkAwareLineReader(
                new ByteArrayInputStream(chunk.getBytes(StandardCharsets.UTF_8)), 2, 1);
        reader.open(new ExecutionContext());

        assertEquals("7,\"line1\nline2\nline3\nline4\nline5\",ok", reader.read().rawLine());
        assertEquals("8,plain,ok", reader.read().rawLine());   // numbering counts records, not lines
        reader.close();
    }

    @Test
    void treatsEscapedQuotePairAsLiteralNotBoundary() {
        // The "" pairs are escaped literals; the record still ends at this line's newline.
        String chunk = "1,\"say \"\"hi\"\" now\",ok\n2,plain,ok\n";
        ChunkAwareLineReader reader = new ChunkAwareLineReader(
                new ByteArrayInputStream(chunk.getBytes(StandardCharsets.UTF_8)), 2, 1);
        reader.open(new ExecutionContext());

        assertEquals("1,\"say \"\"hi\"\" now\",ok", reader.read().rawLine());
        assertEquals("2,plain,ok", reader.read().rawLine());
        reader.close();
    }

    @Test
    void escapedQuotePairInsideMultiLineRecord() {
        // Escaped quotes AND an embedded newline in the same record: quote state must survive the
        // "" (net no-op) and still see the field as open across the line break.
        String chunk = "3,\"he said \"\"go\"\"\nthen left\",ok\n4,plain,ok\n";
        ChunkAwareLineReader reader = new ChunkAwareLineReader(
                new ByteArrayInputStream(chunk.getBytes(StandardCharsets.UTF_8)), 2, 1);
        reader.open(new ExecutionContext());

        assertEquals("3,\"he said \"\"go\"\"\nthen left\",ok", reader.read().rawLine());
        assertEquals("4,plain,ok", reader.read().rawLine());
        reader.close();
    }

    @Test
    void emitsTruncatedRecordWhenQuoteNeverCloses() {
        // Stray opening quote: the stream ends mid-quote, so the reader emits what it accumulated
        // rather than hanging or dropping it. Validation downstream judges the result.
        String chunk = "5,\"never closed\nmore text\n";
        ChunkAwareLineReader reader = new ChunkAwareLineReader(
                new ByteArrayInputStream(chunk.getBytes(StandardCharsets.UTF_8)), 2, 1);
        reader.open(new ExecutionContext());

        assertEquals("5,\"never closed\nmore text", reader.read().rawLine());
        assertNull(reader.read());              // stream exhausted
        reader.close();
    }
}
