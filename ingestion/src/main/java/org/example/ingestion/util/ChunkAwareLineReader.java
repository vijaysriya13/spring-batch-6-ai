package org.example.ingestion.util;

import org.example.ingestion.job.RawRow;
import org.springframework.batch.infrastructure.item.ExecutionContext;
import org.springframework.batch.infrastructure.item.ItemStreamException;
import org.springframework.batch.infrastructure.item.ItemStreamReader;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

/**
 * Reads exactly {@code lineCount} CSV <em>records</em> from a pre-positioned InputStream.
 *
 * <p>The caller is responsible for seeking/ranging the stream to the chunk's {@code startByte}
 * before construction — this reader performs no header skipping or line seeking. Each
 * emitted {@link RawRow} carries its 1-based data record number (relative to file start,
 * computed from {@code startLine}) for skip reporting.
 *
 * <p><b>RFC-4180 / quote awareness (B1):</b> a record is not the same as a physical line — a
 * quoted field may contain an embedded newline, so one record can span several physical lines.
 * {@link #read()} therefore assembles a full record: it keeps appending physical lines (re-adding
 * the {@code \n} that {@code readLine()} stripped) until the double-quote count is balanced. This
 * matches the orchestrator's quote-aware chunk boundaries, so a record is never split mid-chunk.
 *
 * <p>A fresh instance is built per chunk; it holds no cross-execution state.
 */
public class ChunkAwareLineReader implements ItemStreamReader<RawRow> {

    private final InputStream inputStream;
    private final int lineCount;
    private final long lineNumberOffset;  // startLine - 1; first line returned gets number startLine

    private BufferedReader reader;
    private int remaining;
    private long currentLine;

    public ChunkAwareLineReader(InputStream inputStream, int lineCount, long startLine) {
        this.inputStream = inputStream;
        this.lineCount = lineCount;
        this.lineNumberOffset = startLine - 1;
    }

    @Override
    public void open(ExecutionContext executionContext) throws ItemStreamException {
        reader = new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8));
        remaining = lineCount;
        currentLine = lineNumberOffset;
    }

    @Override
    public RawRow read() {
        if (remaining <= 0) {
            return null;
        }
        try {
            String record = readRecord();
            if (record == null) {
                return null;
            }
            remaining--;
            currentLine++;
            return new RawRow(currentLine, record);
        } catch (IOException e) {
            throw new ItemStreamException("Failed to read chunk record", e);
        }
    }

    /**
     * Reads one full CSV record, joining continuation physical lines while inside a quoted field.
     * A record's quotes are balanced when the running count of {@code "} is even; if it is odd we
     * are mid-quote and the record continues on the next physical line (whose stripped {@code \n}
     * is re-inserted as a literal embedded newline).
     */
    private String readRecord() throws IOException {
        String first = reader.readLine();
        if (first == null) {
            return null;
        }
        StringBuilder record = new StringBuilder(first);
        while (countQuotes(record) % 2 != 0) {
            String next = reader.readLine();
            if (next == null) {
                break; // truncated/malformed final record — emit what we have, validation will judge
            }
            record.append('\n').append(next);
        }
        return record.toString();
    }

    private static int countQuotes(CharSequence s) {
        int count = 0;
        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) == '"') {
                count++;
            }
        }
        return count;
    }

    @Override
    public void update(ExecutionContext executionContext) {
        // stateless across restarts: each attempt re-reads the slice from its startByte
    }

    @Override
    public void close() throws ItemStreamException {
        if (reader != null) {
            try {
                reader.close();
            } catch (IOException e) {
                throw new ItemStreamException("Failed to close chunk reader", e);
            }
        }
    }
}
