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
 * Reads exactly {@code lineCount} lines from a pre-positioned InputStream.
 *
 * <p>The caller is responsible for seeking/ranging the stream to the chunk's {@code startByte}
 * before construction — this reader performs no header skipping or line seeking. Each
 * emitted {@link RawRow} carries its 1-based data line number (relative to file start,
 * computed from {@code startLine}) for skip reporting.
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
            String line = reader.readLine();
            if (line == null) {
                return null;
            }
            remaining--;
            currentLine++;
            return new RawRow(currentLine, line);
        } catch (IOException e) {
            throw new ItemStreamException("Failed to read chunk line", e);
        }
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
