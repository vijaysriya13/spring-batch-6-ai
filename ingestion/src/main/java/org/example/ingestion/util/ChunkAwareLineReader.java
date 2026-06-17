package org.example.ingestion.util;

import org.example.ingestion.job.RawRow;
import org.springframework.batch.infrastructure.item.ExecutionContext;
import org.springframework.batch.infrastructure.item.ItemStreamException;
import org.springframework.batch.infrastructure.item.ItemStreamReader;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Reads exactly the slice of a CSV belonging to one chunk: skips the header (if present)
 * plus {@code startLine - 1} data lines, then emits {@code lineCount} raw lines. Each
 * emitted {@link RawRow} carries its 1-based file line number for skip reporting.
 *
 * <p>A fresh instance is built per chunk, so it holds no cross-execution state.
 */
public class ChunkAwareLineReader implements ItemStreamReader<RawRow> {

    private final Path file;
    private final boolean hasHeader;
    private final long startLine;   // 1-based data line
    private final int lineCount;

    private BufferedReader reader;
    private int remaining;
    private long currentFileLine;   // file line number of the last line returned

    public ChunkAwareLineReader(Path file, boolean hasHeader, long startLine, int lineCount) {
        this.file = file;
        this.hasHeader = hasHeader;
        this.startLine = startLine;
        this.lineCount = lineCount;
    }

    @Override
    public void open(ExecutionContext executionContext) throws ItemStreamException {
        try {
            reader = Files.newBufferedReader(file, StandardCharsets.UTF_8);
            long linesToSkip = (hasHeader ? 1 : 0) + (startLine - 1);
            long skipped = 0;
            while (skipped < linesToSkip) {
                if (reader.readLine() == null) {
                    break;
                }
                skipped++;
            }
            currentFileLine = skipped;   // lines consumed so far
            remaining = lineCount;
        } catch (IOException e) {
            throw new ItemStreamException("Failed to open chunk reader for " + file, e);
        }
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
            currentFileLine++;
            return new RawRow(currentFileLine, line);
        } catch (IOException e) {
            throw new ItemStreamException("Failed to read chunk line in " + file, e);
        }
    }

    @Override
    public void update(ExecutionContext executionContext) {
        // stateless across restarts: each attempt re-reads the slice from the start
    }

    @Override
    public void close() throws ItemStreamException {
        if (reader != null) {
            try {
                reader.close();
            } catch (IOException e) {
                throw new ItemStreamException("Failed to close chunk reader for " + file, e);
            }
        }
    }
}
