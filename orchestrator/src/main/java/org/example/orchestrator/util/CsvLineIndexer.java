package org.example.orchestrator.util;

import org.springframework.stereotype.Component;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Scans a CSV once and records the starting byte offset of every line. Used to split a
 * file into contiguous line-range chunks with byte offsets, so workers can seek directly.
 */
@Component
public class CsvLineIndexer {

    /**
     * @param dataLineByteOffsets byte offset where each data line starts (index 0 = first data row)
     * @param fileLength          total file length in bytes
     */
    public record Index(List<Long> dataLineByteOffsets, long fileLength) {
        public long dataLineCount() {
            return dataLineByteOffsets.size();
        }
    }

    public Index index(Path file, boolean hasHeader) throws IOException {
        long fileLength = Files.size(file);
        try (InputStream raw = Files.newInputStream(file);
             BufferedInputStream in = new BufferedInputStream(raw, 1 << 16)) {
            return indexStream(in, hasHeader, fileLength);
        }
    }

    /** Index from an already-open stream (e.g. a COS object). File length is derived from bytes read. */
    public Index index(InputStream in, boolean hasHeader) throws IOException {
        BufferedInputStream bis = (in instanceof BufferedInputStream b) ? b : new BufferedInputStream(in, 1 << 16);
        return indexStream(bis, hasHeader, -1);
    }

    private Index indexStream(BufferedInputStream in, boolean hasHeader, long knownFileLength) throws IOException {
        List<Long> lineStartOffsets = new ArrayList<>();
        long pos = 0;
        long lineStart = 0;
        boolean sawAnyByteOnLine = false;
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                lineStartOffsets.add(lineStart);
                lineStart = pos + 1;
                sawAnyByteOnLine = false;
            } else {
                sawAnyByteOnLine = true;
            }
            pos++;
        }
        // Trailing line without a final newline.
        if (sawAnyByteOnLine) {
            lineStartOffsets.add(lineStart);
        }
        long fileLength = (knownFileLength >= 0) ? knownFileLength : pos;
        int from = hasHeader && !lineStartOffsets.isEmpty() ? 1 : 0;
        List<Long> dataOffsets = new ArrayList<>(lineStartOffsets.subList(from, lineStartOffsets.size()));
        return new Index(dataOffsets, fileLength);
    }
}
