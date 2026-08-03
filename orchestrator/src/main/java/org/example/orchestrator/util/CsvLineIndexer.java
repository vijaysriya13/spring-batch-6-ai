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
 * Scans a CSV once and records the byte offset of each <em>chunk boundary</em> so the file can
 * be split into contiguous record ranges that workers seek to directly.
 *
 * <p><b>RFC-4180 / quote awareness (B1):</b> a record is not the same as a physical line. A field
 * may be wrapped in double quotes and contain the field delimiter or embedded newlines
 * (e.g. {@code "123 Main St\nApt 4"}). We therefore track quote state while scanning and only
 * treat a {@code '\n'} as a record terminator when we are <em>not</em> inside a quoted field.
 * A {@code '"'} toggles quote state; an escaped {@code ""} toggles twice (net no change), which
 * is exactly what we want for boundary detection. This keeps chunk boundaries on true record
 * starts so a quoted embedded newline never splits one record across two chunks.
 *
 * <p>Boundary detection is delimiter-agnostic — only quotes and newlines matter — so a
 * multi-character delimiter such as {@code |^|} needs no special handling here.
 *
 * <p>Data files carry <b>no header and no trailer</b>: every record is a data record. File-level
 * control totals live in the sibling control file (see {@code ControlFileParser}).
 *
 * <p><b>Bounded memory (M3):</b> partitioning only needs the byte offset at every
 * {@code chunkSize}-th record, not one per line. We retain only those boundary offsets, so memory
 * is O(recordCount / chunkSize) instead of O(recordCount) — a 60M-row file costs a few KB here
 * instead of ~1.5 GB.
 *
 * <p><b>Block-buffered read (C1):</b> the scan reads into a byte buffer rather than one byte at a
 * time, which is dramatically faster on multi-GB files.
 */
@Component
public class CsvLineIndexer {

    /** Read buffer size for the scan (64 KiB). */
    private static final int BUFFER_SIZE = 1 << 16;

    /**
     * @param chunkBoundaryOffsets byte offset of the first record of each chunk (one entry per
     *                             chunk: records 0, chunkSize, 2*chunkSize, ...). Empty if no data.
     * @param recordCount          number of data records in the file
     * @param fileLength           total file length in bytes (used as the final chunk's endByte)
     * @param chunkSize            records per chunk used to compute the boundaries
     */
    public record Index(List<Long> chunkBoundaryOffsets, long recordCount, long fileLength,
                        int chunkSize) {
        public long dataLineCount() {
            return recordCount;
        }
    }

    public Index index(Path file, int chunkSize) throws IOException {
        long fileLength = Files.size(file);
        try (InputStream raw = Files.newInputStream(file);
             BufferedInputStream in = new BufferedInputStream(raw, BUFFER_SIZE)) {
            return indexStream(in, fileLength, chunkSize);
        }
    }

    /** Index from an already-open stream (e.g. a COS object). File length is derived from bytes read. */
    public Index index(InputStream in, int chunkSize) throws IOException {
        return indexStream(in, -1, chunkSize);
    }

    private Index indexStream(InputStream in, long knownFileLength, int chunkSize) throws IOException {
        List<Long> boundaryOffsets = new ArrayList<>();

        long pos = 0;               // absolute byte position of the next byte to read
        long recordStart = 0;       // byte offset where the record currently being scanned began
        boolean inQuotes = false;   // are we inside a quoted field right now?
        boolean sawAnyByteOnRecord = false;
        long recordIndex = 0;       // index over the data records completed so far

        byte[] buf = new byte[BUFFER_SIZE];
        int read;
        while ((read = in.read(buf)) != -1) {
            for (int i = 0; i < read; i++) {
                int b = buf[i] & 0xFF;
                if (b == '"') {
                    // Toggle quote state. An escaped "" toggles twice => back to current state,
                    // which is harmless for record-boundary detection.
                    inQuotes = !inQuotes;
                    sawAnyByteOnRecord = true;
                } else if (b == '\n' && !inQuotes) {
                    // End of a record (the '\n' belongs to the line terminator, not the data).
                    onRecordComplete(recordIndex, recordStart, chunkSize, boundaryOffsets);
                    recordIndex++;
                    recordStart = pos + 1;
                    sawAnyByteOnRecord = false;
                } else if (b != '\r') {
                    // '\r' of a CRLF terminator is ignored for "sawAnyByte" purposes so a bare
                    // trailing CRLF does not look like a final record. (Embedded '\n' inside quotes
                    // reaches here — it is record content, not a terminator.)
                    sawAnyByteOnRecord = true;
                }
                pos++;
            }
        }
        // A final record without a trailing newline still counts.
        if (sawAnyByteOnRecord) {
            onRecordComplete(recordIndex, recordStart, chunkSize, boundaryOffsets);
            recordIndex++;
        }

        long fileLength = (knownFileLength >= 0) ? knownFileLength : pos;
        return new Index(boundaryOffsets, recordIndex, fileLength, chunkSize);
    }

    /**
     * Called when the scanner finishes a record that began at {@code recordStart}. Records the
     * offset only at a chunk boundary (record index 0, chunkSize, 2*chunkSize, ...).
     */
    private void onRecordComplete(long recordIndex, long recordStart,
                                  int chunkSize, List<Long> boundaryOffsets) {
        if (recordIndex % chunkSize == 0) {
            boundaryOffsets.add(recordStart);
        }
    }
}
