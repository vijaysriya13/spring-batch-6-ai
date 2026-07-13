package org.example.orchestrator.util;

import org.springframework.stereotype.Component;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Scans a CSV once and records the byte offset of each <em>chunk boundary</em> so the file can
 * be split into contiguous record ranges that workers seek to directly.
 *
 * <p><b>RFC-4180 / quote awareness (B1):</b> a CSV <em>record</em> is not the same as a physical
 * line. A field may be wrapped in double quotes and contain commas or embedded newlines
 * (e.g. {@code "123 Main St\nApt 4"}). We therefore track quote state while scanning and only
 * treat a {@code '\n'} as a record terminator when we are <em>not</em> inside a quoted field.
 * A {@code '"'} toggles quote state; an escaped {@code ""} toggles twice (net no change), which
 * is exactly what we want for boundary detection. This keeps chunk boundaries on true record
 * starts so a quoted embedded newline never splits one record across two chunks.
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
     * @param recordCount          number of data records (excludes the header and, when present,
     *                             the trailer)
     * @param fileLength           total file length in bytes (used as the final chunk's endByte)
     * @param chunkSize            records per chunk used to compute the boundaries
     * @param trailerLine          raw text of the trailer (last) record when {@code hasTrailer};
     *                             null otherwise. Used for control-total validation.
     */
    public record Index(List<Long> chunkBoundaryOffsets, long recordCount, long fileLength,
                        int chunkSize, String trailerLine) {
        public long dataLineCount() {
            return recordCount;
        }
    }

    public Index index(Path file, boolean hasHeader, boolean hasTrailer, int chunkSize) throws IOException {
        long fileLength = Files.size(file);
        try (InputStream raw = Files.newInputStream(file);
             BufferedInputStream in = new BufferedInputStream(raw, BUFFER_SIZE)) {
            return indexStream(in, hasHeader, hasTrailer, fileLength, chunkSize);
        }
    }

    /** Index from an already-open stream (e.g. a COS object). File length is derived from bytes read. */
    public Index index(InputStream in, boolean hasHeader, boolean hasTrailer, int chunkSize) throws IOException {
        return indexStream(in, hasHeader, hasTrailer, -1, chunkSize);
    }

    private Index indexStream(InputStream in, boolean hasHeader, boolean hasTrailer,
                              long knownFileLength, int chunkSize) throws IOException {
        List<Long> boundaryOffsets = new ArrayList<>();

        long pos = 0;               // absolute byte position of the next byte to read
        long recordStart = 0;       // byte offset where the record currently being scanned began
        boolean inQuotes = false;   // are we inside a quoted field right now?
        boolean sawAnyByteOnRecord = false;
        long allRecordIndex = 0;    // index over ALL records, including the header
        long dataRecordCount = 0;   // number of data records completed so far

        // Trailer capture: accumulate the CURRENT record's content bytes (only when hasTrailer);
        // at EOF the most-recently-completed record is the trailer. Bounded to one record.
        ByteArrayOutputStream currentRecord = hasTrailer ? new ByteArrayOutputStream() : null;
        byte[] lastRecordBytes = null;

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
                    if (currentRecord != null) currentRecord.write(b);
                } else if (b == '\n' && !inQuotes) {
                    // End of a record (the '\n' belongs to the line terminator, not the data).
                    onRecordComplete(allRecordIndex, recordStart, hasHeader, chunkSize, boundaryOffsets);
                    allRecordIndex++;
                    recordStart = pos + 1;
                    sawAnyByteOnRecord = false;
                    if (currentRecord != null) {
                        lastRecordBytes = currentRecord.toByteArray();
                        currentRecord.reset();
                    }
                } else if (b != '\r') {
                    // '\r' of a CRLF terminator is ignored for "sawAnyByte" purposes so a bare
                    // trailing CRLF does not look like a final record. (Embedded '\n' inside quotes
                    // reaches here — it is record content, not a terminator.)
                    sawAnyByteOnRecord = true;
                    if (currentRecord != null) currentRecord.write(b);
                }
                pos++;
            }
        }
        // A final record without a trailing newline still counts.
        if (sawAnyByteOnRecord) {
            onRecordComplete(allRecordIndex, recordStart, hasHeader, chunkSize, boundaryOffsets);
            allRecordIndex++;
            if (currentRecord != null) {
                lastRecordBytes = currentRecord.toByteArray();
            }
        }

        dataRecordCount = hasHeader ? Math.max(0, allRecordIndex - 1) : allRecordIndex;

        // Exclude the trailer: it is the last completed record, identifiable only now (at EOF).
        // Drop it from the data count and remove any chunk boundary spuriously created for it.
        String trailerLine = null;
        if (hasTrailer && dataRecordCount > 0) {
            long trailerDataIndex = dataRecordCount - 1;   // 0-based data index of the trailer
            dataRecordCount -= 1;
            if (trailerDataIndex % chunkSize == 0 && !boundaryOffsets.isEmpty()) {
                boundaryOffsets.remove(boundaryOffsets.size() - 1);
            }
            if (lastRecordBytes != null) {
                trailerLine = new String(lastRecordBytes, StandardCharsets.UTF_8);
            }
        }

        long fileLength = (knownFileLength >= 0) ? knownFileLength : pos;
        return new Index(boundaryOffsets, dataRecordCount, fileLength, chunkSize, trailerLine);
    }

    /**
     * Called when the scanner finishes a record that began at {@code recordStart}. Records the
     * offset only when this is a data record at a chunk boundary (data index 0, chunkSize, ...).
     */
    private void onRecordComplete(long allRecordIndex, long recordStart, boolean hasHeader,
                                  int chunkSize, List<Long> boundaryOffsets) {
        boolean isHeader = hasHeader && allRecordIndex == 0;
        if (isHeader) {
            return;
        }
        long dataIndex = hasHeader ? allRecordIndex - 1 : allRecordIndex;
        if (dataIndex % chunkSize == 0) {
            boundaryOffsets.add(recordStart);
        }
    }
}
