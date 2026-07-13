package org.example.ingestion.job;

/**
 * A claimed unit of work: a chunk plus the manifest details needed to process it.
 */
public record ChunkWork(
        long chunkId,
        long manifestId,
        int chunkIndex,
        String filePath,
        String fileType,
        long startLine,    // 1-based data line (excludes header); kept for line-number reporting
        int lineCount,
        int attempts,
        long startByte,    // byte offset of the first line in this chunk
        long endByte,      // byte offset of the first byte AFTER this chunk (exclusive)
        String delimiter) {  // field delimiter for this file type (from the manifest)
}
