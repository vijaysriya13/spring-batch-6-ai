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
        long startLine,   // 1-based data line (excludes header)
        int lineCount,
        int attempts) {
}
