package org.example.ingestion.service;

import java.io.IOException;
import java.io.InputStream;

/**
 * Abstraction over where chunk data is read from. Implementations are wired by
 * {@code @ConditionalOnProperty(ingestion.worker.file-source)}: LOCAL uses
 * {@link LocalFileSourceFactory} (RandomAccessFile seek); COS uses
 * {@link CosFileSourceFactory} (IBM COS Range GET); AWS uses
 * {@link AwsS3FileSourceFactory} (AWS S3 Range GET).
 */
public interface FileSourceFactory {

    /**
     * Open an InputStream positioned at {@code startByte} and limited to at most
     * {@code endByte - startByte} bytes. The caller closes the stream.
     *
     * @param filePath  local absolute path (LOCAL) or COS object key (COS)
     * @param startByte inclusive byte offset of the first line in the chunk
     * @param endByte   exclusive byte offset (first byte of the next chunk / file length)
     */
    InputStream openChunk(String filePath, long startByte, long endByte) throws IOException;
}
