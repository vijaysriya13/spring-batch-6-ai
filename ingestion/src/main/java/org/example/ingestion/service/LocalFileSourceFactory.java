package org.example.ingestion.service;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;

/**
 * LOCAL file-source: opens the shared-volume file with {@link RandomAccessFile#seek} to
 * jump directly to {@code startByte} — O(1) regardless of chunk position.
 */
@Component
@ConditionalOnProperty(name = "ingestion.worker.file-source", havingValue = "LOCAL", matchIfMissing = true)
public class LocalFileSourceFactory implements FileSourceFactory {

    @Override
    public InputStream openChunk(String filePath, long startByte, long endByte) throws IOException {
        RandomAccessFile raf = new RandomAccessFile(filePath, "r");
        raf.seek(startByte);
        // Wrap in a delegating InputStream so raf.close() is called on stream close.
        return new BufferedInputStream(new InputStream() {
            @Override public int read() throws IOException { return raf.read(); }
            @Override public int read(byte[] b, int off, int len) throws IOException { return raf.read(b, off, len); }
            @Override public void close() throws IOException { raf.close(); }
        }, 1 << 16);
    }
}
