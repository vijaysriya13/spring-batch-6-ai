package org.example.orchestrator.service;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.domain.ChunkState;
import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.IngestionChunk;
import org.example.orchestrator.domain.ManifestStatus;
import org.example.orchestrator.repository.FileManifestRepository;
import org.example.orchestrator.repository.IngestionChunkRepository;
import org.example.orchestrator.util.CsvLineIndexer;
import org.example.orchestrator.util.TrailerValidator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Splits a file into contiguous line-range chunks (PENDING) and flips the manifest to
 * PROCESSING — the signal workers poll on. Idempotent: a re-partition of an already
 * partitioned manifest is a no-op.
 */
@Service
public class PartitionService {

    private static final Logger log = LoggerFactory.getLogger(PartitionService.class);

    private final OrchestratorProperties props;
    private final FileManifestRepository manifestRepo;
    private final IngestionChunkRepository chunkRepo;
    private final CsvLineIndexer lineIndexer;
    private final TrailerValidator trailerValidator;

    public PartitionService(OrchestratorProperties props,
                            FileManifestRepository manifestRepo,
                            IngestionChunkRepository chunkRepo,
                            CsvLineIndexer lineIndexer,
                            TrailerValidator trailerValidator) {
        this.props = props;
        this.manifestRepo = manifestRepo;
        this.chunkRepo = chunkRepo;
        this.lineIndexer = lineIndexer;
        this.trailerValidator = trailerValidator;
    }

    /** Partition using global props defaults (chunkSize + hasHeader + hasTrailer). */
    @Transactional
    public void partition(FileManifest manifest) {
        partition(manifest, props.getChunkSize(), props.isHasHeader(), props.isHasTrailer());
    }

    /** Partition a local file with per-type chunkSize/hasHeader/hasTrailer (indexes from its path). */
    @Transactional
    public void partition(FileManifest manifest, int chunkSize, boolean hasHeader, boolean hasTrailer) {
        if (manifest.getStatus() != ManifestStatus.DISCOVERED) {
            log.debug("Manifest {} already in status {}; skipping partition",
                    manifest.getId(), manifest.getStatus());
            return;
        }
        try {
            CsvLineIndexer.Index index =
                    lineIndexer.index(Path.of(manifest.getFilePath()), hasHeader, hasTrailer, chunkSize);
            doPartition(manifest, index);
        } catch (Exception e) {
            manifest.setStatus(ManifestStatus.FAILED);
            manifest.setErrorMessage("partition failed: " + e.getMessage());
            manifestRepo.save(manifest);
            log.error("Failed to partition manifest {}: {}", manifest.getId(), e.getMessage(), e);
        }
    }

    /**
     * Partition using a pre-computed index (the single-pass path used by both discovery services).
     * The index already carries its {@code chunkSize}, so no separate parameter is needed.
     */
    @Transactional
    public void partition(FileManifest manifest, CsvLineIndexer.Index index) {
        if (manifest.getStatus() != ManifestStatus.DISCOVERED) {
            log.debug("Manifest {} already in status {}; skipping partition",
                    manifest.getId(), manifest.getStatus());
            return;
        }
        try {
            doPartition(manifest, index);
        } catch (Exception e) {
            manifest.setStatus(ManifestStatus.FAILED);
            manifest.setErrorMessage("partition failed: " + e.getMessage());
            manifestRepo.save(manifest);
            log.error("Failed to partition manifest {}: {}", manifest.getId(), e.getMessage(), e);
        }
    }

    private void doPartition(FileManifest manifest, CsvLineIndexer.Index index) {
        long dataLines = index.recordCount();

        // Control-total check: if this file type carries a trailer, its declared record count must
        // match the indexed data-record count, else the file is incomplete/corrupt — fail it and
        // dispatch no work.
        if (props.hasTrailerForType(manifest.getFileType())) {
            Optional<String> error = trailerValidator.validate(
                    index.trailerLine(), manifest.getDelimiter(), dataLines);
            if (error.isPresent()) {
                manifest.setStatus(ManifestStatus.FAILED);
                manifest.setErrorMessage(error.get());
                manifest.setCompletedAt(Instant.now());
                manifestRepo.save(manifest);
                log.error("Manifest {} ({}) rejected: {}",
                        manifest.getId(), manifest.getFileName(), error.get());
                return;
            }
        }

        int chunkSize = index.chunkSize();
        // One boundary offset per chunk: the byte offset of records 0, chunkSize, 2*chunkSize, ...
        List<Long> boundaries = index.chunkBoundaryOffsets();

        List<IngestionChunk> chunks = new ArrayList<>();
        for (int chunkIndex = 0; chunkIndex < boundaries.size(); chunkIndex++) {
            long startIdx = (long) chunkIndex * chunkSize;                 // 0-based data record index
            long endIdxExclusive = Math.min(startIdx + chunkSize, dataLines);
            int count = (int) (endIdxExclusive - startIdx);

            IngestionChunk chunk = new IngestionChunk();
            chunk.setManifestId(manifest.getId());
            chunk.setChunkIndex(chunkIndex);
            chunk.setStartLine(startIdx + 1);            // 1-based data record number
            chunk.setLineCount(count);
            chunk.setStartByte(boundaries.get(chunkIndex));
            // endByte is the next chunk's start, or the file end for the last chunk.
            chunk.setEndByte(chunkIndex + 1 < boundaries.size()
                    ? boundaries.get(chunkIndex + 1)
                    : index.fileLength());
            chunk.setState(ChunkState.PENDING);
            chunks.add(chunk);
        }
        chunkRepo.saveAll(chunks);

        manifest.setTotalLines(dataLines);
        manifest.setTotalChunks(chunks.size());
        manifest.setPartitionedAt(Instant.now());
        manifest.setStatus(ManifestStatus.PROCESSING);
        manifestRepo.save(manifest);

        log.info("Partitioned manifest {} ({}) into {} chunks of up to {} rows ({} data rows)",
                manifest.getId(), manifest.getFileName(), chunks.size(), chunkSize, dataLines);
    }
}
