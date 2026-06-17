package org.example.orchestrator.service;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.domain.ChunkState;
import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.IngestionChunk;
import org.example.orchestrator.domain.ManifestStatus;
import org.example.orchestrator.repository.FileManifestRepository;
import org.example.orchestrator.repository.IngestionChunkRepository;
import org.example.orchestrator.util.CsvLineIndexer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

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

    public PartitionService(OrchestratorProperties props,
                            FileManifestRepository manifestRepo,
                            IngestionChunkRepository chunkRepo,
                            CsvLineIndexer lineIndexer) {
        this.props = props;
        this.manifestRepo = manifestRepo;
        this.chunkRepo = chunkRepo;
        this.lineIndexer = lineIndexer;
    }

    /** Partition by reading the local file at manifest.filePath. */
    @Transactional
    public void partition(FileManifest manifest) {
        if (manifest.getStatus() != ManifestStatus.DISCOVERED) {
            log.debug("Manifest {} already in status {}; skipping partition",
                    manifest.getId(), manifest.getStatus());
            return;
        }
        try {
            CsvLineIndexer.Index index = lineIndexer.index(Path.of(manifest.getFilePath()), props.isHasHeader());
            doPartition(manifest, index);
        } catch (Exception e) {
            manifest.setStatus(ManifestStatus.FAILED);
            manifest.setErrorMessage("partition failed: " + e.getMessage());
            manifestRepo.save(manifest);
            log.error("Failed to partition manifest {}: {}", manifest.getId(), e.getMessage(), e);
        }
    }

    /** Partition using a pre-computed index (e.g. from a single-pass COS stream read). */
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
        long dataLines = index.dataLineCount();
        List<Long> offsets = index.dataLineByteOffsets();
        int chunkSize = props.getChunkSize();

        List<IngestionChunk> chunks = new ArrayList<>();
        int chunkIndex = 0;
        for (long startIdx = 0; startIdx < dataLines; startIdx += chunkSize, chunkIndex++) {
            long endIdxExclusive = Math.min(startIdx + chunkSize, dataLines);
            int count = (int) (endIdxExclusive - startIdx);

            IngestionChunk chunk = new IngestionChunk();
            chunk.setManifestId(manifest.getId());
            chunk.setChunkIndex(chunkIndex);
            chunk.setStartLine(startIdx + 1);            // 1-based data line
            chunk.setLineCount(count);
            chunk.setStartByte(offsets.get((int) startIdx));
            chunk.setEndByte(endIdxExclusive < dataLines
                    ? offsets.get((int) endIdxExclusive)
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
