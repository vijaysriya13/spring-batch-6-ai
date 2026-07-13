package org.example.orchestrator.service;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.configuration.OrchestratorProperties.FileTypeMapping;
import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.ManifestStatus;
import org.example.orchestrator.repository.FileManifestRepository;
import org.example.orchestrator.util.CsvLineIndexer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.DirectoryStream;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/**
 * Scans the shared data directory for CSV files. Supports two modes:
 * <ul>
 *   <li><b>Multi-type</b> (default when {@code ingestion.orchestrator.file-types} is configured):
 *       scans all files, routes each to the first matching glob entry.</li>
 *   <li><b>Single-type fallback</b> (when {@code file-types} is empty): original behaviour —
 *       all files matching {@code file-glob} are treated as {@code file-type}.</li>
 * </ul>
 */
@Service
@ConditionalOnProperty(name = "ingestion.orchestrator.file-source", havingValue = "LOCAL", matchIfMissing = true)
public class LocalFileDiscoveryService implements FileDiscoveryService {

    private static final Logger log = LoggerFactory.getLogger(LocalFileDiscoveryService.class);

    private final OrchestratorProperties props;
    private final FileManifestRepository manifestRepo;
    private final PartitionService partitionService;
    private final CsvLineIndexer lineIndexer;

    public LocalFileDiscoveryService(OrchestratorProperties props,
                                     FileManifestRepository manifestRepo,
                                     PartitionService partitionService,
                                     CsvLineIndexer lineIndexer) {
        this.props = props;
        this.manifestRepo = manifestRepo;
        this.partitionService = partitionService;
        this.lineIndexer = lineIndexer;
    }

    @Override
    public List<FileManifest> scanOnce() {
        Path dir = Path.of(props.getDataDir());
        if (!Files.isDirectory(dir)) {
            log.warn("Data directory {} does not exist; nothing to discover", dir.toAbsolutePath());
            return List.of();
        }

        if (props.getFileTypes().isEmpty()) {
            return scanSingleType(dir);
        }
        return scanMultiType(dir);
    }

    // ---- single-type fallback (original behaviour) ----

    private List<FileManifest> scanSingleType(Path dir) {
        List<FileManifest> created = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, props.getFileGlob())) {
            for (Path file : stream) {
                if (!Files.isRegularFile(file)) continue;
                processFile(file, props.getFileType(), props.getChunkSize(), props.isHasHeader(),
                        props.getDelimiter(), props.isHasTrailer(), created);
            }
        } catch (IOException e) {
            log.error("Failed to scan data directory {}: {}", dir, e.getMessage(), e);
        }
        return created;
    }

    // ---- multi-type path ----

    private List<FileManifest> scanMultiType(Path dir) {
        List<FileManifest> created = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, "*")) {
            for (Path file : stream) {
                if (!Files.isRegularFile(file)) continue;
                FileTypeMapping mapping = resolveMapping(file.getFileName().toString());
                if (mapping == null) {
                    log.debug("No registered type matches {}; skipping", file.getFileName());
                    continue;
                }
                processFile(file, mapping.getType(),
                        props.effectiveChunkSize(mapping), props.effectiveHasHeader(mapping),
                        props.effectiveDelimiter(mapping), props.effectiveHasTrailer(mapping), created);
            }
        } catch (IOException e) {
            log.error("Failed to scan data directory {}: {}", dir, e.getMessage(), e);
        }
        return created;
    }

    private void processFile(Path file, String fileType, int chunkSize, boolean hasHeader,
                             String delimiter, boolean hasTrailer, List<FileManifest> created) {
        try {
            // Single pass (M2): compute the SHA-256 checksum and the chunk-boundary index in one
            // read by streaming the file through a DigestInputStream into the indexer — instead of
            // reading the whole file once to checksum and again to index. Mirrors the COS path.
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            CsvLineIndexer.Index index;
            try (InputStream raw = Files.newInputStream(file);
                 BufferedInputStream buffered = new BufferedInputStream(raw, 1 << 16);
                 DigestInputStream din = new DigestInputStream(buffered, digest)) {
                index = lineIndexer.index(din, hasHeader, hasTrailer, chunkSize);
            }
            String checksum = HexFormat.of().formatHex(digest.digest());

            String fileName = file.getFileName().toString();
            if (manifestRepo.existsByFileNameAndChecksum(fileName, checksum)) {
                log.debug("File {} (checksum {}) already known; skipping", fileName, checksum);
                return;
            }
            FileManifest manifest = new FileManifest();
            manifest.setFileName(fileName);
            manifest.setFilePath(file.toAbsolutePath().toString());
            manifest.setFileType(fileType);
            manifest.setDelimiter(delimiter);
            manifest.setChecksum(checksum);
            manifest.setStatus(ManifestStatus.DISCOVERED);
            manifest = manifestRepo.save(manifest);
            log.info("Discovered new file {} (type={}) -> manifest {}", fileName, fileType, manifest.getId());

            partitionService.partition(manifest, index);
            created.add(manifest);
        } catch (Exception e) {
            log.error("Failed to process file {}: {}", file, e.getMessage(), e);
        }
    }

    private FileTypeMapping resolveMapping(String fileName) {
        for (FileTypeMapping m : props.getFileTypes()) {
            PathMatcher matcher = FileSystems.getDefault().getPathMatcher("glob:" + m.getGlob());
            if (matcher.matches(Path.of(fileName))) {
                return m;
            }
        }
        return null;
    }

}
