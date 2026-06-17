package org.example.orchestrator.service;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.ManifestStatus;
import org.example.orchestrator.repository.FileManifestRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/**
 * Scans the shared data directory for CSV files. Each new file (by name + content
 * checksum) is registered as a {@link FileManifest} and immediately partitioned.
 */
@Service
@ConditionalOnProperty(name = "ingestion.orchestrator.file-source", havingValue = "LOCAL", matchIfMissing = true)
public class LocalFileDiscoveryService implements FileDiscoveryService {

    private static final Logger log = LoggerFactory.getLogger(LocalFileDiscoveryService.class);

    private final OrchestratorProperties props;
    private final FileManifestRepository manifestRepo;
    private final PartitionService partitionService;

    public LocalFileDiscoveryService(OrchestratorProperties props,
                                     FileManifestRepository manifestRepo,
                                     PartitionService partitionService) {
        this.props = props;
        this.manifestRepo = manifestRepo;
        this.partitionService = partitionService;
    }

    @Override
    public List<FileManifest> scanOnce() {
        Path dir = Path.of(props.getDataDir());
        List<FileManifest> created = new ArrayList<>();
        if (!Files.isDirectory(dir)) {
            log.warn("Data directory {} does not exist; nothing to discover", dir.toAbsolutePath());
            return created;
        }

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, props.getFileGlob())) {
            for (Path file : stream) {
                if (!Files.isRegularFile(file)) {
                    continue;
                }
                try {
                    String checksum = sha256(file);
                    String fileName = file.getFileName().toString();
                    if (manifestRepo.existsByFileNameAndChecksum(fileName, checksum)) {
                        log.debug("File {} (checksum {}) already known; skipping", fileName, checksum);
                        continue;
                    }
                    FileManifest manifest = new FileManifest();
                    manifest.setFileName(fileName);
                    manifest.setFilePath(file.toAbsolutePath().toString());
                    manifest.setFileType(props.getFileType());
                    manifest.setChecksum(checksum);
                    manifest.setStatus(ManifestStatus.DISCOVERED);
                    manifest = manifestRepo.save(manifest);
                    log.info("Discovered new file {} -> manifest {}", fileName, manifest.getId());

                    partitionService.partition(manifest);
                    created.add(manifest);
                } catch (Exception e) {
                    log.error("Failed to process file {}: {}", file, e.getMessage(), e);
                }
            }
        } catch (IOException e) {
            log.error("Failed to scan data directory {}: {}", dir, e.getMessage(), e);
        }
        return created;
    }

    private String sha256(Path file) throws IOException {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (InputStream in = Files.newInputStream(file);
                 DigestInputStream din = new DigestInputStream(in, digest)) {
                byte[] buf = new byte[1 << 16];
                while (din.read(buf) != -1) {
                    // consume
                }
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
