package org.example.orchestrator.service;

import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.service.ManifestIngestor.Routing;
import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.configuration.RequiresDatabase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Scans the shared data directory for data files, each of which must be accompanied by a sibling
 * control file of the same basename (e.g. {@code transactions_20260618.dat} +
 * {@code transactions_20260618.ctl}).
 *
 * <p>The control file doubles as the <b>readiness signal</b>: upstream writes it last, so a data
 * file with no control file yet is a delivery still in flight. Such files are skipped and picked
 * up on a later scan rather than being indexed half-written.
 */
@Service
@ConditionalOnProperty(name = "ingestion.orchestrator.file-source", havingValue = "LOCAL", matchIfMissing = true)
@RequiresDatabase
public class LocalFileDiscoveryService implements FileDiscoveryService {

    private static final Logger log = LoggerFactory.getLogger(LocalFileDiscoveryService.class);

    private final OrchestratorProperties props;
    private final ManifestIngestor ingestor;

    public LocalFileDiscoveryService(OrchestratorProperties props, ManifestIngestor ingestor) {
        this.props = props;
        this.ingestor = ingestor;
    }

    @Override
    public List<FileManifest> scanOnce() {
        Path dir = Path.of(props.getDataDir());
        if (!Files.isDirectory(dir)) {
            log.warn("Data directory {} does not exist; nothing to discover", dir.toAbsolutePath());
            return List.of();
        }

        List<FileManifest> created = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, "*")) {
            for (Path file : stream) {
                if (!Files.isRegularFile(file)) continue;
                processFile(file, created);
            }
        } catch (IOException e) {
            log.error("Failed to scan data directory {}: {}", dir, e.getMessage(), e);
        }
        return created;
    }

    private void processFile(Path dataFile, List<FileManifest> created) {
        String fileName = dataFile.getFileName().toString();
        Routing routing = ingestor.route(fileName);
        if (routing == null) {
            log.debug("No registered type matches {}; skipping", fileName);
            return;
        }

        Path controlFile = dataFile.resolveSibling(ingestor.controlNameFor(fileName, routing));
        if (!Files.isRegularFile(controlFile)) {
            log.debug("No control file {} for {} yet; deferring to a later scan",
                    controlFile.getFileName(), fileName);
            return;
        }

        String controlText;
        try {
            controlText = Files.readString(controlFile, StandardCharsets.UTF_8);
        } catch (IOException e) {
            log.error("Failed to read control file {}: {}", controlFile, e.getMessage(), e);
            return;
        }

        ingestor.ingest(fileName, dataFile.toAbsolutePath().toString(), routing, controlText,
                () -> new BufferedInputStream(Files.newInputStream(dataFile), 1 << 16),
                created);
    }
}
