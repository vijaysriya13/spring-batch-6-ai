package org.example.orchestrator.service;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.configuration.OrchestratorProperties.FileTypeMapping;
import org.example.orchestrator.configuration.RequiresDatabase;
import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.ManifestStatus;
import org.example.orchestrator.repository.FileManifestRepository;
import org.example.orchestrator.util.ControlFileParser;
import org.example.orchestrator.util.CsvLineIndexer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * Shared discovery logic for every file source (LOCAL / COS / AWS): route a data file to a type,
 * validate it against its control file, and register it for partitioning. The three
 * {@link FileDiscoveryService} implementations differ only in how they enumerate candidates and
 * open streams; everything from "I have a data file and its control text" onward lives here.
 *
 * <p>A delivery is a <b>pair</b> of files sharing a basename — {@code transactions_20260618.dat}
 * and {@code transactions_20260618.ctl}. The control file carries the date, the data-record count
 * and the SHA-256 checksum of the data file, and both totals must match before any chunk is
 * dispatched: a mismatch means a truncated or corrupt transfer, and ingesting half a file is worse
 * than ingesting none of it.
 */
@Service
@RequiresDatabase
public class ManifestIngestor {

    private static final Logger log = LoggerFactory.getLogger(ManifestIngestor.class);

    /** Opens the data file's byte stream. Separate per backend (file seek vs. object GET). */
    @FunctionalInterface
    public interface StreamSupplier {
        InputStream open() throws IOException;
    }

    /** Effective per-type settings for one data file, resolved from the glob that matched it. */
    public record Routing(String fileType, int chunkSize, String delimiter, String controlExtension) {
    }

    private final OrchestratorProperties props;
    private final FileManifestRepository manifestRepo;
    private final PartitionService partitionService;
    private final CsvLineIndexer lineIndexer;
    private final ControlFileParser controlFileParser;

    public ManifestIngestor(OrchestratorProperties props,
                            FileManifestRepository manifestRepo,
                            PartitionService partitionService,
                            CsvLineIndexer lineIndexer,
                            ControlFileParser controlFileParser) {
        this.props = props;
        this.manifestRepo = manifestRepo;
        this.partitionService = partitionService;
        this.lineIndexer = lineIndexer;
        this.controlFileParser = controlFileParser;
    }

    /**
     * Resolves the per-type settings for a data file name, or {@code null} when no configured type
     * claims it (control files themselves land here and are correctly ignored, since the globs
     * match the data extension). Falls back to the single-type {@code file-glob}/{@code file-type}
     * when no {@code file-types} are configured.
     */
    public Routing route(String dataFileName) {
        if (props.getFileTypes().isEmpty()) {
            if (!matches(props.getFileGlob(), dataFileName)) {
                return null;
            }
            return new Routing(props.getFileType(), props.getChunkSize(),
                    props.getDelimiter(), props.getControlExtension());
        }
        for (FileTypeMapping m : props.getFileTypes()) {
            if (matches(m.getGlob(), dataFileName)) {
                return new Routing(m.getType(), props.effectiveChunkSize(m),
                        props.effectiveDelimiter(m), props.effectiveControlExtension(m));
            }
        }
        return null;
    }

    /**
     * The control file's name/key for a data file: same path and basename, control extension.
     * Works on plain names and on object keys with a prefix ({@code in/2026/txns.dat}).
     */
    public String controlNameFor(String dataNameOrKey, Routing routing) {
        int lastSep = Math.max(dataNameOrKey.lastIndexOf('/'), dataNameOrKey.lastIndexOf('\\'));
        int dot = dataNameOrKey.lastIndexOf('.');
        String base = (dot > lastSep) ? dataNameOrKey.substring(0, dot) : dataNameOrKey;
        return base + routing.controlExtension();
    }

    /**
     * Validates a data file against its control file and, if it holds up, registers the manifest
     * and partitions it into chunks. A rejected file is recorded as a FAILED manifest (never
     * silently dropped) so the failure is visible, and is re-validated on later scans so a
     * corrected re-delivery recovers on its own.
     *
     * @param dataFileName the data file's bare name, used as {@code file_manifest.file_name}
     * @param filePath     what the worker will pass to {@code openChunk} — an absolute path (LOCAL)
     *                     or an object key (COS/AWS)
     * @param controlText  the full text of the sibling control file
     * @param dataOpener   opens the data file for the single hash+index pass
     * @param created      manifests created by this scan, appended to on success
     */
    public void ingest(String dataFileName, String filePath, Routing routing,
                       String controlText, StreamSupplier dataOpener, List<FileManifest> created) {
        try {
            ControlFileParser.Result parsed = controlFileParser.parse(controlText);
            if (parsed.isError()) {
                // No declared checksum means no manifest key to record this against; log and leave
                // it for the next scan. Cheap to repeat — we have not touched the data file yet.
                log.error("Rejecting {}: malformed control file: {}", dataFileName, parsed.error());
                return;
            }
            ControlFileParser.Control control = parsed.control();
            String declaredChecksum = control.checksum().toLowerCase(Locale.ROOT);

            // Dedup BEFORE hashing: the control file already tells us the checksum, so an
            // already-ingested delivery costs one indexed query instead of re-reading the whole
            // data file on every hourly scan.
            //
            // A previously REJECTED delivery is the exception and must be retried. A count
            // mismatch leaves a FAILED manifest carrying the correct checksum, so when upstream
            // re-sends a corrected control file it looks identical to an already-seen delivery —
            // skipping it would strand that file permanently. Re-validate instead, reusing the
            // same row: uq_manifest_file(file_name, checksum) forbids a second one.
            FileManifest existing = manifestRepo.findByFileNameAndChecksum(dataFileName, declaredChecksum)
                    .orElse(null);
            if (existing != null && existing.getStatus() != ManifestStatus.FAILED) {
                log.debug("File {} (checksum {}) already known; skipping", dataFileName, declaredChecksum);
                return;
            }
            if (existing != null) {
                log.info("Re-validating previously rejected {} (manifest {}): {}",
                        dataFileName, existing.getId(), existing.getErrorMessage());
            }

            // Single pass: SHA-256 and the chunk-boundary index over one read of the data file.
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            CsvLineIndexer.Index index;
            try (InputStream raw = dataOpener.open();
                 DigestInputStream din = new DigestInputStream(raw, digest)) {
                index = lineIndexer.index(din, routing.chunkSize());
            }
            String actualChecksum = HexFormat.of().formatHex(digest.digest());

            FileManifest manifest = (existing != null) ? existing : new FileManifest();
            manifest.setFileName(dataFileName);
            manifest.setFilePath(filePath);
            manifest.setFileType(routing.fileType());
            manifest.setDelimiter(routing.delimiter());
            manifest.setChecksum(declaredChecksum);
            manifest.setErrorMessage(null);
            manifest.setCompletedAt(null);
            manifest.setControlFileName(controlNameFor(dataFileName, routing));
            manifest.setDeclaredRecordCount(control.recordCount());
            manifest.setFileDate(control.fileDate());

            // Checksum first: a truncated transfer fails both checks, and "checksum mismatch" is
            // the more actionable message.
            Optional<String> error = controlFileParser.validateChecksum(control, actualChecksum)
                    .or(() -> controlFileParser.validateRecordCount(control, index.recordCount()));
            if (error.isPresent()) {
                manifest.setStatus(ManifestStatus.FAILED);
                manifest.setErrorMessage(error.get());
                manifest.setCompletedAt(Instant.now());
                manifestRepo.save(manifest);
                log.error("Rejecting {} ({}): {}", dataFileName, routing.fileType(), error.get());
                return;
            }

            manifest.setStatus(ManifestStatus.DISCOVERED);
            manifest = manifestRepo.save(manifest);
            log.info("Discovered {} (type={}, {} records) -> manifest {}",
                    dataFileName, routing.fileType(), control.recordCount(), manifest.getId());

            partitionService.partition(manifest, index);
            created.add(manifest);
        } catch (Exception e) {
            log.error("Failed to process {}: {}", dataFileName, e.getMessage(), e);
        }
    }

    private static boolean matches(String glob, String fileName) {
        if (glob == null || glob.isBlank()) {
            return false;
        }
        PathMatcher matcher = FileSystems.getDefault().getPathMatcher("glob:" + glob);
        return matcher.matches(Path.of(fileName));
    }
}
