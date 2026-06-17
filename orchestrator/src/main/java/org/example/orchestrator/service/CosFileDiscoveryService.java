package org.example.orchestrator.service;

import com.ibm.cloud.objectstorage.services.s3.AmazonS3;
import com.ibm.cloud.objectstorage.services.s3.model.ListObjectsV2Result;
import com.ibm.cloud.objectstorage.services.s3.model.S3Object;
import com.ibm.cloud.objectstorage.services.s3.model.S3ObjectSummary;
import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.ManifestStatus;
import org.example.orchestrator.repository.FileManifestRepository;
import org.example.orchestrator.util.CsvLineIndexer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.io.InputStream;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/**
 * Discovers CSV files in an IBM COS bucket. Checksum and byte-offset index are computed
 * in a single streaming pass (DigestInputStream wrapping the COS object stream) to avoid
 * downloading the object twice.
 *
 * <p>Workers access chunks via Range GET using the object key stored in
 * {@link FileManifest#getFilePath()}.
 */
@Service
@ConditionalOnProperty(name = "ingestion.orchestrator.file-source", havingValue = "COS")
public class CosFileDiscoveryService implements FileDiscoveryService {

    private static final Logger log = LoggerFactory.getLogger(CosFileDiscoveryService.class);

    private final OrchestratorProperties props;
    private final FileManifestRepository manifestRepo;
    private final PartitionService partitionService;
    private final CsvLineIndexer lineIndexer;
    private final AmazonS3 cosClient;

    public CosFileDiscoveryService(OrchestratorProperties props,
                                   FileManifestRepository manifestRepo,
                                   PartitionService partitionService,
                                   CsvLineIndexer lineIndexer,
                                   AmazonS3 cosClient) {
        this.props = props;
        this.manifestRepo = manifestRepo;
        this.partitionService = partitionService;
        this.lineIndexer = lineIndexer;
        this.cosClient = cosClient;
    }

    @Override
    public List<FileManifest> scanOnce() {
        List<FileManifest> created = new ArrayList<>();
        PathMatcher matcher = FileSystems.getDefault().getPathMatcher("glob:" + props.getFileGlob());

        ListObjectsV2Result listing = cosClient.listObjectsV2(props.getCosBucket());
        for (S3ObjectSummary summary : listing.getObjectSummaries()) {
            String key = summary.getKey();
            String fileName = Path.of(key).getFileName().toString();
            if (!matcher.matches(Path.of(fileName))) {
                continue;
            }
            try {
                // Single pass: SHA-256 + byte-offset index over the COS object stream.
                MessageDigest digest = MessageDigest.getInstance("SHA-256");
                S3Object obj = cosClient.getObject(props.getCosBucket(), key);
                CsvLineIndexer.Index index;
                try (InputStream raw = obj.getObjectContent();
                     DigestInputStream din = new DigestInputStream(raw, digest)) {
                    index = lineIndexer.index(din, props.isHasHeader());
                }
                String checksum = HexFormat.of().formatHex(digest.digest());

                if (manifestRepo.existsByFileNameAndChecksum(fileName, checksum)) {
                    log.debug("COS object {} (checksum {}) already known; skipping", key, checksum);
                    continue;
                }

                FileManifest manifest = new FileManifest();
                manifest.setFileName(fileName);
                manifest.setFilePath(key);          // workers use this as the COS object key
                manifest.setFileType(props.getFileType());
                manifest.setChecksum(checksum);
                manifest.setStatus(ManifestStatus.DISCOVERED);
                manifest = manifestRepo.save(manifest);
                log.info("Discovered COS object {} -> manifest {}", key, manifest.getId());

                partitionService.partition(manifest, index);    // pre-computed; no second download
                created.add(manifest);
            } catch (Exception e) {
                log.error("Failed to process COS object {}: {}", key, e.getMessage(), e);
            }
        }
        return created;
    }
}
