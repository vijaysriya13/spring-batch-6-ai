package org.example.orchestrator.service;

import com.ibm.cloud.objectstorage.services.s3.AmazonS3;
import com.ibm.cloud.objectstorage.services.s3.model.ListObjectsV2Result;
import com.ibm.cloud.objectstorage.services.s3.model.S3ObjectSummary;
import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.configuration.RequiresDatabase;
import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.service.ManifestIngestor.Routing;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Discovers data objects in an IBM COS bucket, pairing each with its sibling control object
 * (same key, control extension). Mirrors {@link LocalFileDiscoveryService}: a data object whose
 * control object has not landed yet is skipped until a later scan.
 *
 * <p>The listing is walked twice — once to collect every key, once to process data objects — so
 * control-object existence is a set lookup rather than an extra request per candidate.
 */
@Service
@ConditionalOnProperty(name = "ingestion.orchestrator.file-source", havingValue = "COS")
@RequiresDatabase
public class CosFileDiscoveryService implements FileDiscoveryService {

    private static final Logger log = LoggerFactory.getLogger(CosFileDiscoveryService.class);

    private final OrchestratorProperties props;
    private final ManifestIngestor ingestor;
    private final AmazonS3 cosClient;

    public CosFileDiscoveryService(OrchestratorProperties props,
                                   ManifestIngestor ingestor,
                                   AmazonS3 cosClient) {
        this.props = props;
        this.ingestor = ingestor;
        this.cosClient = cosClient;
    }

    @Override
    public List<FileManifest> scanOnce() {
        List<FileManifest> created = new ArrayList<>();
        String bucket = props.getCosBucket();
        ListObjectsV2Result listing = cosClient.listObjectsV2(bucket);

        List<String> orderedKeys = new ArrayList<>();
        for (S3ObjectSummary summary : listing.getObjectSummaries()) {
            orderedKeys.add(summary.getKey());
        }
        Set<String> keys = new HashSet<>(orderedKeys);

        for (String key : orderedKeys) {
            String fileName = Path.of(key).getFileName().toString();
            Routing routing = ingestor.route(fileName);
            if (routing == null) {
                log.debug("No registered type matches COS object {}; skipping", key);
                continue;
            }

            String controlKey = ingestor.controlNameFor(key, routing);
            if (!keys.contains(controlKey)) {
                log.debug("No control object {} for {} yet; deferring to a later scan", controlKey, key);
                continue;
            }

            String controlText;
            try {
                controlText = cosClient.getObjectAsString(bucket, controlKey);
            } catch (Exception e) {
                log.error("Failed to read control object {}: {}", controlKey, e.getMessage(), e);
                continue;
            }

            ingestor.ingest(fileName, key, routing, controlText,
                    () -> cosClient.getObject(bucket, key).getObjectContent(),
                    created);
        }
        return created;
    }
}
