package org.example.orchestrator.service;

import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.model.ListObjectsV2Request;
import com.amazonaws.services.s3.model.ListObjectsV2Result;
import com.amazonaws.services.s3.model.S3ObjectSummary;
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
 * Discovers data objects in an AWS S3 bucket, pairing each with its sibling control object.
 * Mirrors {@link CosFileDiscoveryService} but uses the AWS SDK and <b>paginates</b> the bucket
 * listing via the continuation token, so buckets with more than 1000 objects are fully scanned.
 *
 * <p>The full key list is collected before any object is processed — the control object for a data
 * object may live on a later page, so existence cannot be decided mid-pagination.
 */
@Service
@ConditionalOnProperty(name = "ingestion.orchestrator.file-source", havingValue = "AWS")
@RequiresDatabase
public class AwsS3FileDiscoveryService implements FileDiscoveryService {

    private static final Logger log = LoggerFactory.getLogger(AwsS3FileDiscoveryService.class);

    private final OrchestratorProperties props;
    private final ManifestIngestor ingestor;
    private final AmazonS3 awsS3Client;

    public AwsS3FileDiscoveryService(OrchestratorProperties props,
                                     ManifestIngestor ingestor,
                                     AmazonS3 awsS3Client) {
        this.props = props;
        this.ingestor = ingestor;
        this.awsS3Client = awsS3Client;
    }

    @Override
    public List<FileManifest> scanOnce() {
        List<FileManifest> created = new ArrayList<>();
        String bucket = props.getAwsBucket();

        List<String> orderedKeys = listAllKeys(bucket);
        Set<String> keys = new HashSet<>(orderedKeys);

        for (String key : orderedKeys) {
            processObject(bucket, key, keys, created);
        }
        return created;
    }

    private List<String> listAllKeys(String bucket) {
        List<String> keys = new ArrayList<>();
        ListObjectsV2Request req = new ListObjectsV2Request().withBucketName(bucket);
        if (props.getAwsPrefix() != null && !props.getAwsPrefix().isBlank()) {
            req.withPrefix(props.getAwsPrefix());
        }

        ListObjectsV2Result result;
        do {
            result = awsS3Client.listObjectsV2(req);
            for (S3ObjectSummary summary : result.getObjectSummaries()) {
                keys.add(summary.getKey());
            }
            // Page through the rest of the bucket if the listing was truncated.
            req.setContinuationToken(result.getNextContinuationToken());
        } while (result.isTruncated());

        return keys;
    }

    private void processObject(String bucket, String key, Set<String> keys, List<FileManifest> created) {
        String fileName = Path.of(key).getFileName().toString();
        Routing routing = ingestor.route(fileName);
        if (routing == null) {
            log.debug("No registered type matches S3 object {}; skipping", key);
            return;
        }

        String controlKey = ingestor.controlNameFor(key, routing);
        if (!keys.contains(controlKey)) {
            log.debug("No control object {} for {} yet; deferring to a later scan", controlKey, key);
            return;
        }

        String controlText;
        try {
            controlText = awsS3Client.getObjectAsString(bucket, controlKey);
        } catch (Exception e) {
            log.error("Failed to read control object {}: {}", controlKey, e.getMessage(), e);
            return;
        }

        ingestor.ingest(fileName, key, routing, controlText,
                () -> awsS3Client.getObject(bucket, key).getObjectContent(),
                created);
    }
}
