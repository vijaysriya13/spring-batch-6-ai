package org.example.orchestrator.service;

import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.model.ListObjectsV2Request;
import com.amazonaws.services.s3.model.ListObjectsV2Result;
import com.amazonaws.services.s3.model.S3Object;
import com.amazonaws.services.s3.model.S3ObjectSummary;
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
 * Discovers CSV files in an AWS S3 bucket. Mirrors {@link CosFileDiscoveryService} (single-pass
 * SHA-256 + byte-offset index, multi-type glob routing) but uses the AWS SDK and **paginates**
 * the bucket listing via the continuation token, so buckets with more than 1000 objects are
 * fully scanned.
 */
@Service
@ConditionalOnProperty(name = "ingestion.orchestrator.file-source", havingValue = "AWS")
public class AwsS3FileDiscoveryService implements FileDiscoveryService {

    private static final Logger log = LoggerFactory.getLogger(AwsS3FileDiscoveryService.class);

    private final OrchestratorProperties props;
    private final FileManifestRepository manifestRepo;
    private final PartitionService partitionService;
    private final CsvLineIndexer lineIndexer;
    private final AmazonS3 awsS3Client;

    public AwsS3FileDiscoveryService(OrchestratorProperties props,
                                     FileManifestRepository manifestRepo,
                                     PartitionService partitionService,
                                     CsvLineIndexer lineIndexer,
                                     AmazonS3 awsS3Client) {
        this.props = props;
        this.manifestRepo = manifestRepo;
        this.partitionService = partitionService;
        this.lineIndexer = lineIndexer;
        this.awsS3Client = awsS3Client;
    }

    @Override
    public List<FileManifest> scanOnce() {
        List<FileManifest> created = new ArrayList<>();
        String bucket = props.getAwsBucket();

        ListObjectsV2Request req = new ListObjectsV2Request().withBucketName(bucket);
        if (props.getAwsPrefix() != null && !props.getAwsPrefix().isBlank()) {
            req.withPrefix(props.getAwsPrefix());
        }

        ListObjectsV2Result result;
        do {
            result = awsS3Client.listObjectsV2(req);
            for (S3ObjectSummary summary : result.getObjectSummaries()) {
                processObject(bucket, summary.getKey(), created);
            }
            // Page through the rest of the bucket if the listing was truncated.
            req.setContinuationToken(result.getNextContinuationToken());
        } while (result.isTruncated());

        return created;
    }

    private void processObject(String bucket, String key, List<FileManifest> created) {
        String fileName = Path.of(key).getFileName().toString();

        String fileType;
        int chunkSize;
        boolean hasHeader;
        String delimiter;
        boolean hasTrailer;

        if (props.getFileTypes().isEmpty()) {
            // single-type fallback: check glob and use global settings
            PathMatcher matcher = FileSystems.getDefault().getPathMatcher("glob:" + props.getFileGlob());
            if (!matcher.matches(Path.of(fileName))) return;
            fileType  = props.getFileType();
            chunkSize = props.getChunkSize();
            hasHeader = props.isHasHeader();
            delimiter = props.getDelimiter();
            hasTrailer = props.isHasTrailer();
        } else {
            FileTypeMapping mapping = resolveMapping(fileName);
            if (mapping == null) {
                log.debug("No registered type matches S3 object {}; skipping", key);
                return;
            }
            fileType  = mapping.getType();
            chunkSize = props.effectiveChunkSize(mapping);
            hasHeader = props.effectiveHasHeader(mapping);
            delimiter = props.effectiveDelimiter(mapping);
            hasTrailer = props.effectiveHasTrailer(mapping);
        }

        try {
            // Single pass: SHA-256 + byte-offset index over the S3 object stream.
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            S3Object obj = awsS3Client.getObject(bucket, key);
            CsvLineIndexer.Index index;
            try (InputStream raw = obj.getObjectContent();
                 DigestInputStream din = new DigestInputStream(raw, digest)) {
                index = lineIndexer.index(din, hasHeader, hasTrailer, chunkSize);
            }
            String checksum = HexFormat.of().formatHex(digest.digest());

            if (manifestRepo.existsByFileNameAndChecksum(fileName, checksum)) {
                log.debug("S3 object {} (checksum {}) already known; skipping", key, checksum);
                return;
            }

            FileManifest manifest = new FileManifest();
            manifest.setFileName(fileName);
            manifest.setFilePath(key);
            manifest.setFileType(fileType);
            manifest.setDelimiter(delimiter);
            manifest.setChecksum(checksum);
            manifest.setStatus(ManifestStatus.DISCOVERED);
            manifest = manifestRepo.save(manifest);
            log.info("Discovered S3 object {} (type={}) -> manifest {}", key, fileType, manifest.getId());

            partitionService.partition(manifest, index);
            created.add(manifest);
        } catch (Exception e) {
            log.error("Failed to process S3 object {}: {}", key, e.getMessage(), e);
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
