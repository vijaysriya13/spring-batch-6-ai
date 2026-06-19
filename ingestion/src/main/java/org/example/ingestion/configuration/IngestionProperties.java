package org.example.ingestion.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Worker configuration, bound from {@code ingestion.worker.*}.
 */
@ConfigurationProperties(prefix = "ingestion.worker")
public class IngestionProperties {

    /** Stable worker id; blank means derive from hostname. */
    private String workerId = "";
    /** How often the poll scheduler looks for claimable chunks (ms). */
    private long pollFixedDelayMs = 15_000;
    /** Heartbeat upsert interval (s). */
    private int heartbeatSeconds = 10;
    /** Chunk lease duration (s). */
    private int leaseSeconds = 60;
    /** Spring Batch commit interval (rows per transaction). */
    private int chunkCommitInterval = 500;
    /**
     * Max skipped (invalid) rows per chunk, expressed as a percentage of the chunk's row count,
     * before the step fails fast (H3). A chunk with more than this fraction of bad rows is
     * almost certainly a structurally broken file (wrong delimiter / shifted columns) rather
     * than ordinary noise, so we fail it instead of skip-and-COMPLETE.
     */
    private int skipLimitPercent = 20;
    /**
     * In-step retries for transient data-access faults (deadlock, brief connection loss) before
     * the chunk is failed (H2). Distinct from {@link #maxAttempts}, which counts whole-chunk
     * re-claims. Validation errors are skipped, not retried.
     */
    private int retryLimit = 3;
    /** Chunk attempts before it is marked terminally FAILED. */
    private int maxAttempts = 3;

    /** File source backend: LOCAL (shared volume) or COS (IBM Cloud Object Storage). */
    private String fileSource = "LOCAL";

    // --- IBM COS settings (only used when file-source=COS) ---
    private String cosBucket = "";
    private String cosEndpoint = "";
    private String cosApiKey = "";
    private String cosInstanceId = "";

    // --- AWS S3 settings (only used when file-source=AWS) ---
    private String awsBucket = "";
    private String awsRegion = "us-east-1";
    private String awsAccessKey = "";
    private String awsSecretKey = "";
    /** Blank = real AWS (endpoint derived from region); set for a local S3 emulator (LocalStack/MinIO). */
    private String awsEndpoint = "";
    /** Path-style access; false for real AWS (virtual-hosted), true for most emulators. */
    private boolean awsPathStyleAccess = false;

    public String getWorkerId() { return workerId; }
    public void setWorkerId(String workerId) { this.workerId = workerId; }

    public long getPollFixedDelayMs() { return pollFixedDelayMs; }
    public void setPollFixedDelayMs(long pollFixedDelayMs) { this.pollFixedDelayMs = pollFixedDelayMs; }

    public int getHeartbeatSeconds() { return heartbeatSeconds; }
    public void setHeartbeatSeconds(int heartbeatSeconds) { this.heartbeatSeconds = heartbeatSeconds; }

    public int getLeaseSeconds() { return leaseSeconds; }
    public void setLeaseSeconds(int leaseSeconds) { this.leaseSeconds = leaseSeconds; }

    public int getChunkCommitInterval() { return chunkCommitInterval; }
    public void setChunkCommitInterval(int chunkCommitInterval) { this.chunkCommitInterval = chunkCommitInterval; }

    public int getSkipLimitPercent() { return skipLimitPercent; }
    public void setSkipLimitPercent(int skipLimitPercent) { this.skipLimitPercent = skipLimitPercent; }

    public int getRetryLimit() { return retryLimit; }
    public void setRetryLimit(int retryLimit) { this.retryLimit = retryLimit; }

    public int getMaxAttempts() { return maxAttempts; }
    public void setMaxAttempts(int maxAttempts) { this.maxAttempts = maxAttempts; }

    public String getFileSource() { return fileSource; }
    public void setFileSource(String fileSource) { this.fileSource = fileSource; }

    public String getCosBucket() { return cosBucket; }
    public void setCosBucket(String cosBucket) { this.cosBucket = cosBucket; }

    public String getCosEndpoint() { return cosEndpoint; }
    public void setCosEndpoint(String cosEndpoint) { this.cosEndpoint = cosEndpoint; }

    public String getCosApiKey() { return cosApiKey; }
    public void setCosApiKey(String cosApiKey) { this.cosApiKey = cosApiKey; }

    public String getCosInstanceId() { return cosInstanceId; }
    public void setCosInstanceId(String cosInstanceId) { this.cosInstanceId = cosInstanceId; }

    public String getAwsBucket() { return awsBucket; }
    public void setAwsBucket(String awsBucket) { this.awsBucket = awsBucket; }

    public String getAwsRegion() { return awsRegion; }
    public void setAwsRegion(String awsRegion) { this.awsRegion = awsRegion; }

    public String getAwsAccessKey() { return awsAccessKey; }
    public void setAwsAccessKey(String awsAccessKey) { this.awsAccessKey = awsAccessKey; }

    public String getAwsSecretKey() { return awsSecretKey; }
    public void setAwsSecretKey(String awsSecretKey) { this.awsSecretKey = awsSecretKey; }

    public String getAwsEndpoint() { return awsEndpoint; }
    public void setAwsEndpoint(String awsEndpoint) { this.awsEndpoint = awsEndpoint; }

    public boolean isAwsPathStyleAccess() { return awsPathStyleAccess; }
    public void setAwsPathStyleAccess(boolean awsPathStyleAccess) { this.awsPathStyleAccess = awsPathStyleAccess; }
}
