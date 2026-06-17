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
    /** Max skipped rows per chunk before the step is failed. */
    private int skipLimit = 1_000_000;
    /** Chunk attempts before it is marked terminally FAILED. */
    private int maxAttempts = 3;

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

    public int getSkipLimit() { return skipLimit; }
    public void setSkipLimit(int skipLimit) { this.skipLimit = skipLimit; }

    public int getMaxAttempts() { return maxAttempts; }
    public void setMaxAttempts(int maxAttempts) { this.maxAttempts = maxAttempts; }
}
