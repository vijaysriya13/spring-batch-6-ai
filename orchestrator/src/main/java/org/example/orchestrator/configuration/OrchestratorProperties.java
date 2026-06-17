package org.example.orchestrator.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration for the orchestrator, bound from {@code ingestion.orchestrator.*}.
 */
@ConfigurationProperties(prefix = "ingestion.orchestrator")
public class OrchestratorProperties {

    /** Directory (shared volume) scanned for input CSV files. */
    private String dataDir = "./data";
    /** file_type assigned to discovered files; maps to an ingestion job on the worker side. */
    private String fileType = "ACCOUNT";
    /** Glob for files to discover within {@link #dataDir}. */
    private String fileGlob = "*.csv";
    /** Data rows per chunk. */
    private int chunkSize = 5000;
    /** Whether the CSV has a header line (skipped when partitioning/reading). */
    private boolean hasHeader = true;

    /** Cron for periodic file discovery (the hourly schedule). */
    private String discoveryCron = "0 0 * * * *";
    /** Reaper tick interval (ms). */
    private long reaperFixedDelayMs = 15_000;
    /** Heartbeat-cleanup tick interval (ms). */
    private long cleanupFixedDelayMs = 3_600_000;

    /** A worker is DEAD if its last heartbeat is older than this. */
    private int heartbeatTimeoutSeconds = 45;
    /** Chunk retries before it becomes terminally FAILED. */
    private int maxAttempts = 3;
    /** DEAD worker rows older than this (and with no live chunks) are purged. */
    private int heartbeatRetentionHours = 24;

    /** File source backend: LOCAL (shared volume) or COS (IBM Cloud Object Storage). */
    private String fileSource = "LOCAL";

    // --- IBM COS settings (only used when file-source=COS) ---
    private String cosBucket = "";
    private String cosEndpoint = "";
    private String cosApiKey = "";
    private String cosInstanceId = "";

    public String getDataDir() { return dataDir; }
    public void setDataDir(String dataDir) { this.dataDir = dataDir; }

    public String getFileType() { return fileType; }
    public void setFileType(String fileType) { this.fileType = fileType; }

    public String getFileGlob() { return fileGlob; }
    public void setFileGlob(String fileGlob) { this.fileGlob = fileGlob; }

    public int getChunkSize() { return chunkSize; }
    public void setChunkSize(int chunkSize) { this.chunkSize = chunkSize; }

    public boolean isHasHeader() { return hasHeader; }
    public void setHasHeader(boolean hasHeader) { this.hasHeader = hasHeader; }

    public String getDiscoveryCron() { return discoveryCron; }
    public void setDiscoveryCron(String discoveryCron) { this.discoveryCron = discoveryCron; }

    public long getReaperFixedDelayMs() { return reaperFixedDelayMs; }
    public void setReaperFixedDelayMs(long reaperFixedDelayMs) { this.reaperFixedDelayMs = reaperFixedDelayMs; }

    public long getCleanupFixedDelayMs() { return cleanupFixedDelayMs; }
    public void setCleanupFixedDelayMs(long cleanupFixedDelayMs) { this.cleanupFixedDelayMs = cleanupFixedDelayMs; }

    public int getHeartbeatTimeoutSeconds() { return heartbeatTimeoutSeconds; }
    public void setHeartbeatTimeoutSeconds(int heartbeatTimeoutSeconds) { this.heartbeatTimeoutSeconds = heartbeatTimeoutSeconds; }

    public int getMaxAttempts() { return maxAttempts; }
    public void setMaxAttempts(int maxAttempts) { this.maxAttempts = maxAttempts; }

    public int getHeartbeatRetentionHours() { return heartbeatRetentionHours; }
    public void setHeartbeatRetentionHours(int heartbeatRetentionHours) { this.heartbeatRetentionHours = heartbeatRetentionHours; }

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
}
