package org.example.orchestrator.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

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
    /** Field delimiter for header/data/trailer (single char); stamped onto the manifest. */
    private String delimiter = ",";
    /** Whether the CSV has a trailer (control-total footer) record as its last line. */
    private boolean hasTrailer = false;

    // --- trailer format (shared across types; only the delimiter differs per type) ---
    /** Field-0 marker a trailer line must start with; blank disables the marker check. */
    private String trailerMarker = "Trailer";
    /** 0-based field index within the trailer holding the data-record count (e.g. Trailer|File|N). */
    private int trailerCountFieldIndex = 2;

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

    /**
     * Per-file-type routing rules. When non-empty, each file found in {@link #dataDir} is
     * matched against the first entry whose glob matches the filename; unmatched files are
     * silently ignored. When empty, falls back to the single {@link #fileType}/{@link #fileGlob}.
     */
    private List<FileTypeMapping> fileTypes = new ArrayList<>();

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
    /** Optional key prefix to scope bucket listing; blank lists the whole bucket. */
    private String awsPrefix = "";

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

    public String getDelimiter() { return delimiter; }
    public void setDelimiter(String delimiter) { this.delimiter = delimiter; }

    public boolean isHasTrailer() { return hasTrailer; }
    public void setHasTrailer(boolean hasTrailer) { this.hasTrailer = hasTrailer; }

    public String getTrailerMarker() { return trailerMarker; }
    public void setTrailerMarker(String trailerMarker) { this.trailerMarker = trailerMarker; }

    public int getTrailerCountFieldIndex() { return trailerCountFieldIndex; }
    public void setTrailerCountFieldIndex(int trailerCountFieldIndex) { this.trailerCountFieldIndex = trailerCountFieldIndex; }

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

    public List<FileTypeMapping> getFileTypes() { return fileTypes; }
    public void setFileTypes(List<FileTypeMapping> fileTypes) { this.fileTypes = fileTypes; }

    /** Resolve effective chunkSize for a mapping: per-type override if set, else global default. */
    public int effectiveChunkSize(FileTypeMapping m) {
        return (m.getChunkSize() != null) ? m.getChunkSize() : chunkSize;
    }

    /** Resolve effective hasHeader for a mapping: per-type override if set, else global default. */
    public boolean effectiveHasHeader(FileTypeMapping m) {
        return (m.getHasHeader() != null) ? m.getHasHeader() : hasHeader;
    }

    /** Resolve effective delimiter for a mapping: per-type override if set, else global default. */
    public String effectiveDelimiter(FileTypeMapping m) {
        return (m.getDelimiter() != null && !m.getDelimiter().isEmpty()) ? m.getDelimiter() : delimiter;
    }

    /** Resolve effective hasTrailer for a mapping: per-type override if set, else global default. */
    public boolean effectiveHasTrailer(FileTypeMapping m) {
        return (m.getHasTrailer() != null) ? m.getHasTrailer() : hasTrailer;
    }

    /** First mapping whose {@code type} equals {@code fileType}, or null (single-type / unknown). */
    private FileTypeMapping mappingForType(String fileType) {
        for (FileTypeMapping m : fileTypes) {
            if (m.getType() != null && m.getType().equals(fileType)) {
                return m;
            }
        }
        return null;
    }

    /** Effective delimiter for a manifest's file type (used by trailer parsing / manifest stamping). */
    public String delimiterForType(String fileType) {
        FileTypeMapping m = mappingForType(fileType);
        return (m != null) ? effectiveDelimiter(m) : delimiter;
    }

    /** Effective hasTrailer for a manifest's file type. */
    public boolean hasTrailerForType(String fileType) {
        FileTypeMapping m = mappingForType(fileType);
        return (m != null) ? effectiveHasTrailer(m) : hasTrailer;
    }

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

    public String getAwsPrefix() { return awsPrefix; }
    public void setAwsPrefix(String awsPrefix) { this.awsPrefix = awsPrefix; }

    /**
     * Maps a filename glob pattern to a file_type and optional per-type tuning overrides.
     * Spring Boot binds this from the {@code ingestion.orchestrator.file-types} list in YAML.
     */
    public static class FileTypeMapping {
        /** Glob matched against the filename only (e.g. {@code "transactions*.csv"}). */
        private String glob;
        /** The file_type string routed to an ingestion job (e.g. {@code "TRANSACTION"}). */
        private String type;
        /** Override chunk-size for this type; null = use the global default. */
        private Integer chunkSize;
        /** Override has-header for this type; null = use the global default. */
        private Boolean hasHeader;
        /** Field delimiter for this type (header/data/trailer); null = use the global default. */
        private String delimiter;
        /** Override has-trailer for this type; null = use the global default. */
        private Boolean hasTrailer;

        public String getGlob() { return glob; }
        public void setGlob(String glob) { this.glob = glob; }

        public String getType() { return type; }
        public void setType(String type) { this.type = type; }

        public Integer getChunkSize() { return chunkSize; }
        public void setChunkSize(Integer chunkSize) { this.chunkSize = chunkSize; }

        public Boolean getHasHeader() { return hasHeader; }
        public void setHasHeader(Boolean hasHeader) { this.hasHeader = hasHeader; }

        public String getDelimiter() { return delimiter; }
        public void setDelimiter(String delimiter) { this.delimiter = delimiter; }

        public Boolean getHasTrailer() { return hasTrailer; }
        public void setHasTrailer(Boolean hasTrailer) { this.hasTrailer = hasTrailer; }
    }
}
