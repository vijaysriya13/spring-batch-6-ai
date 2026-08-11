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
    /** Glob for data files to discover within {@link #dataDir}. */
    private String fileGlob = "*.dat";
    /** Data rows per chunk. */
    private int chunkSize = 5000;
    /** Field delimiter for data files; may be multi-character. Stamped onto the manifest. */
    private String delimiter = "|^|";

    // --- control file (one per data file, same basename, different extension) ---
    /** Extension of the sibling control file; per-type overridable. */
    private String controlExtension = ".ctl";
    /** Field delimiter within the control file. */
    private String controlDelimiter = "|";
    /** 0-based field index holding the file date. */
    private int controlDateFieldIndex = 0;
    /** 0-based field index holding the data-record count. */
    private int controlCountFieldIndex = 1;
    /** 0-based field index holding the SHA-256 checksum of the data file. */
    private int controlChecksumFieldIndex = 2;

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
     * A derivation still waiting on a prerequisite after this long is flagged OVERDUE and logged
     * at ERROR. Visibility only — it stays eligible, so a late feed still completes it.
     */
    private int derivationOverdueHours = 6;

    /**
     * Per-file-type routing rules. When non-empty, each file found in {@link #dataDir} is
     * matched against the first entry whose glob matches the filename; unmatched files are
     * silently ignored. When empty, falls back to the single {@link #fileType}/{@link #fileGlob}.
     */
    private List<FileTypeMapping> fileTypes = new ArrayList<>();

    /**
     * Derived tables and what each waits on. Declared here rather than in the worker because
     * the orchestrator decides <em>when</em> a derivation runs; the worker owns <em>how</em>.
     * The two modules share no code, so the split falls out naturally.
     */
    private List<DerivationConfig> derivations = new ArrayList<>();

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

    public String getDelimiter() { return delimiter; }
    public void setDelimiter(String delimiter) { this.delimiter = delimiter; }

    public String getControlExtension() { return controlExtension; }
    public void setControlExtension(String controlExtension) { this.controlExtension = controlExtension; }

    public String getControlDelimiter() { return controlDelimiter; }
    public void setControlDelimiter(String controlDelimiter) { this.controlDelimiter = controlDelimiter; }

    public int getControlDateFieldIndex() { return controlDateFieldIndex; }
    public void setControlDateFieldIndex(int controlDateFieldIndex) { this.controlDateFieldIndex = controlDateFieldIndex; }

    public int getControlCountFieldIndex() { return controlCountFieldIndex; }
    public void setControlCountFieldIndex(int controlCountFieldIndex) { this.controlCountFieldIndex = controlCountFieldIndex; }

    public int getControlChecksumFieldIndex() { return controlChecksumFieldIndex; }
    public void setControlChecksumFieldIndex(int controlChecksumFieldIndex) { this.controlChecksumFieldIndex = controlChecksumFieldIndex; }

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

    public int getDerivationOverdueHours() { return derivationOverdueHours; }
    public void setDerivationOverdueHours(int derivationOverdueHours) { this.derivationOverdueHours = derivationOverdueHours; }

    public List<FileTypeMapping> getFileTypes() { return fileTypes; }
    public void setFileTypes(List<FileTypeMapping> fileTypes) { this.fileTypes = fileTypes; }

    public List<DerivationConfig> getDerivations() { return derivations; }
    public void setDerivations(List<DerivationConfig> derivations) { this.derivations = derivations; }

    /** Landing table for a file type, or null when the type is unknown or unmapped. */
    public String landingTableForType(String fileType) {
        for (FileTypeMapping m : fileTypes) {
            if (m.getType() != null && m.getType().equals(fileType)) {
                return m.getLandingTable();
            }
        }
        return null;
    }

    /** Resolve effective chunkSize for a mapping: per-type override if set, else global default. */
    public int effectiveChunkSize(FileTypeMapping m) {
        return (m.getChunkSize() != null) ? m.getChunkSize() : chunkSize;
    }

    /** Resolve effective delimiter for a mapping: per-type override if set, else global default. */
    public String effectiveDelimiter(FileTypeMapping m) {
        return (m.getDelimiter() != null && !m.getDelimiter().isEmpty()) ? m.getDelimiter() : delimiter;
    }

    /** Resolve effective control-file extension for a mapping: per-type override, else global. */
    public String effectiveControlExtension(FileTypeMapping m) {
        return (m.getControlExtension() != null && !m.getControlExtension().isEmpty())
                ? m.getControlExtension() : controlExtension;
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

    /** Effective delimiter for a manifest's file type (used when stamping the manifest). */
    public String delimiterForType(String fileType) {
        FileTypeMapping m = mappingForType(fileType);
        return (m != null) ? effectiveDelimiter(m) : delimiter;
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
        /** Glob matched against the data filename only (e.g. {@code "transactions*.dat"}). */
        private String glob;
        /** The file_type string routed to an ingestion job (e.g. {@code "TRANSACTION"}). */
        private String type;
        /** Override chunk-size for this type; null = use the global default. */
        private Integer chunkSize;
        /** Field delimiter for this type's data files; null = use the global default. */
        private String delimiter;
        /** Control-file extension for this type; null = use the global default. */
        private String controlExtension;
        /** Table this type lands into. Lets a derivation gate resolve MAX(biz_date) for it. */
        private String landingTable;

        public String getGlob() { return glob; }
        public void setGlob(String glob) { this.glob = glob; }

        public String getLandingTable() { return landingTable; }
        public void setLandingTable(String landingTable) { this.landingTable = landingTable; }

        public String getType() { return type; }
        public void setType(String type) { this.type = type; }

        public Integer getChunkSize() { return chunkSize; }
        public void setChunkSize(Integer chunkSize) { this.chunkSize = chunkSize; }

        public String getDelimiter() { return delimiter; }
        public void setDelimiter(String delimiter) { this.delimiter = delimiter; }

        public String getControlExtension() { return controlExtension; }
        public void setControlExtension(String controlExtension) { this.controlExtension = controlExtension; }
    }

    /**
     * A derived table: what it waits on, and how its rebuild is split into chunks.
     *
     * <p>{@code partitionTable}/{@code partitionColumn} are per-derivation because the scheduler
     * cannot infer them — a child keyed on accounts would slice by {@code account.account_id},
     * not {@code customer.customer_nbr}.
     */
    public static class DerivationConfig {
        /** Must match a worker {@code Derivation} bean's {@code name()}. */
        private String name;
        /** File types that must have completed for the same biz_date before this can run. */
        private List<String> requires = new ArrayList<>();
        /** Table whose key space is split into chunks. */
        private String partitionTable;
        /** Column used for the half-open range predicate. */
        private String partitionColumn;
        /** Target rows per chunk; the bucket count is derived from the day's row count. */
        private int chunkSize = 50_000;

        public String getName() { return name; }
        public void setName(String name) { this.name = name; }

        public List<String> getRequires() { return requires; }
        public void setRequires(List<String> requires) { this.requires = requires; }

        public String getPartitionTable() { return partitionTable; }
        public void setPartitionTable(String partitionTable) { this.partitionTable = partitionTable; }

        public String getPartitionColumn() { return partitionColumn; }
        public void setPartitionColumn(String partitionColumn) { this.partitionColumn = partitionColumn; }

        public int getChunkSize() { return chunkSize; }
        public void setChunkSize(int chunkSize) { this.chunkSize = chunkSize; }
    }
}
