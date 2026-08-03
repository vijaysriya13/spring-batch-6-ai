package org.example.orchestrator.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;

@Entity
@Table(name = "file_manifest")
@Getter
@Setter
@NoArgsConstructor
public class FileManifest {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "file_name", nullable = false)
    private String fileName;

    @Column(name = "file_path", nullable = false)
    private String filePath;

    @Column(name = "file_type", nullable = false)
    private String fileType;

    @Column(name = "delimiter", nullable = false)
    private String delimiter = ",";

    /** SHA-256 of the data file, as declared by the control file (lowercase hex). */
    @Column(nullable = false)
    private String checksum;

    /** Sibling control file this delivery was validated against. */
    @Column(name = "control_file_name")
    private String controlFileName;

    /** Record count the control file declared; {@link #totalLines} is what was actually indexed. */
    @Column(name = "declared_record_count")
    private Long declaredRecordCount;

    /** Date field from the control file, stored as delivered (no format assumed). */
    @Column(name = "file_date")
    private String fileDate;

    @Column(name = "total_lines")
    private Long totalLines;

    @Column(name = "total_chunks")
    private Integer totalChunks;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ManifestStatus status = ManifestStatus.DISCOVERED;

    @Column(name = "discovered_at", nullable = false)
    private Instant discoveredAt = Instant.now();

    @Column(name = "partitioned_at")
    private Instant partitionedAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "error_message")
    private String errorMessage;
}
