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
@Table(name = "ingestion_chunk")
@Getter
@Setter
@NoArgsConstructor
public class IngestionChunk {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "manifest_id", nullable = false)
    private Long manifestId;

    @Column(name = "chunk_index", nullable = false)
    private Integer chunkIndex;

    @Column(name = "start_line", nullable = false)
    private Long startLine;

    @Column(name = "line_count", nullable = false)
    private Integer lineCount;

    @Column(name = "start_byte")
    private Long startByte;

    @Column(name = "end_byte")
    private Long endByte;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ChunkState state = ChunkState.PENDING;

    @Column(name = "claimed_by")
    private String claimedBy;

    @Column(name = "lease_expires_at")
    private Instant leaseExpiresAt;

    @Column(nullable = false)
    private int attempts = 0;

    @Column(name = "records_read", nullable = false)
    private long recordsRead = 0;

    @Column(name = "records_written", nullable = false)
    private long recordsWritten = 0;

    @Column(name = "records_skipped", nullable = false)
    private long recordsSkipped = 0;

    @Column(name = "batch_job_execution_id")
    private Long batchJobExecutionId;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "error_message")
    private String errorMessage;
}
