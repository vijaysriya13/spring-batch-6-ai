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

/**
 * One key range of a derivation run, claimed by a single worker. Deliberately shaped like
 * {@link IngestionChunk} — same states, same lease/attempt columns — so claiming and reaper
 * recovery work identically.
 *
 * <p>{@code [rangeStart, rangeEnd)} is half-open, so adjacent chunks neither overlap nor leave
 * gaps. {@code rangeEnd} is null on the final chunk (open-ended), which is what stops a
 * {@code MAX}-derived bound from silently excluding the highest key.
 */
@Entity
@Table(name = "derivation_chunk")
@Getter
@Setter
@NoArgsConstructor
public class DerivationChunk {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "run_id", nullable = false)
    private Long runId;

    @Column(name = "chunk_index", nullable = false)
    private Integer chunkIndex;

    @Column(name = "range_start", nullable = false)
    private String rangeStart;

    @Column(name = "range_end")
    private String rangeEnd;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ChunkState state = ChunkState.PENDING;

    @Column(name = "claimed_by")
    private String claimedBy;

    @Column(name = "lease_expires_at")
    private Instant leaseExpiresAt;

    @Column(nullable = false)
    private Integer attempts = 0;

    @Column(name = "rows_archived")
    private Long rowsArchived;

    @Column(name = "rows_written")
    private Long rowsWritten;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "error_message")
    private String errorMessage;
}
