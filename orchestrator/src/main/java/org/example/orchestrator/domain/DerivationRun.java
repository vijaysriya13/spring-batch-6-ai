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
import java.time.LocalDate;

/**
 * One rebuild of a derived table for one business date. Keyed on {@code (biz_date, name)} rather
 * than on a manifest: a derivation can require several source loads, so it belongs to a business
 * run rather than to any single file.
 */
@Entity
@Table(name = "derivation_run")
@Getter
@Setter
@NoArgsConstructor
public class DerivationRun {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "biz_date", nullable = false)
    private LocalDate bizDate;

    @Column(nullable = false)
    private String name;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private DerivationState state = DerivationState.PENDING;

    @Column(name = "total_chunks")
    private Integer totalChunks;

    /** When the first prerequisite landed — the clock the overdue window runs against. */
    @Column(name = "waiting_since")
    private Instant waitingSince;

    /** File types still outstanding, comma-separated. Diagnostic only. */
    @Column(name = "waiting_on")
    private String waitingOn;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt = Instant.now();

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "error_message")
    private String errorMessage;
}
