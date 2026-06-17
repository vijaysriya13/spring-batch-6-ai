package org.example.orchestrator.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;

@Entity
@Table(name = "worker_heartbeat")
@Getter
@Setter
@NoArgsConstructor
public class WorkerHeartbeat {

    @Id
    @Column(name = "worker_id")
    private String workerId;

    @Column(nullable = false)
    private String status = "ALIVE";

    @Column(name = "last_heartbeat", nullable = false)
    private Instant lastHeartbeat = Instant.now();

    @Column(name = "started_at", nullable = false)
    private Instant startedAt = Instant.now();

    @Column(name = "active_chunks", nullable = false)
    private int activeChunks = 0;
}
