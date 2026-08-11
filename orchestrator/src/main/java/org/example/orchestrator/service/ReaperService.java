package org.example.orchestrator.service;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.example.orchestrator.domain.ChunkState;
import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.ManifestStatus;
import org.example.orchestrator.repository.FileManifestRepository;
import org.example.orchestrator.repository.IngestionChunkRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

/**
 * Recovers work from failed pods and rolls up manifest completion.
 *
 * <p>Two-tier liveness recovery:
 * <ol>
 *   <li><b>Pod-level (primary):</b> stale heartbeat -> worker DEAD -> bulk-requeue all its
 *       in-progress chunks at once.</li>
 *   <li><b>Chunk-level (safety net):</b> any in-progress chunk whose lease expired.</li>
 * </ol>
 */
@Service
public class ReaperService {

    private static final Logger log = LoggerFactory.getLogger(ReaperService.class);

    private final OrchestratorProperties props;
    private final IngestionChunkRepository chunkRepo;
    private final FileManifestRepository manifestRepo;
    private final DerivationScheduler derivationScheduler;

    public ReaperService(OrchestratorProperties props,
                         IngestionChunkRepository chunkRepo,
                         FileManifestRepository manifestRepo,
                         DerivationScheduler derivationScheduler) {
        this.props = props;
        this.chunkRepo = chunkRepo;
        this.manifestRepo = manifestRepo;
        this.derivationScheduler = derivationScheduler;
    }

    @Transactional
    public void reap() {
        int max = props.getMaxAttempts();
        Instant threshold = Instant.now().minus(props.getHeartbeatTimeoutSeconds(), ChronoUnit.SECONDS);

        // 1. Pod-level: flag dead workers, then recover their chunks.
        int dead = chunkRepo.markStaleWorkersDead(threshold);
        int requeuedDead = chunkRepo.requeueChunksOfDeadWorkers(max);
        int failedDead = chunkRepo.failChunksOfDeadWorkers(max);

        // 2. Chunk-level safety net: expired leases not yet covered above.
        int requeuedLease = chunkRepo.requeueExpiredLeases(max);
        int failedLease = chunkRepo.failExpiredLeases(max);

        if (dead + requeuedDead + failedDead + requeuedLease + failedLease > 0) {
            log.warn("Reaper: {} workers->DEAD, requeued {} (+{} by lease), failed {} (+{} by lease)",
                    dead, requeuedDead, requeuedLease, failedDead, failedLease);
        }

        rollUpManifests();
        // Derived tables hang off manifest completion; recovering their chunks and closing out
        // finished runs happens on the same tick as everything else.
        derivationScheduler.reapAndRollUp();
    }

    private void rollUpManifests() {
        List<FileManifest> processing = manifestRepo.findByStatusIn(List.of(ManifestStatus.PROCESSING));
        for (FileManifest m : processing) {
            long total = chunkRepo.countByManifestId(m.getId());
            if (total == 0) {
                continue;
            }
            long completed = chunkRepo.countByManifestIdAndState(m.getId(), ChunkState.COMPLETED);
            long failed = chunkRepo.countByManifestIdAndState(m.getId(), ChunkState.FAILED);
            if (completed + failed < total) {
                continue; // still work outstanding
            }
            m.setStatus(failed > 0 ? ManifestStatus.FAILED : ManifestStatus.COMPLETED);
            m.setCompletedAt(Instant.now());
            if (failed > 0) {
                m.setErrorMessage(failed + " chunk(s) failed");
            }
            manifestRepo.save(m);
            log.info("Manifest {} ({}) -> {} ({} completed, {} failed of {})",
                    m.getId(), m.getFileName(), m.getStatus(), completed, failed, total);
            if (m.getStatus() == ManifestStatus.COMPLETED) {
                derivationScheduler.onManifestCompleted(m);
            }
        }
    }
}
