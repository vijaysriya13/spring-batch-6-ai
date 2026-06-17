package org.example.ingestion.scheduler;

import org.example.ingestion.service.ChunkClaimService;
import org.example.ingestion.service.ControlState;
import org.example.ingestion.service.IngestionRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Pull-model trigger: each pod polls the DB for claimable chunks and drains when work is
 * available. All pods poll independently; SKIP LOCKED in the claim dedups across pods, so
 * no distributed lock is needed. The orchestrator's hourly file discovery is what makes
 * work appear; this poll is a short interval to pick it up promptly.
 */
@Component
public class IngestionScheduler {

    private static final Logger log = LoggerFactory.getLogger(IngestionScheduler.class);

    private final ChunkClaimService claimService;
    private final IngestionRunner runner;
    private final ControlState control;

    public IngestionScheduler(ChunkClaimService claimService,
                              IngestionRunner runner,
                              ControlState control) {
        this.claimService = claimService;
        this.runner = runner;
        this.control = control;
    }

    @Scheduled(fixedDelayString = "${ingestion.worker.poll-fixed-delay-ms}")
    public void poll() {
        if (control.isStopped() || control.isDraining()) {
            return;
        }
        try {
            if (claimService.hasClaimableWork()) {
                runner.drainAsync();
            }
        } catch (Exception e) {
            log.warn("Poll failed: {}", e.getMessage());
        }
    }
}
