package org.example.orchestrator.scheduler;

import org.example.orchestrator.service.FileDiscoveryService;
import org.example.orchestrator.service.HeartbeatCleanupService;
import org.example.orchestrator.service.ReaperService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Drives the orchestrator's periodic work. Disabled under any data-generation run
 * (the {@code datagen-infra} profile, which every {@code datagen*} profile co-activates).
 */
@Component
@Profile("!datagen-infra")
public class OrchestratorScheduler {

    private static final Logger log = LoggerFactory.getLogger(OrchestratorScheduler.class);

    private final FileDiscoveryService discoveryService;
    private final ReaperService reaperService;
    private final HeartbeatCleanupService cleanupService;

    public OrchestratorScheduler(FileDiscoveryService discoveryService,
                                 ReaperService reaperService,
                                 HeartbeatCleanupService cleanupService) {
        this.discoveryService = discoveryService;
        this.reaperService = reaperService;
        this.cleanupService = cleanupService;
    }

    /** Discover + partition any files already present as soon as the app is ready. */
    @EventListener(ApplicationReadyEvent.class)
    public void onStartup() {
        log.info("Orchestrator ready; running initial file discovery");
        safeScan();
    }

    /** Periodic file discovery (the hourly schedule). */
    @Scheduled(cron = "${ingestion.orchestrator.discovery-cron}")
    public void discover() {
        safeScan();
    }

    @Scheduled(fixedDelayString = "${ingestion.orchestrator.reaper-fixed-delay-ms}")
    public void reap() {
        try {
            reaperService.reap();
        } catch (Exception e) {
            log.error("Reaper tick failed: {}", e.getMessage(), e);
        }
    }

    @Scheduled(fixedDelayString = "${ingestion.orchestrator.cleanup-fixed-delay-ms}")
    public void cleanup() {
        try {
            cleanupService.cleanup();
        } catch (Exception e) {
            log.error("Heartbeat cleanup tick failed: {}", e.getMessage(), e);
        }
    }

    private void safeScan() {
        try {
            discoveryService.scanOnce();
        } catch (Exception e) {
            log.error("File discovery failed: {}", e.getMessage(), e);
        }
    }
}
