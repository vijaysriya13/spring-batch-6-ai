package org.example.ingestion.service;

import org.example.ingestion.configuration.IngestionProperties;
import org.example.ingestion.configuration.WorkerIdentity;
import org.example.ingestion.derivation.Derivation;
import org.example.ingestion.derivation.DerivationRegistry;
import org.example.ingestion.derivation.DerivationWork;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Optional;

/**
 * Drains claimable derivation chunks: claim one, look up the bean that implements it, rebuild
 * that key range, record the outcome.
 *
 * <p>The rebuild is invoked on a <em>different</em> bean, so Spring's transaction proxy applies.
 * Calling it on {@code this} would be a self-invocation, the proxy would be bypassed, and the
 * archive/clear/insert would silently stop being atomic.
 */
@Service
public class DerivationRunner {

    private static final Logger log = LoggerFactory.getLogger(DerivationRunner.class);

    private final DerivationChunkClaimService claimService;
    private final DerivationRegistry registry;
    private final WorkerIdentity workerIdentity;
    private final IngestionProperties props;
    private final ControlState control;

    public DerivationRunner(DerivationChunkClaimService claimService,
                            DerivationRegistry registry,
                            WorkerIdentity workerIdentity,
                            IngestionProperties props,
                            ControlState control) {
        this.claimService = claimService;
        this.registry = registry;
        this.workerIdentity = workerIdentity;
        this.props = props;
        this.control = control;
    }

    /** Claim and rebuild until no chunk is available or the pod is asked to stop. */
    public void drain() {
        while (!control.isStopped()) {
            Optional<DerivationWork> claimed =
                    claimService.claim(workerIdentity.get(), props.getLeaseSeconds());
            if (claimed.isEmpty()) {
                return;
            }
            run(claimed.get());
        }
    }

    private void run(DerivationWork w) {
        try {
            Derivation derivation = registry.forName(w.name()).orElseThrow(() ->
                    new IllegalStateException("No derivation registered for '" + w.name() + "'"));

            Derivation.Result r = derivation.rebuild(w);
            claimService.markCompleted(w.chunkId(), r.archived(), r.written());
            log.info("Derivation {} chunk {} [{}, {}) @ {} — archived {}, wrote {}",
                    w.name(), w.chunkId(), w.rangeStart(), w.rangeEnd(), w.bizDate(),
                    r.archived(), r.written());
        } catch (Exception e) {
            log.error("Derivation {} chunk {} failed (attempt {}): {}",
                    w.name(), w.chunkId(), w.attempts(), e.getMessage(), e);
            claimService.markFailedOrRequeue(
                    w.chunkId(), w.attempts(), props.getMaxAttempts(), e.getMessage());
        }
    }
}
