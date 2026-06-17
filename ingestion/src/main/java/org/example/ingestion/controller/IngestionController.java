package org.example.ingestion.controller;

import org.example.ingestion.configuration.WorkerIdentity;
import org.example.ingestion.service.ControlState;
import org.example.ingestion.service.IngestionRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Manual operator controls for this pod. The normal trigger is the poll scheduler; these
 * endpoints let an operator start/stop/resume a pod and inspect its state.
 */
@RestController
@RequestMapping("/api/ingestion")
public class IngestionController {

    private static final Logger log = LoggerFactory.getLogger(IngestionController.class);

    private final IngestionRunner runner;
    private final ControlState control;
    private final JobOperator jobOperator;
    private final WorkerIdentity identity;

    public IngestionController(IngestionRunner runner, ControlState control,
                               JobOperator jobOperator, WorkerIdentity identity) {
        this.runner = runner;
        this.control = control;
        this.jobOperator = jobOperator;
        this.identity = identity;
    }

    /** Begin draining now (clears any stop flag). */
    @PostMapping("/start")
    public Map<String, Object> start() {
        control.clearStop();
        runner.drainAsync();
        log.info("Operator START on worker {}", identity.get());
        return status();
    }

    /** Graceful stop: halt the claim loop and stop the in-flight Batch job. */
    @PostMapping("/stop")
    public Map<String, Object> stop() {
        control.stop();
        Long exec = control.getCurrentJobExecutionId();
        boolean signalled = false;
        if (exec != null) {
            try {
                signalled = jobOperator.stop(exec);
            } catch (Exception e) {
                log.warn("Stop signal for execution {} failed: {}", exec, e.getMessage());
            }
        }
        log.info("Operator STOP on worker {} (in-flight execution {} signalled={})", identity.get(), exec, signalled);
        return status();
    }

    /** Clear the stop flag and resume draining; requeued chunks are re-claimed normally. */
    @PostMapping("/resume")
    public Map<String, Object> resume() {
        control.clearStop();
        runner.drainAsync();
        log.info("Operator RESUME on worker {}", identity.get());
        return status();
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("workerId", identity.get());
        m.put("stopped", control.isStopped());
        m.put("draining", control.isDraining());
        m.put("currentChunkId", control.getCurrentChunkId());
        m.put("currentJobExecutionId", control.getCurrentJobExecutionId());
        m.put("lastMetrics", control.getLastMetrics());
        return m;
    }
}
