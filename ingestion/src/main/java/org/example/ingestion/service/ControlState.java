package org.example.ingestion.service;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Per-pod runtime control: a stop flag honored by the drain loop, a guard preventing
 * overlapping drains, the in-flight Batch execution id (for stop/restart), and the last
 * chunk metrics (for /status).
 */
@Component
public class ControlState {

    private final AtomicBoolean stopped = new AtomicBoolean(false);
    private final AtomicBoolean draining = new AtomicBoolean(false);
    private final AtomicReference<Long> currentJobExecutionId = new AtomicReference<>();
    private final AtomicReference<Long> currentChunkId = new AtomicReference<>();
    private final AtomicReference<Long> lastStoppedExecutionId = new AtomicReference<>();
    private final AtomicReference<String> lastMetrics = new AtomicReference<>("none");

    public boolean isStopped() { return stopped.get(); }
    public void stop() { stopped.set(true); }
    public void clearStop() { stopped.set(false); }

    /** Try to become the single active drainer; false if one is already running. */
    public boolean beginDrain() { return draining.compareAndSet(false, true); }
    public void endDrain() { draining.set(false); }
    public boolean isDraining() { return draining.get(); }

    public Long getCurrentJobExecutionId() { return currentJobExecutionId.get(); }
    public void setCurrentJobExecutionId(Long id) { currentJobExecutionId.set(id); }

    public Long getCurrentChunkId() { return currentChunkId.get(); }
    public void setCurrentChunkId(Long id) { currentChunkId.set(id); }

    public Long getLastStoppedExecutionId() { return lastStoppedExecutionId.get(); }
    public void setLastStoppedExecutionId(Long id) { lastStoppedExecutionId.set(id); }

    public String getLastMetrics() { return lastMetrics.get(); }
    public void setLastMetrics(String metrics) { lastMetrics.set(metrics); }
}
