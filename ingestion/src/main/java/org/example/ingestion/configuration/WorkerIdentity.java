package org.example.ingestion.configuration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.net.UnknownHostException;

/**
 * Provides this pod's stable worker id. Prefers the configured/env {@code WORKER_ID};
 * otherwise uses the hostname (the container id under docker compose --scale). A stable id
 * means a restart reuses its existing {@code worker_heartbeat} row rather than leaking one.
 */
@Component
public class WorkerIdentity {

    private static final Logger log = LoggerFactory.getLogger(WorkerIdentity.class);

    private final String workerId;

    public WorkerIdentity(IngestionProperties props) {
        String configured = props.getWorkerId();
        if (configured != null && !configured.isBlank()) {
            this.workerId = configured;
        } else {
            this.workerId = hostname();
        }
        log.info("Worker id = {}", this.workerId);
    }

    public String get() {
        return workerId;
    }

    private static String hostname() {
        String env = System.getenv("HOSTNAME");
        if (env != null && !env.isBlank()) {
            return env;
        }
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "worker-" + ProcessHandle.current().pid();
        }
    }
}
