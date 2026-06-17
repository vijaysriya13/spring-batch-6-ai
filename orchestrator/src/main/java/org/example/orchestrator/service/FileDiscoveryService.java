package org.example.orchestrator.service;

import org.example.orchestrator.domain.FileManifest;

import java.util.List;

/**
 * Discovers new input files and triggers partitioning. Implementations:
 * {@link LocalFileDiscoveryService} (shared volume, default) and
 * {@link CosFileDiscoveryService} (IBM Cloud Object Storage).
 */
public interface FileDiscoveryService {

    /** Discover and partition any new files. Returns the manifests created this run. */
    List<FileManifest> scanOnce();
}
