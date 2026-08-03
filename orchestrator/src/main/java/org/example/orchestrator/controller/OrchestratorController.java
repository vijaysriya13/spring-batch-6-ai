package org.example.orchestrator.controller;

import org.example.orchestrator.configuration.RequiresDatabase;
import org.example.orchestrator.domain.ChunkState;
import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.WorkerHeartbeat;
import org.example.orchestrator.repository.FileManifestRepository;
import org.example.orchestrator.repository.IngestionChunkRepository;
import org.example.orchestrator.repository.WorkerHeartbeatRepository;
import org.example.orchestrator.service.FileDiscoveryService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/orchestrator")
@RequiresDatabase
public class OrchestratorController {

    private final FileDiscoveryService discoveryService;
    private final FileManifestRepository manifestRepo;
    private final IngestionChunkRepository chunkRepo;
    private final WorkerHeartbeatRepository heartbeatRepo;

    public OrchestratorController(FileDiscoveryService discoveryService,
                                  FileManifestRepository manifestRepo,
                                  IngestionChunkRepository chunkRepo,
                                  WorkerHeartbeatRepository heartbeatRepo) {
        this.discoveryService = discoveryService;
        this.manifestRepo = manifestRepo;
        this.chunkRepo = chunkRepo;
        this.heartbeatRepo = heartbeatRepo;
    }

    /** Manually discover + partition any new file in the data directory. */
    @PostMapping("/scan")
    public Map<String, Object> scan() {
        List<FileManifest> created = discoveryService.scanOnce();
        return Map.of(
                "discovered", created.size(),
                "manifestIds", created.stream().map(FileManifest::getId).toList());
    }

    /** Manifest status with a per-state chunk breakdown. */
    @GetMapping("/manifests/{id}")
    public ResponseEntity<Map<String, Object>> manifest(@PathVariable Long id) {
        return manifestRepo.findById(id)
                .map(m -> {
                    Map<ChunkState, Long> breakdown = new EnumMap<>(ChunkState.class);
                    for (ChunkState s : ChunkState.values()) {
                        breakdown.put(s, chunkRepo.countByManifestIdAndState(id, s));
                    }
                    Map<String, Object> body = Map.of(
                            "id", m.getId(),
                            "fileName", m.getFileName(),
                            "fileType", m.getFileType(),
                            "status", m.getStatus(),
                            "totalLines", m.getTotalLines(),
                            "totalChunks", m.getTotalChunks(),
                            "chunks", breakdown);
                    return ResponseEntity.ok(body);
                })
                .orElse(ResponseEntity.notFound().build());
    }

    /** Live/dead worker view. */
    @GetMapping("/workers")
    public List<WorkerHeartbeat> workers() {
        return heartbeatRepo.findAll();
    }
}
