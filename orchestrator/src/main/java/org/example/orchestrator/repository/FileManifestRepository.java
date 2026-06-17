package org.example.orchestrator.repository;

import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.ManifestStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface FileManifestRepository extends JpaRepository<FileManifest, Long> {

    Optional<FileManifest> findByFileNameAndChecksum(String fileName, String checksum);

    boolean existsByFileNameAndChecksum(String fileName, String checksum);

    List<FileManifest> findByStatusIn(List<ManifestStatus> statuses);
}
