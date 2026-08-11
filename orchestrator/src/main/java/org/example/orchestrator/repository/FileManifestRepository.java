package org.example.orchestrator.repository;

import org.example.orchestrator.domain.FileManifest;
import org.example.orchestrator.domain.ManifestStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface FileManifestRepository extends JpaRepository<FileManifest, Long> {

    Optional<FileManifest> findByFileNameAndChecksum(String fileName, String checksum);

    /**
     * Most recent manifest for a file type. Its status is what proves that type's latest load
     * actually finished — {@code biz_date} in the landing table is already present mid-load.
     */
    Optional<FileManifest> findFirstByFileTypeOrderByIdDesc(String fileType);

    boolean existsByFileNameAndChecksum(String fileName, String checksum);

    List<FileManifest> findByStatusIn(List<ManifestStatus> statuses);
}
