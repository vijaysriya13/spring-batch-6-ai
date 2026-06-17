package org.example.ingestion.job;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Maps a file_type to the job that handles it. New CSV types register automatically by
 * declaring an {@link AbstractIngestionJob} bean — no central edits required.
 */
@Component
public class IngestionJobRegistry {

    private final Map<String, AbstractIngestionJob<?>> byFileType;

    public IngestionJobRegistry(List<AbstractIngestionJob<?>> jobs) {
        this.byFileType = jobs.stream()
                .collect(Collectors.toMap(
                        j -> j.fileType().toUpperCase(),
                        Function.identity()));
    }

    public Optional<AbstractIngestionJob<?>> forFileType(String fileType) {
        if (fileType == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(byFileType.get(fileType.toUpperCase()));
    }
}
