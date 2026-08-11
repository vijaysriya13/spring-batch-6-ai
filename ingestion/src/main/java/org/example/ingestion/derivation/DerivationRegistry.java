package org.example.ingestion.derivation;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Maps a derivation name to the bean that implements it. New derived tables register
 * automatically by declaring a {@link Derivation} bean — no central edits required, mirroring
 * {@code IngestionJobRegistry}.
 */
@Component
public class DerivationRegistry {

    private final Map<String, Derivation> byName;

    public DerivationRegistry(List<Derivation> derivations) {
        this.byName = derivations.stream()
                .collect(Collectors.toMap(Derivation::name, Function.identity()));
    }

    public Optional<Derivation> forName(String name) {
        if (name == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(byName.get(name));
    }
}
