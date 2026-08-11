package org.example.ingestion.derivation;

/**
 * Rebuilds one derived table from landed data. Registers itself by declaring a bean — see
 * {@link DerivationRegistry} — exactly as an {@code AbstractIngestionJob} does for a file type.
 *
 * <p>The orchestrator decides <em>when</em> a derivation runs and how its work is split; an
 * implementation only needs to rebuild the key range it is handed.
 */
public interface Derivation {

    /** Must match the {@code name} of a configured orchestrator derivation. */
    String name();

    /**
     * Archive, clear and rebuild one key range. Implementations must be {@code @Transactional}
     * so a failure mid-rebuild rolls back to the pre-chunk state and the retry re-archives the
     * correct original values.
     */
    Result rebuild(DerivationWork work);

    record Result(long archived, long written) {
    }
}
