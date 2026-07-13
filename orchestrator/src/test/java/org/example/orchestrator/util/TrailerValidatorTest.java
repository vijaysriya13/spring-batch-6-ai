package org.example.orchestrator.util;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Verifies trailer control-total parsing/validation across delimiters and defect cases. */
class TrailerValidatorTest {

    private final TrailerValidator validator = new TrailerValidator(defaultProps());

    private static OrchestratorProperties defaultProps() {
        OrchestratorProperties p = new OrchestratorProperties();
        p.setTrailerMarker("Trailer");
        p.setTrailerCountFieldIndex(2);
        return p;
    }

    @Test
    void commaTrailerCountMatches() {
        assertTrue(validator.validate("Trailer,accounts.csv,97041", ",", 97041).isEmpty());
    }

    @Test
    void pipeTrailerCountMatches() {
        assertTrue(validator.validate("Trailer|transactions.csv|200000", "|", 200000).isEmpty());
    }

    @Test
    void countMismatchReported() {
        Optional<String> err = validator.validate("Trailer|f|200000", "|", 199999);
        assertFalse(err.isEmpty());
        assertTrue(err.get().contains("mismatch"), err.get());
        assertTrue(err.get().contains("200000") && err.get().contains("199999"), err.get());
    }

    @Test
    void badMarkerReported() {
        Optional<String> err = validator.validate("Footer|f|10", "|", 10);
        assertFalse(err.isEmpty());
        assertTrue(err.get().contains("marker"), err.get());
    }

    @Test
    void nonNumericCountReported() {
        Optional<String> err = validator.validate("Trailer|f|NaN", "|", 10);
        assertFalse(err.isEmpty());
        assertTrue(err.get().contains("numeric"), err.get());
    }

    @Test
    void nullTrailerReported() {
        assertFalse(validator.validate(null, ",", 10).isEmpty());
    }

    @Test
    void missingCountFieldReported() {
        // Only two fields; index 2 is out of range.
        Optional<String> err = validator.validate("Trailer|f", "|", 10);
        assertFalse(err.isEmpty());
        assertTrue(err.get().contains("count field"), err.get());
    }
}
