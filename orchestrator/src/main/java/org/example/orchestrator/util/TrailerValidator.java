package org.example.orchestrator.util;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Validates a file's trailer (control-total footer) against the actual indexed data-record
 * count. The trailer layout is {@code <marker><delim>FileName<delim>RecordCount} where
 * {@code RecordCount} is the number of data rows (excluding header and trailer). Marker and
 * count-field position come from {@link OrchestratorProperties}; the delimiter is the file
 * type's delimiter (passed in, since it varies per type).
 */
@Component
public class TrailerValidator {

    private final OrchestratorProperties props;

    public TrailerValidator(OrchestratorProperties props) {
        this.props = props;
    }

    /**
     * @return an error message when the trailer is missing/malformed or its declared count does
     *         not equal {@code indexedDataCount}; empty when valid.
     */
    public Optional<String> validate(String trailerLine, String delimiter, long indexedDataCount) {
        if (trailerLine == null) {
            return Optional.of("trailer expected but no trailer record was found");
        }
        // Literal split — a delimiter like '|' is a regex metacharacter.
        String[] fields = trailerLine.split(Pattern.quote(delimiter), -1);

        String marker = props.getTrailerMarker();
        if (marker != null && !marker.isBlank()) {
            if (fields.length == 0 || !marker.equals(fields[0].trim())) {
                return Optional.of("bad trailer marker: expected '" + marker + "' but got '"
                        + (fields.length > 0 ? fields[0].trim() : "") + "'");
            }
        }

        int idx = props.getTrailerCountFieldIndex();
        if (idx < 0 || idx >= fields.length) {
            return Optional.of("trailer missing count field at index " + idx + " (line: '" + trailerLine + "')");
        }

        long declared;
        try {
            declared = Long.parseLong(fields[idx].trim());
        } catch (NumberFormatException e) {
            return Optional.of("trailer count not numeric: '" + fields[idx].trim() + "'");
        }

        if (declared != indexedDataCount) {
            return Optional.of("trailer count mismatch: declared " + declared
                    + ", indexed " + indexedDataCount);
        }
        return Optional.empty();
    }
}
