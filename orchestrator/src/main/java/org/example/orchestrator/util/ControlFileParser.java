package org.example.orchestrator.util;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Parses the control file that accompanies every data file. Each delivery is a pair sharing a
 * basename — {@code transactions_20260618.dat} plus {@code transactions_20260618.ctl} — and the
 * control file is the authority on what the data file should contain:
 *
 * <pre>
 *   &lt;date&gt;|&lt;recordCount&gt;|&lt;checksum&gt;
 *   20260618|200000|3f9a2c...e1b7
 * </pre>
 *
 * <p>Delimiter and field positions come from {@link OrchestratorProperties}, so a change in the
 * upstream layout is a YAML edit rather than a code change. Extra trailing fields are tolerated.
 *
 * <p>This replaces the previous in-file trailer record: control totals now arrive out-of-band, and
 * the control file's existence doubles as the signal that the data file is completely written.
 */
@Component
public class ControlFileParser {

    /** The declared contents of a control file. {@code checksum} is hex, case as delivered. */
    public record Control(String fileDate, long recordCount, String checksum) {
    }

    /**
     * Outcome of a parse: exactly one of {@code control} / {@code error} is present. Modelled the
     * same way the trailer check was — an error string rather than an exception, because a bad
     * control file marks one manifest FAILED and must not abort the whole discovery scan.
     */
    public record Result(Control control, String error) {
        public static Result ok(Control c) {
            return new Result(c, null);
        }

        public static Result error(String message) {
            return new Result(null, message);
        }

        public boolean isError() {
            return error != null;
        }
    }

    private final OrchestratorProperties props;

    public ControlFileParser(OrchestratorProperties props) {
        this.props = props;
    }

    /**
     * Parses the raw text of a control file. Blank lines are ignored and the first non-blank line
     * is used, so a trailing newline (or a file written with a final CRLF) parses cleanly.
     */
    public Result parse(String controlText) {
        if (controlText == null || controlText.isBlank()) {
            return Result.error("control file is empty");
        }

        String line = firstNonBlankLine(controlText);
        if (line == null) {
            return Result.error("control file has no non-blank line");
        }

        // Literal split — the default delimiter '|' is a regex metacharacter.
        String delimiter = props.getControlDelimiter();
        String[] fields = line.split(Pattern.quote(delimiter), -1);

        int dateIdx = props.getControlDateFieldIndex();
        int countIdx = props.getControlCountFieldIndex();
        int checksumIdx = props.getControlChecksumFieldIndex();
        int required = Math.max(dateIdx, Math.max(countIdx, checksumIdx));
        if (fields.length <= required) {
            return Result.error("control file has " + fields.length + " field(s), expected at least "
                    + (required + 1) + " (line: '" + line + "')");
        }

        long recordCount;
        String rawCount = fields[countIdx].trim();
        try {
            recordCount = Long.parseLong(rawCount);
        } catch (NumberFormatException e) {
            return Result.error("control record count not numeric: '" + rawCount + "'");
        }
        if (recordCount < 0) {
            return Result.error("control record count is negative: " + recordCount);
        }

        String checksum = fields[checksumIdx].trim();
        if (checksum.isEmpty()) {
            return Result.error("control checksum is blank (line: '" + line + "')");
        }

        return Result.ok(new Control(fields[dateIdx].trim(), recordCount, checksum));
    }

    /**
     * @return an error message when {@code actualChecksum} does not match the declared one; empty
     *         when it does. Hex comparison is case-insensitive: {@code HexFormat} emits lowercase
     *         but upstream may deliver uppercase.
     */
    public Optional<String> validateChecksum(Control control, String actualChecksum) {
        if (!control.checksum().equalsIgnoreCase(actualChecksum)) {
            return Optional.of("checksum mismatch: control declares " + control.checksum()
                    + ", data file is " + actualChecksum);
        }
        return Optional.empty();
    }

    /**
     * @return an error message when the indexed record count does not match the declared one;
     *         empty when it does.
     */
    public Optional<String> validateRecordCount(Control control, long indexedRecordCount) {
        if (control.recordCount() != indexedRecordCount) {
            return Optional.of("record count mismatch: control declares " + control.recordCount()
                    + ", data file has " + indexedRecordCount);
        }
        return Optional.empty();
    }

    private static String firstNonBlankLine(String text) {
        for (String line : text.split("\\R")) {
            if (!line.isBlank()) {
                return line.trim();
            }
        }
        return null;
    }
}
