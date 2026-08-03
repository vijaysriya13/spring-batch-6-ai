package org.example.orchestrator.util;

import org.example.orchestrator.configuration.OrchestratorProperties;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies control-file parsing and the two control-total checks. A control file is the only
 * evidence the orchestrator has that a data file arrived complete, so malformed input must produce
 * an actionable message rather than an exception that aborts the whole discovery scan.
 */
class ControlFileParserTest {

    private final ControlFileParser parser = new ControlFileParser(new OrchestratorProperties());

    private static final String SHA = "3f9a2c1b4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f8";

    @Test
    void parsesWellFormedControlLine() {
        ControlFileParser.Result r = parser.parse("20260618|200000|" + SHA);
        assertFalse(r.isError());
        assertEquals("20260618", r.control().fileDate());
        assertEquals(200000L, r.control().recordCount());
        assertEquals(SHA, r.control().checksum());
    }

    @Test
    void toleratesTrailingNewlineAndSurroundingWhitespace() {
        ControlFileParser.Result r = parser.parse("  20260618 | 200000 | " + SHA + " \r\n");
        assertFalse(r.isError());
        assertEquals(200000L, r.control().recordCount());
        assertEquals(SHA, r.control().checksum());
    }

    @Test
    void toleratesExtraTrailingFields() {
        ControlFileParser.Result r = parser.parse("20260618|42|" + SHA + "|transactions.dat|extra");
        assertFalse(r.isError());
        assertEquals(42L, r.control().recordCount());
    }

    @Test
    void rejectsTooFewFields() {
        ControlFileParser.Result r = parser.parse("20260618|200000");
        assertTrue(r.isError());
        assertTrue(r.error().contains("expected at least 3"), r.error());
    }

    @Test
    void rejectsNonNumericCount() {
        ControlFileParser.Result r = parser.parse("20260618|many|" + SHA);
        assertTrue(r.isError());
        assertTrue(r.error().contains("not numeric"), r.error());
    }

    @Test
    void rejectsBlankChecksum() {
        ControlFileParser.Result r = parser.parse("20260618|10|");
        assertTrue(r.isError());
        assertTrue(r.error().contains("checksum is blank"), r.error());
    }

    @Test
    void rejectsEmptyOrWhitespaceOnlyFile() {
        assertTrue(parser.parse("").isError());
        assertTrue(parser.parse("   \n  \n").isError());
        assertTrue(parser.parse(null).isError());
    }

    @Test
    void checksumComparisonIsCaseInsensitive() {
        // HexFormat emits lowercase; upstream may deliver uppercase. Neither is a mismatch.
        ControlFileParser.Control c = parser.parse("20260618|1|" + SHA.toUpperCase()).control();
        assertTrue(parser.validateChecksum(c, SHA).isEmpty());
    }

    @Test
    void checksumMismatchNamesBothValues() {
        ControlFileParser.Control c = parser.parse("20260618|1|" + SHA).control();
        String error = parser.validateChecksum(c, "deadbeef").orElseThrow();
        assertTrue(error.contains(SHA), error);
        assertTrue(error.contains("deadbeef"), error);
    }

    @Test
    void recordCountMismatchNamesBothValues() {
        ControlFileParser.Control c = parser.parse("20260618|500|" + SHA).control();
        assertTrue(parser.validateRecordCount(c, 500).isEmpty());
        String error = parser.validateRecordCount(c, 499).orElseThrow();
        assertTrue(error.contains("500"), error);
        assertTrue(error.contains("499"), error);
    }
}
