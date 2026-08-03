package org.example.ingestion.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

/** Verifies RFC-4180 field splitting (B1): quoted commas, escaped quotes, empties. */
class CsvFieldsTest {

    @Test
    void plainUnquotedFieldsParseIdenticallyToOldSplit() {
        assertArrayEquals(new String[]{"a", "b", "c"}, CsvFields.parse("a,b,c"));
    }

    @Test
    void preservesEmptyTrailingAndMiddleFields() {
        assertArrayEquals(new String[]{"a", "", "c", ""}, CsvFields.parse("a,,c,"));
    }

    @Test
    void quotedCommaIsOneField() {
        assertArrayEquals(new String[]{"1", "Smith, Jr.", "ok"},
                CsvFields.parse("1,\"Smith, Jr.\",ok"));
    }

    @Test
    void escapedQuotesAreUnescaped() {
        assertArrayEquals(new String[]{"3", "he said \"hi\"", "ok"},
                CsvFields.parse("3,\"he said \"\"hi\"\"\",ok"));
    }

    @Test
    void embeddedNewlineInsideQuotesIsPreserved() {
        assertArrayEquals(new String[]{"2", "multi\nline", "ok"},
                CsvFields.parse("2,\"multi\nline\",ok"));
    }

    @Test
    void pipeDelimitedPlainFields() {
        assertArrayEquals(new String[]{"a", "b", "c"}, CsvFields.parse("a|b|c", '|'));
    }

    @Test
    void pipeDelimitedQuotedFieldContainingPipe() {
        // A literal pipe inside quotes is content, not a delimiter.
        assertArrayEquals(new String[]{"1", "a|b", "ok"},
                CsvFields.parse("1|\"a|b\"|ok", '|'));
    }

    @Test
    void pipeDelimiterDoesNotSplitOnCommas() {
        assertArrayEquals(new String[]{"x,y", "z"}, CsvFields.parse("x,y|z", '|'));
    }

    @Test
    void pipeDelimitedPreservesEmptyFields() {
        assertArrayEquals(new String[]{"a", "", "c"}, CsvFields.parse("a||c", '|'));
    }

    // ---- multi-character delimiter (|^|), the current data-file format ----

    @Test
    void multiCharDelimiterSplitsPlainFields() {
        assertArrayEquals(new String[]{"a", "b", "c"}, CsvFields.parse("a|^|b|^|c", "|^|"));
    }

    @Test
    void loneDelimiterCharacterIsOrdinaryContent() {
        // The whole point of |^|: a bare '|' in an unquoted field must not start a new field.
        // Narrowing the delimiter to its first char would wrongly yield 5 fields here.
        assertArrayEquals(new String[]{"a|b", "c^d", "e"},
                CsvFields.parse("a|b|^|c^d|^|e", "|^|"));
    }

    @Test
    void multiCharDelimiterInsideQuotesIsContent() {
        assertArrayEquals(new String[]{"1", "a|^|b", "ok"},
                CsvFields.parse("1|^|\"a|^|b\"|^|ok", "|^|"));
    }

    @Test
    void multiCharDelimiterPreservesEmptyLeadingAndTrailingFields() {
        assertArrayEquals(new String[]{"", "b", "", ""},
                CsvFields.parse("|^|b|^||^|", "|^|"));
    }

    @Test
    void multiCharDelimiterWithEmbeddedNewlineInsideQuotes() {
        assertArrayEquals(new String[]{"2", "123 Main St\nApt 4", "ok"},
                CsvFields.parse("2|^|\"123 Main St\nApt 4\"|^|ok", "|^|"));
    }

    @Test
    void truncatedDelimiterAtEndOfRecordIsContent() {
        // "|^" is a prefix of the delimiter but not a match; it belongs to the last field.
        assertArrayEquals(new String[]{"a", "b|^"}, CsvFields.parse("a|^|b|^", "|^|"));
    }
}
