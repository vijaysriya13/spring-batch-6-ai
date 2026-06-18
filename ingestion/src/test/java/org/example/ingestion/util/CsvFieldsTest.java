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
}
