package org.example.ingestion.util;

import org.junit.jupiter.api.Test;

import static org.example.ingestion.util.FieldCleansers.cleanName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Verifies name cleansing. The salutation rule is the fiddly part: it must strip a title whether
 * or not a space follows the period, without eating a name that merely starts with a title.
 */
class FieldCleansersTest {

    @Test
    void stripsSalutationWithNoSpaceAfterPeriod() {
        // The motivating case: "Mr." runs straight into the name.
        assertEquals("Songsworht", cleanName("Mr.Song'sworht"));
    }

    @Test
    void stripsSalutationWithPeriodAndSpace() {
        assertEquals("Song", cleanName("Mr. Song"));
    }

    @Test
    void stripsSalutationWithoutPeriod() {
        assertEquals("Song", cleanName("Mr Song"));
    }

    @Test
    void isCaseInsensitive() {
        assertEquals("Hopper", cleanName("MRS. Hopper"));
    }

    @Test
    void doesNotStripNameMerelyStartingWithATitle() {
        // Regression guard: a "\\s*" suffix on the salutation pattern would strip "Miss"
        // and leave "y Elliott".
        assertEquals("Missy Elliott", cleanName("Missy Elliott"));
        assertEquals("Drew Barrymore", cleanName("Drew Barrymore"));
    }

    @Test
    void removesApostrophesAndPunctuation() {
        assertEquals("OBrien", cleanName("O'Brien"));
        assertEquals("SmithJones", cleanName("Smith-Jones"));
    }

    @Test
    void keepsAccentedAndNonLatinLetters() {
        assertEquals("Zoë Müller", cleanName("Zoë Müller"));
    }

    @Test
    void collapsesInnerWhitespace() {
        assertEquals("Ada Lovelace", cleanName("Ada    Lovelace"));
    }

    @Test
    void nullWhenNothingUsableSurvives() {
        assertNull(cleanName("###"));
        assertNull(cleanName("'''"));
    }

    @Test
    void nullOnNullOrBlank() {
        assertNull(cleanName(null));
        assertNull(cleanName("   "));
    }
}
