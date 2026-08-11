package org.example.ingestion.util;

import java.util.regex.Pattern;

/**
 * Field cleansing rules applied when building derived tables from landed data.
 *
 * <p>A shared utility beside {@link CsvFields} rather than private helpers on a job: the three
 * ingestion jobs already duplicate the same parsing helpers between them, and repeating that for
 * cleansing rules would mean maintaining the same regex in several places.
 *
 * <p>Landing tables store values exactly as delivered; cleansing happens on the way into a derived
 * table, so the raw form always stays queryable.
 */
public final class FieldCleansers {

    /**
     * A leading salutation, requiring either a period or whitespace after the title.
     *
     * <p>Both looser forms are wrong: {@code \s*} alone would strip "Miss" from "Missy Elliott"
     * and leave "y", while {@code \s+} alone would miss "Mr.Song" where no space follows the
     * period.
     */
    private static final Pattern SALUTATION = Pattern.compile(
            "^(mr|mrs|ms|miss|dr|prof|sir|madam|rev)(\\.\\s*|\\s+)", Pattern.CASE_INSENSITIVE);

    /** Anything that is not a letter, combining mark or space. {@code \p{L}} keeps accented
     *  and non-Latin names intact, which {@code [A-Za-z]} would destroy. */
    private static final Pattern NON_NAME = Pattern.compile("[^\\p{L}\\p{M} ]");

    private static final Pattern MULTI_SPACE = Pattern.compile("\\s{2,}");

    private FieldCleansers() {
    }

    /**
     * Strips a leading salutation and all punctuation, then collapses whitespace.
     * {@code "Mr.Song'sworht"} becomes {@code "Songsworht"}.
     *
     * @return the cleansed name, or null when nothing usable survives
     */
    public static String cleanName(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String s = SALUTATION.matcher(raw.trim()).replaceAll("");
        s = NON_NAME.matcher(s).replaceAll("");
        s = MULTI_SPACE.matcher(s).replaceAll(" ").trim();
        return s.isEmpty() ? null : s;
    }
}
