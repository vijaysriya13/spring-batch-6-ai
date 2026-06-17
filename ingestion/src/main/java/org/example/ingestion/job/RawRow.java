package org.example.ingestion.job;

/**
 * A single physical CSV data line as read from a chunk, before parsing. Carries the file
 * line number and raw text so skipped rows can be recorded with full context.
 *
 * @param lineNumber 1-based line number within the file (including the header line)
 * @param rawLine    the raw, untokenized line text
 */
public record RawRow(long lineNumber, String rawLine) {
}
