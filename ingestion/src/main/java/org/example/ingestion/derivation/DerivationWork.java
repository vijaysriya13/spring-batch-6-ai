package org.example.ingestion.derivation;

import java.time.LocalDate;

/**
 * One claimed unit of derivation work: rebuild {@code [rangeStart, rangeEnd)} of a derived table
 * for one business date.
 *
 * <p>The range is half-open so adjacent chunks neither overlap nor leave gaps.
 * {@code rangeEnd} is null on the final chunk, meaning open-ended — a {@code MAX}-derived bound
 * with {@code <} would silently exclude the highest key.
 *
 * @param attempts the post-increment attempt count, used to decide requeue vs. terminal failure
 */
public record DerivationWork(long chunkId,
                             long runId,
                             String name,
                             LocalDate bizDate,
                             String rangeStart,
                             String rangeEnd,
                             int attempts) {
}
