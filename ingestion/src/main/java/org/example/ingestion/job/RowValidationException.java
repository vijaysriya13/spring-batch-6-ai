package org.example.ingestion.job;

/**
 * Thrown by a job's mapping/validation step when a row is invalid. The {@code reason} is a
 * stable, categorizable code (e.g. {@code NON_NUMERIC_BALANCE}) recorded in skipped_row.
 * Rows throwing this are skipped (not fatal) by the fault-tolerant step.
 */
public class RowValidationException extends RuntimeException {

    private final String reason;

    public RowValidationException(String reason) {
        super(reason);
        this.reason = reason;
    }

    public RowValidationException(String reason, Throwable cause) {
        super(reason, cause);
        this.reason = reason;
    }

    public String getReason() {
        return reason;
    }
}
