package org.example.orchestrator.domain;

/** Lifecycle of one derivation run (a named derived table for one business date). */
public enum DerivationState {

    /** At least one prerequisite has landed; still waiting for the rest. */
    PENDING,

    /**
     * Still waiting, but for longer than the configured window. Purely a visibility state —
     * an OVERDUE run stays eligible, so a late feed still completes it normally.
     */
    OVERDUE,

    /** Every prerequisite is in; chunks exist and workers are claiming them. */
    PROCESSING,

    COMPLETED,
    FAILED
}
