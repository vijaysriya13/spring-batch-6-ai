package org.example.orchestrator.domain;

/** Lifecycle of one derivation run (a named derived table for one business date). */
public enum DerivationState {
    /** Chunks created; workers are claiming them. */
    PROCESSING,
    COMPLETED,
    FAILED
}
