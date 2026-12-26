package io.github.xeounxzxu.flowsluice;

/**
 * The state a consumer adapter reports for one target on this instance.
 *
 * <p>Broker clients apply pause and resume asynchronously, so the observed state trails the desired
 * state for a short time. {@link #PAUSING} and {@link #RESUMING} name that gap.
 */
public enum ObservedState {
    /** Records are being consumed. */
    RUNNING,
    /** A pause was requested but at least one partition or channel still consumes. */
    PAUSING,
    /** Every assigned partition or channel is paused. */
    PAUSED,
    /** A resume was requested but at least one partition or channel is still paused. */
    RESUMING,
    /** This instance currently has nothing of the target assigned to it. */
    UNASSIGNED
}
