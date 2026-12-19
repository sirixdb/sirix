package io.sirix.exception;

import static java.util.Objects.requireNonNull;

/** A failed commit of the internal sequential transaction facade (JAPI-108). */
public final class TransactionCommitException extends SirixException {
  private static final long serialVersionUID = 1L;

  public enum Outcome {
    /** The failed commit did not publish and every required cleanup completed. */
    COMPENSATED,
    /** Cleanup failed and a split outcome has not been established. */
    INCOMPLETE,
    /** At least one commit is known to survive and at least one did not publish or was undone. */
    MIXED,
    /** The failed commit might have become durable, regardless of other cleanup results. */
    UNKNOWN
  }

  private final int failedParticipantIndex;
  private final Outcome outcome;

  public TransactionCommitException(final int failedParticipantIndex, final Outcome outcome, final Throwable cause) {
    super("Commit failed at participant " + failedParticipantIndex + " (" + requireNonNull(outcome) + ")",
        requireNonNull(cause));
    if (failedParticipantIndex < 0) {
      throw new IllegalArgumentException("Participant index must be non-negative");
    }
    this.failedParticipantIndex = failedParticipantIndex;
    this.outcome = outcome;
  }

  /** Zero-based index in enlistment order. */
  public int getFailedParticipantIndex() {
    return failedParticipantIndex;
  }

  public Outcome getOutcome() {
    return outcome;
  }
}
