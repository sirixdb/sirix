package io.sirix.exception;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.WritePrecondition;

import static java.util.Objects.requireNonNull;

/**
 * A conditional write's precondition does not hold (JAPI-111, TXN-311): what the write depends on
 * changed since the token, or the token does not belong to the resource's current history.
 *
 * <p>
 * This is neither an argument error nor a lifecycle error. The transaction that refused the check
 * is unchanged and stays usable: nothing was written and no revision number was consumed. The
 * caller re-reads at {@link #getHeadRevision()} of {@link #getCurrentIncarnationId()} and retries.
 * </p>
 */
public final class SirixPreconditionFailedException extends SirixRuntimeException {

  private static final long serialVersionUID = 1L;

  /** Why a precondition was refused. */
  public enum Failure {
    /**
     * The token names another incarnation of the resource: it was truncated, replaced, recreated or
     * restored since. The caller's next read starts a new token history.
     */
    INCARNATION_MISMATCH("the token belongs to another incarnation of the resource"),

    /** The token names a revision after the head revision. */
    REVISION_AFTER_HEAD("the token revision lies after the head revision"),

    /**
     * The token names a revision before the resource's last revert, which republished older records
     * with the stamps they carried. Node keys are not reused by a revert (VER-104).
     */
    REVISION_BEFORE_LAST_REVERT("the resource was reverted after the token revision"),

    /** A node the target names no longer exists at the head revision. */
    TARGET_ABSENT("the target no longer exists"),

    /** The target changed after the token revision. */
    TARGET_CHANGED("the target changed after the token revision");

    private final String description;

    Failure(final String description) {
      this.description = description;
    }

    /**
     * What the failure means, as a clause of a message.
     *
     * @return the description
     */
    public String description() {
      return description;
    }
  }

  private final WritePrecondition precondition;

  private final Failure failure;

  private final long currentIncarnationId;

  private final int headRevision;

  /**
   * @param precondition the refused precondition: the token and its target
   * @param failure why it was refused
   * @param currentIncarnationId the resource's current incarnation id
   * @param headRevision the head revision the writer is based on
   */
  public SirixPreconditionFailedException(final WritePrecondition precondition, final Failure failure,
      final long currentIncarnationId, final int headRevision) {
    super(message(requireNonNull(precondition, "precondition"), requireNonNull(failure, "failure"),
        currentIncarnationId, headRevision));
    this.precondition = precondition;
    this.failure = failure;
    this.currentIncarnationId = currentIncarnationId;
    this.headRevision = headRevision;
  }

  private static String message(final WritePrecondition precondition, final Failure failure,
      final long currentIncarnationId, final int headRevision) {
    return "Precondition failed: " + precondition + ", but " + failure.description() + " (the resource is at revision "
        + headRevision + " of incarnation " + ResourceConfiguration.formatIncarnationId(currentIncarnationId) + ")";
  }

  /**
   * The refused precondition, carrying the token and the target.
   *
   * @return the precondition
   */
  public WritePrecondition getPrecondition() {
    return precondition;
  }

  /**
   * The kind of target the precondition named.
   *
   * @return the target kind
   */
  public WritePrecondition.TargetKind getTargetKind() {
    return precondition.targetKind();
  }

  /**
   * Why the precondition was refused.
   *
   * @return the failure
   */
  public Failure getFailure() {
    return failure;
  }

  /**
   * The incarnation id the token named.
   *
   * @return the unsigned 64-bit id, carried in a {@code long}
   */
  public long getTokenIncarnationId() {
    return precondition.incarnationId();
  }

  /**
   * The revision the token named.
   *
   * @return the revision
   */
  public int getTokenRevision() {
    return precondition.revision();
  }

  /**
   * The resource's incarnation id when the check ran.
   *
   * @return the unsigned 64-bit id, carried in a {@code long}
   */
  public long getCurrentIncarnationId() {
    return currentIncarnationId;
  }

  /**
   * The head revision the refusing writer is based on.
   *
   * @return the head revision
   */
  public int getHeadRevision() {
    return headRevision;
  }
}
