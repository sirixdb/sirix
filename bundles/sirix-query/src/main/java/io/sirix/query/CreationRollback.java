package io.sirix.query;

import io.brackit.query.jdm.DocumentException;
import io.sirix.exception.CommitOutcomeUnknownException;
import org.jspecify.annotations.Nullable;

/**
 * Whether a failed creation left nothing behind, which decides what its caller is told
 * ({@code spec: JAPI-311, TXN-705} clause 5). A commit whose outcome is unknown stops being unknown
 * once what it wrote is durably removed: then the call failed, and its name is free. If the removal
 * failed, the document may be durable, and the unknown outcome stays the failure.
 */
public final class CreationRollback {
  private final String name;
  private boolean complete;

  /**
   * @param name the name the caller gave the database
   */
  public CreationRollback(final String name) {
    this.name = name;
  }

  /** What the call wrote is durably gone. */
  void complete() {
    complete = true;
  }

  /**
   * The failure to throw for a creation that ended.
   *
   * @param failure why it ended, with the failures of its removal attached
   * @return an ordinary failure if the rollback is complete, else the report of the unknown outcome;
   *         without such a report the {@linkplain NewDatabase#translateFailure translated} failure
   */
  public DocumentException translate(final Throwable failure) {
    final DocumentException settled = settle(failure);
    return settled == null
        ? NewDatabase.translateFailure(failure)
        : settled;
  }

  /**
   * The same for a failure that the store does not translate.
   *
   * @param failure why the creation ended
   * @return {@code failure} itself unless it reports an unknown outcome
   */
  public RuntimeException keep(final RuntimeException failure) {
    final DocumentException settled = settle(failure);
    return settled == null
        ? failure
        : settled;
  }

  private @Nullable DocumentException settle(final Throwable failure) {
    final CommitOutcomeUnknownException unknown = CommitOutcomeUnknownException.findIn(failure);
    if (unknown == null) {
      return null;
    }
    if (!complete) {
      final DocumentException report = new DocumentException(unknown);
      for (final Throwable cleanupFailure : failure.getSuppressed()) {
        report.addSuppressed(cleanupFailure);
      }
      return report;
    }
    final DocumentException ordinary = new DocumentException(unknown.getCause(),
        "Could not create document with name %s: a commit could not be made durable. What the call wrote was removed.",
        name);
    ordinary.addSuppressed(failure);
    return ordinary;
  }
}
