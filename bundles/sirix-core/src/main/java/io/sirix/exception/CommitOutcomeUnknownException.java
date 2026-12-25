/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.exception;

import org.jspecify.annotations.Nullable;

import java.io.Serial;
import java.time.Instant;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * The durability of a commit could not be determined: revision {@link #getRevision()} may or may
 * not have been committed.
 *
 * <p>
 * It is thrown when a durability barrier of the commit failed (a force of the resource's files or a
 * write through a write-through channel), or anything else failed after hardening had started and
 * before the commit point was known to be crossed. It is not a commit failure and it is
 * deliberately not a {@link SirixIOException}: a handler for an ordinary I/O failure must not
 * conclude that nothing was committed. From this exception on, the resource refuses every write
 * with an exception of this type naming the same revision, the same commit timestamp and the same
 * first cause, until the open database is closed. The failed force is never issued again.
 *
 * <p>
 * {@link #isRefusal()} tells whose commit it is. It is {@code false} for the transaction whose own
 * commit is in doubt. It is {@code true} for an operation that was refused because of another
 * transaction's commit: that operation wrote nothing and can be repeated after the reopen.
 *
 * <p>
 * Do not retry the commit. Close the database, open it again and ask
 * {@code ResourceSession.resolveCommitOutcome(getRevision(), getCommitTimestamp())} which outcome
 * occurred. {@link #getDatabaseName()} and {@link #getResourceName()} name the resource to ask.
 * {@code spec: TXN-705}
 */
public final class CommitOutcomeUnknownException extends SirixRuntimeException {

  @Serial
  private static final long serialVersionUID = 1L;

  private final String databaseName;

  private final String resourceName;

  private final int revision;

  private final Instant commitTimestamp;

  private final boolean refusal;

  /**
   * Creates the exception for a commit whose durability is unknown.
   *
   * @param databaseName the name of the database that holds the resource
   * @param resourceName the name of the resource the commit wrote to
   * @param revision the candidate revision whose outcome is unknown; not negative
   * @param commitTimestamp the commit timestamp of the candidate revision
   * @param refusal whether the operation that throws this was refused because of another
   *        transaction's commit; see {@link #isRefusal()}
   * @param cause the first failure that made the outcome unknown
   * @throws IllegalArgumentException if {@code revision} is negative
   * @throws NullPointerException if any other argument is {@code null}
   */
  public CommitOutcomeUnknownException(final String databaseName, final String resourceName, final int revision,
      final Instant commitTimestamp, final boolean refusal, final Throwable cause) {
    super(message(requireNonNull(databaseName, "databaseName"), requireNonNull(resourceName, "resourceName"), revision,
        requireNonNull(commitTimestamp, "commitTimestamp"), refusal), requireNonNull(cause, "cause"));
    this.databaseName = databaseName;
    this.resourceName = resourceName;
    this.revision = revision;
    this.commitTimestamp = commitTimestamp;
    this.refusal = refusal;
  }

  private static String message(final String databaseName, final String resourceName, final int revision,
      final Instant commitTimestamp, final boolean refusal) {
    if (revision < 0) {
      throw new IllegalArgumentException("revision must not be negative: " + revision);
    }
    final String candidate = "the commit of revision " + revision + " (commit timestamp " + commitTimestamp
        + ") of resource '" + resourceName + "' in database '" + databaseName + "'";
    return refusal
        ? "The operation was refused and wrote nothing: the outcome of " + candidate + ", which another "
            + "transaction made, is unknown. Repeat the operation after the database has been closed and reopened."
        : "The outcome of " + candidate + " is unknown: its durability could not be determined. Do not retry the "
            + "commit; close the database, reopen it and resolve the outcome with "
            + "ResourceSession.resolveCommitOutcome.";
  }

  /**
   * Finds the report of an unknown commit outcome in a failure and its causes. Layers above the
   * engine wrap failures (a query error, a coordinator's commit exception, a failed task), so a
   * handler asks this before it treats a failure as an ordinary one that may be retried.
   *
   * @param failure the failure to examine, or {@code null}
   * @return the first report in the cause chain of {@code failure}, or {@code null} if there is none
   */
  public static @Nullable CommitOutcomeUnknownException findIn(final @Nullable Throwable failure) {
    // A faulty exception may close its cause chain into a cycle: stop at the first one seen twice.
    // This runs when a failure is handled, never on a read or write path.
    final Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable current = failure; current != null && seen.add(current); current = current.getCause()) {
      if (current instanceof final CommitOutcomeUnknownException unknown) {
        return unknown;
      }
    }
    return null;
  }

  /**
   * Whether the operation that threw this exception was refused because of another transaction's
   * commit. Such an operation wrote nothing, and {@link #getRevision()} names a commit that is not
   * its own: it may be repeated once the database has been closed and reopened. When this answers
   * {@code false}, the commit is the caller's own, and whether it happened has to be resolved before
   * anything is repeated.
   *
   * @return {@code true} for a refused operation, {@code false} for the transaction whose commit has
   *         the unknown outcome
   */
  public boolean isRefusal() {
    return refusal;
  }

  /**
   * The name of the database that holds the resource.
   *
   * @return the database name
   */
  public String getDatabaseName() {
    return databaseName;
  }

  /**
   * The name of the resource whose commit has the unknown outcome. A caller that writes to several
   * resources needs it to know which one to resolve.
   *
   * @return the resource name
   */
  public String getResourceName() {
    return resourceName;
  }

  /**
   * The candidate revision whose outcome is unknown.
   *
   * @return the revision number the commit would have created
   */
  public int getRevision() {
    return revision;
  }

  /**
   * The commit timestamp of the candidate revision. Together with {@link #getRevision()} it
   * identifies this commit when the outcome is resolved, so that a different commit which later
   * received the same revision number is not mistaken for it.
   *
   * @return the commit timestamp, in the microsecond precision in which it is stored
   */
  public Instant getCommitTimestamp() {
    return commitTimestamp;
  }
}
