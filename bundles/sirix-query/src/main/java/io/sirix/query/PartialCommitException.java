package io.sirix.query;

import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixRuntimeException;

import java.io.Serializable;
import java.util.List;
import java.util.stream.Collectors;

/**
 * The automatic commit of a query failed after it had saved some of the resources the query changed
 * ({@code spec: QRY-816}). The resources are committed one after the other, and there is no
 * transaction over several of them. What the query changed in the others is rolled back, and no
 * writer of the query is open any more.
 *
 * <p>
 * The cause is the failure of the commit. If that is a {@link CommitOutcomeUnknownException},
 * whether the resource it names was saved is not known yet. Do not run the query again as it is:
 * that would repeat the changes that are saved.
 * </p>
 */
public final class PartialCommitException extends SirixRuntimeException {

  private static final long serialVersionUID = 1L;

  /**
   * A resource the query has saved.
   *
   * @param databaseName the database of the resource
   * @param resourceName the resource
   * @param revision the revision that holds the changes of the query
   */
  public record CommittedResource(String databaseName, String resourceName, int revision) implements Serializable {
    @Override
    public String toString() {
      return "resource '" + resourceName + "' in database '" + databaseName + "' (revision " + revision + ")";
    }
  }

  private final List<CommittedResource> committed;

  /**
   * @param committed what is saved, in the order of the commits; not empty
   * @param notCommitted describes the resources whose commit failed or was not tried
   * @param cause why the commit failed
   */
  PartialCommitException(final List<CommittedResource> committed, final List<String> notCommitted,
      final Throwable cause) {
    super(message(committed, notCommitted, cause), cause);
    this.committed = List.copyOf(committed);
  }

  private static String message(final List<CommittedResource> committed, final List<String> notCommitted,
      final Throwable cause) {
    final StringBuilder message =
        new StringBuilder(160).append("The automatic commit failed after it had saved ")
                              .append(
                                  committed.stream().map(CommittedResource::toString).collect(Collectors.joining(", ")))
                              .append('.');
    if (!notCommitted.isEmpty()) {
      message.append(" Given up: ").append(String.join(", ", notCommitted)).append('.');
    }
    return message.append(' ').append(cause.getMessage()).toString();
  }

  /** The resources that are saved, in the order in which they were committed. Never empty. */
  public List<CommittedResource> committed() {
    return committed;
  }
}
