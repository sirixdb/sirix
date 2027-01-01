package io.sirix.query;

import io.brackit.query.QueryException;
import io.sirix.query.function.sdb.SDBFun;

/**
 * Another writer committed to a resource after a query had read what it wants to change, and the query
 * named no revision ({@code spec: QRY-814}). Nothing of the change is written. Evaluate the query
 * again, and it reads the newest revision.
 */
public final class RevisionConflictException extends QueryException {

  private static final long serialVersionUID = 1L;

  private final String databaseName;
  private final String resourceName;
  private final int revision;
  private final int newestRevision;

  /**
   * @param databaseName the database of the resource
   * @param resourceName the resource
   * @param revision the revision the change was evaluated on
   * @param newestRevision the newest revision of the resource
   */
  public RevisionConflictException(final String databaseName, final String resourceName, final int revision,
      final int newestRevision) {
    super(SDBFun.ERR_REVISION_CONFLICT,
        "The change of resource '%s' in database '%s' was evaluated on revision %s, but revision %s is the newest: another writer committed in between. Nothing was changed; evaluate the query again.",
        resourceName, databaseName, revision, newestRevision);
    this.databaseName = databaseName;
    this.resourceName = resourceName;
    this.revision = revision;
    this.newestRevision = newestRevision;
  }

  /** The name of the database that holds the resource. */
  public String databaseName() {
    return databaseName;
  }

  /** The name of the resource. */
  public String resourceName() {
    return resourceName;
  }

  /** The revision the change was evaluated on. */
  public int revision() {
    return revision;
  }

  /** The newest revision of the resource when the change was refused. */
  public int newestRevision() {
    return newestRevision;
  }
}
