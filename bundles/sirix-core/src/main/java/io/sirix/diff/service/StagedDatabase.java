package io.sirix.diff.service;

import io.sirix.access.Databases;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;

import java.nio.file.Path;

/** The temporary database in which an import stages its document before it compares it. */
final class StagedDatabase {

  private StagedDatabase() {}

  /**
   * Removes a staged database whose commit has an unknown outcome and turns the report into an
   * ordinary failure ({@code spec: TXN-705} clause 5): once the database is gone there is no outcome
   * to resolve, and the resource the import is for was never written. If the removal fails, the
   * report of the unknown outcome stays the failure.
   *
   * @param staged path of the staged database, closed
   * @param failure why staging failed
   * @return the failure to throw
   */
  static RuntimeException settle(final Path staged, final RuntimeException failure) {
    final CommitOutcomeUnknownException unknown = CommitOutcomeUnknownException.findIn(failure);
    if (unknown == null) {
      return failure;
    }
    try {
      Databases.removeDatabase(staged);
    } catch (final RuntimeException removalFailure) {
      failure.addSuppressed(removalFailure);
      return failure;
    }
    final SirixIOException removed = new SirixIOException(
        "Could not stage the document to import: it could not be made durable. The staged document was removed.",
        unknown.getCause());
    removed.addSuppressed(failure);
    return removed;
  }
}
