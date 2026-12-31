package io.sirix.diff.service;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;

import static java.util.Objects.requireNonNull;

/**
 * The temporary database in which an import stages its document before it compares it.
 *
 * @param <S> the kind of session of the staged resource
 */
final class StagedDatabase<S extends ResourceSession<?, ?>> implements AutoCloseable {

  /** The one resource of a staged database. */
  static final String RESOURCE = "shredded";

  private static final Logger LOGGER = LoggerFactory.getLogger(StagedDatabase.class);

  private final Database<S> database;

  private final S session;

  /**
   * Opens the staged resource.
   *
   * @param database the open staged database; it is closed with this object, or here if its resource
   *        cannot be opened
   */
  StagedDatabase(final Database<S> database) {
    this.database = requireNonNull(database);
    try {
      session = database.beginResourceSession(RESOURCE);
    } catch (final RuntimeException | Error failure) {
      release(database::close);
      throw failure;
    }
  }

  /** @return the session of the staged resource, open until this object is closed */
  S session() {
    return session;
  }

  /** Closes the session and the database, each also if the other one fails. Never throws. */
  @Override
  public void close() {
    release(session::close);
    release(database::close);
  }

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

  /**
   * Gives up what an import used beside its target: the open staged database or its files. The import
   * is decided by then, by its commit or by its own failure, so a failure here is logged and never
   * thrown ({@code spec: TXN-307}, {@code spec: JAPI-310} rule 6).
   *
   * @param cleanup closes or removes it
   */
  // An Error, too, must not hide that a revision is stored.
  @SuppressWarnings("java:S1181")
  static void release(final Runnable cleanup) {
    try {
      cleanup.run();
    } catch (final RuntimeException | Error failure) {
      LOGGER.error("The document staged for an import could not be given up completely.", failure);
    }
  }
}
