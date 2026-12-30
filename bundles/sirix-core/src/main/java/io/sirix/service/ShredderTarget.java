package io.sirix.service;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.exception.SirixUsageException;
import java.nio.file.Path;
import org.jspecify.annotations.Nullable;

/** The database a command-line shredder writes: always a new one (JAPI-311). */
public final class ShredderTarget {

  /** What a shredder does with its new database. */
  @FunctionalInterface
  public interface Load<S extends ResourceSession<?, ?>, E extends Exception> {
    void into(Database<S> database) throws E;
  }

  private ShredderTarget() {
    throw new AssertionError("static utility");
  }

  /**
   * The refusal to write into a path that is taken.
   *
   * @param target the target path of the tool
   * @return the failure to throw
   */
  public static SirixUsageException refusal(final Path target) {
    return new SirixUsageException(
        "The target " + target + " already exists. Remove that database first, or choose another path.");
  }

  /**
   * The database a caller has just created.
   *
   * @param target the path of the new database
   * @param created the new, open database; {@code null} says that the path was taken
   * @return {@code created}
   * @throws SirixUsageException if the path was taken
   */
  public static <S extends ResourceSession<?, ?>> Database<S> requireCreated(final Path target,
      final @Nullable Database<S> created) {
    if (created == null) {
      throw refusal(target);
    }
    return created;
  }

  /**
   * Fill the database the caller has just created and close it, or remove it if that fails.
   *
   * @param target the path of the new database
   * @param created the new, open database; {@code null} says that the path was taken
   * @param load opens the input and writes it
   * @throws SirixUsageException if the path was taken; nothing is read or changed
   * @throws E if the load fails; the new database is gone
   */
  // The removal has to run after every failure, an Error included, and must not replace it.
  @SuppressWarnings("java:S1181")
  public static <S extends ResourceSession<?, ?>, E extends Exception> void fill(final Path target,
      final @Nullable Database<S> created, final Load<S, E> load) throws E {
    final Database<S> database = requireCreated(target, created);
    try {
      load.into(database);
    } catch (final Throwable failure) {
      discard(target, database, failure);
      throw failure;
    }
    database.close();
  }

  /** Remove a failed creation while owned, close its handle, and attach cleanup failures. */
  @SuppressWarnings({"java:S1181", "ReferenceEquality"})
  public static void discard(final Path target, final Database<?> created, final Throwable failure) {
    final boolean interrupted = Thread.interrupted();
    try (created) {
      Databases.removeDatabase(target);
    } catch (final Throwable cleanupFailure) {
      if (cleanupFailure != failure) {
        failure.addSuppressed(cleanupFailure);
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
