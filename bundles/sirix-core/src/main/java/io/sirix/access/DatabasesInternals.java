package io.sirix.access;

import io.sirix.access.trx.node.ImportedCommit;
import io.sirix.api.Database;

import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

import static java.util.Objects.requireNonNull;

public final class DatabasesInternals {

  private DatabasesInternals() {
    throw new AssertionError();
  }

  /**
   * Return an immutable snapshot of user database handles grouped by canonical path. Temporary
   * backends used only for deletion are excluded.
   *
   * @return immutable registry membership; the handles retain their live lifecycle state
   */
  public static Map<Path, Set<Database<?>>> getOpenDatabases() {
    return Databases.snapshotOpenDatabases();
  }

  /**
   * Create a resource whose revision 0 is committed as its source was (FMT-603).
   *
   * @param database an open handle of the database
   * @param config the settings of the resource
   * @param bootstrap how the source committed revision 0
   * @return {@code false} if the resource exists or could not be created
   */
  public static boolean createImportedResource(final Database<?> database, final ResourceConfiguration config,
      final ImportedCommit bootstrap) {
    requireNonNull(bootstrap);
    return ((DatabaseHandle<?>) requireNonNull(database)).createResource(config, bootstrap);
  }

}
