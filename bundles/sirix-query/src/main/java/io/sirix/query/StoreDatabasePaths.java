package io.sirix.query;

import io.brackit.query.jdm.DocumentException;
import io.sirix.access.ResourceAccessScope;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static java.util.Objects.requireNonNull;

public final class StoreDatabasePaths {
  private static final String PARENT_DIRECTORY = "..";

  private StoreDatabasePaths() {}

  /**
   * The directory of the database {@code name} of a store at {@code location}. An absolute name, or
   * one with a parent directory in it, can lead out of the store: it names a directory of the server
   * instead of a database of the store, so the request's policy is asked (REST-226). A caller without
   * a policy may use one. A database the operator put into the store by a symbolic link has a name
   * like any other.
   *
   * @throws RuntimeException if the request's policy refuses the name
   */
  public static Path directoryOf(final Path location, final String name) {
    final Path directory = location.resolve(name);
    if (!directory.startsWith(location)
        || name.contains(PARENT_DIRECTORY) && namesParentDirectory(directory, location.getNameCount())) {
      ResourceAccessScope.checkServerFile();
    }
    return directory;
  }

  /** Looks at what the name adds to the store's own path only. */
  private static boolean namesParentDirectory(final Path directory, final int first) {
    for (int i = first; i < directory.getNameCount(); i++) {
      if (PARENT_DIRECTORY.equals(directory.getName(i).toString())) {
        return true;
      }
    }
    return false;
  }

  public static Path resolveForCreate(final Path databasePath) {
    requireNonNull(databasePath);
    try {
      final Path target = Files.isSymbolicLink(databasePath)
          ? databasePath.resolveSibling(Files.readSymbolicLink(databasePath))
          : databasePath;
      return Files.exists(target)
          ? target.toRealPath()
          : target;
    } catch (final IOException e) {
      throw new DocumentException(e);
    }
  }
}
