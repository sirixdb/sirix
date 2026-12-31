package io.sirix.access;

import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.utils.SirixFiles;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Owns a private staging database for an already authorized import. While {@link #scope()} is
 * bound, resource access checks and writer notifications are exempt only for the exact
 * {@link #database()} path and its resources. Server file access and every other database,
 * including the import target, remain subject to the bound policy. Closing this owner removes the
 * staging directory.
 */
public final class PrivateStagingDatabase implements AutoCloseable {
  private static final ScopedValue<Path> DATABASE = ScopedValue.newInstance();
  private final Path directory;
  private final Path database;

  public PrivateStagingDatabase(final Path parent) throws IOException {
    directory = Files.createTempDirectory(parent, ".sirix-import-");
    database = directory.resolve("database");
  }

  public Path database() {
    return database;
  }

  public ScopedValue.Carrier scope() {
    return ScopedValue.where(DATABASE, database);
  }

  static boolean owns(final Path database) {
    return DATABASE.isBound() && DATABASE.get().equals(database);
  }

  static boolean owns(final ResourceConfiguration resource) {
    return DATABASE.isBound() && owns(resource.getResource().getParent().getParent());
  }

  static boolean owns(final ResourceSession<?, ?> session) {
    return DATABASE.isBound() && owns(session.getResourceConfig());
  }

  static boolean owns(final NodeTrx writer) {
    return DATABASE.isBound() && owns(writer.getResourceSession());
  }

  @Override
  public void close() {
    SirixFiles.recursiveRemove(directory);
  }
}
