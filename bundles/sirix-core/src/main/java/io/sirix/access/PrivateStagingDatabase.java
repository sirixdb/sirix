package io.sirix.access;

import io.sirix.utils.SirixFiles;
import io.sirix.api.ResourceSession;
import io.sirix.api.NodeTrx;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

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
