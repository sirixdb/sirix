package io.sirix.query;

import io.brackit.query.jdm.DocumentException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

/** What a store reports when a path it needs for a new database is taken by something else (TXN-617). */
public final class TakenDatabasePath {

  private TakenDatabasePath() {
    throw new AssertionError("static utility");
  }

  /**
   * The refusal to create {@code name} in a directory that has contents but is no complete database.
   *
   * @param name the name of the collection
   * @param path the directory that is taken
   * @return the failure to throw; it names the path and what the directory holds
   */
  public static DocumentException refusal(final String name, final Path path) {
    try (final Stream<Path> children = Files.list(path)) {
      return new DocumentException("Could not create document with name %s: %s is not a complete database but holds %s",
          name, path, children.map(child -> child.getFileName().toString()).sorted().toList());
    } catch (final IOException e) {
      return new DocumentException(e, "Could not create document with name %s: %s cannot be read", name, path);
    }
  }
}
