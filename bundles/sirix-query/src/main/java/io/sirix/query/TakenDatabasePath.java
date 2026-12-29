package io.sirix.query;

import io.brackit.query.jdm.DocumentException;
import io.sirix.access.Databases;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

/** What a store reports when the path of a new database is already taken (JAPI-311, TXN-617). */
public final class TakenDatabasePath {

  private TakenDatabasePath() {
    throw new AssertionError("static utility");
  }

  /**
   * Refuse {@code name} if a database exists at {@code path}. For a call that would otherwise open
   * its input first; the creation itself decides again, together with the claim on the path.
   *
   * @param name the name of the collection
   * @param path where its database would be
   */
  public static void requireNoDatabase(final String name, final Path path) {
    if (Databases.existsDatabase(path)) {
      throw refusal(name, path);
    }
  }

  /**
   * The refusal to create {@code name} at a path that has contents: a database, or something that is
   * no complete database.
   *
   * @param name the name of the collection
   * @param path the directory that is taken
   * @return the failure to throw; it names the database, or the path and what is there
   */
  public static DocumentException refusal(final String name, final Path path) {
    if (Databases.existsDatabase(path)) {
      return new DocumentException("Database %s already exists. To replace it, call drop(\"%s\") first. "
          + "To add a resource to it, call lookup(\"%s\").add(resourceName, content).", name, name, name);
    }
    try (final Stream<Path> children = Files.list(path)) {
      return new DocumentException(
          "Could not create document with name %s: %s is not a complete database but holds %s. "
              + "Remove it, or choose another name.",
          name, path, children.map(child -> child.getFileName().toString()).sorted().toList());
    } catch (final IOException e) {
      return new DocumentException(e, "Could not create document with name %s: %s cannot be read", name, path);
    }
  }
}
