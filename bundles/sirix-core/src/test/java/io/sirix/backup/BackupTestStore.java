package io.sirix.backup;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * One open JSON or XML database whose resources hold a different value in every revision, with the
 * public operations the TXN-614 tests interleave and an independent reading of what is stored.
 */
final class BackupTestStore implements AutoCloseable {

  enum Model {
    JSON, XML
  }

  private static final String LOCK_FILE = DatabaseConfiguration.DatabasePaths.LOCK.getFile().toString();

  private final Model model;
  private final Path path;
  private final Database<?> database;
  /** What later resources are created with. */
  private VersioningType versioning = VersioningType.SLIDING_SNAPSHOT;
  private int restoreWindow = 3;

  BackupTestStore(final Model model, final Path path) {
    this.model = model;
    this.path = path;
    if (!Files.exists(path)) {
      if (model == Model.JSON) {
        Databases.createJsonDatabase(new DatabaseConfiguration(path));
      } else {
        Databases.createXmlDatabase(new DatabaseConfiguration(path));
      }
    }
    database = model == Model.JSON
        ? Databases.openJsonDatabase(path)
        : Databases.openXmlDatabase(path);
  }

  /** Lets later resources be created with this versioning. */
  BackupTestStore versionedBy(final VersioningType type, final int window) {
    versioning = type;
    restoreWindow = window;
    return this;
  }

  Path path() {
    return path;
  }

  Path resourcePath(final String name) {
    return path.resolve("resources").resolve(name);
  }

  Database<?> database() {
    return database;
  }

  boolean create(final String name) {
    return create(name, StorageType.FILE_CHANNEL);
  }

  boolean create(final String name, final StorageType storageType) {
    return database.createResource(ResourceConfiguration.newBuilder(name)
                                                        .storageType(storageType)
                                                        .versioningApproach(versioning)
                                                        .maxNumberOfRevisionsToRestore(restoreWindow)
                                                        .build());
  }

  /** Commits {@code value} as the whole content of the next revision and returns that revision. */
  int commit(final String name, final String value) {
    try (final ResourceSession<?, ?> session = database.beginResourceSession(name);
        final NodeTrx writer = session.beginNodeTrx()) {
      insert(writer, value);
      writer.commit();
      return session.getMostRecentRevisionNumber();
    }
  }

  private static void insert(final NodeTrx writer, final String value) {
    if (writer instanceof final JsonNodeTrx json) {
      json.moveToDocumentRoot();
      if (json.moveToFirstChild()) {
        json.remove();
        json.moveToDocumentRoot();
      }
      json.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"value\":\"" + value + "\"}"),
          JsonNodeTrx.Commit.NO);
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) writer;
      xml.moveToDocumentRoot();
      if (xml.moveToFirstChild()) {
        xml.remove();
        xml.moveToDocumentRoot();
      }
      xml.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<value>" + value + "</value>"),
          XmlNodeTrx.Commit.No);
    }
  }

  /** Commits the content of {@code revision} again as the next revision. */
  void revert(final String name, final int revision) {
    try (final ResourceSession<?, ?> session = database.beginResourceSession(name);
        final NodeTrx writer = session.beginNodeTrx()) {
      writer.revertTo(revision);
      writer.commit();
    }
  }

  /** Truncates {@code name} back to {@code revision}. */
  void truncate(final String name, final int revision) {
    try (final ResourceSession<?, ?> session = database.beginResourceSession(name);
        final NodeTrx writer = session.beginNodeTrx()) {
      writer.truncateTo(revision);
    }
  }

  void drop(final String name) {
    database.removeResource(name);
  }

  /** What every visible resource holds in every revision, by name; revision 1 is the first entry. */
  Map<String, List<String>> contents() {
    final Map<String, List<String>> contents = new TreeMap<>();
    for (final Path resource : database.listResources()) {
      final String name = resource.getFileName().toString();
      contents.put(name, history(name));
    }
    return contents;
  }

  List<String> history(final String name) {
    try (final ResourceSession<?, ?> session = database.beginResourceSession(name)) {
      final List<String> history = new ArrayList<>();
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        history.add(serialize(session, revision));
      }
      return history;
    }
  }

  private static String serialize(final ResourceSession<?, ?> session, final int revision) {
    if (session instanceof final JsonResourceSession json) {
      final StringWriter out = new StringWriter();
      JsonSerializer.newBuilder(json, out, revision).build().call();
      return out.toString();
    }
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder((XmlResourceSession) session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  /** The stored revisions of a backup, read from a restored copy. */
  Map<String, List<String>> restoredContents(final Path backup, final Path restored) {
    BackupManager.restoreDatabase(backup, restored);
    try (final BackupTestStore copy = new BackupTestStore(model, restored)) {
      return copy.contents();
    }
  }

  /**
   * A digest of every file below {@code directory}, by its relative path with {@code /} separators.
   * The lock file of an open database counts with its size: Windows lets nobody read a locked region.
   */
  static Map<String, Integer> fileState(final Path directory) {
    try (final Stream<Path> files = Files.walk(directory)) {
      final Map<String, Integer> state = new TreeMap<>();
      for (final Path file : files.filter(Files::isRegularFile).toList()) {
        final String name = directory.relativize(file).toString().replace(File.separatorChar, '/');
        state.put(name, name.equals(LOCK_FILE)
            ? Math.toIntExact(Files.size(file))
            : Arrays.hashCode(Files.readAllBytes(file)));
      }
      return state;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public void close() {
    database.close();
  }
}
