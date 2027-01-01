package io.sirix.index.name;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import io.sirix.page.NamePage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-503 on a store: "Aa" and "BB" have the same hash, 2112, and so keys 2112 and 2113. */
@Verifies("FMT-503")
final class RemovedNameStoreConformanceTest {

  private static final String RESOURCE = "names";

  @TempDir
  Path temporary;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "a new process after each commit: {0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("a name keeps its key when the name whose key is in front of it is removed")
  void aNameKeepsItsKey(final boolean reopen) {
    final Path path = temporary.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    change(path, reopen,
        writer -> writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"Aa\":1},{\"BB\":2}]"),
            JsonNodeTrx.Commit.NO));
    change(path, reopen, writer -> {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.remove();
    });
    change(path, reopen, writer -> {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"BB\":3}"), JsonNodeTrx.Commit.NO);
    });
    assertEquals(Map.of("Aa 2112", 1, "BB 2113", 1), names(path, 1));
    assertEquals(Map.of("BB 2113", 1), names(path, 2));
    assertEquals(Map.of("BB 2113", 2), names(path, 3));

    change(path, reopen, writer -> {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"Aa\":4}"), JsonNodeTrx.Commit.NO);
    });
    assertEquals(Map.of("Aa 2112", 1, "BB 2113", 2), names(path, 4));
  }

  private interface Change {
    void in(JsonNodeTrx writer);
  }

  private static void change(final Path path, final boolean reopen, final Change change) {
    if (reopen) {
      Databases.clearGlobalCaches();
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      if (!database.existsResource(RESOURCE)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      }
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        change.in(writer);
        writer.commit();
      }
    }
  }

  /** Each name with its key and how often a record has it; the dictionary must say the same. */
  private static Map<String, Integer> names(final Path path, final int revision) {
    final Map<String, Integer> found = new TreeMap<>();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final StorageEngineReader engine = reader.getStorageEngineReader();
      final NamePage dictionaries = engine.getNamePage(engine.getActualRevisionRootPage());
      final DescendantAxis axis = new DescendantAxis(reader);
      while (axis.hasNext()) {
        axis.nextLong();
        if (reader.isObjectKey()) {
          assertEquals(reader.getNameKey(),
              dictionaries.keyForName(reader.getName().getLocalName(), reader.getKind(), engine));
          found.merge(reader.getName().getLocalName() + " " + reader.getNameKey(), 1, Integer::sum);
        }
      }
      found.forEach((name, count) -> assertEquals(count.longValue(),
          engine.getNameCount(Integer.parseInt(name.substring(3)), NodeKind.OBJECT_NAMED_NUMBER)));
    }
    assertTrue(!found.isEmpty());
    return found;
  }
}
