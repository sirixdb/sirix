package io.sirix.access.trx.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * TXN-912, clause 3: an index whose creation fails leaves no definition, and the resource takes
 * changes as before.
 */
@Verifies("TXN-912")
final class FailedIndexCreationTest {

  private static final Type TEXT = Type.STR;

  @TempDir
  java.nio.file.Path directory;

  @ParameterizedTest
  @ValueSource(strings = {"path", "path of all", "cas"})
  @DisplayName("TXN-912: without a path summary a JSON resource refuses a path or CAS index, and goes on")
  void aJsonIndexThatNeedsThePathSummary(final String kind) {
    json(ResourceConfiguration.newBuilder("r").buildPathSummary(false).buildPathStatistics(false).build(), "[\"x\"]",
        Set.of(definition(kind, IndexDef.DbType.JSON)), IllegalStateException.class, Set.of());
  }

  @Test
  @DisplayName("TXN-912: an index with keys that are names is refused, and the resource goes on")
  void anIndexOfNames() {
    json(ResourceConfiguration.newBuilder("r").build(), "[\"x\"]",
        Set.of(IndexDefs.createCASIdxDef(false, Type.QNM, Set.of(), 0, IndexDef.DbType.JSON)),
        UnsupportedOperationException.class, Set.of());
  }

  @Test
  @DisplayName("TXN-912: of several indexes none stays if the build of one fails, and the ones from before do")
  void theBuildOfOneIndexFails() {
    final IndexDef before = IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON);
    final IndexDef cas = IndexDefs.createCASIdxDef(false, TEXT, Set.of(), 0, IndexDef.DbType.JSON);
    final IndexDef overlapping = IndexDefs.createProjectionIdxDef(Path.parse("//a/[]", PathParser.Type.JSON),
        List.of(Path.parse("//a/[]/s", PathParser.Type.JSON)), List.of(TEXT), 0, IndexDef.DbType.JSON);
    json(ResourceConfiguration.newBuilder("r").build(), "[{\"a\":[{\"s\":\"x\",\"a\":[{\"s\":\"y\"}]}]}]",
        Set.of(before, cas, overlapping), RuntimeException.class, Set.of(before));
  }

  @Test
  @DisplayName("TXN-912: an index that was built before the failure is not in the next commit")
  void theFailureComesLast() {
    final java.nio.file.Path path = directory.resolve("json");
    final Set<IndexDef> indexes =
        Set.of(definition("path", IndexDef.DbType.JSON), definition("cas", IndexDef.DbType.JSON));
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (JsonResourceSession session = database.beginResourceSession("r");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"s\":\"x\"}]"));
        final var controller =
            (AbstractIndexController<JsonNodeReadOnlyTrx, JsonNodeTrx>) session.getWtxIndexController(
                writer.getRevisionNumber());
        final var failure = new IllegalStateException("after the last index");
        assertSame(failure,
            assertThrows(IllegalStateException.class, () -> controller.buildOrForget(indexes, writer, () -> {
              controller.createIndexes(indexes, writer);
              throw failure;
            })));
        assertEquals(0, failure.getSuppressed().length);
        assertTrue(controller.getIndexes().getIndexDefs().isEmpty());
        assertFalse(controller.hasCASIndex());
        assertFalse(controller.hasPathIndex());
        insert(writer);
        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          assertTrue(session.getRtxIndexController(reader.getRevisionNumber()).getIndexes().getIndexDefs().isEmpty());
        }
        // The definitions can be given again, with numbers that are free.
        final var root = writer.getStorageEngineWriter().getActualRevisionRootPage();
        final int free = writer.getStorageEngineWriter().getCASPage(root).nextUnallocatedIndex();
        session.getWtxIndexController(writer.getRevisionNumber())
               .createIndexes(Set.of(IndexDefs.createCASIdxDef(false, TEXT, Set.of(), free, IndexDef.DbType.JSON)),
                   writer);
        writer.commit();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"path", "path of all", "cas"})
  @DisplayName("TXN-912: without a path summary an XML resource refuses a path or CAS index, and goes on")
  void anXmlIndexThatNeedsThePathSummary(final String kind) {
    final java.nio.file.Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    for (int open = 0; open < 2; open++) {
      try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
        if (open == 0) {
          database.createResource(
              ResourceConfiguration.newBuilder("r").buildPathSummary(false).buildPathStatistics(false).build());
        }
        try (XmlResourceSession session = database.beginResourceSession("r")) {
          if (open == 0) {
            try (XmlNodeTrx writer = session.beginNodeTrx()) {
              writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r/>"));
              assertThrows(IllegalStateException.class,
                  () -> session.getWtxIndexController(writer.getRevisionNumber())
                               .createIndexes(Set.of(definition(kind, IndexDef.DbType.XML)), writer));
              insert(writer);
            }
          }
          for (int i = 0; i < 2; i++) {
            try (XmlNodeTrx writer = session.beginNodeTrx()) {
              assertTrue(
                  session.getWtxIndexController(writer.getRevisionNumber()).getIndexes().getIndexDefs().isEmpty());
              insert(writer);
            }
          }
        }
      }
    }
  }

  private static void insert(final XmlNodeTrx writer) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.insertElementAsFirstChild(new QNm("e"));
    writer.commit();
  }

  /**
   * Creates the indexes, goes on with the same transaction and with new ones, and once more after a
   * new start.
   */
  private void json(final ResourceConfiguration configuration, final String document, final Set<IndexDef> indexes,
      final Class<? extends Throwable> refusal, final Set<IndexDef> staying) {
    final java.nio.file.Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    int children = 1;
    for (int open = 0; open < 2; open++) {
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
        if (open == 0) {
          database.createResource(configuration);
        }
        try (JsonResourceSession session = database.beginResourceSession("r")) {
          if (open == 0) {
            try (JsonNodeTrx writer = session.beginNodeTrx()) {
              writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document));
              final var controller = session.getWtxIndexController(writer.getRevisionNumber());
              if (!staying.isEmpty()) {
                controller.createIndexes(staying, writer);
              }
              if (!staying.isEmpty()) {
                writer.commit();
              }
              final var next = session.getWtxIndexController(writer.getRevisionNumber());
              assertThrows(refusal, () -> next.createIndexes(indexes, writer));
              if (!staying.isEmpty()) {
                // A build that has written index pages asks for a rollback.
                writer.rollback();
              }
              assertEquals(staying,
                  Set.copyOf(session.getWtxIndexController(writer.getRevisionNumber()).getIndexes().getIndexDefs()));
              insert(writer);
              children++;
            }
          }
          for (int i = 0; i < 2; i++) {
            try (JsonNodeTrx writer = session.beginNodeTrx()) {
              assertEquals(staying,
                  Set.copyOf(session.getWtxIndexController(writer.getRevisionNumber()).getIndexes().getIndexDefs()));
              insert(writer);
              children++;
            }
          }
          try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
            assertEquals(staying,
                Set.copyOf(session.getRtxIndexController(reader.getRevisionNumber()).getIndexes().getIndexDefs()));
            reader.moveToFirstChild();
            assertEquals(children, reader.getChildCount());
          }
        }
      }
    }
  }

  private static void insert(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.insertStringValueAsFirstChild("y");
    writer.commit();
  }

  private static IndexDef definition(final String kind, final IndexDef.DbType type) {
    final Path<QNm> path = Path.parse("//s", type == IndexDef.DbType.JSON
        ? PathParser.Type.JSON
        : PathParser.Type.XML);
    return switch (kind) {
      case "path" -> IndexDefs.createPathIdxDef(Set.of(path), 0, type);
      case "path of all" -> IndexDefs.createPathIdxDef(Set.of(), 0, type);
      default -> IndexDefs.createCASIdxDef(false, TEXT, Set.of(path), 0, type);
    };
  }
}
