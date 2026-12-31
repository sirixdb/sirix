package io.sirix.access.trx.node.json;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.JsonNewVersion;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.EdgeCasesMode;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Verifies("TXN-914")
class JsonProjectionMembershipTest {
  @Provide
  Arbitrary<List<String>> histories() {
    return new JsonNewVersionOraclePropertyTest().indexableVersions();
  }

  @Property(tries = 400, seed = "42", edgeCases = EdgeCasesMode.NONE)
  void importedBaseline(@ForAll("histories") final List<String> versions) throws Exception {
    history(versions, VersioningType.SLIDING_SNAPSHOT, true);
  }

  @Property(tries = 400, seed = "44", edgeCases = EdgeCasesMode.NONE)
  void importedHistories(@ForAll("histories") final List<String> versions, @ForAll final VersioningType versioning)
      throws Exception {
    history(versions, versioning, true);
  }

  @Property(tries = 400, seed = "43", edgeCases = EdgeCasesMode.NONE)
  void editedHistories(@ForAll("histories") final List<String> versions, @ForAll final VersioningType versioning)
      throws Exception {
    history(versions, versioning, false);
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void mixedArrayEdits(final VersioningType versioning) throws Exception {
    withSession(versioning, session -> {
      try (final var writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        final long array = writer.getNodeKey();
        writer.insertArrayAsFirstChild()
              .insertObjectAsFirstChild()
              .insertObjectRecordAsFirstChild("Aa", new NumberValue(1));
        writer.moveTo(array);
        writer.insertObjectAsLastChild();
        final long row = writer.getNodeKey();
        writer.insertObjectRecordAsFirstChild("Aa", new NumberValue(2));
        writer.commit();
        check(session, 2);

        writer.moveTo(array);
        writer.insertNullValueAsFirstChild();
        writer.moveTo(array);
        writer.moveSubtreeToFirstChild(row);
        writer.moveTo(row);
        assertTrue(writer.moveToFirstChild());
        writer.setObjectKeyName("b");
        writer.commit();
        check(session, 3);

        writer.moveTo(row);
        writer.insertStringValueAsRightSibling("value");
        writer.moveTo(row);
        writer.remove();
        writer.commit();
        check(session, 4);

        writer.moveTo(array);
        writer.remove();
        writer.moveToDocumentRoot();
        writer.insertObjectAsFirstChild();
        writer.commit();
        check(session, 5);
      }
      for (int revision = 2; revision <= 5; revision++) {
        check(session, revision);
      }
    });
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void mixedArrayDirectEditHistory(final VersioningType versioning) throws Exception {
    withSession(versioning, session -> {
      final Random random = new Random(42);
      try (final var writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        final long array = writer.getNodeKey();
        writer.insertArrayAsFirstChild();
        final long nested = writer.getNodeKey();
        writer.insertObjectAsRightSibling();
        final long row = writer.getNodeKey();
        writer.insertObjectRecordAsFirstChild("Aa", new NumberValue(1));
        writer.commit();
        check(session, 2);

        writer.moveTo(nested);
        writer.moveSubtreeToFirstChild(row);
        writer.commit();
        check(session, 3);

        writer.moveTo(array);
        writer.moveSubtreeToFirstChild(row);
        writer.commit();
        check(session, 4);

        for (int step = 0; step < 80; step++) {
          writer.moveTo(array);
          final int count = (int) writer.getChildCount();
          final int operation = random.nextInt(6);
          if (count == 0 || operation == 0) {
            writer.insertObjectAsFirstChild().insertObjectRecordAsFirstChild("Aa", new NumberValue(step));
          } else if (operation == 1) {
            writer.insertNumberValueAsFirstChild(step);
          } else if (operation == 2) {
            writer.insertArrayAsFirstChild().insertNullValueAsFirstChild();
          } else {
            final int index = random.nextInt(count);
            assertTrue(writer.moveToFirstChild());
            for (int offset = 0; offset < index; offset++) {
              assertTrue(writer.moveToRightSibling());
            }
            if (operation == 3) {
              writer.remove();
            } else if (operation == 4 && index != 0) {
              final long moved = writer.getNodeKey();
              writer.moveTo(array);
              writer.moveSubtreeToFirstChild(moved);
            } else if (writer.getKind() == NodeKind.OBJECT && writer.moveToFirstChild()) {
              if ("Aa".equals(writer.getName().getLocalName())) {
                writer.setObjectKeyName("b");
              } else {
                writer.setObjectKeyName("Aa");
              }
            }
          }
          writer.commit();
          check(session, step + 5);
        }
      }
      for (int revision = 2; revision <= 84; revision++) {
        check(session, revision);
      }
    });
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void mixedArrayInitialBuild(final VersioningType versioning) throws Exception {
    withSession(versioning, false, session -> {
      try (final var writer = session.beginNodeTrx()) {
        final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[[],{\"Aa\":1},null,2,{\"Aa\":[]}]"),
            JsonNodeTrx.Commit.NO);
        controller.createIndexes(Set.of(JsonIdentityIndexOracle.projection()), writer);
        writer.commit();
      }
      check(session, 1);
    });
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void absentArrayInitialBuild(final VersioningType versioning) throws Exception {
    withSession(versioning, false, session -> {
      try (final var writer = session.beginNodeTrx()) {
        final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
        writer.insertObjectAsFirstChild();
        controller.createIndexes(Set.of(JsonIdentityIndexOracle.projection()), writer);
        writer.commit();
      }
      check(session, 1);
      JsonNewVersion.store(session, "[null,1,[]]");
      check(session, 2);
      JsonNewVersion.store(session, "[{\"Aa\":1},null]");
      check(session, 3);
      check(session, 1);
      check(session, 2);
    });
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void mixedArrayStreamingBuild(final VersioningType versioning) throws Exception {
    withSession(versioning, false, session -> {
      try (final var writer = session.beginNodeTrx()) {
        final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
        final var load = controller.createProjectionIndexAtLoadStart(JsonIdentityIndexOracle.projection(), writer, -1);
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[[],{\"Aa\":1},null,2,{\"Aa\":[]}]"),
            JsonNodeTrx.Commit.NO);
        writer.commit();
        assertEquals(5, load.rowsEmitted());
      }
      check(session, 1);
    });
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void nestedArrayElementHasNoFields(final VersioningType versioning) throws Exception {
    for (final boolean streaming : new boolean[] {false, true}) {
      withSession(versioning, false, session -> {
        final var definition = IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
            List.of(parse("/[]/[]/Aa", PathParser.Type.JSON), parse("/[]/b", PathParser.Type.JSON)),
            List.of(Type.LON, Type.LON), 0, IndexDef.DbType.JSON);
        try (final var writer = session.beginNodeTrx()) {
          final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
          if (streaming) {
            controller.createProjectionIndexAtLoadStart(definition, writer, -1);
          }
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[[{\"Aa\":1}],{\"b\":2}]"),
              JsonNodeTrx.Commit.NO);
          if (!streaming) {
            controller.createIndexes(Set.of(definition), writer);
          }
          writer.commit();
        }
        JsonNewVersion.store(session, "[[{\"Aa\":9}],{\"b\":4}]");
        for (int revision = 1; revision <= 2; revision++) {
          ProjectionIndexCatalog.clearCache();
          final var handle = ProjectionIndexCatalog.load(session, revision, definition);
          assertNotNull(handle);
          assertEquals(1, handle.rowGroupCount());
          for (final byte[] payload : handle.rowGroupPayloads(
              ProjectionIndexCatalog.rowGroupMaterializer(session, revision, 0, handle.rowGroupCount()))) {
            final var page = ProjectionIndexRowGroupPage.deserialize(payload);
            assertEquals(2, page.getRowCount());
            assertEquals(0, page.presenceColumnBits(0)[0] & 3L);
            assertEquals(2, page.presenceColumnBits(1)[0] & 3L);
            assertEquals(revision * 2L, page.numericColumn(1)[1]);
          }
        }
      });
    }
  }

  private static void history(final List<String> versions, final VersioningType versioning,
      final boolean importVersions) throws Exception {
    withSession(versioning, session -> {
      int revision = 1;
      for (final String version : versions) {
        if (importVersions) {
          JsonNewVersion.store(session, version);
        } else {
          try (final var writer = session.beginNodeTrx()) {
            writer.moveToDocumentRoot();
            if (writer.moveToFirstChild()) {
              writer.remove();
            }
            writer.moveToDocumentRoot();
            new JsonShredder.Builder(writer, JsonShredder.createStringReader(version),
                InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
          }
        }
        check(session, ++revision);
      }
      for (int stored = 2; stored <= revision; stored++) {
        check(session, stored);
      }
    });
  }

  private static void check(final JsonResourceSession session, final int revision) {
    JsonIdentityIndexOracle.clearCaches();
    try (final var scanned = session.beginNodeReadOnlyTrx(revision);
        final var indexed = session.beginNodeReadOnlyTrx(revision)) {
      JsonIdentityIndexOracle.assertProjection(scanned, indexed);
    }
  }

  private interface History {
    void run(JsonResourceSession session) throws Exception;
  }

  private static void withSession(final VersioningType versioning, final History history) throws Exception {
    withSession(versioning, true, history);
  }

  private static void withSession(final VersioningType versioning, final boolean declare, final History history)
      throws Exception {
    final Path directory = Files.createTempDirectory("projection-membership");
    final Path path = directory.resolve("database");
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final var database = Databases.openJsonDatabase(path)) {
        database.createResource(
            ResourceConfiguration.newBuilder("resource").versioningApproach(versioning).buildPathSummary(true).build());
        try (final var session = database.beginResourceSession("resource")) {
          if (declare) {
            try (final var writer = session.beginNodeTrx()) {
              JsonIdentityIndexOracle.declare(writer);
              writer.commit();
            }
          }
          history.run(session);
        }
      }
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }
}
