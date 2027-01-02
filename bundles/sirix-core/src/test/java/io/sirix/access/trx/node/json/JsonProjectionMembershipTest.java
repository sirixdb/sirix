package io.sirix.access.trx.node.json;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.projection.ProjectionIndexBuilder;
import io.sirix.index.projection.ProjectionIndexByteScan;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.projection.ProjectionIndexScan;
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
import net.jqwik.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Verifies("TXN-914")
class JsonProjectionMembershipTest {
  // TXN-914 oracle: scan the document's direct array elements at every committed revision.
  // Rejects phantom descendant rows, dropped scalar rows, and stale presence after field changes.
  @Test
  void fixedMixedShapeHistories() throws Exception {
    final List<String> versions = List.of("null", "{}", "{\"Aa\":1}", "[]", "[[]]", "[[[]],null,1]",
        "[{\"Aa\":1},{\"Aa\":[]}]", "[{\"Aa\":[1]},{\"Aa\":{\"b\":2}}]", "[{\"Aa\":[]},{\"Aa\":2}]", "{\"Aa\":[]}",
        "[null,{\"Aa\":3}]", "[[{\"Aa\":7}],{\"Aa\":4}]", "[]", "false");
    for (final VersioningType versioning : VersioningType.values()) {
      history(versions, versioning, true);
      history(versions, versioning, false);
    }
  }

  @Test
  void initialBuildTraversalParity() throws Exception {
    final String previous = System.getProperty("sirix.projection.builder");
    try {
      for (final String mode : new String[] {"generic", "pruned"}) {
        System.setProperty("sirix.projection.builder", mode);
        for (final String json : List.of("{}", "{\"Aa\":1}", "[[],{\"Aa\":1},null]")) {
          withSession(VersioningType.SLIDING_SNAPSHOT, false, session -> {
            try (final var writer = session.beginNodeTrx()) {
              writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
              final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
              controller.createIndexes(Set.of(JsonIdentityIndexOracle.projection()), writer);
              writer.commit();
            }
            check(session, 1);
          });
        }
      }
    } finally {
      if (previous == null) {
        System.clearProperty("sirix.projection.builder");
      } else {
        System.setProperty("sirix.projection.builder", previous);
      }
    }
  }

  @Test
  void namedArrayBuildAndMaintenance() throws Exception {
    for (final boolean nested : new boolean[] {false, true}) {
      for (final boolean streaming : new boolean[] {false, true}) {
        withSession(VersioningType.SLIDING_SNAPSHOT, false, session -> {
          final var definition = IndexDefs.createProjectionIdxDef(parse(nested
              ? "/[]/record/[]"
              : "/record/[]", PathParser.Type.JSON), List.of(
                  parse(nested
                      ? "/[]/record/[]/Aa"
                      : "/record/[]/Aa", PathParser.Type.JSON)),
              List.of(Type.LON), 0, IndexDef.DbType.JSON);
          try (final var writer = session.beginNodeTrx()) {
            final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
            if (streaming) {
              controller.createProjectionIndexAtLoadStart(definition, writer, -1);
            }
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(nested
                ? "[{\"record\":[{\"Aa\":1}]}]"
                : "{\"record\":[{\"Aa\":1}]}"), JsonNodeTrx.Commit.NO);
            if (!streaming) {
              controller.createIndexes(Set.of(definition), writer);
            }
            writer.commit();
            writer.moveToDocumentRoot();
            while (!writer.isNumberValue() && writer.moveToFirstChild()) {
              // Each fixture has one child at every level before its single numeric field.
            }
            assertTrue(writer.isNumberValue());
            writer.setNumberValue(2);
            writer.commit();
          }
          for (int revision = 1; revision <= 2; revision++) {
            final var page = singlePage(session, revision, definition);
            assertEquals(1, page.getRowCount(), "the object in the named array remains one record");
            assertEquals(1L, page.presenceColumnBits(0)[0] & 1L);
            assertEquals(revision, page.numericColumn(0)[0]);
          }
        });
      }
    }
  }

  @Test
  void namedArrayElementEditHistory() throws Exception {
    for (final String rootPath : List.of("/a/[]", "/a/b/[]", "/[]/a/b/[]")) {
      for (final boolean streaming : new boolean[] {false, true}) {
        final boolean nested = rootPath.endsWith("/b/[]");
        final boolean topArray = rootPath.startsWith("/[]");
        final var definition = IndexDefs.createProjectionIdxDef(parse(rootPath, PathParser.Type.JSON),
            List.of(parse(rootPath + "/Aa", PathParser.Type.JSON)), List.of(Type.LON), 0, IndexDef.DbType.JSON);
        withSession(VersioningType.SLIDING_SNAPSHOT, false, session -> {
          try (final var writer = session.beginNodeTrx()) {
            final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
            if (streaming) {
              controller.createProjectionIndexAtLoadStart(definition, writer, -1);
            }
            final String object = nested
                ? "{\"a\":{\"b\":[{\"Aa\":1}]}}"
                : "{\"a\":[{\"Aa\":1}]}";
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(topArray
                ? "[" + object + "]"
                : object), JsonNodeTrx.Commit.NO);
            if (!streaming) {
              controller.createIndexes(Set.of(definition), writer);
            }
            writer.commit();
            checkExactRoot(session, 1, definition, topArray, nested);

            assertTrue(moveToExactRoot(writer, topArray, nested));
            final long record = writer.getNodeKey();
            assertTrue(moveToMember(writer, "Aa"));
            writer.setNumberValue(2);
            writer.commit();
            checkExactRoot(session, 2, definition, topArray, nested);

            assertTrue(writer.moveTo(record));
            assertTrue(moveToMember(writer, "Aa"));
            writer.remove();
            writer.commit();
            checkExactRoot(session, 3, definition, topArray, nested);

            assertTrue(writer.moveTo(record));
            writer.insertObjectRecordAsFirstChild("Aa", new NumberValue(3));
            writer.commit();
            checkExactRoot(session, 4, definition, topArray, nested);

            assertTrue(writer.moveTo(record));
            assertTrue(moveToMember(writer, "Aa"));
            writer.replaceObjectRecordValue(new NumberValue(4));
            writer.commit();
            checkExactRoot(session, 5, definition, topArray, nested);

            assertTrue(writer.moveTo(record));
            writer.moveToParent();
            writer.replaceObjectRecordValue(new ArrayValue());
            writer.insertObjectAsFirstChild().insertObjectRecordAsFirstChild("Aa", new NumberValue(5));
            writer.commit();
            checkExactRoot(session, 6, definition, topArray, nested);

            assertTrue(moveToExactRoot(writer, topArray, nested));
            writer.remove();
            writer.commit();
            checkExactRoot(session, 7, definition, topArray, nested);

            final String name = nested
                ? "b"
                : "a";
            assertEquals(name, writer.getName().getLocalName());
            writer.remove();
            final long parent = writer.getNodeKey();
            writer.insertObjectRecordAsFirstChild(name, new ArrayValue());
            writer.insertObjectAsFirstChild().insertObjectRecordAsFirstChild("Aa", new NumberValue(6));
            writer.commit();
            checkExactRoot(session, 8, definition, topArray, nested);

            assertTrue(writer.moveTo(parent));
            writer.remove();
            writer.commit();
            checkExactRoot(session, 9, definition, topArray, nested);
          }
          for (int revision = 1; revision <= 9; revision++) {
            checkExactRoot(session, revision, definition, topArray, nested);
          }
        });
      }
    }
  }

  private static boolean moveToMember(final JsonNodeReadOnlyTrx trx, final String name) {
    if (!trx.moveToFirstChild()) {
      return false;
    }
    do {
      if (trx.isObjectKey() && name.equals(trx.getName().getLocalName())) {
        return true;
      }
    } while (trx.moveToRightSibling());
    return false;
  }

  private static boolean moveToExactRoot(final JsonNodeReadOnlyTrx trx, final boolean topArray, final boolean nested) {
    trx.moveToDocumentRoot();
    return trx.moveToFirstChild() && (!topArray || trx.moveToFirstChild()) && moveToMember(trx, "a")
        && (!nested || moveToMember(trx, "b")) && trx.moveToFirstChild();
  }

  private static void checkExactRoot(final JsonResourceSession session, final int revision, final IndexDef definition,
      final boolean topArray, final boolean nested) {
    ProjectionIndexCatalog.clearCache();
    final var handle = ProjectionIndexCatalog.load(session, revision, definition);
    assertNotNull(handle);
    try (final var scan = session.beginNodeReadOnlyTrx(revision)) {
      if (!moveToExactRoot(scan, topArray, nested)) {
        assertEquals(0, handle.rowGroupCount(), "the removed root has no row at revision " + revision);
        return;
      }
      final long key = scan.getNodeKey();
      final boolean hasField = moveToMember(scan, "Aa");
      final long value = hasField
          ? scan.getNumberValue().longValue()
          : 0;
      final var page = singlePage(session, revision, definition);
      assertExactRow(page, key, hasField, value);
      try (final var summary = session.openPathSummary(revision)) {
        final List<byte[]> leaves = new ArrayList<>();
        new ProjectionIndexBuilder(definition, summary, leaves::add).build(scan);
        assertEquals(1, leaves.size());
        assertExactRow(ProjectionIndexRowGroupPage.deserialize(leaves.getFirst()), key, hasField, value);
      }
    }
  }

  private static void assertExactRow(final ProjectionIndexRowGroupPage page, final long key, final boolean hasField,
      final long value) {
    assertEquals(1, page.getRowCount());
    assertEquals(key, page.recordKeys()[0]);
    assertEquals(hasField
        ? 1L
        : 0L, page.presenceColumnBits(0)[0] & 1L);
    if (hasField) {
      assertEquals(value, page.numericColumn(0)[0]);
    }
  }

  @Test
  void namedArrayElementsAndUnrelatedArrayEdits() throws Exception {
    for (final boolean initiallyPresent : new boolean[] {false, true}) {
      for (final boolean streaming : new boolean[] {false, true}) {
        final var definition = IndexDefs.createProjectionIdxDef(parse("/records/[]", PathParser.Type.JSON),
            List.of(parse("/records/[]/value", PathParser.Type.JSON), parse("/records/[]/tags", PathParser.Type.JSON),
                parse("/records/[]/tags/[]", PathParser.Type.JSON)),
            List.of(Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON);
        withSession(VersioningType.SLIDING_SNAPSHOT, false, session -> {
          try (final var writer = session.beginNodeTrx()) {
            final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
            if (streaming) {
              controller.createProjectionIndexAtLoadStart(definition, writer, -1);
            }
            final String json = initiallyPresent
                ? "{\"records\":[{\"value\":7,\"tags\":[\"before\"]}],\"other\":[[]]}"
                : "{\"records\":[{\"value\":7}],\"other\":[[]]}";
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
            if (!streaming) {
              controller.createIndexes(Set.of(definition), writer);
            }
            writer.commit();
            checkNamedArrayColumns(session, 1, definition, initiallyPresent
                ? "before"
                : null);

            writer.moveToDocumentRoot();
            assertTrue(writer.moveToFirstChild());
            final long object = writer.getNodeKey();
            assertTrue(moveToMember(writer, "records"));
            assertTrue(writer.moveToFirstChild());
            final long row = writer.getNodeKey();
            if (!initiallyPresent) {
              // First edit seeds the listener before the path class for tags exists.
              assertTrue(writer.moveTo(object));
              assertTrue(moveToMember(writer, "other"));
              writer.insertNumberValueAsFirstChild(9);
              assertTrue(writer.moveTo(row));
              writer.insertObjectRecordAsFirstChild("tags", new ArrayValue());
              final long tags = writer.getNodeKey();
              writer.commit();
              final var empty = singlePage(session, 2, definition);
              assertEquals(1L, empty.presenceColumnBits(1)[0] & 1L);
              assertTrue(empty.columnUnrepresentable(1));
              assertEquals(0, empty.stringSetCountColumn(2)[0]);
              assertTrue(writer.moveTo(tags));
              writer.insertStringValueAsFirstChild("before");
              writer.commit();
              checkNamedArrayColumns(session, 3, definition, "before");
            }
            assertTrue(writer.moveTo(row));
            assertTrue(moveToMember(writer, "tags"));
            assertTrue(writer.moveToFirstChild());
            writer.setStringValue("after");
            writer.commit();
            checkNamedArrayColumns(session, writer.getRevisionNumber() - 1, definition, "after");

            assertTrue(writer.moveTo(object));
            assertTrue(moveToMember(writer, "other"));
            writer.insertArrayAsFirstChild().insertNumberValueAsFirstChild(9);
            writer.commit();
            checkNamedArrayColumns(session, writer.getRevisionNumber() - 1, definition, "after");

            assertTrue(writer.moveTo(row));
            assertTrue(moveToMember(writer, "tags"));
            writer.remove();
            writer.commit();
            checkNamedArrayColumns(session, writer.getRevisionNumber() - 1, definition, null);

            assertTrue(writer.moveTo(row));
            writer.insertObjectRecordAsFirstChild("tags", new StringValue("scalar"));
            writer.commit();
            final var scalar = singlePage(session, writer.getRevisionNumber() - 1, definition);
            assertEquals(1L, scalar.presenceColumnBits(1)[0] & 1L);
            assertFalse(scalar.columnUnrepresentable(1));
            assertEquals(0L, scalar.presenceColumnBits(2)[0] & 1L);
          }
        });
      }
    }
  }

  @Test
  void newFieldPathAfterUnrelatedEdit() throws Exception {
    withSession(VersioningType.SLIDING_SNAPSHOT, false, session -> {
      final var definition = IndexDefs.createProjectionIdxDef(parse("/records/[]", PathParser.Type.JSON),
          List.of(parse("/records/[]/value", PathParser.Type.JSON), parse("/records/[]/late", PathParser.Type.JSON)),
          List.of(Type.LON, Type.LON), 0, IndexDef.DbType.JSON);
      try (final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"records\":[{\"value\":7}],\"other\":[]}"),
            JsonNodeTrx.Commit.NO);
        final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
        controller.createIndexes(Set.of(definition), writer);
        writer.commit();
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        final long object = writer.getNodeKey();
        assertTrue(moveToMember(writer, "other"));
        writer.insertNumberValueAsFirstChild(9);
        assertTrue(writer.moveTo(object));
        assertTrue(moveToMember(writer, "records"));
        assertTrue(writer.moveToFirstChild());
        writer.insertObjectRecordAsFirstChild("late", new NumberValue(42));
        writer.commit();
      }
      final var before = singlePage(session, 1, definition);
      assertEquals(0L, before.presenceColumnBits(1)[0] & 1L);
      final var after = singlePage(session, 2, definition);
      assertEquals(1, after.getRowCount());
      assertEquals(7, after.numericColumn(0)[0]);
      assertEquals(1L, after.presenceColumnBits(1)[0] & 1L);
      assertEquals(42, after.numericColumn(1)[0]);
    });
  }

  private static void checkNamedArrayColumns(final JsonResourceSession session, final int revision,
      final IndexDef definition, final String tag) {
    final var page = singlePage(session, revision, definition);
    assertEquals(1, page.getRowCount());
    assertEquals(7, page.numericColumn(0)[0]);
    assertEquals(tag == null
        ? 0L
        : 1L, page.presenceColumnBits(1)[0] & 1L);
    assertEquals(tag != null, page.columnUnrepresentable(1));
    assertEquals(tag == null
        ? 0L
        : 1L, page.presenceColumnBits(2)[0] & 1L);
    assertEquals(tag == null
        ? 0
        : 1, page.stringSetCountColumn(2)[0]);
    if (tag != null) {
      assertEquals(1L,
          ProjectionIndexByteScan.conjunctiveCount(List.of(page.serialize()),
              new ProjectionIndexScan.ColumnPredicate[] {
                  ProjectionIndexScan.ColumnPredicate.stringEq(2, tag.getBytes(StandardCharsets.UTF_8))}));
    }
  }

  @Test
  void fieldsOutsideRecordSetStayAbsent() throws Exception {
    for (final boolean topArray : new boolean[] {false, true}) {
      withSession(VersioningType.SLIDING_SNAPSHOT, false, session -> {
        final String prefix = topArray
            ? "/[]"
            : "";
        final var definition = IndexDefs.createProjectionIdxDef(parse(prefix + "/records/[]", PathParser.Type.JSON),
            List.of(parse(prefix + "/records/[]/Aa", PathParser.Type.JSON),
                parse(prefix + "/outside/x", PathParser.Type.JSON)),
            List.of(Type.LON, Type.LON), 0, IndexDef.DbType.JSON);
        try (final var writer = session.beginNodeTrx()) {
          final String object = "{\"outside\":{\"x\":5},\"records\":[{\"Aa\":1}]}";
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(topArray
              ? "[" + object + "]"
              : object), JsonNodeTrx.Commit.NO);
          final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
          controller.createIndexes(Set.of(definition), writer);
          writer.commit();
        }
        final var page = singlePage(session, 1, definition);
        assertEquals(1, page.getRowCount());
        assertEquals(1L, page.numericColumn(0)[0]);
        assertEquals(0L, page.presenceColumnBits(1)[0] & 1L, "a field outside the row cannot supply its value");
      });
    }
  }

  private static ProjectionIndexRowGroupPage singlePage(final JsonResourceSession session, final int revision,
      final IndexDef definition) {
    ProjectionIndexCatalog.clearCache();
    final var handle = ProjectionIndexCatalog.load(session, revision, definition);
    assertNotNull(handle);
    assertEquals(1, handle.rowGroupCount());
    return ProjectionIndexRowGroupPage.deserialize(handle
                                                         .rowGroupPayloads(ProjectionIndexCatalog.rowGroupMaterializer(
                                                             session, revision, 0, handle.rowGroupCount()))
                                                         .iterator()
                                                         .next());
  }

  @Provide
  Arbitrary<List<String>> histories() {
    return new JsonNewVersionOraclePropertyTest().indexableVersions();
  }

  @Tag("benchmark")
  @Property(tries = 400, seed = "42", edgeCases = EdgeCasesMode.NONE)
  void importedBaseline(@ForAll("histories") final List<String> versions) throws Exception {
    history(versions, VersioningType.SLIDING_SNAPSHOT, true);
  }

  @Tag("benchmark")
  @Property(tries = 400, seed = "44", edgeCases = EdgeCasesMode.NONE)
  void importedHistories(@ForAll("histories") final List<String> versions, @ForAll final VersioningType versioning)
      throws Exception {
    history(versions, versioning, true);
  }

  @Tag("benchmark")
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
        writer.insertArrayAsFirstChild();
        final long emptyArray = writer.getNodeKey();
        writer.commit();
        check(session, 5);

        // The empty array's deletion has no descendant notifications to identify its row.
        writer.moveTo(emptyArray);
        writer.remove();
        writer.commit();
        check(session, 6);

        writer.moveTo(array);
        writer.remove();
        writer.moveToDocumentRoot();
        writer.insertObjectAsFirstChild();
        writer.commit();
        check(session, 7);
      }
      for (int revision = 2; revision <= 7; revision++) {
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
  void namedArrayFieldPresenceChangesInPlace(final VersioningType versioning) throws Exception {
    for (final boolean initiallyPresent : new boolean[] {false, true}) {
      withSession(versioning, false, session -> {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(initiallyPresent
              ? "[{\"Aa\":[],\"b\":1}]"
              : "[{\"b\":1}]"), JsonNodeTrx.Commit.NO);
          final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
          controller.createIndexes(Set.of(JsonIdentityIndexOracle.projection()), writer);
          writer.commit();
          check(session, 1);
          writer.moveToDocumentRoot();
          assertTrue(writer.moveToFirstChild());
          assertTrue(writer.moveToFirstChild());
          final long row = writer.getNodeKey();
          if (initiallyPresent) {
            assertTrue(writer.moveToFirstChild());
            assertEquals("Aa", writer.getName().getLocalName());
            writer.remove();
          } else {
            writer.insertObjectRecordAsFirstChild("Aa", new ArrayValue());
          }
          writer.commit();
          check(session, 2);

          assertTrue(writer.moveTo(row));
          if (initiallyPresent) {
            writer.insertObjectRecordAsFirstChild("Aa", new ArrayValue());
          } else {
            assertTrue(writer.moveToFirstChild());
            assertEquals("Aa", writer.getName().getLocalName());
            writer.remove();
          }
          writer.commit();
          check(session, 3);
          assertTrue(writer.moveTo(row));
          if (initiallyPresent) {
            assertTrue(writer.moveToFirstChild());
            writer.remove();
            assertTrue(writer.moveTo(row));
          }
          writer.insertObjectRecordAsFirstChild("Aa", new NumberValue(7));
          writer.commit();
        }
        for (int revision = 1; revision <= 4; revision++) {
          check(session, revision);
        }
      });
    }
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
        assertFalse(load.isArrayRootInstance(-1), "the absent-container sentinel is not an array");
        assertFalse(load.isArrayRootInstance(0), "the document root is not an array");
        writer.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("[[[{\"Aa\":8}]],{\"Aa\":1},null,2,{\"Aa\":[]}]"), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(load.isArrayRootInstance(writer.getNodeKey()));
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

  @Test
  void descendantFieldMatchesInsideObjectButNotNestedArrayElement() throws Exception {
    for (final boolean streaming : new boolean[] {false, true}) {
      withSession(VersioningType.SLIDING_SNAPSHOT, false, session -> {
        final var definition = IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
            List.of(parse("//Aa", PathParser.Type.JSON)), List.of(Type.LON), 0, IndexDef.DbType.JSON);
        try (final var writer = session.beginNodeTrx()) {
          final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
          if (streaming) {
            controller.createProjectionIndexAtLoadStart(definition, writer, -1);
          }
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[[{\"Aa\":1}],{\"nested\":{\"Aa\":2}}]"),
              JsonNodeTrx.Commit.NO);
          if (!streaming) {
            controller.createIndexes(Set.of(definition), writer);
          }
          writer.commit();
        }
        JsonNewVersion.store(session, "[[{\"Aa\":9}],{\"nested\":{\"Aa\":4}}]");
        for (int revision = 1; revision <= 2; revision++) {
          final var page = singlePage(session, revision, definition);
          assertEquals(2, page.getRowCount());
          assertEquals(2L, page.presenceColumnBits(0)[0] & 3L);
          assertEquals(revision * 2L, page.numericColumn(0)[1]);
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
