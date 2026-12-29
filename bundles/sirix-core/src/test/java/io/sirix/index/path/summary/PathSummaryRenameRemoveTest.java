package io.sirix.index.path.summary;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.hot.HOTLongIndexReader;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-911: a rename of a record whose path class other records share gives the renamed record a
 * path class of its own, so that removing it later takes nothing away the other records still use.
 *
 * <p>
 * In {@code <r><a x='1'/><a x='1'/></r>} the record keys are r=1, a=2, x=3, a=4, x=5; both
 * attributes share the path class {@code /r/a/@x} and both elements {@code /r/a}. The rename of the
 * first {@code x} to {@code y} must split {@code /r/a/@y} off; it used to assign the renamed
 * attribute the path class of its element instead, so that the removal of the first {@code a}
 * released {@code /r/a} twice and deleted it while the second {@code a} still named it. The next
 * insert below the second {@code a} then failed with {@code ClassCastException: DeletedNode cannot
 * be cast to StructNode}.
 */
final class PathSummaryRenameRemoveTest {

  private static final String DOCUMENT = "<r><a x='1'/><a x='1'/></r>";

  private static final long FIRST_A = 2;

  private static final long FIRST_X = 3;

  private static final long SECOND_A = 4;

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  /** What is inserted below the second {@code a}. */
  enum Insert {
    CHILD, ATTRIBUTE, NAMESPACE
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(Insert.class)
  @DisplayName("TXN-911: after a rename splits a shared attribute path and a removal, an insert below the other element succeeds")
  void insertBelowTheOtherElementAfterRenameAndRemoval(final Insert insert) {
    withXml((database, writer) -> {
      renameFirstXAndRemoveFirstA(writer);
      insertBelowSecondA(writer, insert);
      assertXmlConsistent(database, writer, "after the insert of a " + insert);
    });
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(Insert.class)
  @DisplayName("TXN-911: a committed rename and a later removal leave the other element an insertable path")
  void insertAfterACommittedRename(final Insert insert) {
    withXml((database, writer) -> {
      assertTrue(writer.moveTo(FIRST_X));
      writer.setName(new QNm("y"));
      writer.commit();
      assertTrue(writer.moveTo(FIRST_A));
      writer.remove();
      insertBelowSecondA(writer, insert);
      assertXmlConsistent(database, writer, "after the insert of a " + insert);
    });
  }

  @Test
  @DisplayName("TXN-911: a new attribute can come back after a flush, a new sibling path and its removal")
  void insertAnAttributeAgainThatWasFlushedAndRemoved() {
    withXml((database, writer) -> {
      final long flushed = insertAttributeOfSecondA(writer, "y");
      writer.getStorageEngineWriter().asyncFlushStorageEpoch();
      insertAttributeOfSecondA(writer, "z");
      assertTrue(writer.moveTo(flushed));
      writer.remove();
      assertXmlConsistent(database, writer, "after the removal");
      insertAttributeOfSecondA(writer, "y");
      assertXmlConsistent(database, writer, "after the second insert");
    });
  }

  private static long insertAttributeOfSecondA(final XmlNodeTrx writer, final String name) {
    assertTrue(writer.moveTo(SECOND_A));
    writer.insertAttribute(new QNm(name), "2");
    return writer.getNodeKey();
  }

  @Test
  @DisplayName("TXN-911: a new member can come back after a flush, a new sibling path and its removal")
  void insertAMemberAgainThatWasFlushedAndRemoved() {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{}"), JsonNodeTrx.Commit.NO);
        final long flushed = insertFirstMember(writer, "f");
        writer.getStorageEngineWriter().asyncFlushStorageEpoch();
        insertFirstMember(writer, "h");
        assertTrue(writer.moveTo(flushed));
        writer.remove();
        assertJsonConsistent(database, writer, "after the removal");
        insertFirstMember(writer, "f");
        assertJsonConsistent(database, writer, "after the second insert");
        writer.commit();
        assertJsonConsistent(database, writer, "after the commit");
      }
    }
  }

  private static long insertFirstMember(final JsonNodeTrx writer, final String name) {
    writer.moveToDocumentRoot();
    assertTrue(writer.moveToFirstChild());
    final long object = writer.getNodeKey();
    writer.insertObjectRecordAsFirstChild(name, new NumberValue(2));
    assertTrue(writer.moveTo(object));
    assertTrue(writer.moveToFirstChild());
    return writer.getNodeKey();
  }

  private static void assertJsonConsistent(final Database<JsonResourceSession> database, final JsonNodeTrx writer,
      final String context) {
    PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, context);
    PathSummaryOracle.assertJsonMatchesFresh(database, writer, context);
  }

  @Test
  @DisplayName("TXN-911: the rename alone gives the renamed attribute its own path class and keeps the counts")
  void renameOfASharedAttributeSplitsItsPathClass() {
    withXml((database, writer) -> {
      assertTrue(writer.moveTo(FIRST_X));
      writer.setName(new QNm("y"));
      final PathSummaryReader summary = writer.getPathSummary();
      assertTrue(summary.moveTo(writer.getPathNodeKey()));
      assertEquals(new QNm("y"), summary.getName(), "the renamed attribute's path class");
      assertEquals("/r/a/@y", summary.getPath().toString());
      assertEquals(1, summary.getReferences());
      assertXmlConsistent(database, writer, "after the rename");
    });
  }

  @Test
  @DisplayName("TXN-911: a commit after the rename and the removal persists no link to a removed path node")
  void reopenedResourceAfterRenameAndRemovalIsConsistent() throws Exception {
    final Path path = directory.resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(DOCUMENT), XmlNodeTrx.Commit.No);
        renameFirstXAndRemoveFirstA(writer);
        writer.commit();
      }
    }
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (final PathSummaryReader summary = session.openPathSummary();
            final var reader = session.beginNodeReadOnlyTrx()) {
          PathSummaryOracle.assertConsistent(reader, summary, true, "in the reopened revision");
        }
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          insertBelowSecondA(writer, Insert.CHILD);
          assertXmlConsistent(database, writer, "after an insert in the reopened resource");
          writer.commit();
        }
      }
    }
  }

  @Test
  @DisplayName("TXN-911: after the rename a path index lists the renamed attribute under its new path only")
  void pathIndexAfterTheRenameOfASharedAttribute() throws Exception {
    final Path path = directory.resolve("indexed");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          // Every path is indexed.
          final IndexDef index = IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.XML);
          session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(index), writer);
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(DOCUMENT), XmlNodeTrx.Commit.No);
          assertTrue(writer.moveTo(FIRST_X));
          writer.setName(new QNm("y"));
          writer.commit();
        }
        try (final var reader = session.beginNodeReadOnlyTrx();
            final PathSummaryReader summary = session.openPathSummary()) {
          final IndexDef index =
              session.getRtxIndexController(reader.getRevisionNumber()).getIndexes().getIndexDef(0, IndexType.PATH);
          final HOTLongIndexReader paths =
              HOTLongIndexReader.create(reader.getStorageEngineReader(), index.getType(), index.getID());
          assertEquals(Set.of(FIRST_A, SECOND_A), indexed(paths, summary, "/r/a"), "records indexed under /r/a");
          assertEquals(Set.of(FIRST_X), indexed(paths, summary, "/r/a/@y"), "records indexed under /r/a/@y");
          assertEquals(Set.of(5L), indexed(paths, summary, "/r/a/@x"), "records indexed under /r/a/@x");
        }
      }
    }
  }

  /** The record keys a path index lists under the path class with that path text. */
  private static Set<Long> indexed(final HOTLongIndexReader index, final PathSummaryReader summary,
      final String pathText) {
    final Set<Long> keys = new TreeSet<>();
    summary.moveToDocumentRoot();
    final var axis = new DescendantAxis(summary);
    while (axis.hasNext()) {
      final long pathNodeKey = axis.nextLong();
      if (pathText.equals(summary.getPath().toString())) {
        final NodeReferences references = index.get(pathNodeKey, SearchMode.EQUAL);
        if (references != null) {
          references.getNodeKeys().forEach((long key) -> keys.add(key));
        }
      }
    }
    return keys;
  }

  @Test
  @DisplayName("TXN-911: the same rename and removal of a shared JSON member keep the summary consistent")
  void jsonRenameAndRemovalOfASharedMember() throws Exception {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        // [ {a:{x:1}} , {a:{x:1}} ]: array=1, object=2, a=3, x=4, object=5, a=6, x=7.
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"a\":{\"x\":1}},{\"a\":{\"x\":1}}]"),
            JsonNodeTrx.Commit.NO);
        assertTrue(writer.moveTo(4));
        assertEquals(new QNm("x"), writer.getName());
        writer.setObjectKeyName("y");
        PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, "after the rename");
        assertTrue(writer.moveTo(2));
        writer.remove();
        PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, "after the removal");
        assertTrue(writer.moveTo(6));
        writer.insertObjectRecordAsFirstChild("z", new NumberValue(2));
        PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, "after the insert");
        PathSummaryOracle.assertJsonMatchesFresh(database, writer, "after the insert");
        writer.commit();
        PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, "after the commit");
      }
    }
  }

  /**
   * A rename in the first child of {@code r} that splits a path class it shares or merges into one
   * that exists, and the name it is renamed to.
   *
   * @param label what is renamed
   * @param document the document; the first child of {@code r} has key 2, the next one is an
   *        {@code a}
   * @param target the key of the renamed record
   * @param oldName its name, as a check of the key
   * @param newName its new name
   */
  record SharedRename(String label, String document, long target, QNm oldName, QNm newName) {
    @Override
    public String toString() {
      return label;
    }
  }

  static List<SharedRename> sharedRenames() {
    return List.of(new SharedRename("attribute", DOCUMENT, 3, new QNm("x"), new QNm("y")),
        new SharedRename("namespace", "<r><a xmlns:n0='urn:n0'/><a xmlns:n0='urn:n0'/></r>", 3,
            new QNm("urn:n0", "n0", ""), new QNm("urn:n1", "n1", "")),
        new SharedRename("processing instruction", "<r><a><?p v?></a><a><?p v?></a></r>", 3, new QNm("p"),
            new QNm("q")),
        new SharedRename("element with a subtree two levels deep", "<r><a><b><c/></b></a><a><b><c/></b></a></r>", 2,
            new QNm("a"), new QNm("z")),
        new SharedRename("element with a processing instruction and attributes",
            "<r><a x='1'><?p v?><b y='2'/></a><a x='1'><?p v?><b y='2'/></a></r>", 2, new QNm("a"), new QNm("z")),
        new SharedRename("element merging into an existing path class",
            "<r><a><b><c/></b><d/></a><a><b><c/></b></a><z><b><e/></b></z></r>", 2, new QNm("a"), new QNm("z")),
        new SharedRename("element whose path class only it holds, merging into an existing one",
            "<r><y><b><c/></b><d x='1'/></y><a/><z><b><e/></b></z></r>", 2, new QNm("y"), new QNm("z")));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("sharedRenames")
  @DisplayName("TXN-911: a rename that splits or merges path classes, then a removal and an insert")
  void renameThatSplitsOrMergesThenRemovalAndInsert(final SharedRename rename) {
    withXml(rename.document(), (database, writer) -> {
      assertTrue(writer.moveTo(rename.target()));
      assertEquals(rename.oldName(), writer.getName());
      writer.setName(rename.newName());
      assertXmlConsistent(database, writer, "after the rename of the " + rename);
      assertTrue(writer.moveTo(FIRST_A));
      writer.remove();
      assertXmlConsistent(database, writer, "after the removal of the first child of r");
      assertTrue(writer.moveTo(1));
      assertTrue(writer.moveToFirstChild());
      assertEquals(new QNm("a"), writer.getName());
      writer.insertElementAsFirstChild(new QNm("c"));
      writer.insertAttribute(new QNm("w"), "1");
      assertXmlConsistent(database, writer, "after the inserts below the other a");
    });
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"1", "\"s\"", "true", "null", "{\"z\":1}"})
  @DisplayName("TXN-911: a JSON member whose path class only it holds, renamed to a path that exists, joins that class")
  void jsonRenameIntoAnExistingPathClass(final String value) throws Exception {
    final Path path = directory.resolve("json-merge");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        // [ {x:value} , {y:value} ]: array=1, object=2, x=3; the second object follows x's subtree.
        writer.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("[{\"x\":" + value + "},{\"y\":" + value + "}]"), JsonNodeTrx.Commit.NO);
        assertTrue(writer.moveTo(3));
        assertEquals(new QNm("x"), writer.getName());
        writer.setObjectKeyName("y");
        PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, "after the rename");
        PathSummaryOracle.assertJsonMatchesFresh(database, writer, "after the rename");
        writer.commit();
      }
    }
  }

  private static void renameFirstXAndRemoveFirstA(final XmlNodeTrx writer) {
    assertTrue(writer.moveTo(FIRST_X));
    assertEquals(new QNm("x"), writer.getName());
    writer.setName(new QNm("y"));
    assertTrue(writer.moveTo(FIRST_A));
    writer.remove();
  }

  private static void insertBelowSecondA(final XmlNodeTrx writer, final Insert insert) {
    assertTrue(writer.moveTo(SECOND_A));
    switch (insert) {
      case CHILD -> writer.insertElementAsFirstChild(new QNm("c"));
      case ATTRIBUTE -> writer.insertAttribute(new QNm("z"), "1");
      case NAMESPACE -> writer.insertNamespace(new QNm("urn:n0", "n0", ""));
    }
  }

  private static void assertXmlConsistent(final Database<XmlResourceSession> database, final XmlNodeTrx writer,
      final String context) {
    PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, context);
    PathSummaryOracle.assertXmlMatchesFresh(database, writer, context);
  }

  @FunctionalInterface
  private interface XmlScenario {
    void run(Database<XmlResourceSession> database, XmlNodeTrx writer) throws Exception;
  }

  private void withXml(final XmlScenario scenario) {
    withXml(DOCUMENT, scenario);
  }

  private void withXml(final String document, final XmlScenario scenario) {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
        writer.commit();
        assertXmlConsistent(database, writer, "after the import");
        scenario.run(database, writer);
        writer.commit();
        assertXmlConsistent(database, writer, "after the final commit");
      }
    } catch (final RuntimeException | Error e) {
      throw e;
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }
}
