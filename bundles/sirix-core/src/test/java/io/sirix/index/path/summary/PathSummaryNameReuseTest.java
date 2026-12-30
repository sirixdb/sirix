package io.sirix.index.path.summary;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-911 clauses 5 and 6: the path summary when a name takes the dictionary key of another one.
 *
 * <p>
 * {@code "Aa"} and {@code "BB"} have the same hash code. The first of them in a dictionary gets the
 * key 2112, the second 2113, and a key is free again when the last record with its name is gone.
 * The histories are the shrunk ones of {@link PathSummaryHistoryPropertyTest}.
 */
@Verifies("TXN-911")
final class PathSummaryNameReuseTest {

  private static final String RESOURCE = "resource";
  private static final QNm ROOT = new QNm("r");
  private static final QNm FIRST = new QNm("Aa");
  private static final QNm SECOND = new QNm("BB");

  @TempDir
  Path directory;

  @BeforeEach
  void namesCollide() {
    assertEquals("Aa".hashCode(), "BB".hashCode(), "precondition");
  }

  @Test
  @DisplayName("TXN-911: after a rename to a colliding name and a removal, the old name can be inserted again")
  void insertOfTheOldNameAfterARenameToACollidingName() {
    withXml(0, writer -> {
      writer.insertElementAsFirstChild(ROOT);
      final long root = writer.getNodeKey();
      writer.insertElementAsFirstChild(FIRST);
      final long element = writer.getNodeKey();
      writer.commit();

      writer.insertElementAsFirstChild(new QNm("x"));
      assertTrue(writer.moveTo(element));
      writer.setName(SECOND);
      writer.remove();
      assertTrue(writer.moveTo(root));
      writer.insertElementAsFirstChild(FIRST);
    });
  }

  @Test
  @DisplayName("TXN-911: the same for a member of an object")
  void insertOfTheOldMemberNameAfterARenameToACollidingName() {
    withJson(writer -> {
      writer.insertObjectAsFirstChild();
      final long object = writer.getNodeKey();
      writer.insertObjectRecordAsFirstChild("Aa", new ObjectValue());
      final long member = writer.getNodeKey();
      writer.commit();

      writer.insertObjectRecordAsFirstChild("x", new NullValue());
      assertTrue(writer.moveTo(member));
      writer.setObjectKeyName("BB");
      writer.remove();
      assertTrue(writer.moveTo(object));
      writer.insertObjectRecordAsFirstChild("Aa", new NullValue());
    });
  }

  @Test
  @DisplayName("TXN-911: a rename to the colliding name of an existing path joins its class")
  void renameToTheCollidingNameOfAnotherElement() {
    withXml(0, writer -> {
      writer.insertElementAsFirstChild(ROOT);
      writer.insertElementAsFirstChild(FIRST);
      final long first = writer.getNodeKey();
      writer.insertElementAsRightSibling(SECOND);
      writer.commit();

      assertTrue(writer.moveTo(first));
      writer.setName(SECOND);
      assertTrue(writer.getPathSummary().moveTo(writer.getPathNodeKey()));
      assertEquals(2, writer.getPathSummary().getReferences(), "both elements have the path /r/BB");
    });
  }

  @Test
  @DisplayName("TXN-911: a rename of a member to the colliding name of an existing path joins its class")
  void renameToTheCollidingNameOfAnotherMember() {
    withJson(writer -> {
      writer.insertArrayAsFirstChild();
      writer.insertObjectAsFirstChild();
      writer.insertObjectRecordAsFirstChild("Aa", new NullValue());
      final long first = writer.getNodeKey();
      writer.moveToParent();
      writer.insertObjectAsRightSibling();
      writer.insertObjectRecordAsFirstChild("BB", new NullValue());
      writer.commit();

      assertTrue(writer.moveTo(first));
      writer.setObjectKeyName("BB");
      assertTrue(writer.getPathSummary().moveTo(writer.getPathNodeKey()));
      assertEquals(2, writer.getPathSummary().getReferences(), "both members have the path /[]/BB");
    });
  }

  @Test
  @DisplayName("TXN-911: a removal releases the class of a name that took another one's key, after a flush too")
  void removalOfANameThatTookAFreedKeyAfterAFlush() {
    withXml(8, writer -> {
      writer.insertElementAsFirstChild(ROOT);
      final long root = writer.getNodeKey();
      writer.insertElementAsFirstChild(FIRST);
      writer.commit();
      writer.remove();
      assertTrue(writer.moveTo(root));

      writer.insertElementAsFirstChild(SECOND);
      final long one = writer.getNodeKey();
      insertComments(writer);
      assertTrue(writer.moveTo(one));
      writer.insertElementAsRightSibling(SECOND);
      final long other = writer.getNodeKey();
      insertComments(writer);

      assertTrue(writer.moveTo(one));
      writer.remove();
      assertTrue(writer.moveTo(other));
      writer.remove();
      assertTrue(writer.moveTo(root));
      writer.insertElementAsFirstChild(SECOND);
    });
  }

  @Test
  @DisplayName("TXN-911: a path keeps its name when the first of two records with a displaced name goes")
  void nameBehindAFreedKey() {
    withXml(0, writer -> {
      writer.insertElementAsFirstChild(ROOT);
      writer.insertElementAsFirstChild(FIRST);
      final long first = writer.getNodeKey();
      writer.insertElementAsRightSibling(SECOND);
      final long second = writer.getNodeKey();
      final int key = writer.getLocalNameKey();
      assertTrue(writer.moveTo(first));
      writer.remove();
      assertTrue(writer.moveTo(second));
      writer.insertElementAsRightSibling(SECOND);
      assertEquals(key, writer.getLocalNameKey(), "one name, one key");
      assertTrue(writer.moveTo(second));
      writer.remove();
    });
  }

  @Test
  @DisplayName("TXN-911: the same for a member name")
  void memberNameBehindAFreedKey() {
    withJson(writer -> {
      writer.insertArrayAsFirstChild();
      writer.insertObjectAsFirstChild();
      writer.insertObjectRecordAsFirstChild("Aa", new NullValue());
      final long first = writer.getNodeKey();
      writer.insertObjectRecordAsRightSibling("BB", new NullValue());
      final long second = writer.getNodeKey();
      assertTrue(writer.moveTo(first));
      writer.remove();
      assertTrue(writer.moveTo(second));
      writer.moveToParent();
      writer.insertObjectAsRightSibling();
      writer.insertObjectRecordAsFirstChild("BB", new NullValue());
      assertTrue(writer.moveTo(second));
      writer.remove();
    });
  }

  /** More changes than the writer takes without a flush. */
  private static void insertComments(final XmlNodeTrx writer) {
    for (int i = 0; i < 20; i++) {
      writer.insertCommentAsRightSibling("c" + i);
    }
  }

  /** Runs the steps, commits them and checks the summary in the writer and after a reopen. */
  private void withXml(final int flushAfter, final Consumer<XmlNodeTrx> steps) {
    final Path path = directory.resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(configuration());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx writer = flushAfter == 0
              ? session.beginNodeTrx()
              : session.beginNodeTrx(flushAfter, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        steps.accept(writer);
        PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, "in the writer");
        PathSummaryOracle.assertXmlMatchesFresh(database, writer, "in the writer");
        writer.commit();
      }
    }
    Databases.getGlobalBufferManager().clearAllCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession(RESOURCE);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, "after the reopen");
      PathSummaryOracle.assertXmlMatchesFresh(database, writer, "after the reopen");
    }
  }

  /** The JSON twin of {@link #withXml}. */
  private void withJson(final Consumer<JsonNodeTrx> steps) {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(configuration());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        steps.accept(writer);
        PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, "in the writer");
        PathSummaryOracle.assertJsonMatchesFresh(database, writer, "in the writer");
        writer.commit();
      }
    }
    Databases.getGlobalBufferManager().clearAllCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, "after the reopen");
      PathSummaryOracle.assertJsonMatchesFresh(database, writer, "after the reopen");
    }
  }

  private static ResourceConfiguration configuration() {
    return ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build();
  }
}
