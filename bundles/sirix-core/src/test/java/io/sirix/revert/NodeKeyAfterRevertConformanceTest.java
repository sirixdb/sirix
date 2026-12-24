package io.sirix.revert;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-104: a node key is allocated at most once on a resource timeline. A revert republishes the
 * content of its target revision and keeps the node-key frontier of the head it replaces, so a node
 * inserted after a revert never takes the key of a node that existed between the target and the
 * revert. Checked through the public transaction surface for JSON and XML, every versioning
 * strategy, warm and after a cold reopen.
 */
@Verifies("VER-104")
final class NodeKeyAfterRevertConformanceTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path temporary;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("VER-104: JSON keys inserted after a revert are above every earlier frontier")
  void jsonKeysInsertedAfterARevertAreNew(final VersioningType versioning) {
    final Path path = temporary.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Map<Long, String> owner = new HashMap<>();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).buildPathSummary(true).build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":\"one\",\"z\":\"zed\"}"),
            JsonNodeTrx.Commit.NO);
        writer.commit(); // 1
        insertField(writer, "b", 3);
        writer.moveTo(2);
        writer.setStringValue("ONE");
        writer.moveTo(3);
        writer.remove();
        writer.commit(); // 2
        writer.revertTo(1);
        assertEquals(frontier(session, 2), writer.getMaxNodeKey(), "a revert keeps the frontier of the head");
        writer.commit(); // 3: a revert and nothing else
        assertEquals(frontier(session, 2), frontier(session, 3), "a pure revert allocates no key");
        insertField(writer, "d", frontier(session, 3));
        writer.commit(); // 4
        writer.revertTo(2);
        insertField(writer, "e", frontier(session, 4)); // a revert and an insert in one commit
        writer.commit(); // 5
        writer.revertTo(1);
        writer.revertTo(4); // several reverts before one commit
        insertField(writer, "f", frontier(session, 5));
        writer.commit(); // 6
        assertJsonIdentity(session, owner);
      }
    }
    // Cold reopen: the frontier a revert published is the one the next writer allocates from.
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.revertTo(1);
        writer.commit(); // 7
      }
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        insertField(writer, "g", frontier(session, 6));
        writer.commit(); // 8
      }
      assertJsonIdentity(session, owner);
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("VER-104: XML keys inserted after a revert are above every earlier frontier")
  void xmlKeysInsertedAfterARevertAreNew(final VersioningType versioning) {
    final Path path = temporary.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final Map<Long, String> owner = new HashMap<>();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      assertTrue(database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).buildPathSummary(true).build()));
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        writer.commit(); // 1
        insertElementWithAttribute(writer, "b", "x", frontier(session, 1));
        writer.commit(); // 2
        writer.revertTo(1);
        assertEquals(frontier(session, 2), writer.getMaxNodeKey(), "a revert keeps the frontier of the head");
        writer.commit(); // 3
        assertEquals(frontier(session, 2), frontier(session, 3), "a pure revert allocates no key");
        insertElementWithAttribute(writer, "d", "y", frontier(session, 3));
        writer.commit(); // 4
        writer.revertTo(2);
        insertElementWithAttribute(writer, "e", "v", frontier(session, 4));
        writer.commit(); // 5
        writer.revertTo(1);
        writer.revertTo(4);
        insertElementWithAttribute(writer, "f", "w", frontier(session, 5));
        writer.commit(); // 6
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      long previous = 0;
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          assertTrue(reader.getMaxNodeKey() >= previous, "the frontier never decreases, revision " + revision);
          previous = reader.getMaxNodeKey();
          for (long key = 1; key <= reader.getMaxNodeKey(); key++) {
            if (reader.moveTo(key)) {
              final String name = reader.getKind() + ":" + reader.getName();
              final String first = owner.putIfAbsent(key, name);
              assertTrue(first == null || first.equals(name),
                  "key " + key + " is " + first + " and " + name + " (revision " + revision + ")");
            }
          }
        }
      }
    }
  }

  @Test
  @DisplayName("VER-104: a diff across a revert never reports an update of another node")
  void diffAcrossARevertNeverContinuesAnotherNode() {
    final Path path = temporary.resolve("diff");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":\"one\"}"), JsonNodeTrx.Commit.NO);
        writer.commit(); // 1
        final long b = insertField(writer, "b", frontier(session, 1));
        writer.commit(); // 2
        writer.revertTo(1);
        writer.commit(); // 3
        final long d = insertField(writer, "d", frontier(session, 3));
        writer.commit(); // 4
        final String diff = new BasicJsonDiff("database").generateDiff(session, 2, 4).replaceAll("\\s", "");
        // Two different nodes at one position: a replace naming both keys, or a delete and an insert.
        final boolean replaced = diff.contains("{\"replace\":{\"oldNodeKey\":" + b + ",\"newNodeKey\":" + d + ",");
        final boolean deletedAndInserted = diff.contains("{\"delete\":{\"nodeKey\":" + b + ",")
            && diff.contains("{\"insert\":{\"nodeKey\":" + d + ",");
        assertTrue(replaced || deletedAndInserted, diff);
        assertFalse(diff.contains("\"update\""), diff);
        // The keys the revert left unused denote nothing in the revert revision.
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(3)) {
          for (long key = frontier(session, 1) + 1; key <= reader.getMaxNodeKey(); key++) {
            assertFalse(reader.moveTo(key), "key " + key + " exists in the revert revision");
          }
        }
      }
    }
  }

  @Test
  @DisplayName("VER-104: a bulk insert in the commit of a revert takes only keys above the head")
  void bulkInsertAfterARevertStartsAboveTheHead() {
    final Path path = temporary.resolve("bulk");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final long headFrontier;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":\"one\"}"), JsonNodeTrx.Commit.NO);
        writer.commit(); // 1
        assertTrue(writer.moveTo(1));
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"old\":" + numbers(2_500) + "}"),
            JsonNodeTrx.Commit.NO);
        writer.commit(); // 2: several record pages of keys
        headFrontier = frontier(session, 2);
        assertTrue(headFrontier > 2_500);
        writer.revertTo(1);
        assertTrue(writer.moveTo(1));
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"new\":" + numbers(3_000) + "}"),
            JsonNodeTrx.Commit.NO);
        writer.commit(); // 3: the revert and a bulk insert that crosses record pages
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx reverted = session.beginNodeReadOnlyTrx(3)) {
      final long targetFrontier = frontier(session, 1);
      int inserted = 0;
      for (long key = 1; key <= reverted.getMaxNodeKey(); key++) {
        if (reverted.moveTo(key) && key > targetFrontier) {
          assertTrue(key > headFrontier, "key " + key + " was in use before the revert");
          inserted++;
        }
      }
      assertTrue(inserted >= 3_000, "inserted " + inserted);
      assertEquals(headFrontier + inserted, reverted.getMaxNodeKey(), "the bulk insert leaves no gap of its own");
    }
  }

  private static String numbers(final int count) {
    final StringBuilder array = new StringBuilder(count * 5).append('[');
    for (int i = 0; i < count; i++) {
      if (i > 0) {
        array.append(',');
      }
      array.append(i);
    }
    return array.append(']').toString();
  }

  /** Inserts a member below the root object and requires its key to be above {@code frontier}. */
  private static long insertField(final JsonNodeTrx writer, final String name, final long frontier) {
    assertTrue(writer.moveTo(1));
    writer.insertObjectRecordAsLastChild(name, new StringValue(name));
    assertTrue(writer.getNodeKey() > frontier, name + " took key " + writer.getNodeKey() + " at frontier " + frontier);
    return writer.getNodeKey();
  }

  private static void insertElementWithAttribute(final XmlNodeTrx writer, final String element, final String attribute,
      final long frontier) {
    assertTrue(writer.moveTo(1));
    writer.insertElementAsFirstChild(new QNm(element));
    assertTrue(writer.getNodeKey() > frontier, element + " took key " + writer.getNodeKey());
    writer.insertAttribute(new QNm(attribute), "1");
    assertTrue(writer.getNodeKey() > frontier + 1, attribute + " took key " + writer.getNodeKey());
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor> long frontier(final ResourceSession<R, ?> session,
      final int revision) {
    try (final R reader = session.beginNodeReadOnlyTrx(revision)) {
      return reader.getMaxNodeKey();
    }
  }

  /** Over every committed revision: the frontier never decreases and a key names one member only. */
  private static void assertJsonIdentity(final JsonResourceSession session, final Map<Long, String> owner) {
    long previous = 0;
    for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        assertTrue(reader.getMaxNodeKey() >= previous, "the frontier never decreases, revision " + revision);
        previous = reader.getMaxNodeKey();
        for (long key = 2; key <= reader.getMaxNodeKey(); key++) {
          if (reader.moveTo(key)) {
            final String name = reader.getName().getLocalName();
            final String first = owner.putIfAbsent(key, name);
            assertTrue(first == null || first.equals(name),
                "key " + key + " is " + first + " and " + name + " (revision " + revision + ")");
          }
        }
      }
    }
  }
}
