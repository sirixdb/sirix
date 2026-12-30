/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.xml.XmlStoredDeweyIds;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-701: a write transaction reads what it wrote last, before and after each threshold. The edits
 * write one page over and over, far beyond the 256 KiB it can hold, so that its records leave it
 * and come back in the generic form. An array of the expected values is the model.
 */
@Verifies("TXN-701")
final class WriteCursorOnFullPageTest {

  private static final String RESOURCE = "resource";
  private static final int NODES = 480;
  private static final int ROUNDS = 30;

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "{0}, threshold {1}, DeweyIDs {2}")
  @CsvSource({"KEEP_OPEN_ASYNC_FLUSH,500,false", "KEEP_OPEN_ASYNC_FLUSH,3000,false", "KEEP_OPEN_ASYNC_FLUSH,6000,false",
      "KEEP_OPEN_ASYNC_FLUSH,6000,true", "KEEP_OPEN_ASYNC_COMMIT,6000,false", "KEEP_OPEN,6000,false",
      "KEEP_OPEN,1000000,true"})
  @DisplayName("XML: texts written again and again")
  void xmlTexts(final AfterCommitState mode, final int threshold, final boolean deweyIds) {
    final Path directory = temporary.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(deweyIds).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx wtx = session.beginNodeTrx(threshold, mode)) {
        final StringBuilder document = new StringBuilder("<r>");
        for (int i = 0; i < NODES; i++) {
          document.append("<c>v</c>");
        }
        wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document.append("</r>").toString()),
            XmlNodeTrx.Commit.No);
        final long[] texts = new long[NODES];
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        wtx.moveToFirstChild();
        for (int i = 0; i < NODES; i++) {
          assertTrue(wtx.moveToFirstChild());
          texts[i] = wtx.getNodeKey();
          wtx.moveToParent();
          wtx.moveToRightSibling();
        }
        final String[] expected = new String[NODES];
        final Random random = new Random(7);
        for (int round = 0; round < ROUNDS; round++) {
          for (int i = 0; i < NODES; i++) {
            expected[i] = value(round, random);
            assertTrue(wtx.moveTo(texts[i]));
            wtx.setValue(expected[i]);
          }
          assertTexts(wtx, texts, expected, "round " + round);
        }
        wtx.commit();
        try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
          assertTexts(rtx, texts, expected, "committed");
        }
      }
    }
  }

  @ParameterizedTest(name = "{0}, threshold {1}, DeweyIDs {2}")
  @CsvSource({"KEEP_OPEN_ASYNC_FLUSH,500,false", "KEEP_OPEN_ASYNC_FLUSH,3000,false", "KEEP_OPEN_ASYNC_FLUSH,6000,false",
      "KEEP_OPEN_ASYNC_FLUSH,6000,true", "KEEP_OPEN_ASYNC_COMMIT,6000,false", "KEEP_OPEN,6000,false",
      "KEEP_OPEN,1000000,true"})
  @DisplayName("JSON: strings written again and again")
  void jsonStrings(final AfterCommitState mode, final int threshold, final boolean deweyIds) {
    final Path directory = temporary.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(deweyIds).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx wtx = session.beginNodeTrx(threshold, mode)) {
        final StringBuilder document = new StringBuilder("[");
        for (int i = 0; i < NODES; i++) {
          document.append(i == 0
              ? "[\"v\"]"
              : ",[\"v\"]");
        }
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        final long[] strings = new long[NODES];
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        wtx.moveToFirstChild();
        for (int i = 0; i < NODES; i++) {
          assertTrue(wtx.moveToFirstChild());
          strings[i] = wtx.getNodeKey();
          wtx.moveToParent();
          wtx.moveToRightSibling();
        }
        final String[] expected = new String[NODES];
        final Random random = new Random(7);
        for (int round = 0; round < ROUNDS; round++) {
          for (int i = 0; i < NODES; i++) {
            expected[i] = value(round, random);
            assertTrue(wtx.moveTo(strings[i]));
            wtx.setStringValue(expected[i]);
          }
          assertStrings(wtx, strings, expected, "round " + round);
        }
        wtx.commit();
        try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
          assertStrings(rtx, strings, expected, "committed");
        }
      }
    }
  }

  @ParameterizedTest(name = "{0} children, threshold {1}")
  @CsvSource({"200,1", "200,3", "400,5", "900,2", "900,7"})
  @DisplayName("XML: a subtree moved again and again gets new DeweyIDs each time")
  void movesOfOneSubtree(final int children, final int threshold) {
    final Path directory = temporary.resolve("moves");
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(true).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx wtx = session.beginNodeTrx(threshold, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final StringBuilder document = new StringBuilder("<r><m>");
        for (int i = 0; i < children; i++) {
          document.append("<c a=\"").append(i).append("\"><d/></c>");
        }
        wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document.append("</m><n/><o/></r>").toString()),
            XmlNodeTrx.Commit.No);
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        final long parent = wtx.getNodeKey();
        wtx.moveToFirstChild();
        final long moved = wtx.getNodeKey();
        wtx.moveToRightSibling();
        final long sibling = wtx.getNodeKey();
        for (int move = 0; move < 12; move++) {
          if (move % 2 == 0) {
            wtx.moveTo(sibling);
            wtx.moveSubtreeToRightSibling(moved);
          } else {
            wtx.moveTo(parent);
            wtx.moveSubtreeToFirstChild(moved);
          }
          XmlStoredDeweyIds.assertFollowDocument(wtx, "after move " + move);
        }
        wtx.commit();
        try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
          XmlStoredDeweyIds.assertFollowDocument(rtx, "committed");
        }
      }
    }
  }

  private static String value(final int round, final Random random) {
    return "r" + round + "x".repeat(1 + random.nextInt(60));
  }

  private static void assertTexts(final XmlNodeReadOnlyTrx rtx, final long[] texts, final String[] expected,
      final String when) {
    for (int i = 0; i < texts.length; i++) {
      final String node = when + ", node " + texts[i];
      assertTrue(rtx.moveTo(texts[i]), node);
      assertEquals(expected[i], rtx.getValue(), node);
      assertTrue(rtx.moveToParent(), node);
      assertEquals(texts[i], rtx.getFirstChildKey(), node);
      assertEquals(i > 0, rtx.hasLeftSibling(), node);
      assertEquals(i < texts.length - 1, rtx.hasRightSibling(), node);
    }
  }

  private static void assertStrings(final JsonNodeReadOnlyTrx rtx, final long[] strings, final String[] expected,
      final String when) {
    for (int i = 0; i < strings.length; i++) {
      final String node = when + ", node " + strings[i];
      assertTrue(rtx.moveTo(strings[i]), node);
      assertEquals(expected[i], rtx.getValue(), node);
      assertTrue(rtx.moveToParent(), node);
      assertEquals(strings[i], rtx.getFirstChildKey(), node);
      assertEquals(i > 0, rtx.hasLeftSibling(), node);
      assertEquals(i < strings.length - 1, rtx.hasRightSibling(), node);
    }
  }
}
