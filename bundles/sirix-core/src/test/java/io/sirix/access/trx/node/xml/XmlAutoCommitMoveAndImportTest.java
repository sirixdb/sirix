/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node.xml;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.counts.CountModel;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import io.brackit.query.atomic.QNm;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Three XML defects of an auto-committing write transaction, both met when the automatic commit
 * falls inside the operation:
 *
 * <ul>
 * <li>a subtree move read the moved record, and for a sibling move the anchor, before the check
 * that may commit. The commit released the pages those records were bound to, so the move then
 * relinked from stale records;</li>
 * <li>a subtree import switched per-insert hash and count maintenance off and repaired both in one
 * pass after the shredder, which cannot reach a revision an automatic commit already
 * published;</li>
 * <li>a removal between two texts merged them through a public value update, whose check could
 * commit while the removed subtree was gone but still linked.</li>
 * </ul>
 *
 * <p>
 * The move cases compare the serialized document with the text the same moves give by definition.
 * The import cases compare the stored counts of every revision with
 * {@link io.sirix.counts.CountOracle}, which walks child and sibling links and reads no stored
 * count. Thresholds from 1 upwards place the automatic commit at every modification of the sequence
 * in turn. The import also runs in a transaction whose automatic commits harden in the background,
 * which publishes its intermediate revisions through another path.
 */
final class XmlAutoCommitMoveAndImportTest {

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "maxNodes={0}")
  @ValueSource(ints = {1, 2, 3, 4, 5, 6, 7, 8})
  @DisplayName("an automatic commit inside moveSubtreeToFirstChild still moves the right subtree")
  void moveToFirstChildAcrossAnAutoCommit(final int maxNodes) throws Exception {
    final Path database = CountModel.XML.create(Files.createDirectories(temporary.resolve("first" + maxNodes)),
        CountModel.Settings.COUNTS_ROLLING);
    try (final Database<?> db = CountModel.XML.open(database);
        final ResourceSession<?, ?> session = CountModel.XML.session(db);
        final XmlNodeTrx writer = (XmlNodeTrx) session.beginNodeTrx(maxNodes)) {
      final long[] keys = insertFixture(writer);
      // <r><a><x/></a><b>t</b><c/></r>: move b below a, in front of x.
      writer.moveTo(keys[A]);
      writer.moveSubtreeToFirstChild(keys[B]);
      writer.commit();
      CountModel.XML.assertExact(writer, "after the move, maxNodes " + maxNodes);
    }
    assertEquals("<r><a><b>t</b><x/></a><c/></r>", serialized(database));
    CountModel.XML.assertEveryRevisionExactAfterColdReopen(database, "move to first child, maxNodes " + maxNodes);
  }

  @ParameterizedTest(name = "maxNodes={0}")
  @ValueSource(ints = {1, 2, 3, 4, 5, 6, 7, 8})
  @DisplayName("an automatic commit inside moveSubtreeToRightSibling still moves the right subtree")
  void moveToRightSiblingAcrossAnAutoCommit(final int maxNodes) throws Exception {
    final Path database = CountModel.XML.create(Files.createDirectories(temporary.resolve("right" + maxNodes)),
        CountModel.Settings.COUNTS_ROLLING);
    try (final Database<?> db = CountModel.XML.open(database);
        final ResourceSession<?, ?> session = CountModel.XML.session(db);
        final XmlNodeTrx writer = (XmlNodeTrx) session.beginNodeTrx(maxNodes)) {
      final long[] keys = insertFixture(writer);
      // <r><a><x/></a><b>t</b><c/></r>: move a behind c.
      writer.moveTo(keys[C]);
      writer.moveSubtreeToRightSibling(keys[A]);
      writer.commit();
      CountModel.XML.assertExact(writer, "after the move, maxNodes " + maxNodes);
    }
    assertEquals("<r><b>t</b><c/><a><x/></a></r>", serialized(database));
    CountModel.XML.assertEveryRevisionExactAfterColdReopen(database, "move to right sibling, maxNodes " + maxNodes);
  }

  @ParameterizedTest(name = "{0} maxNodes={1} {2}")
  @CsvSource({"COUNTS_ROLLING,1,KEEP_OPEN", "COUNTS_ROLLING,3,KEEP_OPEN", "COUNTS_ROLLING,5,KEEP_OPEN",
      "COUNTS_NONE,1,KEEP_OPEN", "COUNTS_NONE,3,KEEP_OPEN", "COUNTS_NONE,5,KEEP_OPEN",
      "COUNTS_ROLLING,3,KEEP_OPEN_ASYNC_COMMIT", "COUNTS_NONE,1,KEEP_OPEN_ASYNC_COMMIT",
      "COUNTS_NONE,3,KEEP_OPEN_ASYNC_COMMIT", "COUNTS_NONE,5,KEEP_OPEN_ASYNC_COMMIT"})
  @DisplayName("every revision an auto-committing subtree import publishes holds exact counts")
  void autoCommittingImportPublishesExactRevisions(final CountModel.Settings settings, final int maxNodes,
      final AfterCommitState afterCommit) throws Exception {
    final Path database = CountModel.XML.create(
        Files.createDirectories(temporary.resolve("import" + settings + maxNodes + afterCommit)), settings);
    final String document = "<r a=\"1\"><a><b>u</b><!--c--><d><e/><f>v</f></d></a><g/><h><i><j>w</j></i></h></r>";
    final int head;
    try (final Database<?> db = CountModel.XML.open(database);
        final ResourceSession<?, ?> session = CountModel.XML.session(db);
        final XmlNodeTrx writer = (XmlNodeTrx) session.beginNodeTrx(maxNodes, afterCommit)) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
      writer.commit();
      head = session.getMostRecentRevisionNumber();
    }
    assertTrue(head > 2, "the import was split across several revisions, got " + head);
    assertEquals(document, serialized(database));
    CountModel.XML.assertEveryRevisionExactAfterColdReopen(database,
        settings + " import, maxNodes " + maxNodes + ", " + afterCommit);
  }

  @ParameterizedTest(name = "{0} maxNodes={1}")
  @CsvSource({"COUNTS_ROLLING,1", "COUNTS_ROLLING,2", "COUNTS_ROLLING,3", "COUNTS_ROLLING,4", "COUNTS_ROLLING,5",
      "COUNTS_ROLLING,6", "COUNTS_ROLLING,7", "COUNTS_NONE,1", "COUNTS_NONE,2", "COUNTS_NONE,3", "COUNTS_NONE,4",
      "COUNTS_NONE,5", "COUNTS_NONE,6", "COUNTS_NONE,7"})
  @DisplayName("no automatic commit publishes half of a removal that merges two texts")
  @Verifies("TXN-309")
  void removalThatMergesTextsAcrossAnAutoCommit(final CountModel.Settings settings, final int maxNodes)
      throws Exception {
    final Path database =
        CountModel.XML.create(Files.createDirectories(temporary.resolve("remove" + settings + maxNodes)), settings);
    final int head;
    try (final Database<?> db = CountModel.XML.open(database);
        final ResourceSession<?, ?> session = CountModel.XML.session(db);
        final XmlNodeTrx writer = (XmlNodeTrx) session.beginNodeTrx(maxNodes)) {
      writer.moveToDocumentRoot();
      writer.insertElementAsFirstChild(new QNm("r"));
      writer.insertElementAsFirstChild(new QNm("a"));
      writer.insertTextAsFirstChild("one");
      writer.insertElementAsRightSibling(new QNm("b"));
      final long removed = writer.getNodeKey();
      writer.insertTextAsRightSibling("two");
      writer.moveTo(removed);
      writer.remove();
      writer.commit();
      head = session.getMostRecentRevisionNumber();
    }
    final List<String> states = List.of("<r/>", "<r><a/></r>", "<r><a>one</a></r>", "<r><a>one<b/></a></r>",
        "<r><a>one<b/>two</a></r>", "<r><a>onetwo</a></r>");
    int state = 0;
    for (int revision = 1; revision <= head; revision++) {
      final String document = serialized(database, revision);
      final int found = states.indexOf(document);
      assertTrue(found >= state, "revision " + revision + " is no state the edits passed through: " + document);
      state = found;
    }
    assertEquals(states.size() - 1, state, "the last revision holds the removal");
    CountModel.XML.assertEveryRevisionExactAfterColdReopen(database,
        settings + " removal between texts, maxNodes " + maxNodes);
  }

  private static final int A = 0;
  private static final int B = 1;
  private static final int C = 2;

  /**
   * Builds {@code <r><a><x/></a><b>t</b><c/></r>} record by record; returns the keys of a, b and c.
   */
  private static long[] insertFixture(final XmlNodeTrx writer) {
    writer.moveToDocumentRoot();
    writer.insertElementAsFirstChild(new QNm("r"));
    writer.insertElementAsFirstChild(new QNm("a"));
    final long a = writer.getNodeKey();
    writer.insertElementAsFirstChild(new QNm("x"));
    writer.moveTo(a);
    writer.insertElementAsRightSibling(new QNm("b"));
    final long b = writer.getNodeKey();
    writer.insertTextAsFirstChild("t");
    writer.moveTo(b);
    writer.insertElementAsRightSibling(new QNm("c"));
    return new long[] {a, b, writer.getNodeKey()};
  }

  private static String serialized(final Path database) throws Exception {
    return serialized(database, -1);
  }

  /** The document in a revision, or in the latest one for a negative number. */
  private static String serialized(final Path database, final int revision) throws Exception {
    Databases.clearGlobalCaches();
    try (final Database<?> db = CountModel.XML.open(database);
        final XmlResourceSession session = (XmlResourceSession) CountModel.XML.session(db)) {
      final ByteArrayOutputStream output = new ByteArrayOutputStream();
      final XmlSerializer.XmlSerializerBuilder serializer = revision < 0
          ? XmlSerializer.newBuilder(session, output)
          : XmlSerializer.newBuilder(session, output, revision);
      serializer.build().call();
      return output.toString(StandardCharsets.UTF_8);
    }
  }
}
