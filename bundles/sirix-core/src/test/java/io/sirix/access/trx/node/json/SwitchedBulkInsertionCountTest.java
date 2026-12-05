/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node.json;

import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-901 for a caller that switches bulk insertion on itself and then inserts record by record, as
 * the REST streaming shredder does: the committed counts are exact and, with ROLLING, the hashes
 * equal those of the same inserts made without the switch.
 *
 * <p>
 * Such a caller runs no pass over what it inserted afterwards, so the switch must not turn the
 * per-operation maintenance off. The case that matters is a transaction without an auto-commit
 * threshold, which is what the REST server opens to replace a resource. The reference is the same
 * sequence of inserts in an ordinary transaction; the counts are also checked against
 * {@link io.sirix.counts.CountOracle}, which reads no stored count.
 */
final class SwitchedBulkInsertionCountTest {

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "{0} maxNodes={1}")
  @CsvSource({"COUNTS_NONE,0", "COUNTS_ROLLING,0", "COUNTS_NONE,3", "COUNTS_ROLLING,3"})
  @DisplayName("TXN-901: cursor inserts under switched-on bulk insertion store exact counts and the ordinary hashes")
  void cursorInsertsInSwitchedBulkModeAreMaintained(final CountModel.Settings settings, final int maxNodes)
      throws Exception {
    final Path switched = CountModel.JSON.create(Files.createDirectories(temporary.resolve("switched")), settings);
    final Path ordinary = CountModel.JSON.create(Files.createDirectories(temporary.resolve("ordinary")), settings);
    final String context = settings + " maxNodes=" + maxNodes;

    try (final Database<?> db = CountModel.JSON.open(switched);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db);
        final JsonNodeTrx writer = (JsonNodeTrx) (maxNodes == 0
            ? session.beginNodeTrx()
            : session.beginNodeTrx(maxNodes))) {
      final InternalNodeTrx<?> internal = (InternalNodeTrx<?>) writer;
      internal.setBulkInsertion(true);
      insertDocument(writer);
      internal.setBulkInsertion(false);
      CountModel.JSON.assertExact(writer, context + ": writer view");
      writer.commit();
    }
    try (final Database<?> db = CountModel.JSON.open(ordinary);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db);
        final JsonNodeTrx writer = (JsonNodeTrx) session.beginNodeTrx()) {
      insertDocument(writer);
      writer.commit();
    }

    CountModel.JSON.assertEveryRevisionExactAfterColdReopen(switched, context);
    try (final Database<?> db = CountModel.JSON.open(switched);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db);
        final NodeReadOnlyTrx actual = session.beginNodeReadOnlyTrx();
        final Database<?> referenceDb = CountModel.JSON.open(ordinary);
        final ResourceSession<?, ?> referenceSession = CountModel.JSON.session(referenceDb);
        final NodeReadOnlyTrx reference = referenceSession.beginNodeReadOnlyTrx()) {
      ((NodeCursor) actual).moveToDocumentRoot();
      assertEquals(8, actual.getDescendantCount(), context + ": the document holds the eight inserted records");
      CountReference.assertSameCountsAndHashes(CountModel.JSON, actual, reference,
          settings == CountModel.Settings.COUNTS_ROLLING, context);
    }
  }

  /** {@code {"a":[1,{"b":"x"},[]],"c":2,"d":{}}}, record by record in document order. */
  private static void insertDocument(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    writer.insertObjectAsFirstChild();
    final long object = writer.getNodeKey();
    writer.insertObjectRecordAsFirstChild("a", new ArrayValue());
    final long array = writer.getNodeKey();
    writer.insertNumberValueAsFirstChild(1);
    writer.insertObjectAsRightSibling();
    final long inner = writer.getNodeKey();
    writer.insertObjectRecordAsFirstChild("b", new StringValue("x"));
    writer.moveTo(inner);
    writer.insertArrayAsRightSibling();
    writer.moveTo(array);
    writer.insertObjectRecordAsRightSibling("c", new NumberValue(2));
    writer.insertObjectRecordAsRightSibling("d", new ObjectValue());
    writer.moveTo(object);
  }
}
