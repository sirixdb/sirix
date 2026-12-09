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
import io.sirix.counts.CountSeam;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-901 at the JSON writer: records inserted one by one through the cursor are counted when each
 * insert returns, an imported subtree is counted once, and a caller that switches bulk insertion on
 * itself and then inserts record by record, as the REST streaming shredder does, gets the same
 * counts and, with ROLLING, the same hashes as without the switch.
 *
 * <p>
 * Such a caller runs no pass over what it inserted afterwards, so the switch must not turn the
 * per-operation maintenance off. The case that matters is a transaction without an auto-commit
 * threshold, which is what the REST server opens to replace a resource. The reference is the same
 * sequence of inserts in an ordinary transaction; the counts are also checked against
 * {@link io.sirix.counts.CountOracle}, which reads no stored count.
 */
final class JsonNodeTrxImplTest {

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
      // Without the switch every insert stores its counts when it returns.
      CountModel.JSON.assertExact(writer, context + ": ordinary writer view");
      writer.moveToDocumentRoot();
      assertEquals(8, writer.getDescendantCount(), context + ": the ordinary writer counts the eight records");
      writer.commit();
    }

    CountModel.JSON.assertEveryRevisionExactAfterColdReopen(ordinary, context + ", ordinary");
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

  @ParameterizedTest(name = "{0} maxNodes={1}")
  @CsvSource({"COUNTS_NONE,0", "COUNTS_NONE,2", "COUNTS_ROLLING,0", "COUNTS_ROLLING,2"})
  @DisplayName("TXN-901: an imported subtree is counted once, and each path node it adds changes a path-summary ancestor once")
  void anImportedSubtreeIsCountedOnce(final CountModel.Settings settings, final int maxNodes) throws Exception {
    CountSeam.requireDiagnostics("TXN-901");
    final String context = settings + " maxNodes=" + maxNodes;
    final Path database = CountModel.JSON.create(Files.createDirectories(temporary.resolve("import")), settings);
    try (final Database<?> db = CountModel.JSON.open(database);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db)) {
      try (final JsonNodeTrx writer = (JsonNodeTrx) session.beginNodeTrx()) {
        // Seven records: the array, an object with one member, an array of two numbers, a string.
        CountModel.JSON.importAsFirstChild(writer, "[{\"a\":1},[2,3],\"s\"]");
        writer.moveToDocumentRoot();
        assertEquals(7, writer.getDescendantCount(), context + ": the first import");
        writer.commit();
      }
      try (final JsonNodeTrx writer = (JsonNodeTrx) (maxNodes == 0
          ? session.beginNodeTrx()
          : session.beginNodeTrx(maxNodes))) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        CountSeam.resetDiagnostics();
        // Five more: an object, its array member with two values, its empty object member.
        CountModel.JSON.importAsRightSibling(writer, "{\"x\":[true,null],\"y\":{}}");
        if (maxNodes == 0) {
          final long[] paths = CountSeam.pathCountModifiedKeys();
          assertTrue(paths.length > 0, context + ": the import added path nodes below existing ones");
          assertEquals(paths.length, LongStream.of(paths).distinct().count(),
              context + ": path-summary nodes modified for their count: " + Arrays.toString(paths));
        }
        assertEquals(4, writer.getDescendantCount(), context + ": the imported object when the import returns");
        writer.moveToDocumentRoot();
        assertEquals(12, writer.getDescendantCount(), context + ": the document root when the import returns");
        CountModel.JSON.assertExact(writer, context + ": writer view");
        writer.commit();
      }
    }
    CountModel.JSON.assertEveryRevisionExactAfterColdReopen(database, context);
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
