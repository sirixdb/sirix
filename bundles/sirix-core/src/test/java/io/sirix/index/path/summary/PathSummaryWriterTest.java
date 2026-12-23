/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.index.path.summary;

import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountOracle;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * TXN-901 for the path summary as its writer changes it: every path node holds the number of path
 * nodes below it when the operation that created, renamed, moved or removed paths returns.
 *
 * <p>
 * The document has no arrays, so its paths are its member names and the numbers can be counted by
 * hand: {@code {"p":{"q":{"a":1,"b":2},"k":true},"t":{"u":{},"v":"w"}}} has the eight paths
 * {@code p}, {@code p/q}, {@code p/q/a}, {@code p/q/b}, {@code p/k}, {@code t}, {@code t/u} and
 * {@code t/v}, so {@code p} holds 4, {@code p/q} 2 and {@code t} 2. Each step below states the
 * paths it adds and takes away. A rename and a move do both at once: the old paths go and the new
 * ones come in one operation. After every step the whole summary is also checked against
 * {@link CountOracle#assertPathSummaryExact}, which walks the summary's own links and reads no
 * stored count.
 */
final class PathSummaryWriterTest {

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "{0}")
  @EnumSource(value = CountModel.Settings.class, names = {"COUNTS_NONE", "COUNTS_ROLLING"})
  @DisplayName("TXN-901: a new, renamed, moved or removed path changes the counts of the path nodes above it")
  void pathCountsFollowEveryChangeOfThePaths(final CountModel.Settings settings) throws Exception {
    final String context = settings.toString();
    final Path database = CountModel.JSON.create(temporary, settings);
    try (final Database<?> db = CountModel.JSON.open(database);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db);
        final JsonNodeTrx writer = (JsonNodeTrx) session.beginNodeTrx()) {
      CountModel.JSON.importAsFirstChild(writer,
          "{\"p\":{\"q\":{\"a\":1,\"b\":2},\"k\":true},\"t\":{\"u\":{},\"v\":\"w\"}}");
      assertPathCounts(writer, context + " after the import", "p=4", "p/q=2", "p/q/a=0", "p/k=0", "t=2", "t/u=0");
      writer.commit();

      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      final long p = writer.getNodeKey();
      assertTrue(writer.moveToFirstChild());
      final long q = writer.getNodeKey();
      assertTrue(writer.moveToRightSibling());
      final long k = writer.getNodeKey();
      assertTrue(writer.moveTo(p));
      assertTrue(writer.moveToRightSibling());
      final long t = writer.getNodeKey();
      assertTrue(writer.moveToFirstChild());
      final long u = writer.getNodeKey();
      assertTrue(writer.moveToRightSibling());
      final long v = writer.getNodeKey();

      // A new member below u: the path t/u/n is new.
      assertTrue(writer.moveTo(u));
      writer.insertObjectRecordAsFirstChild("n", new NumberValue(1));
      assertPathCounts(writer, context + " after the insert", "p=4", "t=3", "t/u=1", "t/u/n=0");

      // k is renamed: p/k goes and p/z comes, so p holds what it held.
      assertTrue(writer.moveTo(k));
      writer.setObjectKeyName("z");
      assertPathCounts(writer, context + " after the rename of a leaf", "p=4", "p/z=0", "p/q=2", "t=3");

      // q is renamed with the two paths below it: three paths go and three come.
      assertTrue(writer.moveTo(q));
      writer.setObjectKeyName("r");
      assertPathCounts(writer, context + " after the rename of a subtree", "p=4", "p/r=2", "p/r/a=0", "p/r/b=0", "t=3");

      // r moves below t with its two paths: p loses three paths and t gains three.
      assertTrue(writer.moveTo(t));
      writer.moveSubtreeToFirstChild(q);
      assertPathCounts(writer, context + " after the move", "p=1", "p/z=0", "t=6", "t/r=2", "t/r/a=0", "t/u=1");

      // v is removed: the path t/v goes.
      assertTrue(writer.moveTo(v));
      writer.remove();
      assertPathCounts(writer, context + " after the removal", "p=1", "t=5", "t/r=2", "t/u=1");
      writer.commit();
    }
    CountModel.JSON.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  /**
   * Checks the uncommitted summary against the oracle and the named paths against the numbers given
   * as {@code path=count}.
   */
  private static void assertPathCounts(final JsonNodeTrx writer, final String context, final String... expected) {
    final PathSummaryReader reader = writer.getPathSummary();
    CountOracle.assertPathSummaryExact(reader, context);
    for (final String entry : expected) {
      final int split = entry.indexOf('=');
      final String path = entry.substring(0, split);
      reader.moveToDocumentRoot();
      for (final String step : path.split("/")) {
        moveToChildNamed(reader, step, context + ": path " + path);
      }
      assertEquals(Long.parseLong(entry.substring(split + 1)), reader.getDescendantCount(),
          context + ": paths below " + path);
    }
    reader.moveToDocumentRoot();
  }

  private static void moveToChildNamed(final PathSummaryReader reader, final String name, final String context) {
    if (reader.moveToFirstChild()) {
      do {
        if (name.equals(reader.getName().getLocalName())) {
          return;
        }
      } while (reader.moveToRightSibling());
    }
    fail(context + ": no path node named " + name);
  }
}
