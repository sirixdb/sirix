/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.index.path.summary;

import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountOracle;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-112 on the path-summary reader: {@code getDescendantCount()} answers the number of path
 * nodes below the current one on a resource that stores counts, and refuses on a resource that does
 * not, as the document readers do.
 *
 * <p>
 * The expected numbers come from {@link CountOracle#expectedPathCounts}, which walks the path
 * summary's child and sibling links and reads no stored count. The documents have paths of three
 * levels, so the summary holds path nodes with a count above zero and path nodes with zero.
 */
final class PathSummaryReaderDescendantCountTest {

  @TempDir
  Path temporary;

  private static String document(final CountModel model) {
    return model == CountModel.JSON
        ? "{\"p\":{\"q\":[1,2],\"k\":true},\"t\":{\"u\":[],\"v\":\"w\"}}"
        : "<r><p><q><a/><b/></q><k/></p><t><u/><v/></t></r>";
  }

  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({"JSON,COUNTS_NONE", "JSON,COUNTS_ROLLING", "XML,COUNTS_NONE", "XML,COUNTS_ROLLING"})
  @DisplayName("JAPI-112: the path-summary reader answers every path node's count on a resource with counts")
  void aResourceWithCountsAnswers(final CountModel model, final CountModel.Settings settings) throws Exception {
    final Path database = model.create(temporary, settings);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, document(model));
        writer.commit();
      }
      try (final PathSummaryReader reader = session.openPathSummary()) {
        final Long2LongOpenHashMap expected = CountOracle.expectedPathCounts(reader);
        long largest = 0;
        for (final long key : expected.keySet()) {
          assertTrue(reader.moveTo(key));
          assertEquals(expected.get(key), reader.getDescendantCount(), "path node " + key);
          assertEquals(key, reader.getNodeKey(), "the cursor stays on the path node it was asked at");
          largest = Math.max(largest, expected.get(key));
        }
        assertTrue(expected.size() >= 5, "the fixture has path nodes on three levels: " + expected);
        assertTrue(largest >= 2, "the fixture has a path node with path nodes below it: " + expected);
      }
    }
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(CountModel.class)
  @DisplayName("JAPI-112: without counts the path-summary reader refuses, names the resource and stays where it was")
  void aResourceWithoutCountsRefuses(final CountModel model) throws Exception {
    final Path database = model.create(temporary, CountModel.Settings.NO_COUNTS);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, document(model));
        writer.commit();
      }
      try (final PathSummaryReader reader = session.openPathSummary()) {
        reader.moveToDocumentRoot();
        assertTrue(reader.moveToFirstChild(), "the summary has a top-level path node");
        final long key = reader.getNodeKey();
        final long children = reader.getChildCount();

        final UnsupportedOperationException refusal =
            assertThrows(UnsupportedOperationException.class, reader::getDescendantCount);

        assertTrue(refusal.getMessage().contains("'" + CountModel.RESOURCE + "'"), refusal.getMessage());
        assertTrue(refusal.getMessage().contains("descendantCounts"), refusal.getMessage());
        assertEquals(key, reader.getNodeKey(), "the cursor stays where it was");
        assertEquals(children, reader.getChildCount(), "the reader is still usable");
      }
    }
  }
}
