/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.page;

import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountOracle;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A known record is a heap record of the path summary, and the storage writer installs that object
 * itself rather than decoding the stored one.
 *
 * <p>
 * Descendant-count maintenance hands the storage writer the path node the summary already holds, so
 * the first modification of a path record in a commit decodes nothing. The engine can only install
 * a record whose owner alone modifies it: a {@link FlyweightNode} is a view bound to the memory of
 * a page shared between transactions, and installing one would publish that memory as the modified
 * page's record. The only source of known records the engine has is the path summary, whose records
 * are {@link PathNode}, a heap class, and this exercises every path node of the fixture through
 * that source. The oracle for the counts is {@link CountOracle}, which walks the summary's links
 * and reads no stored count.
 */
final class KnownRecordInstallationTest {

  @TempDir
  Path temporary;

  private static String document(final CountModel model) {
    return model == CountModel.JSON
        ? "{\"p\":{\"q\":[1,2],\"k\":true},\"t\":{\"u\":[],\"v\":\"w\"}}"
        : "<r><p><q><a/><b/></q><k/></p><t><u/><v/></t></r>";
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(CountModel.class)
  @DisplayName("every known path record is a heap record the writer installs as the page's own")
  void theWriterInstallsTheSummarysOwnHeapRecord(final CountModel model) {
    final Path database = model.create(temporary, CountModel.Settings.COUNTS_ROLLING);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, document(model));
        writer.commit();

        final PathSummaryReader summary = writer.getPathSummary();
        final StorageEngineWriter storage = writer.getStorageEngineWriter();
        final Long2LongOpenHashMap paths = CountOracle.expectedPathCounts(summary);
        assertTrue(paths.size() >= 5, "the fixture must have path nodes on three levels: " + paths);

        for (final long pathNodeKey : paths.keySet()) {
          // As the engine sees it at the boundary: the parameter type is DataRecord.
          final DataRecord known = summary.getPathNodeForPathNodeKey(pathNodeKey);
          assertNotNull(known, "the summary must hold path node " + pathNodeKey);
          assertInstanceOf(PathNode.class, known, "path node " + pathNodeKey + " is no heap path record");
          assertFalse(known instanceof FlyweightNode,
              "path node " + pathNodeKey + " is bound to page memory, so the engine cannot install it");
          final DataRecord installed =
              storage.prepareKnownRecordForModification(pathNodeKey, IndexType.PATH_SUMMARY, 0, known);
          assertSame(known, installed,
              "the modified page holds a decoded copy of path node " + pathNodeKey + " instead of the known record");
          assertSame(installed,
              storage.prepareKnownRecordForModification(pathNodeKey, IndexType.PATH_SUMMARY, 0, known),
              "the page must answer with the record it already holds for path node " + pathNodeKey);
        }

        writer.commit();
        // The summary the transaction holds moves onto the next epoch's storage when that epoch's
        // first path operation asks for it, so the reader is taken again here.
        CountOracle.assertPathSummaryExact(writer.getPathSummary(),
            model + " after installing every known path record");
      }
      try (final PathSummaryReader stored = session.openPathSummary()) {
        CountOracle.assertPathSummaryExact(stored, model + " as stored after installing every known path record");
      }
    }
  }
}
