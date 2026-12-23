package io.sirix.service.json.serialize;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.NodeRevisions;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.node.interfaces.Node;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** VER-206 / REST-222, isolate revision bookkeeping from page acquisition and output growth. */
@Isolated
final class NodeRevisionAllocationBudgetTest {
  @TempDir
  Path directory;

  @Test
  void firstAndRepeatedWritesAndDecimalOutputUseNoScratchObjects() throws Exception {
    final var json = directory.resolve("json");
    final var xml = directory.resolve("xml");
    Databases.createJsonDatabase(new DatabaseConfiguration(json));
    Databases.createXmlDatabase(new DatabaseConfiguration(xml));
    try (var jsonDb = Databases.openJsonDatabase(json); var xmlDb = Databases.openXmlDatabase(xml)) {
      jsonDb.createResource(ResourceConfiguration.newBuilder("res").build());
      xmlDb.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var jsonSession = jsonDb.beginResourceSession("res");
          var xmlSession = xmlDb.beginResourceSession("res");
          var j = jsonSession.beginNodeTrx();
          var x = xmlSession.beginNodeTrx()) {
        j.insertArrayAsFirstChild();
        x.insertElementAsFirstChild(new QNm("root"));
        final Node array = j.getStorageEngineWriter().prepareRecordForModificationDocument(1);
        final Node element = x.getStorageEngineWriter().prepareRecordForModificationDocument(1);
        final var out = new StringBuilder(32);
        final var windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "node revisions", 16_384, 3,
            (operations, plantedObjects) -> {
              long sum = 0;
              for (int i = 0; i < operations; i++) {
                final Node record = (i & 1) == 0
                    ? array
                    : element;
                final int revision = 10 + (i & 31);
                NodeRevisions.stamp(record, revision);
                NodeRevisions.stamp(record, revision);
                out.setLength(0);
                JsonRevisionMetadata.write(out, Integer.MIN_VALUE);
                JsonRevisionMetadata.write(out, -12);
                out.setLength(0);
                JsonRevisionMetadata.write(out, record.getLastModifiedRevisionNumber());
                JsonRevisionMetadata.write(out, record.getPreviousRevisionNumber());
                sum += out.length();
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return sum;
            });
        for (final long result : windows.results()) {
          assertTrue(result > 0);
        }
        assertEquals("4139", out.toString());
        // Alternate both sides of the signed varint boundary. Keep the relocation
        // windows inside the existing page so that page growth is outside this budget.
        final var resized = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "revision width", 4, 3,
            (operations, plantedObjects) -> {
              long sum = 0;
              for (int i = 0; i < operations; i++) {
                final Node record = (i & 1) == 0
                    ? array
                    : element;
                NodeRevisions.stamp(record, (i & 2) == 0
                    ? 64
                    : 63);
                sum += record.getLastModifiedRevisionNumber() + record.getPreviousRevisionNumber();
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return sum;
            });
        int units = 4;
        for (final long result : resized.results()) {
          assertEquals(127L * units, result);
          units = 12 - units;
        }
        j.rollback();
        x.rollback();
      }
    }
  }
}
