package io.sirix.page.pax;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Workload;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/** MEM-202 accounting at installation of an already allocated region. */
@Isolated
final class RegionTableInstallAllocationTest {
  @Test
  void replacingDeferredWireWithANativeSegmentAllocatesNothing() throws Exception {
    final byte kind = RegionTable.KIND_STRING;
    final int kinds = RegionTable.maskOf(kind);
    final BytesOut<MemorySegment> sink = Bytes.elasticHeapByteBuffer();
    try (RegionTable source = RegionTable.newConfinedWriterTable()) {
      source.set(kind, new byte[] {1, 2, 3});
      source.write(sink, false);
    }
    final byte[] wire = sink.bytesForRead().toByteArray();
    final int operations = 256;
    final RegionTable[] tables = new RegionTable[2 * operations];
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment replacement = arena.allocate(3L);
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "replace deferred region", operations, 2,
          new Workload() {
            @Override
            public void prepare(final int count) {
              for (int i = 0; i < count; i++) {
                if (tables[i] != null) {
                  tables[i].close();
                }
                tables[i] = RegionTable.read(Bytes.wrapForRead(wire), kinds, kinds);
              }
            }

            @Override
            public long run(final int count, final int plantedObjects) {
              long installed = 0L;
              for (int i = 0; i < count; i++) {
                tables[i].setSegment(kind, replacement);
                installed += tables[i].size();
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return installed;
            }

            @Override
            public void verify(final int count, final long installed) {
              assertEquals(count, installed);
              for (int i = 0; i < count; i++) {
                assertSame(replacement, tables[i].payload(kind));
                assertEquals(0L, tables[i].nonFrameRetainedBytes());
              }
            }
          });
    } finally {
      for (final RegionTable table : tables) {
        if (table != null) {
          table.close();
        }
      }
    }
  }
}
