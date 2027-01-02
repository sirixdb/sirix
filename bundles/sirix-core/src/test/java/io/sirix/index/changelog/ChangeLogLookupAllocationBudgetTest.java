package io.sirix.index.changelog;

import com.sun.management.ThreadMXBean;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * What a lookup of record flags allocates (CONV-306). It runs in the JVM of
 * {@code zeroAllocationBudgetTest}: a test that mocks a leaf makes every method of the leaf class
 * ask the mocking library whether its object is a mock, for the rest of the process, and that
 * allocates.
 */
@Verifies("FMT-238")
final class ChangeLogLookupAllocationBudgetTest {

  /**
   * FMT-238: a lookup allocates the row it returns, and nothing if the record has no flags. The rows
   * of eight columns lie in part 0, those of 64 outside. Both logs are one leaf, because the search
   * in inner nodes uses vectors, whose objects only the JIT compiler removes. The second log has more
   * than 32 slots: for a smaller leaf whose keys differ in more than eight bytes the tree tries to
   * build its routing index at every search.
   */
  @ParameterizedTest
  @CsvSource({"8,300", "64,500"})
  void aLookupAllocatesOnlyTheRowItReturns(final int columns, final int records, @TempDir final Path directory) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    ChangeLogStorageTest.inStorage(directory, columns, (writer, log) -> {
      for (int recordIndex = 0; recordIndex < records; recordIndex++) {
        // Six columns are enough for 4^6 different rows.
        final ChangeLogSlab.Row row = ChangeLogStorageTest.flags(columns, ChangeLogSlab.UNREPRESENTABLE);
        for (int column = 0; column < 6; column++) {
          row.flags[column] |= (byte) ((recordIndex >>> 2 * column & 3) << 2);
        }
        log.provenance(recordIndex * 2L, row);
      }
      log.close();
      final byte[] expected = new byte[columns + 1];
      long found = Long.MAX_VALUE;
      long absent = Long.MAX_VALUE;
      long row = 0;
      try (ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        for (int round = 0; round < 20; round++) {
          final long before = threads.getCurrentThreadAllocatedBytes();
          for (int recordIndex = 0; recordIndex < records; recordIndex++) {
            Objects.requireNonNull(next.provenance(recordIndex * 2L));
          }
          final long between = threads.getCurrentThreadAllocatedBytes();
          for (int recordIndex = 0; recordIndex < records; recordIndex++) {
            assertNull(next.provenance(recordIndex * 2L + 1));
          }
          final long after = threads.getCurrentThreadAllocatedBytes();
          final byte[] copy = expected.clone();
          row = threads.getCurrentThreadAllocatedBytes() - after;
          assertEquals(columns + 1, copy.length);
          found = Math.min(found, between - before);
          absent = Math.min(absent, after - between);
        }
      }
      assertEquals(0, absent);
      assertEquals(records * row, found);
    });
  }
}
