package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.diff.importing.ImportFixture;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-309, clause 5: what an import allocates for each node. It runs in the clean JVM of
 * {@code zeroAllocationBudgetTest}: a test that mocks a class of the engine rewrites it for the
 * rest of its JVM, and each call of it allocates from then on.
 */
@Isolated
final class ImportAllocationBudgetTest {

  private static final int ENTRIES = 200;

  /**
   * Bytes for each node of the two documents, the read values included. Measured: about 600 for both
   * formats, compiled or not; an XML import of the same documents took 6,800 before JAPI-309.
   */
  private static final long BYTES_PER_NODE = 1_024;

  @TempDir
  private Path directory;

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anImportAllocatesABoundedNumberOfBytesForANode(final boolean xml) {
    final long small = allocated(xml, 4 * ENTRIES);
    final long large = allocated(xml, 8 * ENTRIES);
    final long nodes = (xml
        ? 2L
        : 1L) * 2 * 4 * ENTRIES;
    assertTrue((large - small) / nodes <= BYTES_PER_NODE, () -> (large - small) / nodes + " bytes for each node");
  }

  /**
   * The least of three imports of a document over an equal one, from the first read to the last
   * write.
   */
  private long allocated(final boolean xml, final int entries) {
    final List<String> texts = ImportWorkBudgetTest.texts(entries);
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    long least = Long.MAX_VALUE;
    for (int i = 0; i < 3; i++) {
      final long[] start = new long[1];
      final long[] end = new long[1];
      if (xml) {
        ImportFixture.xml(directory, VersioningType.SLIDING_SNAPSHOT, ImportWorkBudgetTest.list(true, texts),
            ImportWorkBudgetTest.list(true, texts), UnaryOperator.identity(),
            reader -> atStart(bean, thread, start, reader), () -> end[0] = bean.getThreadAllocatedBytes(thread));
      } else {
        ImportFixture.json(directory, VersioningType.SLIDING_SNAPSHOT, ImportWorkBudgetTest.list(false, texts),
            ImportWorkBudgetTest.list(false, texts), UnaryOperator.identity(),
            reader -> atStart(bean, thread, start, reader), () -> end[0] = bean.getThreadAllocatedBytes(thread));
      }
      least = Math.min(least, end[0] - start[0]);
    }
    return least;
  }

  private static <T> T atStart(final ThreadMXBean bean, final long thread, final long[] start, final T reader) {
    start[0] = bean.getThreadAllocatedBytes(thread);
    return reader;
  }
}
