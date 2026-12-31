package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.function.IntConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-248 clause 2: a page is named only after its read has failed. A read that succeeds allocates
 * nothing for the name that it never needs.
 */
@Isolated
@Verifies("FMT-248")
final class ReadableRecordAllocationBudgetTest {

  private static final int WINDOWS = 6;
  private static final int VALUES = 1_500;
  private static final int OVERFLOW_LENGTH = 60_000;
  private static final String RESOURCE = "readable";

  /**
   * What the same reads allocated before a failure named its page: 0.24 bytes for a move, no object.
   * Never widened.
   */
  private static final long MOVE_BYTES = 1;
  private static final long OVERFLOW_VALUE_BYTES = 120_296;

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  @BeforeEach
  void store() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("database")));
    database = Databases.openJsonDatabase(directory.resolve("database"));
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
    session = database.beginResourceSession(RESOURCE);
    final StringBuilder json = new StringBuilder("[\"").repeat("v", OVERFLOW_LENGTH).append('"');
    for (int i = 0; i < VALUES; i++) {
      json.append(",\"value ").append(i).append('"');
    }
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()));
    }
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
    Databases.clearGlobalCaches();
  }

  @Test
  void aMoveToAStoredRecord() {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      final long overflow = overflowValue(reader);
      requireAtMost("a move to a stored record", MOVE_BYTES, 20_000, i -> {
        assertTrue(reader.moveTo(overflow + 1 + i % VALUES));
        assertTrue(reader.isStringValue());
      });
    }
  }

  @Test
  void theValueOfAnOverflowPage() {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      final long overflow = overflowValue(reader);
      requireAtMost("the value of an overflow page", OVERFLOW_VALUE_BYTES, 500, i -> {
        assertTrue(reader.moveTo(overflow));
        assertEquals(OVERFLOW_LENGTH, reader.getValue().length());
      });
    }
  }

  private static long overflowValue(final JsonNodeReadOnlyTrx reader) {
    assertTrue(reader.moveToFirstChild());
    assertTrue(reader.moveToFirstChild());
    return reader.getNodeKey();
  }

  /** The best of some windows, so that what is resolved or cached once does not count. */
  private static void requireAtMost(final String what, final long budget, final int operations,
      final IntConsumer operation) {
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    long bytes = Long.MAX_VALUE;
    for (int window = 0; window < WINDOWS; window++) {
      final long before = bean.getThreadAllocatedBytes(thread);
      for (int i = 0; i < operations; i++) {
        operation.accept(i);
      }
      bytes = Math.min(bytes, bean.getThreadAllocatedBytes(thread) - before);
    }
    final double perOperation = bytes / (double) operations;
    System.out.println("ALLOCATION " + what + " bytes=" + perOperation + " budget=" + budget);
    assertTrue(perOperation <= budget, what + " allocates " + perOperation + " bytes; the budget is " + budget);
  }
}
