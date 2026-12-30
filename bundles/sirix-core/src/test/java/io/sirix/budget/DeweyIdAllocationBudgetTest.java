package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractDeweyIDManager;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.node.SirixDeweyID;
import io.sirix.page.PageLayout;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Counts the ordinary label creation and encoding that the node factory needs on every insert. */
@Isolated
@Verifies(value = "JAPI-305", kind = "budget")
final class DeweyIdAllocationBudgetTest {
  @TempDir
  Path directory;

  private static volatile byte[] encoded;

  @Test
  void insertingAnIdAllocatesOnlyTheIdAndItsTwoArrays() {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").useDeweyIDs(true).build());
      try (final var session = database.beginResourceSession("r"); final JsonNodeTrx writer = session.beginNodeTrx()) {
        try {
          final var manager = new AbstractDeweyIDManager<JsonNodeTrx>(writer, PageLayout.MAX_JSON_DEWEY_ID_BYTES) {};
          checkLabel(writer, manager);
          for (int level = 0; level < 220; level++) {
            writer.insertArrayAsFirstChild();
          }
          checkLabel(writer, manager);
        } finally {
          writer.rollback();
        }
      }
    }
  }

  private static void checkLabel(final JsonNodeTrx writer, final AbstractDeweyIDManager<JsonNodeTrx> manager) {
    final SirixDeweyID parent = writer.getDeweyID();
    final SirixDeweyID child = parent.getNewChildID();
    final int bytes = child.toBytes().length;
    final int divisions = child.getNumberOfDivisions();
    // The pinned JVM layout: 24-byte ID, 16-byte array headers, eight-byte alignment.
    final long expected = 24L + aligned(16 + Integer.BYTES * divisions) + aligned(16 + bytes);
    final Supplier<byte[]> baseline = () -> writer.getDeweyID().getNewChildID().toBytes();
    final Supplier<byte[]> current = () -> manager.newFirstChildID().toBytes();
    assertEquals(child, manager.newFirstChildID());
    final ThreadMXBean counter = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assertTrue(counter.isThreadAllocatedMemoryEnabled());
    final long thread = Thread.currentThread().threadId();
    for (int i = 0; i < 3; i++) {
      run(baseline, 16_384);
      run(current, 16_384);
    }
    for (final int count : new int[] {8192, 16384}) {
      final long before = counter.getThreadAllocatedBytes(thread);
      run(baseline, count);
      final long mainBytes = counter.getThreadAllocatedBytes(thread) - before;
      final long after = counter.getThreadAllocatedBytes(thread);
      run(current, count);
      final long currentBytes = counter.getThreadAllocatedBytes(thread) - after;
      assertEquals(expected * count, mainBytes);
      assertEquals(expected * count, currentBytes);
      assertEquals(bytes, encoded.length);
      System.out.printf("DEWEY_ID_ALLOCATION divisions=%d operations=%d baseline=%d current=%d%n", divisions, count,
          mainBytes, currentBytes);
    }
  }

  private static int aligned(final int bytes) {
    return (bytes + 7) & ~7;
  }

  private static void run(final Supplier<byte[]> work, final int count) {
    for (int i = 0; i < count; i++) {
      encoded = work.get();
    }
  }
}
