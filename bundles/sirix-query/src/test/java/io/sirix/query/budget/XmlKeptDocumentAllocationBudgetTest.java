package io.sirix.query.budget;

import com.sun.management.ThreadMXBean;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlDBNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/** A named, kept revision needs only its existing lookup key on every cache hit. */
@Isolated
@Verifies(value = "QRY-805", kind = "budget")
final class XmlKeptDocumentAllocationBudgetTest {
  @TempDir
  Path directory;

  private static volatile XmlDBNode selected;

  @Test
  void aNamedKeptRevisionAllocatesOnlyItsLookupKey() {
    try (final var store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      final XmlDBCollection collection = store.create("data", new DocumentParser("<r/>"));
      final String resource = collection.getDatabase().listResources().getFirst().getFileName().toString();
      final XmlDBNode kept = collection.getDocument(resource, 1);
      final ThreadMXBean counter = ZeroAllocationBudget.counter();
      final long thread = Thread.currentThread().threadId();
      for (int i = 0; i < 3; i++) {
        select(collection, resource, 16_384);
      }
      for (final int count : new int[] {8192, 16384}) {
        final long before = counter.getThreadAllocatedBytes(thread);
        select(collection, resource, count);
        final long bytes = counter.getThreadAllocatedBytes(thread) - before;
        // A 24-byte record contains the resource reference and revision int in the pinned layout.
        assertEquals(24L * count, bytes);
        assertSame(kept, selected);
        System.out.printf("KEPT_XML_ALLOCATION operations=%d bytes=%d%n", count, bytes);
      }
    }
  }

  private static void select(final XmlDBCollection collection, final String resource, final int count) {
    for (int i = 0; i < count; i++) {
      selected = collection.getDocument(resource, 1);
    }
  }
}
