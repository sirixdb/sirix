package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.function.IntConsumer;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-911: giving a name up after the path summary instead of before it costs no allocation. The
 * budgets are what the same operations allocated before the order was changed, and are never
 * widened.
 */
@Isolated
@Verifies("TXN-911")
final class NameReleaseAllocationBudgetTest {

  private static final int OPERATIONS = 2_000;
  private static final int WINDOWS = 5;
  private static final String RESOURCE = "names";

  private static final long JSON_RENAME_BYTES = 588;
  private static final long JSON_INSERT_AND_REMOVE_BYTES = 1776;
  private static final long XML_RENAME_BYTES = 612;
  private static final long XML_INSERT_AND_REMOVE_BYTES = 2176;

  @TempDir
  Path directory;

  @AfterEach
  void dropCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void jsonNames() {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(resource());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        final long object = writer.getNodeKey();
        writer.insertObjectRecordAsFirstChild("first", new NumberValue(1));
        final long member = writer.getNodeKey();
        writer.commit();

        requireAtMost("rename of a JSON member", JSON_RENAME_BYTES, i -> {
          writer.moveTo(member);
          writer.setObjectKeyName((i & 1) == 0
              ? "second"
              : "first");
        });
        requireAtMost("insertion and removal of a JSON member", JSON_INSERT_AND_REMOVE_BYTES, i -> {
          writer.moveTo(object);
          writer.insertObjectRecordAsFirstChild("third", new NumberValue(1));
          writer.remove();
        });
        writer.rollback();
      }
    }
  }

  @Test
  void xmlNames() {
    final Path path = directory.resolve("xml");
    final QNm first = new QNm("first");
    final QNm second = new QNm("second");
    final QNm third = new QNm("third");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(resource());
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE);
          XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        final long root = writer.getNodeKey();
        writer.insertElementAsFirstChild(first);
        final long element = writer.getNodeKey();
        writer.commit();

        requireAtMost("rename of an XML element", XML_RENAME_BYTES, i -> {
          writer.moveTo(element);
          writer.setName((i & 1) == 0
              ? second
              : first);
        });
        requireAtMost("insertion and removal of an XML element", XML_INSERT_AND_REMOVE_BYTES, i -> {
          writer.moveTo(root);
          writer.insertElementAsFirstChild(third);
          writer.remove();
        });
        writer.rollback();
      }
    }
  }

  private static ResourceConfiguration resource() {
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .storageType(StorageType.FILE_CHANNEL)
                                .buildPathSummary(true)
                                .build();
  }

  /** The median window, so that a structure that grows once does not count. */
  private static void requireAtMost(final String what, final long budget, final IntConsumer operation) {
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    for (int i = 0; i < OPERATIONS; i++) {
      operation.accept(i);
    }
    final long[] bytes = new long[WINDOWS];
    for (int window = 0; window < WINDOWS; window++) {
      final long before = bean.getThreadAllocatedBytes(thread);
      for (int i = 0; i < OPERATIONS; i++) {
        operation.accept(i);
      }
      bytes[window] = bean.getThreadAllocatedBytes(thread) - before;
    }
    Arrays.sort(bytes);
    final double perOperation = bytes[WINDOWS / 2] / (double) OPERATIONS;
    System.out.println("ALLOCATION " + what + " bytes=" + perOperation + " budget=" + budget);
    assertTrue(perOperation <= budget, what + " allocates " + perOperation + " bytes; the budget is " + budget);
  }
}
