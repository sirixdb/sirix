package io.sirix.access.trx.node.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.spec.Verifies;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * What a move costs that keeps its record readable while pages grow (TXN-912): it changes links
 * only, so on a resource without hashes it must not copy the moved value. Two documents that differ
 * in nothing but the length of the moved strings are compared, so the oracle is the length of the
 * value and no measured constant.
 */
@Verifies("TXN-912")
final class JsonMoveAllocationTest {

  private static final String RESOURCE = "resource";

  private static final int MOVES = 20_000;

  /** Long, and still stored in the page of its record. */
  private static final int LENGTH = 600;

  @TempDir
  private Path directory;

  @AfterEach
  void tearDown() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aMoveDoesNotCopyTheMovedValue(final boolean asFirstChild) {
    final long ofShortValue = bytesPerMove("short", 1, asFirstChild);
    final long ofLongValue = bytesPerMove("long", LENGTH, asFirstChild);
    assertTrue(ofLongValue - ofShortValue < LENGTH / 2, () -> "a move of " + LENGTH + " characters allocates "
        + ofLongValue + " bytes, one of a single character " + ofShortValue);
  }

  private long bytesPerMove(final String name, final int length, final boolean asFirstChild) {
    final Path path = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(HashType.NONE).build());
      try (var session = database.beginResourceSession(RESOURCE); JsonNodeTrx wtx = session.beginNodeTrx()) {
        final long array = wtx.insertArrayAsFirstChild().getNodeKey();
        final long[] strings = new long[2];
        final String value = "v".repeat(length);
        for (int i = 0; i < strings.length; i++) {
          wtx.moveTo(array);
          strings[i] = wtx.insertStringValueAsFirstChild(value).getNodeKey();
        }
        wtx.moveTo(array);
        final long anchor = wtx.insertBooleanValueAsFirstChild(true).getNodeKey();
        wtx.commit();

        final long target = asFirstChild
            ? array
            : anchor;
        move(wtx, target, strings, asFirstChild);
        final ThreadMXBean counter = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        final long before = counter.getCurrentThreadAllocatedBytes();
        move(wtx, target, strings, asFirstChild);
        final long moved = (counter.getCurrentThreadAllocatedBytes() - before) / MOVES;

        // The counter sees a copy of the value: reading it makes one.
        wtx.moveTo(strings[1]);
        final long beforeRead = counter.getCurrentThreadAllocatedBytes();
        assertEquals(value, wtx.getValue());
        assertTrue(counter.getCurrentThreadAllocatedBytes() - beforeRead >= length);
        wtx.rollback();
        return moved;
      }
    }
  }

  /** The two strings take turns, so that every call moves one. */
  private static void move(final JsonNodeTrx wtx, final long target, final long[] strings, final boolean asFirstChild) {
    for (int i = 0; i < MOVES; i++) {
      final long string = strings[i & 1];
      wtx.moveTo(target);
      if (asFirstChild) {
        wtx.moveSubtreeToFirstChild(string);
      } else {
        wtx.moveSubtreeToRightSibling(string);
      }
    }
  }
}
