package io.sirix.query.budget;

import com.sun.management.ThreadMXBean;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.QNm;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.query.json.AtomicStrJsonDBItem;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBObject;
import io.sirix.query.json.StoredDateTimeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Allocation units, never elapsed time: SH1 UTC fields must bypass substring/calendar parsing. Both
 * exact zeros are measured on {@link ZeroAllocationBudget} (CONV-306); the general parser is the
 * domain witness on the same counter.
 */
final class StoredDateTimeAllocationBudgetTest {
  private static volatile long epochSink;
  private static volatile DateTime dateSink;
  private static final int ITERATIONS = 20_000;

  @TempDir
  Path directory;

  @Test
  void fixedUtcParserAllocatesNothingAndFieldMemoReusesTheCast() throws Exception {
    final String text = "2024-06-29T00:00:00Z";
    final byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
    ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "the fixed-layout primitive date-time parse",
        ITERATIONS, 3, (operations, plantedObjects) -> {
          long parsed = 0;
          for (int iteration = 0; iteration < operations; iteration++) {
            epochSink = StoredDateTimeParser.epochMillis(bytes, 0, bytes.length);
            parsed++;
            if (iteration < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return parsed;
        });

    // The domain witness on the same counter: the general parser allocates at least its result.
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    for (int iteration = 0; iteration < ITERATIONS; iteration++) {
      dateSink = new DateTime(text);
    }
    final long generalStart = bean.getThreadAllocatedBytes(thread);
    for (int iteration = 0; iteration < ITERATIONS; iteration++) {
      dateSink = new DateTime(text);
    }
    final long generalBytes = bean.getThreadAllocatedBytes(thread) - generalStart;
    assertTrue(generalBytes >= ITERATIONS * 32L, "general parser mutation witness must allocate at least its result");

    try (final var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final var collection = store.create("dates", "r", "{\"vf\":\"" + text + "\",\"vt\":\"2025-01-01T00:00:00Z\"}");
      final JsonDBObject object = (JsonDBObject) collection.getDocument("r");
      final QNm field = new QNm("vf");
      final var value = (AtomicStrJsonDBItem) object.get(field);
      final DateTime parsed = value.dateTime();
      assertSame(parsed, value.dateTime());
      assertEquals(epochSink, value.epochMillis());
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "a repeated stored date-time field cast",
          ITERATIONS, 3, (operations, plantedObjects) -> {
            long read = 0;
            for (int iteration = 0; iteration < operations; iteration++) {
              dateSink = ((AtomicStrJsonDBItem) object.get(field)).dateTime();
              read++;
              if (iteration < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return read;
          });
      assertSame(parsed, dateSink, "repeated field casts must reuse the parsed value");
    }
  }
}
