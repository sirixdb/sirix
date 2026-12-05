package io.sirix.query.bench.bitemporal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.query.bench.bitemporal.BitemporalIntervalStore.Intervals;
import io.sirix.query.bench.bitemporal.BitemporalSchema.Tier;
import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The benchmark loader's budgets. The two that require exactly zero allocated bytes are measured on
 * {@link ZeroAllocationBudget} (CONV-306), which {@code :sirix-query:bitemporalLoaderAllocationTest}
 * provides a JVM without a top-tier compiler for.
 */
final class BitemporalLoaderBudgetTest {
  private static final int REPLACEMENT_OPERATIONS = 40_000;
  private static final int PAIRS = 3;
  private static final int PARSER_EVENTS = 4_776;

  @TempDir
  Path directory;

  @Test
  void parserHasOneRecordWindowAndNoPerEventAllocation() throws Exception {
    final Path path = directory.resolve("events.jsonl");
    BitemporalStorageEpochTest.generateEvents(path);
    final String input = Files.readString(path);
    final ParserWorkload workload = new ParserWorkload(input);
    try {
      final Windows windows =
          ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "canonical event parsing", PARSER_EVENTS,
              PAIRS, workload);
      for (int window = 0; window < windows.results().length; window++) {
        assertEquals(PARSER_EVENTS * (1L + (window & 1)), windows.results()[window]);
      }
    } finally {
      workload.closeReaders();
    }
  }

  @Test
  void rejectsMissingDuplicateOutOfOrderAndTruncatedInput() throws Exception {
    final String first = "{\"epoch\":0,\"table\":\"contracts\",\"op\":\"delete\",\"id\":1,\"a\":0,\"b\":366}";
    for (final String input : new String[] {first.replace(",\"a\":0", ""), first.replace("\"a\":0", "\"a\":0,\"a\":0"),
        first.replace("366", "367"), first.replace("\"id\":1", "\"id\":2001"), first.replace("\"id\":1", "\"id\":01"),
        first.substring(0, first.length() - 1), first.replace("contracts", "unknown")}) {
      try (BitemporalEventReader reader = new BitemporalEventReader(new StringReader(input), Tier.DEVELOPMENT)) {
        assertThrows(IllegalArgumentException.class, reader::advance);
      }
    }
    try (BitemporalEventReader reader =
        new BitemporalEventReader(new StringReader(first + '\n' + first), Tier.DEVELOPMENT)) {
      assertTrue(reader.advance());
      assertThrows(IllegalArgumentException.class, reader::advance);
    }
    try (BitemporalEventReader reader = new BitemporalEventReader(new StringReader(first), Tier.DEVELOPMENT)) {
      assertTrue(reader.advance());
      assertThrows(IllegalArgumentException.class, reader::advance, "EOF must check whole-stream cardinality");
    }
  }

  @Test
  void intervalReplacementMatchesIndependentDayModelAcrossSlabs() throws Exception {
    final int identities = BitemporalIntervalStore.SLAB_SIZE + 3;
    final int[][] days = new int[identities + 1][BitemporalSchema.HORIZON_DAYS];
    final Random random = new Random(42);
    final Intervals old = new Intervals();
    final Intervals next = new Intervals();
    try (BitemporalIntervalStore owner = new BitemporalIntervalStore(16L << 20);
        BitemporalEventReader event = new BitemporalEventReader(new StringReader(""), Tier.DEVELOPMENT)) {
      final BitemporalIntervalStore.Relation relation = owner.relation(identities);
      for (int operation = 0; operation < 30_000; operation++) {
        event.id = 1 + random.nextInt(identities);
        event.from = random.nextInt(BitemporalSchema.HORIZON_DAYS);
        event.to = event.from + 1 + random.nextInt(BitemporalSchema.HORIZON_DAYS - event.from);
        event.put = random.nextBoolean();
        event.payload[0] = 1 + random.nextInt(3);
        Arrays.fill(days[event.id], event.from, event.to, event.put
            ? event.payload[0]
            : 0);
        relation.read(event.id, old);
        old.replace(event, next);
        for (int row = 0; row < next.size; row++) {
          next.keys[row] = ((long) event.id << 32) | next.get(row, 0);
        }
        relation.write(event.id, next);
        relation.read(event.id, old);
        assertEquals(next.size, old.size);
        int row = 0;
        for (int day = 0; day < BitemporalSchema.HORIZON_DAYS; day++) {
          while (row < old.size && old.get(row, 1) <= day) {
            row++;
          }
          final int actual = row < old.size && old.get(row, 0) <= day
              ? old.get(row, 2)
              : 0;
          assertEquals(days[event.id][day], actual);
          if (actual != 0) {
            assertEquals(((long) event.id << 32) | old.get(row, 0), old.keys[row]);
          }
        }
        for (int i = 1; i < old.size; i++) {
          assertTrue(old.get(i - 1, 1) <= old.get(i, 0));
          assertFalse(old.get(i - 1, 1) == old.get(i, 0) && old.get(i - 1, 2) == old.get(i, 2));
        }
      }
      assertTrue(owner.reservedBytes() < 4L << 20, "native state stays proportional to live intervals");
    }
  }

  @Test
  void scratchAndNativeSlotsAreReusedAndFailureClosesOwner() throws Exception {
    final Intervals old = new Intervals();
    final Intervals next = new Intervals();
    final BitemporalIntervalStore owner = new BitemporalIntervalStore(1L << 20);
    final BitemporalIntervalStore.Relation relation = owner.relation(1);
    try (owner; BitemporalEventReader event = new BitemporalEventReader(new StringReader(""), Tier.DEVELOPMENT)) {
      event.from = 0;
      event.to = 366;
      event.put = true;
      final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
          "the interval replacement, read and write cycle", REPLACEMENT_OPERATIONS, PAIRS,
          (operations, plantedObjects) -> replaceRepeatedly(relation, old, next, event, operations, plantedObjects));
      for (int window = 0; window < windows.results().length; window++) {
        assertEquals(REPLACEMENT_OPERATIONS * (1L + (window & 1)) / 2, windows.results()[window],
            "each PUT must publish one interval");
      }
      assertEquals((long) BitemporalIntervalStore.SLAB_SIZE * (40 + 4), owner.reservedBytes());
    }
    assertThrows(IllegalStateException.class, () -> relation.read(1, old));
    final BitemporalIntervalStore exhausted = new BitemporalIntervalStore(200_000);
    final BitemporalIntervalStore.Relation retained = exhausted.relation(1);
    assertThrows(IllegalStateException.class, () -> {
      try (exhausted) {
        exhausted.relation(100_000);
      }
    });
    assertThrows(IllegalStateException.class, () -> retained.read(1, old));
  }

  /**
   * Runs the measured cycle {@code operations} times; each of the first {@code plantedObjects}
   * operations also publishes one new object, which is how the controls plant an allocation.
   */
  private static long replaceRepeatedly(final BitemporalIntervalStore.Relation relation, final Intervals old,
      final Intervals next, final BitemporalEventReader event, final int operations, final int plantedObjects) {
    long inserted = 0;
    for (int operation = 0; operation < operations; operation++) {
      event.put = (operation & 1) == 0;
      relation.read(1, old);
      old.replace(event, next);
      relation.write(1, next);
      inserted += next.size;
      if (operation < plantedObjects) {
        ZeroAllocationBudget.plant();
      }
    }
    return inserted;
  }

  /**
   * Canonical parsing. Each window consumes whole SH1 streams: one at N events, two independent ones
   * at 2N, because concatenating two inputs would violate the ordering and whole-stream cardinality
   * contract. The readers are built and checked outside the measured window.
   */
  private static final class ParserWorkload implements ZeroAllocationBudget.Workload {
    private final String input;
    private BitemporalEventReader[] readers = new BitemporalEventReader[0];
    private int[][] payloads = new int[0][];

    private ParserWorkload(final String input) {
      this.input = input;
    }

    @Override
    public void prepare(final int operations) throws IOException {
      closeReaders();
      final int streams = operations / PARSER_EVENTS;
      assertEquals(operations, streams * PARSER_EVENTS, "a window must consume whole streams");
      readers = new BitemporalEventReader[streams];
      payloads = new int[streams][];
      for (int stream = 0; stream < streams; stream++) {
        readers[stream] = new BitemporalEventReader(new StringReader(input), Tier.DEVELOPMENT);
        payloads[stream] = readers[stream].payload;
      }
    }

    @Override
    public long run(final int operations, final int plantedObjects) throws IOException {
      long parsed = 0;
      for (final BitemporalEventReader reader : readers) {
        while (reader.advance()) {
          if (parsed < plantedObjects) {
            ZeroAllocationBudget.plant();
          }
          parsed++;
        }
      }
      return parsed;
    }

    @Override
    public void verify(final int operations, final long result) {
      assertEquals(operations, result, "every event of every stream must be parsed");
      for (int stream = 0; stream < readers.length; stream++) {
        assertSame(payloads[stream], readers[stream].payload, "the payload buffer must be reused");
        assertSame(BitemporalSchema.SUPPLIERS, readers[stream].table);
        assertEquals(PARSER_EVENTS, readers[stream].count());
        readers[stream].requireEnd();
      }
    }

    private void closeReaders() throws IOException {
      for (final BitemporalEventReader reader : readers) {
        reader.close();
      }
      readers = new BitemporalEventReader[0];
    }
  }
}
