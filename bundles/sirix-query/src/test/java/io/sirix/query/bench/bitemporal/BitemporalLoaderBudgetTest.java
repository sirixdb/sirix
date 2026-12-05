package io.sirix.query.bench.bitemporal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.management.HotSpotDiagnosticMXBean;
import com.sun.management.ThreadMXBean;
import io.sirix.query.bench.bitemporal.BitemporalIntervalStore.Intervals;
import io.sirix.query.bench.bitemporal.BitemporalSchema.Tier;
import java.io.IOException;
import java.io.StringReader;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The benchmark loader's budgets. The two that require exactly zero allocated bytes follow
 * CONV-306: they require a JVM without a top-tier compiler, which
 * {@code :sirix-query:bitemporalLoaderAllocationTest} provides.
 */
final class BitemporalLoaderBudgetTest {
  private static final int REPLACEMENT_OPERATIONS = 40_000;
  private static final int WINDOWS_PER_CONTROL = 6;
  private static final int PARSER_PASSES = 5;
  private static final int PARSER_EVENTS = 4_776;
  /** HotSpot's top compilation tier: C2, or the JVMCI compiler in its place. */
  private static final int TOP_COMPILATION_TIER = 4;
  /** A minimal object uses at most 16 bytes with the tested 64-bit HotSpot header layouts. */
  private static final long LARGEST_MINIMAL_OBJECT_BYTES = 16;
  private static volatile Object allocationSink;

  @TempDir
  Path directory;

  @Test
  void allocationBudgetsRunWithoutATopTierCompiler() {
    requireNoTopTierCompiler();
  }

  @Test
  void topTierCompilerDetectionRejectsDefaultAndUntieredJvms() {
    assertTrue(hasTopTierCompiler(true, TOP_COMPILATION_TIER), "HotSpot's default stops at the top tier");
    assertFalse(hasTopTierCompiler(true, TOP_COMPILATION_TIER - 1), "the profiling tier is not the top tier");
    assertFalse(hasTopTierCompiler(true, 1), "the allocation lane stops at the first tier");
    assertTrue(hasTopTierCompiler(false, 1), "without tiered compilation the stop level is ignored");
  }

  @Test
  void parserHasOneRecordWindowAndNoPerEventAllocation() throws Exception {
    requireNoTopTierCompiler();
    final Path path = directory.resolve("events.jsonl");
    BitemporalStorageEpochTest.generateEvents(path);
    final String input = Files.readString(path);
    final ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    bean.setThreadAllocatedMemoryEnabled(true);
    final long thread = Thread.currentThread().threadId();
    // CONV-306 clauses 3–5: one full stream is N, two independent streams are 2N.
    // Run the very same helper before opening any measurement window.
    parseCanonicalInput(input, 2, 0, bean, thread, false);
    for (int pass = 0; pass < PARSER_PASSES; pass++) {
      final long bytesN = parseCanonicalInput(input, 1, 0, bean, thread, true);
      final long bytes2N = parseCanonicalInput(input, 2, 0, bean, thread, true);
      System.out.println(
          "BITEMPORAL_ALLOCATION parser pass=" + pass + " operations=" + PARSER_EVENTS + " bytes=" + bytesN);
      System.out.println(
          "BITEMPORAL_ALLOCATION parser pass=" + pass + " operations=" + 2 * PARSER_EVENTS + " bytes=" + bytes2N);
      assertParserAllocationBudget(bytesN, bytes2N);
    }
    final long singleObjectBytes = parseCanonicalInput(input, 2, 1, bean, thread, true);
    System.out.println("BITEMPORAL_ALLOCATION parser single-object control operations=" + 2 * PARSER_EVENTS + " bytes="
        + singleObjectBytes);
    assertTrue(singleObjectBytes > 0 && singleObjectBytes <= LARGEST_MINIMAL_OBJECT_BYTES,
        "one escaping object must be counted alone in the 2N parser window");
    assertThrows(AssertionError.class, () -> assertParserAllocationBudget(0, singleObjectBytes));

    final long controlBytesN = parseCanonicalInput(input, 1, PARSER_EVENTS, bean, thread, true);
    final long controlBytes2N = parseCanonicalInput(input, 2, 2 * PARSER_EVENTS, bean, thread, true);
    System.out.println("BITEMPORAL_ALLOCATION parser per-event controls N=" + controlBytesN + " 2N=" + controlBytes2N);
    assertTrue(controlBytes2N - controlBytesN >= PARSER_EVENTS,
        "one escaping object per parsed event must produce a positive allocation slope");
    assertNotNull(allocationSink, "the parser allocation control must publish its result");
    assertThrows(AssertionError.class, () -> assertParserAllocationBudget(controlBytesN, controlBytes2N));
  }

  @Test
  void parserAllocationBudgetRequiresZeroInBothWindows() {
    assertParserAllocationBudget(0, 0);
    assertThrows(AssertionError.class, () -> assertParserAllocationBudget(1, 1));
    assertThrows(AssertionError.class, () -> assertParserAllocationBudget(1, 0));
    assertThrows(AssertionError.class, () -> assertParserAllocationBudget(0, 1));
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
    requireNoTopTierCompiler();
    final ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    bean.setThreadAllocatedMemoryEnabled(true);
    final long thread = Thread.currentThread().threadId();
    final Intervals old = new Intervals();
    final Intervals next = new Intervals();
    final BitemporalIntervalStore owner = new BitemporalIntervalStore(1L << 20);
    final BitemporalIntervalStore.Relation relation = owner.relation(1);
    try (owner; BitemporalEventReader event = new BitemporalEventReader(new StringReader(""), Tier.DEVELOPMENT)) {
      event.from = 0;
      event.to = 366;
      event.put = true;
      // The declared warm-up: the measured helper runs, and nothing reads the counter. It creates
      // the first slab and resolves what the helper's bytecodes resolve on first execution.
      long warmupInserted = 0;
      for (int invocation = 0; invocation < REPLACEMENT_OPERATIONS; invocation++) {
        warmupInserted += replaceRepeatedly(relation, old, next, event, 2, 0);
      }
      assertEquals(REPLACEMENT_OPERATIONS, warmupInserted);
      final long[] allocated = new long[2 * WINDOWS_PER_CONTROL];
      final long[] inserted = new long[allocated.length];
      for (int window = 0; window < allocated.length; window++) {
        final int operations = REPLACEMENT_OPERATIONS * (1 + (window & 1));
        final long before = bean.getThreadAllocatedBytes(thread);
        inserted[window] = replaceRepeatedly(relation, old, next, event, operations, window >= WINDOWS_PER_CONTROL
            ? operations
            : 0);
        allocated[window] = bean.getThreadAllocatedBytes(thread) - before;
      }
      final long beforeSingleObject = bean.getThreadAllocatedBytes(thread);
      final long singleObjectInserted = replaceRepeatedly(relation, old, next, event, 2 * REPLACEMENT_OPERATIONS, 1);
      final long singleObjectBytes = bean.getThreadAllocatedBytes(thread) - beforeSingleObject;
      for (int window = 0; window < allocated.length; window++) {
        final int operations = REPLACEMENT_OPERATIONS * (1 + (window & 1));
        System.out.println("BITEMPORAL_ALLOCATION window=" + window + " operations=" + operations + " control="
            + (window >= WINDOWS_PER_CONTROL) + " bytes=" + allocated[window]);
        assertEquals(operations / 2, inserted[window], "each PUT must publish one interval");
      }
      System.out.println("BITEMPORAL_ALLOCATION single-object control operations=" + 2 * REPLACEMENT_OPERATIONS
          + " bytes=" + singleObjectBytes);
      assertMeasuredWindowsAllocateNothing(allocated);
      assertEquals(REPLACEMENT_OPERATIONS, singleObjectInserted, "the single-object control must do the measured work");
      assertTrue(singleObjectBytes > 0, "one escaping object in a whole window must be counted");
      assertTrue(singleObjectBytes <= LARGEST_MINIMAL_OBJECT_BYTES,
          "one escaping object must be all its window allocates, but it read " + singleObjectBytes + " bytes");
      assertThrows(AssertionError.class, () -> assertReplacementAllocationBudget(0, singleObjectBytes));
      final long controlBytesN = allocated[allocated.length - 2];
      final long controlBytes2N = allocated[allocated.length - 1];
      assertTrue(controlBytes2N - controlBytesN >= REPLACEMENT_OPERATIONS,
          "one escaping allocation per operation must produce a positive allocation slope");
      assertNotNull(allocationSink, "the allocation control must publish its result");
      assertThrows(AssertionError.class, () -> assertReplacementAllocationBudget(controlBytesN, controlBytes2N));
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

  @Test
  void replacementAllocationBudgetRequiresZeroInBothWindows() {
    assertReplacementAllocationBudget(0, 0);
    assertThrows(AssertionError.class, () -> assertReplacementAllocationBudget(1_072, 1_072));
    assertThrows(AssertionError.class, () -> assertReplacementAllocationBudget(1, 0));
    assertThrows(AssertionError.class, () -> assertReplacementAllocationBudget(0, 1));
  }

  @Test
  void everyMeasuredWindowIsAssertedAndNoControlWindowIs() {
    final long[] controlsOnly = new long[2 * WINDOWS_PER_CONTROL];
    Arrays.fill(controlsOnly, WINDOWS_PER_CONTROL, controlsOnly.length, 1);
    assertMeasuredWindowsAllocateNothing(controlsOnly);
    for (int window = 0; window < WINDOWS_PER_CONTROL; window++) {
      final long[] allocated = new long[2 * WINDOWS_PER_CONTROL];
      allocated[window] = 1;
      assertThrows(AssertionError.class, () -> assertMeasuredWindowsAllocateNothing(allocated),
          "window " + window + " is measured, so it must be asserted");
    }
  }

  /**
   * Prepare the input readers outside the window, run the parser helper, then check each complete
   * stream. The warm-up runs that helper with neither counter read.
   */
  private static long parseCanonicalInput(final String input, final int streams, final int escapingObjects,
      final ThreadMXBean bean, final long thread, final boolean measured) throws IOException {
    // Each stream must be a complete, valid SH1 stream; concatenating two would violate ordering
    // and whole-stream cardinality. Prepare both readers outside the allocation window.
    try (BitemporalEventReader first = new BitemporalEventReader(new StringReader(input), Tier.DEVELOPMENT);
        BitemporalEventReader second = new BitemporalEventReader(new StringReader(input), Tier.DEVELOPMENT)) {
      final BitemporalEventReader[] readers = streams == 1
          ? new BitemporalEventReader[] {first}
          : new BitemporalEventReader[] {first, second};
      final int[] firstPayload = first.payload;
      final int[] secondPayload = second.payload;
      final long before = measured
          ? bean.getThreadAllocatedBytes(thread)
          : 0;
      final int parsed = parseReaders(readers, escapingObjects);
      final long bytes = measured
          ? bean.getThreadAllocatedBytes(thread) - before
          : 0;

      assertEquals(streams * PARSER_EVENTS, parsed);
      assertParsedStream(first, firstPayload);
      if (streams == 2) {
        assertParsedStream(second, secondPayload);
      }
      return bytes;
    }
  }

  private static void assertParsedStream(final BitemporalEventReader reader, final int[] payload) {
    assertSame(payload, reader.payload);
    assertSame(BitemporalSchema.SUPPLIERS, reader.table);
    assertEquals(PARSER_EVENTS, reader.count());
    reader.requireEnd();
  }

  /**
   * Parse all prepared streams; each of the first escapingObjects events also publishes an object.
   */
  private static int parseReaders(final BitemporalEventReader[] readers, final int escapingObjects) throws IOException {
    int parsed = 0;
    for (final BitemporalEventReader reader : readers) {
      while (reader.advance()) {
        if (parsed < escapingObjects) {
          allocationSink = new Object();
        }
        parsed++;
      }
    }
    return parsed;
  }

  private static void assertParserAllocationBudget(final long bytesN, final long bytes2N) {
    assertEquals(0, bytesN, "canonical parsing must allocate nothing at N events");
    assertEquals(0, bytes2N, "canonical parsing must allocate nothing at 2N events");
  }

  /** The windows before the controls alternate N and 2N operations; CONV-306 asserts each of them. */
  private static void assertMeasuredWindowsAllocateNothing(final long[] allocated) {
    for (int window = 0; window < WINDOWS_PER_CONTROL; window += 2) {
      assertReplacementAllocationBudget(allocated[window], allocated[window + 1]);
    }
  }

  private static void assertReplacementAllocationBudget(final long bytesN, final long bytes2N) {
    assertEquals(0, bytesN, "interval replacement/read/write must allocate nothing at N operations");
    assertEquals(0, bytes2N, "interval replacement/read/write must allocate nothing at 2N operations");
  }

  /**
   * CONV-306 clause 1. With a top tier the measuring thread itself allocates: before HotSpot queues a
   * C2 or JVMCI compilation it resolves, on the requesting thread, every string constant of the class
   * that declares the method, and that request can fall into any window.
   */
  private static void requireNoTopTierCompiler() {
    final HotSpotDiagnosticMXBean vm = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
    final String tiered = vm.getVMOption("TieredCompilation").getValue();
    final String stopAtLevel = vm.getVMOption("TieredStopAtLevel").getValue();
    assertFalse(hasTopTierCompiler(Boolean.parseBoolean(tiered), Integer.parseInt(stopAtLevel)),
        "an exact-zero allocation budget must run without a top-tier compiler (CONV-306): run"
            + " :sirix-query:bitemporalLoaderAllocationTest, or pass -XX:TieredStopAtLevel=1; this JVM has"
            + " TieredCompilation=" + tiered + " and TieredStopAtLevel=" + stopAtLevel);
  }

  private static boolean hasTopTierCompiler(final boolean tieredCompilation, final int stopAtLevel) {
    return !tieredCompilation || stopAtLevel >= TOP_COMPILATION_TIER;
  }

  /**
   * Runs the measured cycle {@code operations} times; each of the first {@code escapingObjects}
   * operations also publishes one new object, which is how the controls plant an allocation.
   */
  private static long replaceRepeatedly(final BitemporalIntervalStore.Relation relation, final Intervals old,
      final Intervals next, final BitemporalEventReader event, final int operations, final int escapingObjects) {
    long inserted = 0;
    for (int operation = 0; operation < operations; operation++) {
      event.put = (operation & 1) == 0;
      relation.read(1, old);
      old.replace(event, next);
      relation.write(1, next);
      inserted += next.size;
      if (operation < escapingObjects) {
        allocationSink = new Object();
      }
    }
    return inserted;
  }
}
