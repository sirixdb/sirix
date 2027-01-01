/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.JsonTestHelper;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.hot.BulkSpliceTestBridge;
import io.sirix.index.hot.HOTBulkBuilder;
import io.sirix.index.hot.PathKeySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongUnaryOperator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PHASE-2 PERF GATE (campaign #76): per-entry {@code writeSlotValue} vs the bulk build-and-splice
 * path for the two projection write shapes the campaign targets.
 *
 * <ul>
 * <li><b>label</b> — order-directory shape: strictly ascending {@code 2^50 + k}, ~30 B payloads
 * (one slot per record);</li>
 * <li><b>segslot</b> — column-segment shape: {@code (rowGroupId << 16) | slotKind} with ~200 slots
 * per row group, ascending overall.</li>
 * </ul>
 *
 * <p>
 * Both arms run the PRODUCTION paths inside a real transaction: per-entry =
 * {@link ProjectionIndexHOTStorage#writeSlotValue} (descent + dispatch + put + split cascade); bulk
 * = key serialization + entry-list assembly + {@code spliceBulkBuiltRoot} (via
 * {@link BulkSpliceTestBridge}), i.e. everything a slot loader would do after accumulation.
 *
 * <p>
 * Protocol: per shape and scale, a JIT warmup round of both arms (100 k), then interleaved measured
 * repetitions (per-entry, bulk, per-entry, bulk at 1 M; one repetition each at 10 M, per-entry
 * FIRST so any thermal drift penalizes the bulk arm — conservative for the claim under test).
 * Reported number = best repetition. Correctness witnesses run OUTSIDE the timed regions: sampled
 * read-back equality across arms and a zero-malformed-subtree check on the bulk tree.
 *
 * <p>
 * Each shape keeps every storage it builds live inside ONE open transaction, so its frames stay
 * committed in the arena until that transaction closes — an uncommitted transaction has nothing to
 * release. A shape is therefore attempted only when the arena is provably large enough to hold its
 * whole live set (see {@link #arenaFits}); a shape that does not fit is reported as skipped rather
 * than exhausting the arena. The 10 M scales need several GiB and run only on a development-sized
 * arena; the 1 M scales fit the constrained arena a container or CI runner clamps to. Where not
 * even they fit, both shapes run with {@link #SMALL_ENTRIES}: enough for the witnesses, too few to
 * compare times. At least one shape must execute, otherwise the gate would pass vacuously and the
 * test fails instead.
 */
final class ProjectionBulkVsPerEntryBench {

  private static final String RESOURCE_NAME = "bulk-vs-perentry";
  private static final Path DATABASE_PATH = JsonTestHelper.PATHS.PATH1.getFile();

  private static final long LABEL_BASE = 1L << 50;
  private static final int SLOTS_PER_ROW_GROUP = 200;
  private static final int PAYLOAD_BYTES = 30;
  private static final int WARMUP_ENTRIES = 100_000;
  private static final int READBACK_SAMPLES = 1_000;
  /** Fits an arena of 512 MiB, which the heap of the build leaves on a machine with 16 GB. */
  private static final int SMALL_ENTRIES = 300_000;

  /**
   * Arena bytes one live entry costs, keys and trie overhead included. Calibrated against a run that
   * exhausted a 1.734 GB arena: a 10 M-entry shape had committed 1.53 GiB across 23 380 slots of 64
   * KiB before it failed, and the 1 M shapes (4.2 M live entries) completed inside the same budget —
   * bracketing the true cost around 150 B/entry.
   */
  private static final long ARENA_BYTES_PER_ENTRY = 150L;

  /**
   * Multiplier over {@link #ARENA_BYTES_PER_ENTRY} demanded before a shape is attempted, so a shape
   * that would only just fit — leaving the other size classes nothing — is skipped instead.
   */
  private static final long ARENA_SAFETY_NUMERATOR = 3L;

  private static final long ARENA_SAFETY_DENOMINATOR = 2L;

  /**
   * An entry, its key and its value, with what the collector needs besides; 1 M entries run in 512
   * MB.
   */
  private static final long HEAP_BYTES_PER_ENTRY = 400L;

  private static final LongUnaryOperator LABEL_KEYS = k -> LABEL_BASE + k;
  private static final LongUnaryOperator SEGSLOT_KEYS =
      k -> ((k / SLOTS_PER_ROW_GROUP) << 16) | (k % SLOTS_PER_ROW_GROUP);

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
    Databases.createJsonDatabase(new DatabaseConfiguration(DATABASE_PATH));
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(DATABASE_PATH)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE_NAME).build());
    }
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.deleteEverything();
    Databases.getGlobalBufferManager().clearAllCaches();
  }

  @Test
  void perfGate() {
    final long budget = FrameSlotAllocator.getInstance().budgetBytes();
    System.out.printf("arena budget: %d bytes (%.2f GiB)%n", budget, budget / (double) (1L << 30));
    System.out.println("shape    scale     arm        best-ns/entry   total-ms   ratio(perEntry/bulk)");
    int executed = 0;
    executed += runShape("label", LABEL_KEYS, 1_000_000, 2);
    executed += runShape("label", LABEL_KEYS, 10_000_000, 1);
    executed += runShape("segslot", SEGSLOT_KEYS, 1_000_000, 2);
    executed += runShape("segslot", SEGSLOT_KEYS, 10_000_000, 1);
    if (executed == 0) {
      executed += runShape("label", LABEL_KEYS, SMALL_ENTRIES, 2);
      executed += runShape("segslot", SEGSLOT_KEYS, SMALL_ENTRIES, 2);
    }
    assertTrue(executed > 0,
        "every shape was skipped for arena size — the gate asserted nothing; arena budget is " + budget + " bytes");
  }

  /**
   * Whether the arena can hold everything a shape keeps live at once: the two warmup storages plus
   * both arms of every repetition. They all belong to a single open transaction, so none of their
   * frames can be reclaimed while the shape runs.
   *
   * @param entries entries per arm
   * @param reps measured repetitions, each building both arms
   * @return {@code true} when the shape may be attempted
   */
  private static boolean arenaFits(final int entries, final int reps) {
    final long budget = FrameSlotAllocator.getInstance().budgetBytes();
    if (budget <= 0L) {
      // The frame allocator reports no budget, so there is nothing to measure against. Attempt
      // every shape, exactly as this bench did before the guard existed.
      return true;
    }
    final long liveEntries = (long) reps * 2L * entries + 2L * WARMUP_ENTRIES;
    final long required = liveEntries * ARENA_BYTES_PER_ENTRY * ARENA_SAFETY_NUMERATOR / ARENA_SAFETY_DENOMINATOR;
    return budget >= required;
  }

  /**
   * Whether the heap holds the keys and values that the bulk arm collects before it builds the tree.
   */
  private static boolean heapFits(final int entries) {
    return Runtime.getRuntime().maxMemory() >= entries * HEAP_BYTES_PER_ENTRY;
  }

  /**
   * Runs one shape at one scale, unless the arena or the heap is too small to hold it.
   *
   * @return {@code 1} when the shape ran, {@code 0} when it was skipped
   */
  private int runShape(final String shape, final LongUnaryOperator keyOf, final int entries, final int reps) {
    if (!heapFits(entries) || !arenaFits(entries, reps)) {
      System.out.printf("%-8s %-9d %-10s %13s %10s   arena or heap too small for %d live entries%n", shape, entries,
          "SKIPPED", "-", "-", (long) reps * 2L * entries + 2L * WARMUP_ENTRIES);
      return 0;
    }
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(DATABASE_PATH);
        JsonResourceSession session = db.beginResourceSession(RESOURCE_NAME);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      final StorageEngineWriter sew = wtx.getStorageEngineWriter();
      int nextIndexNumber = 0;

      // JIT warmup — both arms, small scale, throwaway index numbers.
      runPerEntry(sew, nextIndexNumber++, keyOf, WARMUP_ENTRIES);
      runBulk(sew, nextIndexNumber++, keyOf, WARMUP_ENTRIES);

      long bestPerEntryNanos = Long.MAX_VALUE;
      long bestBulkNanos = Long.MAX_VALUE;
      ProjectionIndexHOTStorage lastPerEntry = null;
      ProjectionIndexHOTStorage lastBulk = null;
      for (int rep = 0; rep < reps; rep++) {
        final TimedStorage perEntry = timePerEntry(sew, nextIndexNumber++, keyOf, entries);
        final TimedStorage bulk = timeBulk(sew, nextIndexNumber++, keyOf, entries);
        bestPerEntryNanos = Math.min(bestPerEntryNanos, perEntry.nanos);
        bestBulkNanos = Math.min(bestBulkNanos, bulk.nanos);
        lastPerEntry = perEntry.storage;
        lastBulk = bulk.storage;
      }

      // Witnesses (untimed): sampled read-back equality across arms; bulk tree detector-clean.
      verifySampledEquality(lastPerEntry, lastBulk, keyOf, entries);
      assertEquals(0, BulkSpliceTestBridge.malformedSubtreeCount(lastBulk),
          shape + "/" + entries + ": bulk tree must be detector-clean");

      final double ratio = (double) bestPerEntryNanos / (double) bestBulkNanos;
      report(shape, entries, "perEntry", bestPerEntryNanos, Double.NaN);
      report(shape, entries, "bulk", bestBulkNanos, ratio);
    }
    return 1;
  }

  private record TimedStorage(long nanos, ProjectionIndexHOTStorage storage) {
  }

  private TimedStorage timePerEntry(final StorageEngineWriter sew, final int indexNumber, final LongUnaryOperator keyOf,
      final int entries) {
    final long start = System.nanoTime();
    final ProjectionIndexHOTStorage storage = runPerEntry(sew, indexNumber, keyOf, entries);
    return new TimedStorage(System.nanoTime() - start, storage);
  }

  private TimedStorage timeBulk(final StorageEngineWriter sew, final int indexNumber, final LongUnaryOperator keyOf,
      final int entries) {
    final long start = System.nanoTime();
    final ProjectionIndexHOTStorage storage = runBulk(sew, indexNumber, keyOf, entries);
    return new TimedStorage(System.nanoTime() - start, storage);
  }

  /** Per-entry arm: one production {@code writeSlotValue} per slot. */
  private ProjectionIndexHOTStorage runPerEntry(final StorageEngineWriter sew, final int indexNumber,
      final LongUnaryOperator keyOf, final int entries) {
    final ProjectionIndexHOTStorage storage = new ProjectionIndexHOTStorage(sew, indexNumber);
    final byte[] payload = new byte[PAYLOAD_BYTES];
    for (long k = 0; k < entries; k++) {
      fillPayload(payload, k);
      storage.writeSlotValue(keyOf.applyAsLong(k), payload);
    }
    return storage;
  }

  /**
   * Bulk arm: everything a slot loader does after accumulation — serialize each key (sign-flipped
   * 8-byte BE), copy the payload, assemble the exact-size entry list, build and splice through the
   * production {@code spliceBulkBuiltRoot}.
   */
  private ProjectionIndexHOTStorage runBulk(final StorageEngineWriter sew, final int indexNumber,
      final LongUnaryOperator keyOf, final int entries) {
    final ProjectionIndexHOTStorage storage = new ProjectionIndexHOTStorage(sew, indexNumber);
    final List<HOTBulkBuilder.Entry> list = new ArrayList<>(entries);
    for (long k = 0; k < entries; k++) {
      final byte[] key = new byte[8];
      PathKeySerializer.INSTANCE.serialize(keyOf.applyAsLong(k), key, 0);
      final byte[] payload = new byte[PAYLOAD_BYTES];
      fillPayload(payload, k);
      list.add(new HOTBulkBuilder.Entry(key, payload));
    }
    BulkSpliceTestBridge.spliceBulkBuiltRoot(storage, list);
    return storage;
  }

  /** Deterministic ~30 B payload derived from the slot ordinal. */
  private static void fillPayload(final byte[] payload, final long k) {
    for (int i = 0; i < payload.length; i++) {
      payload[i] = (byte) (k + i * 31);
    }
  }

  private static void verifySampledEquality(final ProjectionIndexHOTStorage perEntry,
      final ProjectionIndexHOTStorage bulk, final LongUnaryOperator keyOf, final int entries) {
    assertNotNull(perEntry, "per-entry arm missing");
    assertNotNull(bulk, "bulk arm missing");
    final byte[] expected = new byte[PAYLOAD_BYTES];
    final long step = Math.max(1L, (long) entries / READBACK_SAMPLES);
    for (long k = 0; k < entries; k += step) {
      final long slotKey = keyOf.applyAsLong(k);
      fillPayload(expected, k);
      final byte[] fromPerEntry = perEntry.getRawSlot(slotKey);
      final byte[] fromBulk = bulk.getRawSlot(slotKey);
      assertNotNull(fromPerEntry, "per-entry arm missing slot " + slotKey);
      assertNotNull(fromBulk, "bulk arm missing slot " + slotKey);
      assertArrayEquals(expected, fromPerEntry, "per-entry payload mismatch at slot " + slotKey);
      assertArrayEquals(expected, fromBulk, "bulk payload mismatch at slot " + slotKey);
    }
    // The extremes are always checked.
    final long last = entries - 1L;
    fillPayload(expected, last);
    assertArrayEquals(expected, perEntry.getRawSlot(keyOf.applyAsLong(last)), "per-entry last slot");
    assertArrayEquals(expected, bulk.getRawSlot(keyOf.applyAsLong(last)), "bulk last slot");
  }

  private static void report(final String shape, final int entries, final String arm, final long nanos,
      final double ratio) {
    final double nsPerEntry = (double) nanos / (double) entries;
    final String ratioText = Double.isNaN(ratio)
        ? "-"
        : String.format("%.2fx", ratio);
    System.out.printf("%-8s %-9d %-10s %13.1f %10.1f   %s%n", shape, entries, arm, nsPerEntry, nanos / 1_000_000.0,
        ratioText);
  }
}
