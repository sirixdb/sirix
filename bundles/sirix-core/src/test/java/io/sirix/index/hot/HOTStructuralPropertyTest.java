/*
 * [New BSD License]
 * Copyright (c) 2026, SirixDB Contributors
 * All rights reserved.
 */
package io.sirix.index.hot;

import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.FrameSlotAllocator.FrameSlot;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.hot.reader.HOTRangeCursor;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.index.interval.ValidTimeKey;
import io.sirix.index.interval.ValidTimeKeySerializer;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.redblacktree.keyvalue.CASValue;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.page.PageConstants;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import it.unimi.dsi.fastutil.longs.LongAVLTreeSet;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A seeded, property-based exercise of every HOT index kind the writer serves, against the complete
 * structural invariant and a plain sorted reference after every operation of the default lane.
 *
 * <p>
 * A case is one seed's generated stream run under one versioning type: an index kind (CAS, PATH,
 * NAME, VALIDTIME or a projection store with its segment side map), a leaf-consolidation cadence,
 * and a stream of puts, posting removals, blob tombstones, commits, reverts to an earlier revision
 * and cold reopens. <b>Every seed is run against all four versioning types</b> — FULL, INCREMENTAL,
 * DIFFERENTIAL and SLIDING_SNAPSHOT — so that coverage never depends on the seed budget, and the
 * consolidation cadence rotates with the pair so all four cadences appear within one seed. Key
 * generators are shaped after the inputs that produced the structural defects fixed since
 * September: sparse partial keys that differ on a few scattered bits, long common prefixes with
 * trailing-byte differences, ascending, descending and clustered runs, and bulk posting runs that
 * grow one chunk to several KiB so that a leaf fills by bytes rather than by count.
 * </p>
 *
 * <p>
 * <b>A step is one operation of the stream</b>, in both lanes: a bulk put or removal of the node
 * keys under one key (the {@code M} and {@code X} operations) is verified once, after the whole run
 * has been written, and the handler recorded for it is the one that dispatched its last node key.
 * Neither lane checks the index between the node keys of a run, so a structural handler reached in
 * the middle of one is attributed to, and checked with, the operation as a whole.
 * </p>
 *
 * <p>
 * <b>The default lane (the one CI runs) samples nothing else.</b> After every operation the
 * writer's uncommitted trie must pass {@link HOTInvariantValidator} (children ascending and
 * non-overlapping, trie condition, sparse-path encoding, every stored key routing back to its
 * leaf), an in-order walk of its live slots must equal the reference's slot set exactly, and
 * <em>every</em> key the reference holds must answer exactly what the reference answers. A revert
 * touches no key of its own, so it is followed by exactly those checks of the writer it rebound to
 * the earlier revision. Every commit checks the new revision through the reader the same way,
 * including its logical iterator and every one of its values; a committed revision is immutable,
 * and every cold reopen re-checks <em>every</em> historical revision that way from disk with the
 * caches cleared, so no revision goes unchecked and none is sampled.
 * </p>
 *
 * <p>
 * Its streams are sized for that cost, so the lane stays around a minute per kind on a developer
 * machine: {@link #DEFAULT_OPS} units of work per seed, run under each of the four versioning
 * types.
 * </p>
 *
 * <p>
 * <b>The opt-in heavy lane trades those checks for reach</b>, so that a long soak visits far more
 * structure per minute. It runs an extended budget over every kind (sized by
 * {@code -Dsirix.hot.property.heavy.seeds} / {@code heavy.ops}, each seed again under all four
 * versioning types; the advisory cross-platform CI lanes exclude it) and samples on fixed cadences:
 * an operation whose last handler merged into a leaf in place, or removed a posting bit in place,
 * is followed by the lookups of the key it touched alone, with the complete check at each
 * zero-based stream position divisible by {@value #FULL_CHECK_EVERY}; every other mutation handler
 * and every successful revert is followed by the complete check. Writer-side and inexact
 * reader-side lookup passes target {@value #LOOKUP_SAMPLE} rotating keys, with stride rounding
 * sometimes selecting more; a commit checks the new revision, requesting exhaustive value checks
 * every {@value #EXACT_COMMIT_EVERY}th commit and sampled lookups otherwise, plus
 * {@value #OLDER_REVISIONS_PER_COMMIT} rotating older-revision checks when an older revision
 * exists. A cold reopen checks every revision, with exhaustive values for the newest and sampled
 * values for older revisions. With {@code -Dsirix.hot.property.collect=true} it records every
 * distinct failure instead of stopping at the first.
 * </p>
 *
 * <p>
 * <b>The eviction lane</b> runs the same streams with {@link HOTLeafEvictionAdversary} between the
 * writer and its storage engine: during every mutation, every leaf nobody guards is evicted at
 * every call the writer makes on the engine, and a released frame is zero-filled. A writer that
 * reads a sibling leaf it does not hold then reads zeros, and the complete per-operation checks see
 * the wrong structural decision or the wrong entry that follows. It runs the one seed whose stream
 * commits every few operations, because only a committed leaf belongs to the page cache, over the
 * three kinds whose tries that stream grows beyond a single leaf.
 * </p>
 *
 * <p>
 * A failing case is shrunk with delta debugging and reported as a replayable stream whose header
 * names the versioning, consolidation cadence and lane it failed under; {@link #replay} runs such a
 * stream under the same checks, and {@code -Dhot.diag.validationDump=true} makes the writer's own
 * post-publication validator describe the offending node. {@code -Dsirix.hot.property.seed=N} pins
 * the default lane to one seed, which still runs all four versioning types.
 * </p>
 */
@ExtendWith(ExhaustiveStructuralChecks.class)
final class HOTStructuralPropertyTest {

  private static final String PROPERTY = "sirix.hot.property.";
  private static final String RESOURCE = "hot-structural-property";
  private static final int INDEX_NUMBER = 0;
  private static final int NAME_INDEX_NUMBER = PageConstants.JSON_NAME_INDEX_OFFSET;

  private static final VersioningType[] VERSIONINGS =
      {VersioningType.FULL, VersioningType.INCREMENTAL, VersioningType.DIFFERENTIAL, VersioningType.SLIDING_SNAPSHOT};

  /** Consolidation cadences a seed cycles through; {@code 0} is the production cadence. */
  private static final int[] CONSOLIDATION_INTERVALS = {64, 0, 16, 256};

  private static final int DEFAULT_SEEDS = Integer.getInteger(PROPERTY + "seeds",
      System.getProperty(PROPERTY + "seed") == null
          ? 2
          : 1);
  private static final int DEFAULT_OPS = Integer.getInteger(PROPERTY + "ops", 1_600);
  /**
   * The eviction lane's seed, work and kinds. Seed 2 commits every one to four operations, so nearly
   * every sibling leaf a mutation reads is the page cache's. Within the default budget its PATH and
   * NAME tries grow six and three levels deep and its CAS trie one; its valid-time stream exercises
   * the same writer as CAS, and its projection stream never leaves the root leaf, so those two would
   * only add time.
   */
  private static final Kind[] EVICTION_KINDS = {Kind.CAS, Kind.PATH, Kind.NAME};
  private static final long EVICTION_SEED = Long.getLong(PROPERTY + "eviction.seed", 2L);
  private static final int EVICTION_OPS = Integer.getInteger(PROPERTY + "eviction.ops", DEFAULT_OPS);
  private static final long BASE_SEED = Long.getLong(PROPERTY + "seed", 1L);
  private static final long SHRINK_SECONDS = Long.getLong(PROPERTY + "shrinkSeconds", 120L);
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");
  private static final Pattern NEWLINE = Pattern.compile("\n");

  // ===== heavy-lane sampling cadences; the default lane checks every operation completely =====

  /** Target keys per sampled lookup pass; stride rounding can select more, with a rotating offset. */
  static final int LOOKUP_SAMPLE = 16;
  /** Commits between two revision checks that compare every value rather than a sample. */
  static final int EXACT_COMMIT_EVERY = 8;
  /** Older revisions revisited per commit, rotating. */
  static final int OLDER_REVISIONS_PER_COMMIT = 3;
  /**
   * Steps between two complete checks of an unchanged structure: a put that merged into its leaf in
   * place, or a posting bit removed in place, is otherwise followed by the lookups of the key it
   * touched alone. Every structural handler is followed by the complete check regardless.
   */
  static final int FULL_CHECK_EVERY = 32;
  private static final String IN_PLACE_MERGE = "merge";
  private static final String IN_PLACE_REMOVE = "h:remove-posting-bit";

  /** Rare-path counters whose movement during a run is reported next to the handler tally. */
  private static final Map<String, AtomicLong> REACH_COUNTERS = new LinkedHashMap<>();
  static {
    REACH_COUNTERS.put("fullNodeSplitBreaksTrieCondition",
        AbstractHOTIndexWriter.FULL_NODE_SPLIT_BREAKS_TRIE_CONDITION);
    REACH_COUNTERS.put("loneHalfFold", AbstractHOTIndexWriter.FULL_EXISTING_BIT_LONE_HALF_FOLD);
    REACH_COUNTERS.put("loneHalfFull", AbstractHOTIndexWriter.FULL_EXISTING_BIT_LONE_HALF_FULL);
    REACH_COUNTERS.put("directionOneSubinsert", AbstractHOTIndexWriter.DIRECTION_ONE_SUBINSERT);
    REACH_COUNTERS.put("directionOneFallback", AbstractHOTIndexWriter.DIRECTION_ONE_FALLBACK);
    REACH_COUNTERS.put("fullExistingBitDirectionOne", AbstractHOTIndexWriter.FULL_EXISTING_BIT_DIRECTION_ONE_SUBINSERT);
    REACH_COUNTERS.put("directionOneSplitAboveHalf", AbstractHOTIndexWriter.DIRECTION_ONE_SPLIT_ABOVE_HALF);
    REACH_COUNTERS.put("branchSpineOrderDelegated", AbstractHOTIndexWriter.BRANCH_SPINE_ORDER_DELEGATED);
    REACH_COUNTERS.put("mergeSpineOrderDelegated", AbstractHOTIndexWriter.MERGE_SPINE_ORDER_DELEGATED);
    REACH_COUNTERS.put("branchCompleteFrontier", AbstractHOTIndexWriter.BRANCH_COMPLETE_FRONTIER);
    REACH_COUNTERS.put("strandCompleteFrontier", AbstractHOTIndexWriter.STRAND_COMPLETE_FRONTIER);
    REACH_COUNTERS.put("completeFrontierSplice", AbstractHOTIndexWriter.COMPLETE_STRUCTURAL_FRONTIER_SPLICE);
    REACH_COUNTERS.put("frontierJoinStraddleSplit", AbstractHOTIndexWriter.FRONTIER_JOIN_STRADDLE_SPLIT);
    REACH_COUNTERS.put("frontierSplitHalfDeclined", AbstractHOTIndexWriter.FRONTIER_SPLIT_HALF_DECLINED);
    REACH_COUNTERS.put("frontierCarriedOwnerSideRefs",
        AbstractHOTIndexWriter.FRONTIER_SPLIT_CARRIED_OWNER_SIDE_REFERENCES);
    REACH_COUNTERS.put("mergeOverflowFromIntegrateArm",
        AbstractHOTIndexWriter.MERGE_OVERFLOW_ROUTED_FROM_INTEGRATE_ARM);
    REACH_COUNTERS.put("mergeOverflowFromFullParent", AbstractHOTIndexWriter.MERGE_OVERFLOW_ROUTED_FROM_FULL_PARENT);
    REACH_COUNTERS.put("offPathOverflowOk", AbstractHOTIndexWriter.OFF_PATH_OVERFLOW_OK);
    REACH_COUNTERS.put("offPathOverflowFallback", AbstractHOTIndexWriter.OFF_PATH_OVERFLOW_FALLBACK);
    REACH_COUNTERS.put("existingBitFoldNotAdjacent", HOTIncrementalInsert.EXISTING_BIT_FOLD_NOT_ADJACENT);
    REACH_COUNTERS.put("freshBitFoldNotAdjacent", HOTIncrementalInsert.FRESH_BIT_FOLD_NOT_ADJACENT);
    REACH_COUNTERS.put("prefixShrinkRefused", HOTIncrementalInsert.PREFIX_SHRINK_REFUSED_FOR_CAPACITY);
    REACH_COUNTERS.put("consolidationPairDidNotFit", HOTIncrementalInsert.CONSOLIDATION_PAIR_DID_NOT_FIT);
    REACH_COUNTERS.put("splitSegmentRefCarries", HOTIncrementalInsert.SPLIT_SEGMENT_REF_CARRIES);
    REACH_COUNTERS.put("structuralValidationFailure", AbstractHOTIndexWriter.STRUCTURAL_VALIDATION_FAILURE);
    REACH_COUNTERS.put("structuralValidationOversizeSkipped",
        AbstractHOTIndexWriter.STRUCTURAL_VALIDATION_OVERSIZE_SKIPPED);
  }

  /** Where collect mode writes each shrunk failure. */
  private static final Path FAILURE_DIRECTORY = Path.of(
      System.getProperty(PROPERTY + "failureDir", System.getProperty("java.io.tmpdir")), "hot-property-failures");

  private static final byte POSTING_TOMBSTONE = (byte) 0xFE;
  private static final int BULK_STRIDE = 2;

  enum Kind {
    CAS, PATH, NAME, VALIDTIME, PROJECTION
  }

  @TempDir
  Path temporaryDirectory;

  private int caseCounter;

  /** Leaves the adversary evicted during mutations, over every case this instance ran. */
  private long evictedLeaves;

  @AfterEach
  void reset() {
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(0);
    FrameSlotAllocator.setPoisonOnReleaseForTesting(false);
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("CAS index: every generated stream keeps the structural invariant and the reference answers")
  void casIndex() {
    runBudget(Kind.CAS, DEFAULT_SEEDS, DEFAULT_OPS, false, true);
  }

  @Test
  @DisplayName("PATH index: every generated stream keeps the structural invariant and the reference answers")
  void pathIndex() {
    runBudget(Kind.PATH, DEFAULT_SEEDS, DEFAULT_OPS, false, true);
  }

  @Test
  @DisplayName("NAME index: every generated stream keeps the structural invariant and the reference answers")
  void nameIndex() {
    runBudget(Kind.NAME, DEFAULT_SEEDS, DEFAULT_OPS, false, true);
  }

  @Test
  @DisplayName("VALIDTIME index: every generated stream keeps the structural invariant and the reference answers")
  void validTimeIndex() {
    runBudget(Kind.VALIDTIME, DEFAULT_SEEDS, DEFAULT_OPS, false, true);
  }

  @Test
  void casDeltaSlotsPreserveTheReferenceAcrossReopen() {
    final long writesBefore = HOTIndexWriter.postingDeltaWrites();
    for (final VersioningType versioning : VERSIONINGS) {
      replay(Kind.CAS, versioning, 0, true, temporaryDirectory.resolve("cas-deltas-" + versioning), """
          M -5922294211774243601 69638 7 245094 51
          C
          O
          """);
    }
    assertTrue(HOTIndexWriter.postingDeltaWrites() > writesBefore, "the stream must write posting deltas");
  }

  @Test
  void validTimeDeltaSlotsPreserveTheReferenceAcrossReopen() {
    final long writesBefore = HOTIndexWriter.postingDeltaWrites();
    for (final VersioningType versioning : VERSIONINGS) {
      replay(Kind.VALIDTIME, versioning, 0, true, temporaryDirectory.resolve("validtime-deltas-" + versioning), """
          P 1 5620492334958379008 167280 219717
          M 0 3377554456395116098 9598 90537 60
          C
          O
          """);
    }
    assertTrue(HOTIndexWriter.postingDeltaWrites() > writesBefore, "the stream must write posting deltas");
  }

  @Test
  void emptyDeltaChunkIsNotALiveReferenceSlot() {
    for (final VersioningType versioning : VERSIONINGS) {
      replay(Kind.VALIDTIME, versioning, 0, true, temporaryDirectory.resolve("empty-delta-chunk-" + versioning), """
          M 1 -3530497225942938245 47134 49397 1
          M 0 3602879701896396800 60 240298 612
          X 0 3602879701896396800 60 240298 612
          C
          O
          """);
    }
  }

  @Test
  @DisplayName("projection store: every generated stream keeps the structural invariant and the reference answers")
  void projectionIndex() {
    runBudget(Kind.PROJECTION, DEFAULT_SEEDS, DEFAULT_OPS, false, true);
  }

  @Test
  void recordedFailurePreservesConfiguration() {
    final CaseConfig config = new CaseConfig(Kind.PATH, VersioningType.DIFFERENTIAL, 2L, 16, true, true, true);
    final String header = "kind=PATH versioning=DIFFERENTIAL seed=2 consolidationInterval=16 exhaustive=true"
        + " leafEviction=true framePoisoning=true";
    assertEquals(header, config.header());
    assertEquals(config, CaseConfig.parseHeader(header));
    assertEquals(new CaseConfig(Kind.CAS, VersioningType.FULL, -1L, 0, false, false, false),
        CaseConfig.parseHeader("kind=CAS versioning=FULL exhaustive=false"));
    assertEquals(new CaseConfig(Kind.PATH, VersioningType.FULL, 2L, 16, true, true, true),
        CaseConfig.forCase(Kind.PATH, 2L, 0, true, true));
    assertEquals(new CaseConfig(Kind.PATH, VersioningType.FULL, 2L, 16, true, false, false),
        CaseConfig.forCase(Kind.PATH, 2L, 0, true, false));
  }

  @ParameterizedTest(name = "recorded leaf eviction: {0}")
  @ValueSource(booleans = {false, true})
  void recordedFailureReplaysWithEviction(final boolean eviction) throws IOException {
    final CaseConfig config = new CaseConfig(Kind.PATH, VersioningType.FULL, 2L, 16, true, eviction, eviction);
    final StringBuilder recorded = new StringBuilder(config.header()).append("\nstream:\n");
    for (int i = 1; i <= 600; i++) {
      recorded.append(Op.put(i, 0, 0, i).line()).append('\n');
    }
    recorded.append("C\nP 1 0 0 999\nO\n");
    final Path file = temporaryDirectory.resolve("recorded.txt");
    Files.writeString(file, recorded, StandardCharsets.UTF_8);

    final long evictions = replayRecordedFailure(file, temporaryDirectory.resolve("recorded-replay"));
    if (eviction) {
      assertTrue(evictions > 0, "replaying an eviction case must actually evict committed leaves");
    } else {
      assertEquals(0, evictions, "ordinary replay must leave adversarial eviction disabled");
    }
    assertReleasedFramePoisoning(false);
  }

  @ParameterizedTest(name = "eviction: {0}, poisoning: {1}, failure: {2}")
  @CsvSource({"false, false, false", "false, true, false", "true, false, false", "true, true, false",
      "false, false, true", "false, true, true", "true, false, true", "true, true, true"})
  void recordedFailureScopesPoisoning(final boolean eviction, final boolean poisoning, final boolean fail) {
    final CaseConfig config = CaseConfig.parseHeader(
        new CaseConfig(Kind.PATH, VersioningType.FULL, 1L, 0, true, eviction, poisoning).header());
    final IllegalStateException failure = new IllegalStateException("case failed");
    final List<Op> operations = new AbstractList<>() {
      @Override
      public Op get(final int index) {
        Objects.checkIndex(index, size());
        assertReleasedFramePoisoning(poisoning);
        if (fail) {
          throw failure;
        }
        return Op.REOPEN_OP;
      }

      @Override
      public int size() {
        return 1;
      }
    };
    final CaseResult result = runCase(config, operations);
    if (fail) {
      assertSame(failure, result.failure());
    } else {
      assertNull(result.failure());
      assertEquals(1, result.applied());
    }
    assertReleasedFramePoisoning(false);
  }

  private static void assertReleasedFramePoisoning(final boolean poisoned) {
    final FrameSlot slot = Objects.requireNonNull(FrameSlotAllocator.getInstance().allocateSlot(4_096));
    final MemorySegment bytes = slot.segment();
    try {
      bytes.fill((byte) 0x5a);
    } finally {
      slot.close();
    }
    assertEquals(poisoned
        ? (byte) 0
        : (byte) 0x5a, bytes.get(ValueLayout.JAVA_BYTE, 0),
        "released frame bytes must reflect the case's poisoning mode");
  }

  @Test
  @DisplayName("CAS, PATH and NAME: a mutation survives the eviction of every unguarded leaf at every engine call")
  void mutationsSurviveLeafEviction() {
    // Every kind runs even when an earlier one fails: one unheld read rarely breaks only one of them.
    final List<String> failures = new ArrayList<>();
    for (final Kind kind : EVICTION_KINDS) {
      final long evictedBefore = evictedLeaves;
      failures.addAll(runBudget(kind, EVICTION_SEED, 1, EVICTION_OPS, true, true, true));
      assertTrue(evictedLeaves > evictedBefore,
          kind + ": no leaf was evicted during a mutation, so nothing was exercised");
    }
    if (!failures.isEmpty()) {
      throw new AssertionError(
          failures.size() + " case(s) failed under leaf eviction:\n" + String.join("\n", failures));
    }
  }

  @Test
  @Tag("heavy")
  @DisplayName("extended budget over every index kind")
  void extendedBudgetAcrossEveryKind() {
    // Sized like the other heavy soaks (a few minutes per kind); campaigns pass larger budgets.
    final int seeds = Integer.getInteger(PROPERTY + "heavy.seeds", 3);
    final int ops = Integer.getInteger(PROPERTY + "heavy.ops", 5_000);
    final boolean collect = Boolean.getBoolean(PROPERTY + "collect");
    final String kindFilter = System.getProperty(PROPERTY + "kinds");
    final List<String> failures = new ArrayList<>();
    for (final Kind kind : Kind.values()) {
      if (kindFilter != null && !kindFilter.toUpperCase(Locale.ROOT).contains(kind.name())) {
        continue;
      }
      failures.addAll(runBudget(kind, seeds, ops, collect, false));
    }
    if (!failures.isEmpty()) {
      throw new AssertionError(failures.size() + " distinct failure(s):\n" + String.join("\n", failures));
    }
  }

  @Test
  @DisplayName("replay a recorded failure file (-Dsirix.hot.property.replayFile=<file>)")
  void replayRecordedFailure() throws IOException {
    final String file = System.getProperty(PROPERTY + "replayFile");
    Assumptions.assumeTrue(file != null, "no replay file given");
    replayRecordedFailure(Path.of(file), temporaryDirectory.resolve("replay"));
  }

  private static long replayRecordedFailure(final Path file, final Path directory) throws IOException {
    final List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
    CaseConfig config = null;
    int streamFrom = -1;
    for (int i = 0; i < lines.size(); i++) {
      final String line = lines.get(i).trim();
      if (line.startsWith("kind=")) {
        config = CaseConfig.parseHeader(line);
      } else if (line.startsWith("stream")) {
        streamFrom = i + 1;
        break;
      }
    }
    if (config == null || streamFrom < 0) {
      throw new IllegalArgumentException(file + " is not a recorded failure: it needs a kind= header and a stream");
    }
    final String stream = String.join("\n", lines.subList(streamFrom, lines.size()));
    return replay(config, directory, stream);
  }

  // ===== budget driver =====

  /**
   * Run {@code seeds} consecutive seeds of {@code kind}, each one's stream against all four
   * versioning types, with {@code exhaustive} selecting the complete per-operation checks of the
   * default lane over the heavy lane's sampling cadences. Without {@code collect} the first failure
   * is shrunk and thrown; with it every failure is shrunk, written next to the test's temporary
   * directory and summarised in the returned list.
   */
  private List<String> runBudget(final Kind kind, final int seeds, final int ops, final boolean collect,
      final boolean exhaustive) {
    return runBudget(kind, BASE_SEED, seeds, ops, collect, exhaustive, false);
  }

  /** {@link #runBudget(Kind, int, int, boolean, boolean)} starting at {@code firstSeed}. */
  private List<String> runBudget(final Kind kind, final long firstSeed, final int seeds, final int ops,
      final boolean collect, final boolean exhaustive, final boolean leafEviction) {
    final List<String> failures = new ArrayList<>();
    final Map<String, Integer> handlers = new TreeMap<>();
    final long started = System.nanoTime();
    int maxHeight = 0;
    long storedKeys = 0;
    final Map<String, Long> countersBefore = new LinkedHashMap<>();
    REACH_COUNTERS.forEach((name, counter) -> countersBefore.put(name, counter.get()));
    for (int i = 0; i < seeds; i++) {
      final long seed = firstSeed + i;
      final List<Op> stream = new StreamGenerator(kind, seed, ops).generate();
      for (int versioning = 0; versioning < VERSIONINGS.length; versioning++) {
        final CaseConfig config = CaseConfig.forCase(kind, seed, versioning, exhaustive, leafEviction);
        final CaseResult result = runCase(config, stream);
        result.handlers.forEach((handler, count) -> handlers.merge(handler, count, Integer::sum));
        maxHeight = Math.max(maxHeight, result.height);
        storedKeys += result.storedKeys;
        evictedLeaves += result.evictedLeaves;
        System.out.println("[hot-property] " + config.header() + ": " + stream.size() + " ops, " + result.applied
            + " applied, final slots " + result.storedKeys + ", evicted leaves " + result.evictedLeaves + ", height "
            + result.height + (result.failure == null
                ? ""
                : ", FAILED " + signature(result.failure)));
        if (result.failure == null) {
          continue;
        }
        final AssertionError report = shrinkAndReport(config, stream, result);
        if (!collect) {
          throw report;
        }
        final String name = "failure-" + kind.name().toLowerCase(Locale.ROOT) + "-" + seed + "-"
            + config.versioning().name().toLowerCase(Locale.ROOT) + ".txt";
        final Path file = FAILURE_DIRECTORY.resolve(name);
        try {
          Files.createDirectories(FAILURE_DIRECTORY);
          Files.writeString(file, report.getMessage(), StandardCharsets.UTF_8);
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
        failures.add(config.header() + " -> " + signature(result.failure) + " (" + file + ")");
        System.out.println("[hot-property] " + failures.get(failures.size() - 1));
      }
    }
    final StringBuilder moved = new StringBuilder();
    REACH_COUNTERS.forEach((name, counter) -> {
      final long delta = counter.get() - Objects.requireNonNull(countersBefore.get(name));
      if (delta != 0) {
        moved.append(moved.isEmpty()
            ? ""
            : ", ").append(name).append('=').append(delta);
      }
    });
    System.out.println(
        "[hot-property] " + kind + ": " + seeds + " seed(s) x " + VERSIONINGS.length + " versioning(s) x " + ops
            + " ops in " + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) + " ms; final slots " + storedKeys
            + ", max height " + maxHeight + "; handlers " + handlers + "; counters {" + moved + "}");
    return failures;
  }

  /**
   * Replay one stream (the format {@link Op#line()} prints) under {@code config}; throws its failure.
   */
  static void replay(final Kind kind, final VersioningType versioning, final int consolidationInterval,
      final boolean exhaustive, final Path directory, final String stream) {
    replay(new CaseConfig(kind, versioning, -1L, consolidationInterval, exhaustive, false, false), directory, stream);
  }

  private static long replay(final CaseConfig config, final Path directory, final String stream) {
    final List<Op> ops = Op.parseStream(stream);
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(config.consolidationInterval());
    try (Runner runner = new Runner(config, directory)) {
      try {
        runner.run(ops);
        return runner.evictedLeaves;
      } catch (final Throwable failure) {
        System.out.println("[hot-property] replay failed at op " + runner.applied + " (" + (runner.applied < ops.size()
            ? ops.get(runner.applied).line()
            : "end") + "), handler " + runner.lastHandler + ": " + signature(failure));
        throw failure;
      }
    } finally {
      AbstractHOTIndexWriter.setConsolidationIntervalForTesting(0);
      Databases.clearGlobalCaches();
    }
  }

  private record CaseResult(@Nullable Throwable failure, int applied, Map<String, Integer> handlers, int storedKeys,
      int height, String lastHandler, long evictedLeaves) {
  }

  private CaseResult runCase(final CaseConfig config, final List<Op> ops) {
    final Path directory = temporaryDirectory.resolve("c" + caseCounter++);
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(config.consolidationInterval);
    Runner runner = null;
    try {
      runner = new Runner(config, directory);
      runner.run(ops);
      return new CaseResult(null, runner.applied, runner.handlers, runner.driver.storedKeys(), runner.driver.height(),
          runner.lastHandler, runner.evictedLeaves);
    } catch (final Throwable failure) {
      return new CaseResult(failure, runner == null
          ? 0
          : runner.applied,
          runner == null
              ? Map.of()
              : runner.handlers,
          0, 0, runner == null
              ? "-"
              : runner.lastHandler,
          runner == null
              ? 0
              : runner.evictedLeaves);
    } finally {
      if (runner != null) {
        runner.close();
      }
      AbstractHOTIndexWriter.setConsolidationIntervalForTesting(0);
      Databases.clearGlobalCaches();
      deleteRecursively(directory);
    }
  }

  private AssertionError shrinkAndReport(final CaseConfig config, final List<Op> stream, final CaseResult result) {
    final Throwable failure = Objects.requireNonNull(result.failure);
    final String signature = signature(failure);
    final List<Op> failing = new ArrayList<>(stream.subList(0, Math.min(stream.size(), result.applied + 1)));
    final long started = System.nanoTime();
    final long deadline = started + TimeUnit.SECONDS.toNanos(SHRINK_SECONDS);
    final int[] replays = new int[1];
    final List<Op> shrunk = shrink(config, failing, signature, deadline, replays);
    final StringBuilder sb = new StringBuilder(512);
    sb.append("HOT structural property violated\n")
      .append(config.header())
      .append('\n')
      .append("ops=")
      .append(shrunk.size())
      .append(" (shrunk from ")
      .append(failing.size())
      .append(" in ")
      .append(replays[0])
      .append(" replays, ")
      .append(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started))
      .append(" ms")
      .append(System.nanoTime() >= deadline
          ? ", shrink budget exhausted"
          : "")
      .append(")\nfailure=")
      .append(signature)
      .append("\nlast handler=")
      .append(result.lastHandler)
      .append("\nstream (replay with HOTStructuralPropertyTest.replay):\n");
    for (final Op op : shrunk) {
      sb.append(op.line()).append('\n');
    }
    return new AssertionError(sb.toString(), failure);
  }

  /**
   * Delta debugging over the operation list; a candidate counts when it fails with the same
   * signature.
   */
  private List<Op> shrink(final CaseConfig config, final List<Op> failing, final String signature, final long deadline,
      final int[] replays) {
    List<Op> current = failing;
    int granularity = 2;
    while (current.size() >= 2 && System.nanoTime() < deadline) {
      final int size = current.size();
      final int chunk = (size + granularity - 1) / granularity;
      boolean reduced = false;
      for (int start = 0; start < size && System.nanoTime() < deadline; start += chunk) {
        final List<Op> candidate = new ArrayList<>(size);
        candidate.addAll(current.subList(0, start));
        candidate.addAll(current.subList(Math.min(start + chunk, size), size));
        if (candidate.isEmpty()) {
          continue;
        }
        replays[0]++;
        final CaseResult result = runCase(config, candidate);
        if (result.failure != null && signature(result.failure).equals(signature)) {
          current = new ArrayList<>(candidate.subList(0, Math.min(candidate.size(), result.applied + 1)));
          granularity = Math.max(granularity - 1, 2);
          reduced = true;
          break;
        }
      }
      if (!reduced) {
        if (granularity >= current.size()) {
          break;
        }
        granularity = Math.min(granularity * 2, current.size());
      }
    }
    return shrinkBulkCounts(config, current, signature, deadline, replays);
  }

  /** Halve the run length of every bulk operation while the failure keeps its signature. */
  private List<Op> shrinkBulkCounts(final CaseConfig config, final List<Op> failing, final String signature,
      final long deadline, final int[] replays) {
    List<Op> current = failing;
    for (int i = 0; i < current.size() && System.nanoTime() < deadline; i++) {
      final Op op = current.get(i);
      if (op.type != Op.PUT_MANY && op.type != Op.REMOVE_MANY) {
        continue;
      }
      int count = op.n;
      while (count > 1 && System.nanoTime() < deadline) {
        final int smaller = count / 2;
        final List<Op> candidate = new ArrayList<>(current);
        candidate.set(i, op.withCount(smaller));
        replays[0]++;
        final CaseResult result = runCase(config, candidate);
        if (result.failure == null || !signature(result.failure).equals(signature)) {
          break;
        }
        count = smaller;
        current = candidate;
      }
    }
    return current;
  }

  /**
   * A failure's identity for shrinking: its class and the first lines of its message, numbers masked.
   */
  static String signature(final Throwable failure) {
    final String message = String.valueOf(failure.getMessage());
    final List<String> lines = NEWLINE.splitAsStream(message).toList();
    final StringBuilder sb = new StringBuilder(failure.getClass().getSimpleName()).append(": ");
    for (int i = 0; i < Math.min(2, lines.size()); i++) {
      sb.append(lines.get(i).trim()).append(' ');
    }
    final String masked = sb.toString().replaceAll("0x[0-9a-fA-F]+|[0-9a-fA-F]{8,}|-?\\d+", "#");
    return masked.length() > 200
        ? masked.substring(0, 200)
        : masked;
  }

  private static void deleteRecursively(final Path directory) {
    if (!Files.exists(directory)) {
      return;
    }
    try (Stream<Path> paths = Files.walk(directory)) {
      paths.sorted(Comparator.reverseOrder()).forEach(path -> {
        try {
          Files.deleteIfExists(path);
        } catch (final IOException ignored) {
          // best effort: the temporary directory is removed by JUnit anyway
        }
      });
    } catch (final IOException ignored) {
      // best effort
    }
  }

  // ===== case configuration and operations =====

  /**
   * One case: its index kind, versioning, seed and consolidation cadence, and whether it is checked
   * completely after every operation (the default lane) or on the heavy lane's cadences. The flag
   * belongs to the case because shrinking and replay must reproduce the checks that failed.
   */
  record CaseConfig(Kind kind, VersioningType versioning, long seed, int consolidationInterval, boolean exhaustive,
      boolean leafEviction, boolean framePoisoning) {
    /**
     * The case that runs {@code seed}'s stream under {@code VERSIONINGS[versioningIndex]}. Every seed
     * is run against all four versioning types, so no versioning depends on the seed budget; the
     * consolidation cadence rotates with the pair, which cycles all four of them within one seed.
     */
    static CaseConfig forCase(final Kind kind, final long seed, final int versioningIndex, final boolean exhaustive,
        final boolean leafEviction) {
      return new CaseConfig(kind, VERSIONINGS[versioningIndex], seed,
          CONSOLIDATION_INTERVALS[(int) Math.floorMod(seed + versioningIndex, CONSOLIDATION_INTERVALS.length)],
          exhaustive, leafEviction, leafEviction);
    }

    String header() {
      return "kind=" + kind + " versioning=" + versioning + " seed=" + seed + " consolidationInterval="
          + consolidationInterval + " exhaustive=" + exhaustive + " leafEviction=" + leafEviction + " framePoisoning="
          + framePoisoning;
    }

    static CaseConfig parseHeader(final String header) {
      Kind kind = null;
      VersioningType versioning = null;
      long seed = -1L;
      int consolidationInterval = 0;
      boolean exhaustive = true;
      boolean leafEviction = false;
      boolean framePoisoning = false;
      for (final String field : WHITESPACE.splitAsStream(header).toList()) {
        final String[] pair = field.split("=", 2);
        switch (pair[0]) {
          case "kind" -> kind = Kind.valueOf(pair[1]);
          case "versioning" -> versioning = VersioningType.valueOf(pair[1]);
          case "seed" -> seed = Long.parseLong(pair[1]);
          case "consolidationInterval" -> consolidationInterval = Integer.parseInt(pair[1]);
          case "exhaustive" -> exhaustive = Boolean.parseBoolean(pair[1]);
          case "leafEviction" -> leafEviction = Boolean.parseBoolean(pair[1]);
          case "framePoisoning" -> framePoisoning = Boolean.parseBoolean(pair[1]);
          default -> {
          }
        }
      }
      if (kind == null || versioning == null) {
        throw new IllegalArgumentException("recorded failure needs a kind and versioning: " + header);
      }
      return new CaseConfig(kind, versioning, seed, consolidationInterval, exhaustive, leafEviction, framePoisoning);
    }
  }

  /**
   * One stream element. {@code P} puts a key (posting kinds: add node key {@code v}; projection: a
   * blob of length {@code k3} generated from seed {@code k2}), {@code R} removes it, {@code M} and
   * {@code X} put and remove the {@code n} node keys {@code v, v+2, ..., v+2(n-1)} under one key in a
   * single step (a stride-two run is an array container, two bytes per node key: how a posting grows
   * to several KiB and splits its leaf by bytes, where a consecutive run would compress to a
   * four-byte run container), {@code C} commits, {@code V r} commits and reverts the next transaction
   * to revision {@code r}, {@code O} commits and reopens the database cold.
   */
  record Op(char type, long k1, long k2, long k3, long v, int n) {
    static final char PUT = 'P';
    static final char REMOVE = 'R';
    static final char PUT_MANY = 'M';
    static final char REMOVE_MANY = 'X';
    static final char COMMIT = 'C';
    static final char REVERT = 'V';
    static final char REOPEN = 'O';

    static final Op COMMIT_OP = new Op(COMMIT, 0, 0, 0, 0, 0);
    static final Op REOPEN_OP = new Op(REOPEN, 0, 0, 0, 0, 0);

    static Op put(final long k1, final long k2, final long k3, final long v) {
      return new Op(PUT, k1, k2, k3, v, 1);
    }

    static Op remove(final long k1, final long k2, final long k3, final long v) {
      return new Op(REMOVE, k1, k2, k3, v, 1);
    }

    static Op putMany(final long k1, final long k2, final long k3, final long v, final int n) {
      return new Op(PUT_MANY, k1, k2, k3, v, n);
    }

    static Op removeMany(final long k1, final long k2, final long k3, final long v, final int n) {
      return new Op(REMOVE_MANY, k1, k2, k3, v, n);
    }

    static Op revert(final int revision) {
      return new Op(REVERT, revision, 0, 0, 0, 0);
    }

    boolean isPut() {
      return type == PUT || type == PUT_MANY;
    }

    Op withCount(final int count) {
      return new Op(type, k1, k2, k3, v, count);
    }

    String line() {
      return switch (type) {
        case PUT, REMOVE -> type + " " + k1 + " " + k2 + " " + k3 + " " + v;
        case PUT_MANY, REMOVE_MANY -> type + " " + k1 + " " + k2 + " " + k3 + " " + v + " " + n;
        case REVERT -> "V " + k1;
        default -> String.valueOf(type);
      };
    }

    static Op parse(final String line) {
      final String[] fields = WHITESPACE.splitAsStream(line.trim()).toArray(String[]::new);
      final char type = fields[0].charAt(0);
      return switch (type) {
        case PUT, REMOVE -> new Op(type, Long.parseLong(fields[1]), Long.parseLong(fields[2]),
            Long.parseLong(fields[3]), Long.parseLong(fields[4]), 1);
        case PUT_MANY, REMOVE_MANY -> new Op(type, Long.parseLong(fields[1]), Long.parseLong(fields[2]),
            Long.parseLong(fields[3]), Long.parseLong(fields[4]), Integer.parseInt(fields[5]));
        case REVERT -> new Op(type, Long.parseLong(fields[1]), 0, 0, 0, 0);
        case COMMIT, REOPEN -> new Op(type, 0, 0, 0, 0, 0);
        default -> throw new IllegalArgumentException("unknown stream line: " + line);
      };
    }

    static List<Op> parseStream(final String stream) {
      final List<Op> ops = new ArrayList<>();
      for (final String line : NEWLINE.splitAsStream(stream).toList()) {
        final String trimmed = line.trim();
        if (!trimmed.isEmpty() && trimmed.charAt(0) != '#') {
          ops.add(parse(trimmed));
        }
      }
      return ops;
    }
  }

  /** Serialized key bytes with unsigned lexicographic order, the order the trie must present. */
  private static final class ByteKey implements Comparable<ByteKey> {
    private final byte[] bytes;

    private ByteKey(final byte[] bytes) {
      this.bytes = bytes;
    }

    @Override
    public int compareTo(final ByteKey other) {
      return Arrays.compareUnsigned(bytes, other.bytes);
    }

    @Override
    public boolean equals(final @Nullable Object other) {
      return other instanceof ByteKey key && Arrays.equals(bytes, key.bytes);
    }

    @Override
    public int hashCode() {
      return Arrays.hashCode(bytes);
    }

    @Override
    public String toString() {
      return HexFormat.of().formatHex(bytes);
    }
  }

  /** A reference-model disagreement; {@code check} names which property broke. */
  static final class PropertyViolation extends AssertionError {
    private static final long serialVersionUID = 1L;

    final String check;

    PropertyViolation(final String check, final String detail) {
      super(check + ": " + detail);
      this.check = check;
    }
  }

  // ===== execution =====

  /** Drives one case's database: transactions, commits, reverts, reopens and the per-step checks. */
  private static final class Runner implements AutoCloseable {
    private final CaseConfig config;
    private final Path databasePath;
    final Driver driver;
    private final List<Object> snapshots = new ArrayList<>();
    final Map<String, Integer> handlers = new TreeMap<>();
    private Database<JsonResourceSession> database;
    private JsonResourceSession session;
    private @Nullable JsonNodeTrx wtx;
    private int commits;
    private int olderRevisionCursor;
    private @Nullable HOTLeafEvictionAdversary adversary;
    long evictedLeaves;
    int applied;
    String lastHandler = "-";

    Runner(final CaseConfig config, final Path databasePath) {
      this.config = config;
      this.databasePath = databasePath;
      this.driver = newDriver(config.kind, config.exhaustive());
      if (!Databases.createJsonDatabase(new DatabaseConfiguration(databasePath))) {
        throw new IllegalStateException("could not create " + databasePath);
      }
      openStore();
      if (!database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(config.versioning).build())) {
        throw new IllegalStateException("could not create resource in " + databasePath);
      }
      session = database.beginResourceSession(RESOURCE);
      snapshots.add(driver.snapshot());
    }

    void run(final List<Op> ops) {
      FrameSlotAllocator.setPoisonOnReleaseForTesting(config.framePoisoning());
      try {
        for (final Op op : ops) {
          step(op);
          applied++;
        }
      } finally {
        FrameSlotAllocator.setPoisonOnReleaseForTesting(false);
      }
    }

    private void step(final Op op) {
      switch (op.type) {
        case Op.PUT, Op.REMOVE, Op.PUT_MANY, Op.REMOVE_MANY -> {
          ensureTransaction();
          final AbstractHOTIndexWriter<?> writer = driver.writer();
          writer.lastDispatchHandler = "-";
          final String handler;
          final HOTLeafEvictionAdversary evictor = adversary;
          if (evictor != null) {
            // Armed for the mutation alone: the checks that follow read through the same engine.
            evictor.arm(HOTLeafEvictionAdversary.EVERY_POINT);
          }
          try {
            driver.apply(op);
          } finally {
            // Read in a finally block: a step that throws inside the writer still names the handler
            // that was dispatching when it failed.
            handler = writer.lastDispatchHandler;
            lastHandler = handler;
            if (evictor != null) {
              evictor.disarm();
              evictedLeaves += evictor.evictedLeaves();
            }
          }
          if (!"-".equals(handler)) {
            handlers.merge(handler, 1, Integer::sum);
          }
          final boolean inPlace = IN_PLACE_MERGE.equals(handler) || IN_PLACE_REMOVE.equals(handler);
          // One operation of the stream is one step, so a bulk run is checked once it has written
          // every node key, under the handler that dispatched the last of them.
          driver.verifyWriterSide(op, config.exhaustive() || !inPlace || applied % FULL_CHECK_EVERY == 0);
        }
        case Op.COMMIT -> commitIfOpen();
        case Op.REVERT -> {
          commitIfOpen();
          final int revision = (int) op.k1;
          if (revision >= 0 && revision < snapshots.size()) {
            wtx = session.beginNodeTrx();
            wtx.revertTo(revision);
            driver.restore(snapshots.get(revision));
            driver.open(writerEngine(wtx.getStorageEngineWriter()));
            // The revert rebound the writer to an older trie: check it as any other operation.
            driver.verifyWriterStructure();
          }
        }
        case Op.REOPEN -> {
          commitIfOpen();
          closeStore();
          Databases.clearGlobalCaches();
          openStore();
          session = database.beginResourceSession(RESOURCE);
          verifyAllRevisions(true);
        }
        default -> throw new IllegalArgumentException("unknown op " + op);
      }
    }

    private void ensureTransaction() {
      if (wtx == null) {
        wtx = session.beginNodeTrx();
        driver.open(writerEngine(wtx.getStorageEngineWriter()));
      }
    }

    /** The engine the case's writer writes through: the transaction's own, or the adversary's. */
    private StorageEngineWriter writerEngine(final StorageEngineWriter engine) {
      if (!config.leafEviction()) {
        return engine;
      }
      final HOTLeafEvictionAdversary evictor = new HOTLeafEvictionAdversary(engine);
      adversary = evictor;
      return evictor.engine();
    }

    private void commitIfOpen() {
      final JsonNodeTrx open = wtx;
      if (open == null) {
        return;
      }
      open.commit();
      open.close();
      wtx = null;
      final int latest = session.getMostRecentRevisionNumber();
      while (snapshots.size() <= latest) {
        snapshots.add(driver.snapshot());
      }
      commits++;
      if (config.exhaustive()) {
        // The new revision exactly, and nothing sampled: every older revision is immutable and was
        // checked at its own commit, and the next cold reopen re-checks all of them from disk.
        verifyRevision(latest, true, false);
        return;
      }
      // The new revision every time, exactly every EXACT_COMMIT_EVERY commits; older revisions on a
      // rotating sample so a long stream with many commits stays linear while every revision is
      // revisited periodically. A cold reopen checks all of them.
      verifyRevision(latest, commits % EXACT_COMMIT_EVERY == 0, false);
      for (int i = 0; i < OLDER_REVISIONS_PER_COMMIT && latest > 1; i++) {
        final int revision = 1 + (olderRevisionCursor++ % (latest - 1));
        verifyRevision(revision, false, false);
      }
    }

    private void verifyAllRevisions(final boolean cold) {
      final int latest = snapshots.size() - 1;
      for (int revision = 1; revision <= latest; revision++) {
        verifyRevision(revision, config.exhaustive() || revision == latest, cold);
      }
    }

    private void verifyRevision(final int revision, final boolean exact, final boolean cold) {
      try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
        driver.verifyRevision(rtx.getStorageEngineReader(), snapshots.get(revision), exact);
      } catch (final PropertyViolation violation) {
        throw new PropertyViolation(violation.check, "revision " + revision + " of " + (snapshots.size() - 1) + (cold
            ? " (cold)"
            : "") + ": " + violation.getMessage());
      }
    }

    private void openStore() {
      database = Databases.openJsonDatabase(databasePath);
    }

    private void closeStore() {
      final JsonNodeTrx open = wtx;
      wtx = null;
      try {
        if (open != null) {
          open.rollback();
          open.close();
        }
      } finally {
        try {
          if (session != null) {
            session.close();
          }
        } finally {
          if (database != null) {
            database.close();
          }
        }
      }
    }

    @Override
    public void close() {
      try {
        closeStore();
      } catch (final RuntimeException ignored) {
        // the case already failed or finished; closing is best effort
      }
    }

    private static Driver newDriver(final Kind kind, final boolean exhaustive) {
      return switch (kind) {
        case CAS -> new SerializedKeyDriver<>(IndexType.CAS, INDEX_NUMBER, CASKeySerializer.INSTANCE,
            HOTStructuralPropertyTest::casKey, exhaustive);
        case NAME -> new SerializedKeyDriver<>(IndexType.NAME, NAME_INDEX_NUMBER, NameKeySerializer.INSTANCE,
            HOTStructuralPropertyTest::nameKey, exhaustive);
        case VALIDTIME -> new SerializedKeyDriver<>(IndexType.VALIDTIME, INDEX_NUMBER, ValidTimeKeySerializer.INSTANCE,
            op -> new ValidTimeKey((byte) op.k1, op.k2, op.k3), exhaustive);
        case PATH -> new LongKeyDriver(INDEX_NUMBER, exhaustive);
        case PROJECTION -> new ProjectionDriver(INDEX_NUMBER, exhaustive);
      };
    }
  }

  /** One index kind: applies stream operations to a writer and to its reference, and checks both. */
  private interface Driver {
    /** Bind a fresh writer to the transaction's storage engine. */
    void open(StorageEngineWriter storageEngineWriter);

    AbstractHOTIndexWriter<?> writer();

    void apply(Op op);

    Object snapshot();

    void restore(Object snapshot);

    /**
     * Writer-side checks after one stream operation: the touched key's lookup always, and with
     * {@code full} {@link #verifyWriterStructure} as well.
     */
    void verifyWriterSide(Op lastOp, boolean full);

    /**
     * The complete writer-side check, for an operation with no key of its own: the structural
     * validator, the ordered slot walk against the reference's slot set, and the lookups — every key
     * the reference holds on the default lane, a rotating stride sample targeting
     * {@value HOTStructuralPropertyTest#LOOKUP_SAMPLE} on the heavy lane. A revert rebinds the writer
     * to an earlier revision and is checked with this.
     */
    void verifyWriterStructure();

    /**
     * Reader-side checks of one committed revision against the reference snapshot taken then: structure
     * and slot order always; {@code exact} also walks the logical iterator and compares every value and
     * every lookup instead of sampling.
     */
    void verifyRevision(StorageEngineReader reader, Object snapshot, boolean exact);

    /** Stored slots and trie height seen by the most recent structural validation. */
    int storedKeys();

    int height();
  }

  // ===== posting indexes (CAS, PATH, NAME, VALIDTIME) =====

  /** Point lookup and ordered iteration over one logical view of a posting index. */
  private interface PostingLookup<K> {
    @Nullable
    NodeReferences get(K key);

    /** {@code null} when the view has no logical iterator (the writer). */
    @Nullable
    Iterator<? extends Map.Entry<K, NodeReferences>> iterator();
  }

  /**
   * The reference postings of one logical key. Immutable once built, so revision snapshots share it:
   * a mutation replaces the entry with a new one built from a copy.
   */
  private static final class Logical<K> {
    final K key;
    final LongAVLTreeSet nodeKeys;
    private final long[] sortedNodeKeys;
    /** Distinct {@code nodeKey >>> 16} values, ascending: the chunk slots this key occupies. */
    final int[] chunks;

    Logical(final K key, final LongAVLTreeSet nodeKeys) {
      this.key = key;
      this.nodeKeys = nodeKeys;
      sortedNodeKeys = nodeKeys.toLongArray();
      int count = 0;
      int last = -1;
      for (final long nodeKey : nodeKeys) {
        final int chunk = (int) (nodeKey >>> 16);
        if (chunk != last) {
          count++;
          last = chunk;
        }
      }
      chunks = new int[count];
      int i = 0;
      last = -1;
      for (final long nodeKey : nodeKeys) {
        final int chunk = (int) (nodeKey >>> 16);
        if (chunk != last) {
          chunks[i++] = chunk;
          last = chunk;
        }
      }
    }

    long[] sortedNodeKeys() {
      return sortedNodeKeys;
    }
  }

  private abstract static class PostingDriver<K> implements Driver {
    final IndexType indexType;
    final int indexNumber;
    /** Check completely after every stream operation and compare every answer (the default lane). */
    private final boolean exhaustive;
    private TreeMap<ByteKey, Logical<K>> model = new TreeMap<>();
    private byte[] scratch = new byte[512];
    private int sampleCursor;
    private int storedKeys;
    private int height;

    @Override
    public final int storedKeys() {
      return storedKeys;
    }

    @Override
    public final int height() {
      return height;
    }

    private void noteValidation(final HOTInvariantValidator.Result result) {
      result.assertOk();
      storedKeys = result.storedKeyCount();
      height = Math.max(height, result.observedHeight());
    }

    PostingDriver(final IndexType indexType, final int indexNumber, final boolean exhaustive) {
      this.indexType = indexType;
      this.indexNumber = indexNumber;
      this.exhaustive = exhaustive;
    }

    abstract K keyOf(Op op);

    abstract int maxPrefixLength(K key);

    abstract int serializePrefix(K key, byte[] dest);

    abstract int logicalKeyLength(byte[] storedKey);

    abstract K deserializePrefix(byte[] storedKey, int prefixLength);

    abstract void writerPut(K key, long nodeKey);

    abstract boolean writerRemove(K key, long nodeKey);

    abstract PostingLookup<K> writerLookup();

    abstract PostingLookup<K> readerLookup(StorageEngineReader reader);

    final ByteKey prefixKey(final K key) {
      final int needed = maxPrefixLength(key) + HOTKeySerializer.CHUNK_IDX_BYTES;
      if (scratch.length < needed) {
        scratch = new byte[Math.max(needed, scratch.length * 2)];
      }
      final int length = serializePrefix(key, scratch);
      return new ByteKey(Arrays.copyOf(scratch, length));
    }

    @Override
    public final void apply(final Op op) {
      final K key = keyOf(op);
      final ByteKey prefix = prefixKey(key);
      final int count = Math.max(1, op.n);
      final Logical<K> before = model.get(prefix);
      final LongAVLTreeSet nodeKeys = before == null
          ? new LongAVLTreeSet()
          : new LongAVLTreeSet(before.nodeKeys);
      final int stride = count > 1
          ? BULK_STRIDE
          : 1;
      for (int i = 0; i < count; i++) {
        final long nodeKey = op.v + (long) i * stride;
        if (op.isPut()) {
          writerPut(key, nodeKey);
          nodeKeys.add(nodeKey);
        } else {
          final boolean removed = writerRemove(key, nodeKey);
          final boolean expected = nodeKeys.remove(nodeKey);
          if (removed != expected) {
            throw new PropertyViolation("remove-result", "remove of node key " + nodeKey + " under " + prefix
                + " returned " + removed + ", reference says " + expected);
          }
        }
      }
      // The whole operation is one step of the stream: the caller checks it once, here, with the
      // reference holding every node key the run wrote or removed.
      if (nodeKeys.isEmpty()) {
        model.remove(prefix);
      } else {
        model.put(prefix, new Logical<>(key, nodeKeys));
      }
    }

    @Override
    public final Object snapshot() {
      return new TreeMap<>(model);
    }

    @Override
    @SuppressWarnings("unchecked")
    public final void restore(final Object snapshot) {
      model = new TreeMap<>((TreeMap<ByteKey, Logical<K>>) snapshot);
    }

    @Override
    public final void verifyWriterSide(final Op lastOp, final boolean full) {
      final K touched = keyOf(lastOp);
      checkLookup(writerLookup(), prefixKey(touched), touched, model);
      if (full) {
        verifyWriterStructure();
      }
    }

    @Override
    public final void verifyWriterStructure() {
      final AbstractHOTIndexWriter<?> writer = writer();
      final StorageEngineReader reader = writer.getStorageEngineReader();
      final PageReference root = writer.getRootReference();
      noteValidation(HOTInvariantValidator.validate(root, reader));
      comparePostingSlots("writer-slot-walk", reader, root, model);
      final PostingLookup<K> lookup = writerLookup();
      if (exhaustive) {
        checkEveryLookup(lookup, model);
      } else {
        sampleLookups(lookup, model, LOOKUP_SAMPLE);
      }
    }

    @Override
    @SuppressWarnings("unchecked")
    public final void verifyRevision(final StorageEngineReader reader, final Object snapshot, final boolean exact) {
      final TreeMap<ByteKey, Logical<K>> expected = (TreeMap<ByteKey, Logical<K>>) snapshot;
      final PageReference root = HOTInvariantValidator.resolveRootRef(reader, indexType, indexNumber);
      noteValidation(root == null
          ? new HOTInvariantValidator.Result(List.of(), 0, 0)
          : HOTInvariantValidator.validate(root, reader));
      comparePostingSlots("reader-slot-walk", reader, root, expected);
      final PostingLookup<K> lookup = readerLookup(reader);
      if (exact) {
        // The logical iterator decodes every posting list of the revision; with bulk postings that
        // is the dominant cost of a revision check, so it belongs to the exact pass.
        final Iterator<? extends Map.Entry<K, NodeReferences>> iterator = lookup.iterator();
        if (iterator != null) {
          compareIterator(iterator, expected);
        }
        checkEveryLookup(lookup, expected);
      } else {
        sampleLookups(lookup, expected, LOOKUP_SAMPLE);
      }
    }

    private void comparePostingSlots(final String check, final StorageEngineReader reader,
        final @Nullable PageReference root, final Map<ByteKey, Logical<K>> source) {
      final SortedSet<ByteKey> expected = expectedSlots(source);
      final List<ByteKey> physical = liveSlotKeys(reader, root, true);
      final List<ByteKey> chunks = new ArrayList<>(expected.size());
      final boolean supportsDeltas = indexType == IndexType.CAS || indexType == IndexType.VALIDTIME;
      final Set<ByteKey> membership = supportsDeltas
          ? new HashSet<>(expected)
          : expected;
      final Set<ByteKey> emptyBases = supportsDeltas
          ? emptyPostingBases(reader, physical, membership)
          : Set.of();
      for (int i = 0; i < physical.size(); i++) {
        final ByteKey key = physical.get(i);
        // Delta slots participate in the physical ordering even though they are not extra chunks.
        if (i > 0 && physical.get(i - 1).compareTo(key) >= 0) {
          throw new PropertyViolation(check,
              "slot " + i + " (" + key + ") does not sort above slot " + (i - 1) + " (" + physical.get(i - 1) + ")");
        }
        if (supportsDeltas && !membership.contains(key) && key.bytes.length > PostingDeltas.SUFFIX_BYTES) {
          final long suffix = HOTKeySerializer.readChunkIdx(key.bytes, 0, key.bytes.length) & 0xFFFFFFFFL;
          if (PostingDeltas.isDelta(suffix)
              && suffix <= (PostingDeltas.suffix(PostingDeltas.MAX_SEQ, true) & 0xFFFFFFFFL)) {
            final ByteKey base = new ByteKey(Arrays.copyOf(key.bytes, key.bytes.length - PostingDeltas.SUFFIX_BYTES));
            // Establish the logical boundary through the reference, not a chunk trailer's high bit.
            // A full unsigned chunk index is a base key, and unrelated keys must still fail below.
            if ((membership.contains(base) || emptyBases.contains(base))
                && (HOTKeySerializer.readChunkIdx(base.bytes, 0, base.bytes.length)
                    & 0xFFFFFFFFL) <= PostingDeltas.MAX_CHUNK_IDX) {
              continue;
            }
          }
        }
        if (!emptyBases.contains(key)) {
          chunks.add(key);
        }
      }
      compareSlots(check, chunks, expected);
    }

    private Set<ByteKey> emptyPostingBases(final StorageEngineReader reader, final List<ByteKey> physical,
        final Set<ByteKey> expected) {
      final Set<ByteKey> emptyBases = new HashSet<>();
      final Map<ByteKey, long[]> postingsByPrefix = new HashMap<>();
      final PostingLookup<K> lookup = readerLookup(reader);
      for (final ByteKey key : physical) {
        final int prefixLength = logicalKeyLength(key.bytes);
        if (key.bytes.length != prefixLength + HOTKeySerializer.CHUNK_IDX_BYTES || expected.contains(key)) {
          continue;
        }
        // An append-only removal may empty a chunk before its next fold. Require the public
        // posting view to contain no node keys in that independently absent reference chunk.
        final long chunk = HOTKeySerializer.readChunkIdx(key.bytes, 0, key.bytes.length) & 0xFFFFFFFFL;
        final ByteKey prefix = new ByteKey(Arrays.copyOf(key.bytes, prefixLength));
        long[] nodeKeys = postingsByPrefix.get(prefix);
        if (nodeKeys == null) {
          final NodeReferences refs = lookup.get(deserializePrefix(key.bytes, prefixLength));
          nodeKeys = refs == null
              ? new long[0]
              : refs.toSortedArray();
          postingsByPrefix.put(prefix, nodeKeys);
        }
        final int found = Arrays.binarySearch(nodeKeys, chunk << 16);
        final int first = found >= 0
            ? found
            : -found - 1;
        final boolean empty = first == nodeKeys.length || (nodeKeys[first] >>> 16) != chunk;
        if (empty) {
          emptyBases.add(key);
        }
      }
      return emptyBases;
    }

    private SortedSet<ByteKey> expectedSlots(final Map<ByteKey, Logical<K>> source) {
      final TreeSet<ByteKey> slots = new TreeSet<>();
      for (final Map.Entry<ByteKey, Logical<K>> entry : source.entrySet()) {
        final byte[] prefix = entry.getKey().bytes;
        for (final int chunk : entry.getValue().chunks) {
          final byte[] composite = Arrays.copyOf(prefix, prefix.length + HOTKeySerializer.CHUNK_IDX_BYTES);
          HOTKeySerializer.writeChunkIdxBE(composite, prefix.length, chunk);
          slots.add(new ByteKey(composite));
        }
      }
      return slots;
    }

    /**
     * The logical iterator must present the reference's keys in order, each with its exact postings.
     */
    private void compareIterator(final Iterator<? extends Map.Entry<K, NodeReferences>> iterator,
        final Map<ByteKey, Logical<K>> expected) {
      final Iterator<Map.Entry<ByteKey, Logical<K>>> reference = expected.entrySet().iterator();
      int position = 0;
      while (iterator.hasNext()) {
        final Map.Entry<K, NodeReferences> actual = iterator.next();
        if (!reference.hasNext()) {
          throw new PropertyViolation("reader-iterator-extra",
              "iterator yields a " + position + "th logical key but the reference holds " + expected.size());
        }
        final Map.Entry<ByteKey, Logical<K>> wanted = reference.next();
        final ByteKey actualPrefix = prefixKey(actual.getKey());
        if (!actualPrefix.equals(wanted.getKey())) {
          throw new PropertyViolation("reader-iterator-order",
              "logical key " + position + " is " + actualPrefix + ", reference expects " + wanted.getKey());
        }
        final long[] wantedArray = wanted.getValue().sortedNodeKeys();
        final long[] actualArray = actual.getValue().toSortedArray();
        if (!Arrays.equals(wantedArray, actualArray)) {
          throw new PropertyViolation("reader-iterator-postings",
              "postings of " + actualPrefix + ": " + describe(actualArray) + " vs reference " + describe(wantedArray));
        }
        position++;
      }
      if (reference.hasNext()) {
        throw new PropertyViolation("reader-iterator-missing", "iterator ended after " + position
            + " logical keys, reference holds " + expected.size() + "; first missing " + reference.next().getKey());
      }
    }

    /** Every key the reference holds must answer exactly what the reference holds. */
    private void checkEveryLookup(final PostingLookup<K> lookup, final Map<ByteKey, Logical<K>> expected) {
      for (final Map.Entry<ByteKey, Logical<K>> entry : expected.entrySet()) {
        checkLookup(lookup, entry.getKey(), entry.getValue().key, expected);
      }
    }

    private void sampleLookups(final PostingLookup<K> lookup, final Map<ByteKey, Logical<K>> expected,
        final int sample) {
      if (expected.isEmpty()) {
        return;
      }
      final int size = expected.size();
      final int count = Math.min(sample, size);
      final int stride = Math.max(1, size / count);
      final Iterator<Map.Entry<ByteKey, Logical<K>>> iterator = expected.entrySet().iterator();
      int index = 0;
      final int offset = sampleCursor++ % stride;
      while (iterator.hasNext()) {
        final Map.Entry<ByteKey, Logical<K>> entry = iterator.next();
        if ((index++ - offset) % stride == 0) {
          checkLookup(lookup, entry.getKey(), entry.getValue().key, expected);
        }
      }
    }

    private void checkLookup(final PostingLookup<K> lookup, final ByteKey prefix, final K key,
        final Map<ByteKey, Logical<K>> expected) {
      final Logical<K> logical = expected.get(prefix);
      final NodeReferences actual = lookup.get(key);
      if (logical == null) {
        if (actual != null && actual.cardinality() != 0) {
          throw new PropertyViolation("lookup-absent", "key " + prefix
              + " has no postings in the reference but the index answers " + describe(actual.toSortedArray()));
        }
        return;
      }
      final long[] wanted = logical.sortedNodeKeys();
      if (actual == null) {
        throw new PropertyViolation("lookup-missing",
            "key " + prefix + " answers nothing, reference holds " + describe(wanted));
      }
      final long[] got = actual.toSortedArray();
      if (!Arrays.equals(wanted, got)) {
        throw new PropertyViolation("lookup-postings",
            "key " + prefix + " answers " + describe(got) + ", reference holds " + describe(wanted));
      }
    }
  }

  /** CAS, NAME and VALIDTIME: a {@link HOTIndexWriter} over a {@link HOTKeySerializer}. */
  private static final class SerializedKeyDriver<K extends Comparable<? super K>> extends PostingDriver<K> {
    private final HOTKeySerializer<K> serializer;
    private final Function<Op, K> keyFunction;
    private @Nullable HOTIndexWriter<K> hotWriter;

    SerializedKeyDriver(final IndexType indexType, final int indexNumber, final HOTKeySerializer<K> serializer,
        final Function<Op, K> keyFunction, final boolean exhaustive) {
      super(indexType, indexNumber, exhaustive);
      this.serializer = serializer;
      this.keyFunction = keyFunction;
    }

    @Override
    public void open(final StorageEngineWriter storageEngineWriter) {
      hotWriter = HOTIndexWriter.create(storageEngineWriter, serializer, indexType, indexNumber);
    }

    @Override
    public HOTIndexWriter<K> writer() {
      return Objects.requireNonNull(hotWriter, "posting driver must be opened before use");
    }

    @Override
    K keyOf(final Op op) {
      return keyFunction.apply(op);
    }

    @Override
    int maxPrefixLength(final K key) {
      return serializer.maxSerializedLength(key);
    }

    @Override
    int serializePrefix(final K key, final byte[] dest) {
      return serializer.serialize(key, dest, 0);
    }

    @Override
    int logicalKeyLength(final byte[] storedKey) {
      return serializer.logicalKeyLength(storedKey, 0, storedKey.length);
    }

    @Override
    K deserializePrefix(final byte[] storedKey, final int prefixLength) {
      return serializer.deserialize(storedKey, 0, prefixLength);
    }

    @Override
    void writerPut(final K key, final long nodeKey) {
      writer().indexNodeKey(key, nodeKey);
    }

    @Override
    boolean writerRemove(final K key, final long nodeKey) {
      return writer().remove(key, nodeKey);
    }

    @Override
    PostingLookup<K> writerLookup() {
      final HOTIndexWriter<K> writer = writer();
      return new PostingLookup<>() {
        @Override
        public @Nullable NodeReferences get(final K key) {
          return writer.get(key, SearchMode.EQUAL);
        }

        @Override
        public @Nullable Iterator<? extends Map.Entry<K, NodeReferences>> iterator() {
          return null;
        }
      };
    }

    @Override
    PostingLookup<K> readerLookup(final StorageEngineReader reader) {
      final HOTIndexReader<K> hotReader = HOTIndexReader.create(reader, serializer, indexType, indexNumber);
      return new PostingLookup<>() {
        @Override
        public @Nullable NodeReferences get(final K key) {
          return hotReader.get(key, SearchMode.EQUAL);
        }

        @Override
        public Iterator<? extends Map.Entry<K, NodeReferences>> iterator() {
          return hotReader.iterator();
        }
      };
    }
  }

  /** PATH: the primitive-long writer. */
  private static final class LongKeyDriver extends PostingDriver<Long> {
    private @Nullable HOTLongIndexWriter hotWriter;

    LongKeyDriver(final int indexNumber, final boolean exhaustive) {
      super(IndexType.PATH, indexNumber, exhaustive);
    }

    @Override
    public void open(final StorageEngineWriter storageEngineWriter) {
      hotWriter = HOTLongIndexWriter.create(storageEngineWriter, IndexType.PATH, indexNumber);
    }

    @Override
    public HOTLongIndexWriter writer() {
      return Objects.requireNonNull(hotWriter, "posting driver must be opened before use");
    }

    @Override
    Long keyOf(final Op op) {
      return op.k1;
    }

    @Override
    int maxPrefixLength(final Long key) {
      return HOTLongKeySerializer.SERIALIZED_SIZE;
    }

    @Override
    int serializePrefix(final Long key, final byte[] dest) {
      return PathKeySerializer.INSTANCE.serialize(key, dest, 0);
    }

    @Override
    int logicalKeyLength(final byte[] storedKey) {
      return HOTLongKeySerializer.SERIALIZED_SIZE;
    }

    @Override
    Long deserializePrefix(final byte[] storedKey, final int prefixLength) {
      return PathKeySerializer.INSTANCE.deserialize(storedKey, 0, prefixLength);
    }

    @Override
    void writerPut(final Long key, final long nodeKey) {
      writer().indexNodeKey(key, nodeKey);
    }

    @Override
    boolean writerRemove(final Long key, final long nodeKey) {
      return writer().remove(key, nodeKey);
    }

    @Override
    PostingLookup<Long> writerLookup() {
      final HOTLongIndexWriter writer = writer();
      return new PostingLookup<>() {
        @Override
        public @Nullable NodeReferences get(final Long key) {
          return writer.get(key, SearchMode.EQUAL);
        }

        @Override
        public @Nullable Iterator<? extends Map.Entry<Long, NodeReferences>> iterator() {
          return null;
        }
      };
    }

    @Override
    PostingLookup<Long> readerLookup(final StorageEngineReader reader) {
      final HOTLongIndexReader hotReader = HOTLongIndexReader.create(reader, IndexType.PATH, indexNumber);
      return new PostingLookup<>() {
        @Override
        public @Nullable NodeReferences get(final Long key) {
          return hotReader.get(key, SearchMode.EQUAL);
        }

        @Override
        public Iterator<? extends Map.Entry<Long, NodeReferences>> iterator() {
          return hotReader.iterator();
        }
      };
    }
  }

  // ===== projection store =====

  /**
   * The projection slot store: raw blobs under long slot keys, inline up to 512 bytes and spilled to
   * a side-map segment page above that, replaced in place and tombstoned.
   */
  private static final class ProjectionDriver implements Driver {
    private final int indexNumber;
    /** Compare every slot's bytes rather than a rotating sample (the default lane). */
    private final boolean exhaustive;
    private TreeMap<ByteKey, byte[]> model = new TreeMap<>();
    private @Nullable ProjectionIndexHOTStorage storage;
    private int sampleCursor;
    private int storedKeys;
    private int height;

    ProjectionDriver(final int indexNumber, final boolean exhaustive) {
      this.indexNumber = indexNumber;
      this.exhaustive = exhaustive;
    }

    @Override
    public int storedKeys() {
      return storedKeys;
    }

    @Override
    public int height() {
      return height;
    }

    private void noteValidation(final HOTInvariantValidator.Result result) {
      result.assertOk();
      storedKeys = result.storedKeyCount();
      height = Math.max(height, result.observedHeight());
    }

    @Override
    public void open(final StorageEngineWriter storageEngineWriter) {
      storage = new ProjectionIndexHOTStorage(storageEngineWriter, indexNumber);
    }

    @Override
    public ProjectionIndexHOTStorage writer() {
      return Objects.requireNonNull(storage, "projection driver must be opened before use");
    }

    @Override
    public void apply(final Op op) {
      final ProjectionIndexHOTStorage storage = writer();
      final long slotKey = op.k1;
      if (op.isPut()) {
        final byte[] value = blobBytes(op.k2, (int) op.k3);
        storage.putBlob(slotKey, value);
        model.put(slotKeyBytes(slotKey), value);
      } else {
        storage.tombstoneBlob(slotKey);
        model.remove(slotKeyBytes(slotKey));
      }
    }

    @Override
    public Object snapshot() {
      return new TreeMap<>(model);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void restore(final Object snapshot) {
      model = new TreeMap<>((TreeMap<ByteKey, byte[]>) snapshot);
    }

    @Override
    public void verifyWriterSide(final Op lastOp, final boolean full) {
      checkBlob(slotKeyBytes(lastOp.k1), writer().getBlob(lastOp.k1), model);
      if (full) {
        verifyWriterStructure();
      }
    }

    @Override
    public void verifyWriterStructure() {
      final ProjectionIndexHOTStorage storage = writer();
      final StorageEngineReader reader = storage.getStorageEngineReader();
      final PageReference root = storage.getRootReference();
      noteValidation(HOTInvariantValidator.validate(root, reader));
      compareSlots("writer-slot-walk", liveSlotKeys(reader, root, false), new TreeSet<>(model.keySet()));
      if (exhaustive) {
        checkEveryBlob(model, slot -> storage.getBlob(slot));
      } else {
        sampleBlobs(model, slot -> storage.getBlob(slot));
      }
    }

    @Override
    @SuppressWarnings("unchecked")
    public void verifyRevision(final StorageEngineReader reader, final Object snapshot, final boolean exact) {
      final TreeMap<ByteKey, byte[]> expected = (TreeMap<ByteKey, byte[]>) snapshot;
      final PageReference root = HOTInvariantValidator.resolveRootRef(reader, IndexType.PROJECTION, indexNumber);
      noteValidation(root == null
          ? new HOTInvariantValidator.Result(List.of(), 0, 0)
          : HOTInvariantValidator.validate(root, reader));
      compareSlots("reader-slot-walk", liveSlotKeys(reader, root, false), new TreeSet<>(expected.keySet()));
      final Function<Long, byte @Nullable []> read =
          slot -> ProjectionIndexHOTStorage.readBlob(reader, indexNumber, slot);
      if (exact) {
        checkEveryBlob(expected, read);
      } else {
        sampleBlobs(expected, read);
      }
    }

    /** Every slot the reference holds must read back exactly the reference's bytes. */
    private static void checkEveryBlob(final Map<ByteKey, byte[]> expected,
        final Function<Long, byte @Nullable []> read) {
      for (final ByteKey key : expected.keySet()) {
        checkBlob(key, read.apply(slotKeyOf(key)), expected);
      }
    }

    private void sampleBlobs(final Map<ByteKey, byte[]> expected, final Function<Long, byte @Nullable []> read) {
      if (expected.isEmpty()) {
        return;
      }
      final int size = expected.size();
      final int stride = Math.max(1, size / Math.min(LOOKUP_SAMPLE, size));
      final int offset = sampleCursor++ % stride;
      int index = 0;
      for (final ByteKey key : expected.keySet()) {
        if ((index++ - offset) % stride == 0) {
          checkBlob(key, read.apply(slotKeyOf(key)), expected);
        }
      }
    }

    private static void checkBlob(final ByteKey key, final byte @Nullable [] actual,
        final Map<ByteKey, byte[]> expected) {
      final byte[] wanted = expected.get(key);
      if (wanted == null) {
        if (actual != null) {
          throw new PropertyViolation("blob-absent",
              "slot " + key + " is tombstoned in the reference but reads " + actual.length + " bytes");
        }
        return;
      }
      if (actual == null) {
        throw new PropertyViolation("blob-missing",
            "slot " + key + " reads nothing, reference holds " + wanted.length + " bytes");
      }
      if (!Arrays.equals(wanted, actual)) {
        throw new PropertyViolation("blob-bytes", "slot " + key + " reads " + actual.length
            + " bytes that differ from the " + wanted.length + " reference bytes");
      }
    }

    private static ByteKey slotKeyBytes(final long slotKey) {
      final byte[] bytes = new byte[HOTLongKeySerializer.SERIALIZED_SIZE];
      PathKeySerializer.INSTANCE.serialize(slotKey, bytes, 0);
      return new ByteKey(bytes);
    }

    private static long slotKeyOf(final ByteKey key) {
      return PathKeySerializer.INSTANCE.deserialize(key.bytes, 0, key.bytes.length);
    }

    static byte[] blobBytes(final long seed, final int length) {
      final byte[] bytes = new byte[length];
      new SplittableRandom(seed * 0x9E3779B97F4A7C15L + length).nextBytes(bytes);
      return bytes;
    }
  }

  // ===== shared checks =====

  /** The live slot keys of the trie under {@code root}, in walk order; tombstones are skipped. */
  private static List<ByteKey> liveSlotKeys(final StorageEngineReader reader, final @Nullable PageReference root,
      final boolean postingIndex) {
    final List<ByteKey> keys = new ArrayList<>();
    if (root == null) {
      return keys;
    }
    try (HOTTrieReader trie = new HOTTrieReader(reader); HOTRangeCursor cursor = trie.range(root, null, null)) {
      while (cursor.hasNext()) {
        final HOTRangeCursor.Entry entry = cursor.next();
        final long valueLength = entry.value().byteSize();
        final boolean tombstone = postingIndex
            ? valueLength == 1 && entry.value().get(ValueLayout.JAVA_BYTE, 0) == POSTING_TOMBSTONE
            : valueLength == 0;
        if (!tombstone) {
          keys.add(new ByteKey(entry.key().toArray(ValueLayout.JAVA_BYTE)));
        }
      }
    }
    return keys;
  }

  private static void compareSlots(final String check, final List<ByteKey> actual, final SortedSet<ByteKey> expected) {
    final Iterator<ByteKey> reference = expected.iterator();
    for (int i = 0; i < actual.size(); i++) {
      final ByteKey key = actual.get(i);
      if (i > 0 && actual.get(i - 1).compareTo(key) >= 0) {
        throw new PropertyViolation(check,
            "slot " + i + " (" + key + ") does not sort above slot " + (i - 1) + " (" + actual.get(i - 1) + ")");
      }
      if (!reference.hasNext()) {
        throw new PropertyViolation(check,
            "slot " + i + " (" + key + ") is not in the reference, which holds " + expected.size() + " slots");
      }
      final ByteKey wanted = reference.next();
      if (!wanted.equals(key)) {
        throw new PropertyViolation(check, "slot " + i + " is " + key + ", reference expects " + wanted);
      }
    }
    if (reference.hasNext()) {
      throw new PropertyViolation(check, "walk ended after " + actual.size() + " slots, reference holds "
          + expected.size() + "; first missing " + reference.next());
    }
  }

  private static String describe(final long[] nodeKeys) {
    if (nodeKeys.length <= 6) {
      return Arrays.toString(nodeKeys);
    }
    return nodeKeys.length + " node keys [" + nodeKeys[0] + ".." + nodeKeys[nodeKeys.length - 1] + "]";
  }

  // ===== key functions shared by the generator and the drivers =====

  /**
   * CAS key from a stream operation: {@code k1} is the payload, {@code k2} packs the prefix length
   * (low byte), the number of payload hex digits (next byte) and the type code (next byte: 0 string,
   * 1 integer), {@code k3} the path node key.
   */
  static CASValue casKey(final Op op) {
    final int typeCode = (int) (op.k2 >>> 16) & 0xFF;
    if (typeCode == 1) {
      return new CASValue(new Int32((int) op.k1), Type.INT, op.k3);
    }
    return new CASValue(new Str(patternedString(op.k1, op.k2)), Type.STR, op.k3);
  }

  static QNm nameKey(final Op op) {
    return new QNm(patternedString(op.k1, op.k2));
  }

  /**
   * A run of {@code x}s of the packed prefix length followed by the low packed-width hex digits of
   * the payload.
   */
  static String patternedString(final long payload, final long packed) {
    final int prefixLength = (int) (packed & 0xFF);
    final int width = Math.max(1, Math.min(16, (int) ((packed >>> 8) & 0xFF)));
    final String hex = Long.toHexString(payload);
    final StringBuilder sb = new StringBuilder(prefixLength + width);
    for (int i = 0; i < prefixLength; i++) {
      sb.append('x');
    }
    for (int i = width - hex.length(); i > 0; i--) {
      sb.append('0');
    }
    sb.append(hex, Math.max(0, hex.length() - width), hex.length());
    return sb.toString();
  }

  // ===== stream generation =====

  private enum Shape {
    ASCENDING, DESCENDING, CLUSTERED, SPARSE_PARTIAL, PREFIX_TRAILING, RANDOM
  }

  /**
   * Generates one case's stream. Phases of a few dozen operations each pick a key shape, a posting
   * layout (one chunk growing by bytes, or node keys spread over chunks) and a share of removals and
   * revisits; commits follow a per-case cadence, and some commits are followed by a revert or a cold
   * reopen. Live keys are tracked so removals and revisits hit what the index holds.
   */
  static final class StreamGenerator {
    private final Kind kind;
    private final SplittableRandom random;
    private final int opCount;
    private final List<long[]> live = new ArrayList<>();
    private final List<List<long[]>> liveAtRevision = new ArrayList<>();
    private int revisions;

    StreamGenerator(final Kind kind, final long seed, final int opCount) {
      if (opCount <= 0) {
        throw new IllegalArgumentException("a stream needs a positive work budget: " + opCount);
      }
      this.kind = kind;
      this.random = new SplittableRandom(seed);
      this.opCount = opCount;
    }

    List<Op> generate() {
      liveAtRevision.add(List.of());
      final List<Op> ops = new ArrayList<>(opCount + 16);
      final int cadenceScale = switch (random.nextInt(4)) {
        case 0 -> 3;
        case 1 -> 24;
        case 2 -> 160;
        default -> 900;
      };
      int untilCommit = nextCadence(cadenceScale);
      int work = 0;
      while (work < opCount) {
        final Phase phase = newPhase();
        for (int i = 0; i < phase.length && work < opCount; i++) {
          final Op op = nextMutation(phase);
          ops.add(op);
          // A bulk run of node keys costs the writer what a run of single puts would; budget it so.
          work += Math.max(1, op.n / 100);
          if (--untilCommit <= 0) {
            commit(ops);
            untilCommit = nextCadence(cadenceScale);
            final double roll = random.nextDouble();
            if (roll < 0.08 && revisions >= 1) {
              // Mostly a recent revision, so the trie keeps its accumulated structure; now and then
              // any revision at all.
              final int revision = random.nextInt(16) == 0
                  ? random.nextInt(revisions + 1)
                  : revisions - 1 - random.nextInt(Math.min(revisions, 3));
              ops.add(Op.revert(revision));
              live.clear();
              live.addAll(liveAtRevision.get(revision));
            } else if (roll < 0.20) {
              ops.add(Op.REOPEN_OP);
            }
          }
        }
      }
      commit(ops);
      ops.add(Op.REOPEN_OP);
      return ops;
    }

    private void commit(final List<Op> ops) {
      ops.add(Op.COMMIT_OP);
      revisions++;
      liveAtRevision.add(new ArrayList<>(live));
    }

    private int nextCadence(final int scale) {
      return Math.max(1, scale / 2 + random.nextInt(scale + 1));
    }

    private final class Phase {
      final Shape shape;
      final int length;
      final double removeShare;
      final double revisitShare;
      final boolean denseChunk;
      final boolean bulkPostings;
      final int chunkBase;
      final int chunkSpan;
      final long[] alphabet;
      final long[] centers;
      final long base;
      final byte store;
      final boolean bothStores;
      final int endpointSpan;
      final boolean integerType;
      final int[] bitPositions;
      final List<long[]> hotSet = new ArrayList<>(4);
      long counter;

      Phase() {
        final double shapeRoll = random.nextDouble();
        shape = shapeRoll < 0.30
            ? Shape.SPARSE_PARTIAL
            : shapeRoll < 0.50
                ? Shape.PREFIX_TRAILING
                : shapeRoll < 0.62
                    ? Shape.ASCENDING
                    : shapeRoll < 0.74
                        ? Shape.DESCENDING
                        : shapeRoll < 0.88
                            ? Shape.CLUSTERED
                            : Shape.RANDOM;
        length = 20 + random.nextInt(130);
        removeShare = switch (random.nextInt(5)) {
          case 0, 1 -> 0.0;
          case 2 -> 0.15;
          case 3 -> 0.3;
          default -> 0.8;
        };
        revisitShare = switch (random.nextInt(4)) {
          case 0, 1 -> 0.0;
          case 2 -> 0.1;
          default -> 0.6;
        };
        denseChunk = random.nextBoolean();
        bulkPostings = kind != Kind.PROJECTION && random.nextInt(10) < 4;
        chunkBase = random.nextInt(4);
        chunkSpan = 1 + random.nextInt(8);
        alphabet = new long[2 + random.nextInt(4)];
        for (int i = 0; i < alphabet.length; i++) {
          alphabet[i] = random.nextInt(256);
        }
        centers = new long[3];
        for (int i = 0; i < centers.length; i++) {
          centers[i] = random.nextInt(1 << 20);
        }
        base = random.nextLong();
        store = (byte) random.nextInt(2);
        bothStores = random.nextInt(4) == 0;
        endpointSpan = switch (random.nextInt(3)) {
          case 0 -> 4;
          case 1 -> 64;
          default -> 4096;
        };
        integerType = random.nextInt(5) == 0;
        bitPositions = new int[3 + random.nextInt(4)];
        for (int i = 0; i < bitPositions.length; i++) {
          bitPositions[i] = random.nextInt(44);
        }
        counter = random.nextInt(1 << 16);
      }
    }

    private Phase newPhase() {
      return new Phase();
    }

    private Op nextMutation(final Phase phase) {
      final double roll = random.nextDouble();
      if (!live.isEmpty() && roll < phase.removeShare) {
        final long[] victim = live.remove(random.nextInt(live.size()));
        phase.hotSet.remove(victim);
        return victim[4] > 1
            ? Op.removeMany(victim[0], victim[1], victim[2], victim[3], (int) victim[4])
            : Op.remove(victim[0], victim[1], victim[2], victim[3]);
      }
      if (!live.isEmpty() && roll < phase.removeShare + phase.revisitShare) {
        return revisit(phase);
      }
      final long[] key = freshKey(phase);
      if (phase.bulkPostings) {
        final int count = 100 + random.nextInt(2_400);
        final long[] tuple = {key[0], key[1], key[2], bulkBase(phase, count), count};
        live.add(tuple);
        if (phase.hotSet.size() < 4) {
          phase.hotSet.add(tuple);
        }
        return Op.putMany(tuple[0], tuple[1], tuple[2], tuple[3], count);
      }
      final long[] tuple = {key[0], key[1], key[2], kind == Kind.PROJECTION
          ? 0L
          : nodeKey(phase), 1L};
      live.add(tuple);
      if (phase.hotSet.size() < 4) {
        phase.hotSet.add(tuple);
      }
      return Op.put(tuple[0], tuple[1], tuple[2], tuple[3]);
    }

    /** The first of {@code count} consecutive node keys inside one chunk of the phase's layout. */
    private long bulkBase(final Phase phase, final int count) {
      final long chunk = phase.denseChunk
          ? phase.chunkBase
          : phase.chunkBase + random.nextInt(phase.chunkSpan);
      return (chunk << 16) | random.nextInt((1 << 16) - count * BULK_STRIDE);
    }

    private Op revisit(final Phase phase) {
      final long[] source = !phase.hotSet.isEmpty() && random.nextInt(3) != 0
          ? phase.hotSet.get(random.nextInt(phase.hotSet.size()))
          : live.get(random.nextInt(live.size()));
      if (kind == Kind.PROJECTION) {
        // Replace the blob: a new seed and usually a new size class, so the slot grows or shrinks.
        final long[] tuple = {source[0], random.nextLong(), blobLength(phase), 0L, 1L};
        live.removeIf(candidate -> candidate[0] == source[0]);
        live.add(tuple);
        return Op.put(tuple[0], tuple[1], tuple[2], tuple[3]);
      }
      if (phase.bulkPostings) {
        // A run of node keys in another chunk of the same key: a second slot of several KiB.
        final int count = 50 + random.nextInt(1_000);
        final long[] tuple = {source[0], source[1], source[2], bulkBase(phase, count), count};
        live.add(tuple);
        return Op.putMany(tuple[0], tuple[1], tuple[2], tuple[3], count);
      }
      // Another node key in the same chunk grows that chunk's bitmap in place.
      final long nodeKey = (source[3] & ~0xFFFFL) | random.nextInt(1 << 16);
      final long[] tuple = {source[0], source[1], source[2], nodeKey, 1L};
      live.add(tuple);
      return Op.put(tuple[0], tuple[1], tuple[2], tuple[3]);
    }

    private long nodeKey(final Phase phase) {
      final long chunk = phase.denseChunk
          ? phase.chunkBase
          : phase.chunkBase + random.nextInt(phase.chunkSpan);
      return (chunk << 16) | random.nextInt(1 << 16);
    }

    private long[] freshKey(final Phase phase) {
      return switch (kind) {
        case VALIDTIME -> validTimeKey(phase);
        case CAS -> casKey(phase);
        case NAME -> nameKey(phase);
        case PATH -> new long[] {pathKey(phase), 0L, 0L};
        case PROJECTION -> projectionKey(phase);
      };
    }

    private long[] validTimeKey(final Phase phase) {
      final long store = phase.bothStores
          ? random.nextInt(2)
          : phase.store;
      final long fork;
      final long endpoint;
      switch (phase.shape) {
        case SPARSE_PARTIAL -> {
          // The fork's most significant serialized byte is one of a few patterns; endpoints stay small.
          fork = (phase.alphabet[random.nextInt(phase.alphabet.length)] << 56) ^ Long.MIN_VALUE;
          endpoint = random.nextInt(phase.endpointSpan);
        }
        case PREFIX_TRAILING -> {
          fork = phase.base;
          endpoint = (phase.counter & ~0xFFFFL) | random.nextInt(random.nextBoolean()
              ? 256
              : 1 << 16);
        }
        case ASCENDING -> {
          fork = phase.base;
          endpoint = phase.counter++;
        }
        case DESCENDING -> {
          fork = phase.base;
          endpoint = phase.counter--;
        }
        case CLUSTERED -> {
          fork = (phase.alphabet[random.nextInt(phase.alphabet.length)] << 56) ^ Long.MIN_VALUE;
          endpoint = phase.centers[random.nextInt(phase.centers.length)] + random.nextInt(33) - 16;
        }
        default -> {
          fork = random.nextLong();
          endpoint = random.nextLong();
        }
      }
      return new long[] {store, fork, endpoint};
    }

    private long[] casKey(final Phase phase) {
      final long[] stringKey = stringKey(phase);
      final long typeCode = phase.integerType
          ? 1L
          : 0L;
      final long pathNodeKey = switch (random.nextInt(4)) {
        case 0 -> 1L;
        case 1 -> 2L;
        case 2 -> 3L;
        default -> 7L;
      };
      return new long[] {stringKey[0], stringKey[1] | (typeCode << 16), pathNodeKey};
    }

    private long[] nameKey(final Phase phase) {
      final long[] stringKey = stringKey(phase);
      return new long[] {stringKey[0], stringKey[1], 0L};
    }

    /** {@code {payload, prefixLength | width << 8}} for {@link #patternedString}. */
    private long[] stringKey(final Phase phase) {
      final long payload;
      final int prefixLength;
      final int width;
      switch (phase.shape) {
        case SPARSE_PARTIAL -> {
          // Sixteen hex digits that differ only at a few nibble positions.
          long value = phase.base;
          for (int i = 0; i < 3; i++) {
            final int nibble = phase.bitPositions[i % phase.bitPositions.length] & 0xF;
            value &= ~(0xFL << (nibble * 4));
            value |= (phase.alphabet[random.nextInt(phase.alphabet.length)] & 0xFL) << (nibble * 4);
          }
          payload = value;
          prefixLength = random.nextInt(8);
          width = 16;
        }
        case PREFIX_TRAILING -> {
          payload = random.nextInt(random.nextBoolean()
              ? 16
              : 256);
          prefixLength = 60 + random.nextInt(170);
          width = payload < 16
              ? 1
              : 2;
        }
        case ASCENDING -> {
          payload = phase.counter++;
          prefixLength = random.nextInt(4);
          width = 8;
        }
        case DESCENDING -> {
          payload = phase.counter--;
          prefixLength = random.nextInt(4);
          width = 8;
        }
        case CLUSTERED -> {
          payload = phase.centers[random.nextInt(phase.centers.length)] + random.nextInt(33) - 16;
          prefixLength = random.nextInt(4);
          width = 8;
        }
        default -> {
          payload = random.nextLong();
          prefixLength = random.nextInt(32);
          width = 1 + random.nextInt(16);
        }
      }
      return new long[] {payload, prefixLength | ((long) width << 8)};
    }

    private long pathKey(final Phase phase) {
      return switch (phase.shape) {
        case SPARSE_PARTIAL -> {
          long value = 0L;
          for (final int bit : phase.bitPositions) {
            if (random.nextBoolean()) {
              value |= 1L << bit;
            }
          }
          yield value | random.nextInt(4);
        }
        case PREFIX_TRAILING -> (phase.base & ~0xFFL) | random.nextInt(256);
        case ASCENDING -> phase.counter++;
        case DESCENDING -> phase.counter--;
        case CLUSTERED -> phase.centers[random.nextInt(phase.centers.length)] + random.nextInt(33) - 16;
        default -> random.nextLong();
      };
    }

    private long[] projectionKey(final Phase phase) {
      final long rowGroup = switch (phase.shape) {
        case SPARSE_PARTIAL -> {
          long value = 0L;
          for (final int bit : phase.bitPositions) {
            if (random.nextBoolean()) {
              value |= 1L << (bit % 23);
            }
          }
          yield 1L + value;
        }
        case PREFIX_TRAILING -> 1L + ((phase.base & 0x7FFF00L) | random.nextInt(256));
        case ASCENDING -> 1L + (phase.counter++ & 0x7FFFFFL);
        case DESCENDING -> 1L + (Math.abs(phase.counter--) & 0x7FFFFFL);
        case CLUSTERED ->
          1L + Math.max(0L, phase.centers[random.nextInt(phase.centers.length)] + random.nextInt(33) - 16);
        default -> 1L + random.nextInt(1 << 24);
      };
      final long slotKind = random.nextInt(9);
      final long slotKey = (rowGroup << 16) | slotKind;
      return new long[] {slotKey, random.nextLong(), blobLength(phase)};
    }

    private long blobLength(final Phase phase) {
      final double roll = random.nextDouble();
      if (phase.denseChunk && roll < 0.6) {
        return 513L + random.nextInt(2_000);
      }
      if (roll < 0.5) {
        return 1L + random.nextInt(64);
      }
      if (roll < 0.85) {
        return 200L + random.nextInt(313);
      }
      return 513L + random.nextInt(2_000);
    }
  }
}
