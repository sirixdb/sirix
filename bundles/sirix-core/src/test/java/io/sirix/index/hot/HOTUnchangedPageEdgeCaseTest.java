/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.StorageEngineReader;
import io.sirix.cache.Allocators;
import io.sirix.cache.Cache;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.hot.HOTCommittedPages.StoredPage;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.io.IOStorage;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-313 at the edges of a leaf's life: every restore window, a leaf that is passed before or
 * after it changes, a chain that is full, and every way a transaction can end.
 *
 * <p>
 * The keys of {@link #RUN} fill several leaves whose nodes discriminate the low bits only. A key
 * {@link #beside} the run agrees with one of its keys except in a higher bit: its descent ends at a
 * leaf of the run, and it does not belong there. That leaf is the <em>passed</em> leaf of these
 * tests. {@link HOTIndexHistory} checks at every commit which pages were stored.
 * </p>
 */
@Verifies("TXN-313")
final class HOTUnchangedPageEdgeCaseTest {

  private static final long RUN_START = 5L << 20;
  private static final int RUN_LENGTH = 1_300;
  private static final long[] RUN = LongStream.range(RUN_START, RUN_START + RUN_LENGTH).toArray();
  private static final long TWO_LEVELS_START = 1L << 24;
  private static final int[] WINDOWS = {1, 2, 3, 8};

  @TempDir
  Path temporaryDirectory;

  private int framesBefore;

  /**
   * The first store of a process sets up the allocator and the buffers that live as long as the
   * process.
   */
  @BeforeAll
  static void firstStore(@TempDir final Path directory) {
    try (HOTIndexHistory history =
        new HOTIndexHistory(directory.resolve("database"), HOTIndexKind.PATH, VersioningType.FULL, 3)) {
      history.put(RUN_START, 1);
      history.commit();
    }
  }

  @BeforeEach
  void countFrames() {
    Databases.clearGlobalCaches();
    framesBefore = liveFrames();
  }

  /**
   * Whatever an operation built and did not use, a copy or a leaf of a declined structure, it gave
   * back.
   */
  @AfterEach
  void noFrameIsLeft() {
    Databases.clearGlobalCaches();
    assertEquals(framesBefore, liveFrames(), "frames nobody releases any more");
  }

  /** The frames in use, all of which belong to somebody. */
  private static int liveFrames() {
    final FrameSlotAllocator allocator = assertInstanceOf(FrameSlotAllocator.class, Allocators.getInstance());
    int frames = 0;
    for (int bytes = 4096; bytes <= HOTLeafPage.DEFAULT_SIZE; bytes <<= 1) {
      frames += allocator.liveSlotCount(FrameSlotAllocator.indexForSize(bytes));
    }
    return frames;
  }

  /**
   * The key of the run at {@code index} with a bit flipped; every kind tells keys apart up to bit 27.
   */
  private static long beside(final int index, final int bit) {
    return RUN[index] ^ 1L << bit;
  }

  static Stream<Arguments> versioningsAndWindows() {
    final List<Arguments> arguments = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final int window : WINDOWS) {
        arguments.add(Arguments.of(versioning, window));
      }
    }
    return arguments.stream();
  }

  static Stream<Arguments> kindsAndVersionings() {
    return HOTUnchangedPageCommitTest.kindsAndVersionings();
  }

  private HOTIndexHistory loaded(final HOTIndexKind kind, final VersioningType versioning, final int window) {
    final HOTIndexHistory history =
        new HOTIndexHistory(temporaryDirectory.resolve("database"), kind, versioning, window);
    history.load(LongStream.of(RUN).boxed().toList(), 1);
    history.commit();
    return history;
  }

  /** The leaves among {@code pages}. */
  private static List<StoredPage> leaves(final HOTCommittedPages pages) {
    return pages.all().stream().filter(StoredPage::leaf).toList();
  }

  /**
   * A leaf with a full or nearly full chain is passed in every one of the following commits. Its
   * oldest fragment would leave the window if the leaf took part in a commit. It takes no part.
   */
  @ParameterizedTest
  @MethodSource("versioningsAndWindows")
  void aPassedLeafKeepsItsChainHoweverManyRevisionsPass(final VersioningType versioning, final int window) {
    try (HOTIndexHistory history = loaded(HOTIndexKind.PATH, versioning, window)) {
      // Age the chain of the leaf that holds RUN[600]: one change of it for each revision.
      for (int i = 0; i < window; i++) {
        history.put(RUN[600], 2 + i);
        history.commit();
      }
      for (int i = 0; i < window + 2; i++) {
        final HOTCommittedPages before = history.pages();
        history.put(beside(600, 24 + i), 1);
        final HOTCommittedPages after = history.commit();
        assertTrue(leaves(before).stream().allMatch(leaf -> leaf.equals(after.at(leaf.offset()))),
            "every leaf of the run keeps its offset and its chain");
        assertEquals(1, after.storedSince(before).stream().filter(StoredPage::leaf).count(), "the new leaf alone");
      }
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  @ParameterizedTest
  @MethodSource("versioningsAndWindows")
  void aLeafThatChangedFirstAndIsPassedLaterIsStoredOnce(final VersioningType versioning, final int window) {
    try (HOTIndexHistory history = loaded(HOTIndexKind.PATH, versioning, window)) {
      final HOTCommittedPages before = history.pages();
      history.put(RUN[600], 2);
      history.put(beside(600, 24), 1);
      final HOTCommittedPages after = history.commit();
      assertEquals(2, after.storedSince(before).stream().filter(StoredPage::leaf).count(),
          "the changed leaf and the new leaf");
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  @ParameterizedTest
  @MethodSource("versioningsAndWindows")
  void aLeafThatIsPassedFirstAndChangesLaterIsStoredOnce(final VersioningType versioning, final int window) {
    try (HOTIndexHistory history = loaded(HOTIndexKind.PATH, versioning, window)) {
      for (int round = 0; round < window + 1; round++) {
        final HOTCommittedPages before = history.pages();
        history.put(beside(600, 24 + round), 1);
        history.put(RUN[600], 2 + round);
        final HOTCommittedPages after = history.commit();
        assertEquals(2, after.storedSince(before).stream().filter(StoredPage::leaf).count(),
            "the changed leaf and the new leaf");
      }
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /** The operations that end without a change, for every kind of index. */
  @ParameterizedTest
  @MethodSource("kindsAndVersionings")
  void anEqualValueAndTheRemovalOfAnAbsentEntryStoreNothing(final HOTIndexKind kind, final VersioningType versioning) {
    try (HOTIndexHistory history = loaded(kind, versioning, 3)) {
      final HOTCommittedPages before = history.pages();
      // An id whose value lies in the leaf itself: a segment page of its own is replaced, not compared.
      history.put(RUN[601], 1);
      if (kind.postings) {
        history.remove(RUN[601], 9);
        history.remove(beside(601, 24), 1);
      }
      final HOTCommittedPages after = history.commit();
      assertEquals(List.of(), after.storedSince(before));
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  static Stream<Arguments> postingKindsAndVersionings() {
    return kindsAndVersionings().filter(arguments -> ((HOTIndexKind) arguments.get()[0]).postings);
  }

  /**
   * A posting chunk is stored as a list of up to 64 entries, as a bitmap beyond that, and as a
   * tombstone once its last entry is gone. Whether an entry is new does not depend on the form.
   */
  @ParameterizedTest
  @MethodSource("postingKindsAndVersionings")
  void aPostingIsNewOnceInEveryStoredFormOfItsChunk(final HOTIndexKind kind, final VersioningType versioning) {
    final long id = RUN[601];
    try (HOTIndexHistory history = loaded(kind, versioning, 3)) {
      for (int payload = 2; payload <= 63; payload++) {
        history.load(List.of(id), payload);
      }
      history.commit();
      for (int payload = 64; payload <= 67; payload++) {
        putChangesTheIndexOnce(history, id, payload);
      }
      final HOTCommittedPages before = history.pages();
      history.put(id, 68);
      history.put(id, 69);
      history.put(id, 69);
      assertFalse(history.commit().storedSince(before).isEmpty(), "two new postings in one transaction");
      for (int payload = 1; payload <= 69; payload++) {
        history.remove(id, payload);
      }
      history.commit();
      putChangesTheIndexOnce(history, id, 5);
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  private static void putChangesTheIndexOnce(final HOTIndexHistory history, final long id, final int payload) {
    final HOTCommittedPages before = history.pages();
    history.put(id, payload);
    final HOTCommittedPages after = history.commit();
    assertFalse(after.storedSince(before).isEmpty(), "posting " + payload + " is new");
    history.put(id, payload);
    assertEquals(List.of(), history.commit().storedSince(after), "posting " + payload + " is there already");
  }

  /**
   * A leaf holds up to 512 entries. The next key after (or before) the entries of a full leaf belongs
   * into it by its route, yet differs from all of them in one bit, so the split puts it alone on its
   * side. The full leaf does not change.
   */
  @ParameterizedTest
  @MethodSource("kindsAndVersionings")
  void aFullLeafStaysAsItIsWhenTheNextKeyPartsFromAllItsEntries(final HOTIndexKind kind,
      final VersioningType versioning) {
    final List<Long> ids = new ArrayList<>();
    LongStream.range(RUN_START, RUN_START + 512).forEach(ids::add);
    // The leaf before which a key goes, and a third run, so that the root tells the runs apart.
    LongStream.range(RUN_START + 4096 + 512, RUN_START + 4096 + 1024).forEach(ids::add);
    LongStream.range(RUN_START + 8192, RUN_START + 8192 + 8).forEach(ids::add);
    try (HOTIndexHistory history = new HOTIndexHistory(temporaryDirectory.resolve("database"), kind, versioning, 3)) {
      history.load(ids, 1);
      final HOTCommittedPages before = history.commit();
      history.put(RUN_START + 512, 1);
      history.put(RUN_START + 4096 + 511, 1);
      final HOTCommittedPages after = history.commit();
      if (kind == HOTIndexKind.PATH) {
        assertTrue(leaves(before).stream().allMatch(leaf -> leaf.equals(after.at(leaf.offset()))),
            "both full leaves keep their page");
        assertEquals(2, after.storedSince(before).stream().filter(StoredPage::leaf).count(), "a leaf for each new key");
      }
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  @ParameterizedTest
  @MethodSource("kindsAndVersionings")
  void aRolledBackPassLeavesNoTraceInTheNextCommit(final HOTIndexKind kind, final VersioningType versioning) {
    try (HOTIndexHistory history = loaded(kind, versioning, 3)) {
      final HOTCommittedPages before = history.pages();
      history.put(beside(600, 24), 1);
      history.put(RUN[1], 7);
      history.rollback();
      assertEquals(List.of(), history.commit().storedSince(before), "nothing is left of the rolled back work");
      history.put(beside(600, 25), 1);
      history.commit();
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  @ParameterizedTest
  @MethodSource("kindsAndVersionings")
  void aRevertedIndexNamesThePagesOfTheOldRevision(final HOTIndexKind kind, final VersioningType versioning) {
    try (HOTIndexHistory history = loaded(kind, versioning, 3)) {
      final int loaded = history.head();
      history.put(beside(600, 24), 1);
      history.put(RUN[600], 5);
      history.commit();
      history.revertTo(loaded);
      history.put(beside(600, 25), 1);
      final HOTCommittedPages reverted = history.commit();
      assertTrue(reverted.all().size() > 1);
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  @ParameterizedTest
  @MethodSource("kindsAndVersionings")
  void aTruncatedStoreGoesOnFromThePagesThatAreLeft(final HOTIndexKind kind, final VersioningType versioning) {
    try (HOTIndexHistory history = loaded(kind, versioning, 3)) {
      final int loaded = history.head();
      for (int i = 0; i < 3; i++) {
        history.put(beside(600, 24 + i), 1);
        history.put(RUN[600 + i], 5);
        history.commit();
      }
      history.truncateTo(loaded + 1);
      history.put(beside(600, 27), 1);
      history.commit();
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /**
   * The power fails after the pages of a commit reached the file and before the revision was
   * published. The leaf that commit passed is still the leaf of the last revision.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aCrashBeforeThePublicationKeepsThePassedLeaf(final VersioningType versioning) throws IOException {
    final Path source = temporaryDirectory.resolve("database");
    final Path crashed = temporaryDirectory.resolve("crashed");
    try (HOTIndexHistory first = loaded(HOTIndexKind.CAS, versioning, 2)) {
      first.put(RUN[600], 2);
      first.commit();
      first.close();
      copy(source, crashed);
      try (HOTIndexHistory lost = first.continueAt(source)) {
        lost.put(beside(600, 24), 1);
        lost.put(RUN[1], 4);
        lost.commit();
      }
      keepUnpublishedPages(source, crashed);
      try (HOTIndexHistory history = first.continueAt(crashed)) {
        history.verifyAllRevisions();
        final HOTCommittedPages before = history.pages();
        history.put(beside(600, 25), 1);
        final HOTCommittedPages after = history.commit();
        assertEquals(1, after.storedSince(before).stream().filter(StoredPage::leaf).count(), "the new leaf alone");
        history.reopen();
        history.verifyAllRevisions();
      }
    }
  }

  /** Copy a closed database. */
  private static void copy(final Path source, final Path target) throws IOException {
    try (Stream<Path> files = Files.walk(source)) {
      for (final Path file : files.toList()) {
        Files.copy(file, target.resolve(source.relativize(file).toString()), StandardCopyOption.REPLACE_EXISTING);
      }
    }
  }

  /** Give {@code target} the pages which {@code source} wrote after the copy, but not its beacons. */
  private static void keepUnpublishedPages(final Path source, final Path target) throws IOException {
    final Path resource = Path.of("resources", HOTIndexHistory.RESOURCE);
    final Path data = resource.resolve("data").resolve("sirix.data");
    final byte[] written = Files.readAllBytes(source.resolve(data));
    final byte[] kept = Files.readAllBytes(target.resolve(data));
    final int beacons = Math.toIntExact(IOStorage.DATA_REGION_START);
    assertFalse(Arrays.equals(written, beacons, written.length, kept, beacons, kept.length),
        "the lost commit wrote pages");
    System.arraycopy(kept, 0, written, 0, beacons);
    Files.write(target.resolve(data), written);
    Files.createFile(target.resolve(resource)
                           .resolve(ResourceConfiguration.ResourcePaths.TRANSACTION_INTENT_LOG.getPath())
                           .resolve(".commit"));
  }

  static Stream<Arguments> automaticCommits() {
    final List<Arguments> arguments = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final AfterCommitState state : List.of(AfterCommitState.KEEP_OPEN, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH,
          AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
        arguments.add(Arguments.of(versioning, state));
      }
    }
    return arguments.stream();
  }

  /** Changes and passes on both sides of automatic commits and of flushes in the background. */
  @ParameterizedTest
  @MethodSource("automaticCommits")
  void automaticCommitsStoreNoPassedLeaf(final VersioningType versioning, final AfterCommitState state) {
    try (HOTIndexHistory history = loaded(HOTIndexKind.CAS, versioning, 3)) {
      history.reopen();
      history.autoCommitting(64, state);
      for (int round = 0; round < 6; round++) {
        history.put(beside(600, 24 + round), 1);
        history.insertNodes(100);
        history.put(RUN[600], 2 + round);
        history.put(beside(40, 24 + round), 1);
        history.insertNodes(100);
      }
      history.commit();
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /**
   * Keys that branch off high in a trie which grows deeper with every commit: the nodes on the way
   * are replaced from copies, and the pages below them are looked at to keep the order. No page is
   * read twice for one key.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aBranchReadsNoStoredPageAgain(final VersioningType versioning) {
    final SplittableRandom random = new SplittableRandom(99);
    final long[] runs = new long[8];
    Arrays.setAll(runs, run -> random.nextLong(1L << 40) & -(1L << 16));
    try (HOTIndexHistory history =
        new HOTIndexHistory(temporaryDirectory.resolve("database"), HOTIndexKind.PATH, versioning, 3)) {
      for (final long run : runs) {
        history.load(LongStream.range(0, 3000).map(i -> run + 2 * i).boxed().toList(), 1);
      }
      history.commit();
      for (int commit = 0; commit < 40; commit++) {
        history.reopen();
        final long key = runs[random.nextInt(runs.length)] + 2 * random.nextInt(6000) ^ 1L << random.nextInt(17, 40);
        history.put(key, 2);
        assertEquals(List.of(), history.readAgain(), "commit " + commit);
        history.commit();
      }
    }
  }

  /** A put makes one copy of its leaf, and none while the transaction holds the leaf. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aPutCopiesItsLeafOnce(final VersioningType versioning) {
    try (HOTIndexHistory history = loaded(HOTIndexKind.PATH, versioning, 3)) {
      final AtomicInteger copies = new AtomicInteger();
      history.beforeEngineCall("getResourceSession", ignored -> copies.incrementAndGet());
      history.put(RUN[600], 2);
      assertEquals(1, copies.get());
      history.put(RUN[600], 3);
      assertEquals(1, copies.get());
    }
  }

  /**
   * Eviction that saw a leaf unguarded takes it from the cache although a guard was acquired since.
   * The writer has made its copy by then; it starts over from the leaf as storage has it.
   */
  @ParameterizedTest
  @MethodSource("versioningsAndWindows")
  void aLeafThatEvictionTookWhileItWasCopiedIsCopiedAgain(final VersioningType versioning, final int window) {
    try (HOTIndexHistory history = loaded(HOTIndexKind.PATH, versioning, window)) {
      for (int payload = 2; payload < window + 3; payload++) {
        final AtomicInteger evicted = new AtomicInteger();
        history.beforeEngineCall("getBufferManager", engine -> {
          final Cache<PageReference, HOTLeafPage> cache = engine.getBufferManager().getHOTLeafPageCache();
          for (final HOTLeafPage leaf : List.copyOf(cache.asMap().values())) {
            if (leaf.getGuardCount() > 0 && evicted.getAndIncrement() == 0) {
              ((ShardedPageCache<HOTLeafPage>) cache).removePage(leaf);
              leaf.retire();
            }
          }
        });
        history.put(RUN[600], payload);
        assertTrue(evicted.get() > 0, "the held leaf was evicted");
        history.beforeEngineCall("getBufferManager", null);
        final HOTCommittedPages before = history.pages();
        assertEquals(1, history.commit().storedSince(before).stream().filter(StoredPage::leaf).count());
      }
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /**
   * The copy of a leaf or its way into the log fails: what the transaction holds then is not
   * committed.
   */
  @ParameterizedTest
  @ValueSource(strings = {"getResourceSession", "getBufferManager"})
  void aFailureWhileALeafIsCopiedLeavesRollbackAlone(final String call) {
    try (HOTIndexHistory history = loaded(HOTIndexKind.PATH, VersioningType.SLIDING_SNAPSHOT, 3)) {
      final IllegalStateException fault = new IllegalStateException("fault before " + call);
      history.beforeEngineCall(call, engine -> {
        if (engine.getBufferManager()
                  .getHOTLeafPageCache()
                  .asMap()
                  .values()
                  .stream()
                  .anyMatch(leaf -> leaf.getGuardCount() > 0)) {
          throw fault;
        }
      });
      assertSame(fault, assertThrows(IllegalStateException.class, () -> history.put(RUN[600], 2)));
      history.beforeEngineCall(call, null);
      assertThrows(RuntimeException.class, history::commit);
      history.rollback();
      final HOTCommittedPages before = history.pages();
      history.put(RUN[600], 2);
      assertEquals(1, history.commit().storedSince(before).stream().filter(StoredPage::leaf).count());
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /** The leaf that a segment page is hung on cannot be copied: the operation lets go of it. */
  @Test
  void aFailureWhileASegmentPageIsPutHoldsNoLeaf() {
    try (HOTIndexHistory history = loaded(HOTIndexKind.PROJECTION, VersioningType.SLIDING_SNAPSHOT, 3)) {
      final HOTStoredNodeObserver engine = new HOTStoredNodeObserver(history.transaction().getStorageEngineWriter());
      final ProjectionIndexHOTStorage storage = new ProjectionIndexHOTStorage(engine.engine(), 0);
      final IllegalStateException fault = new IllegalStateException("fault");
      engine.before("getResourceSession", ignored -> {
        throw fault;
      });
      final long slot = (1L << 20) + (RUN[601] & 0xFFFFFFFL);
      assertSame(fault,
          assertThrows(IllegalStateException.class, () -> storage.putSegmentPage(slot, 7, new byte[] {1})));
      history.verifyNoLeafIsHeld();
      history.rollback();
      history.put(RUN[601], 2);
      history.commit();
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /**
   * An operation that changes nothing resolves nodes of the stored trie. A later change copies the
   * node above them, and the copy goes on from what is resolved: no node is read a second time.
   */
  @Test
  void aNodeIsReadOnceAlthoughItsParentIsCopiedLater() {
    try (HOTIndexHistory history =
        new HOTIndexHistory(temporaryDirectory.resolve("database"), HOTIndexKind.PATH, VersioningType.FULL, 3)) {
      history.load(LongStream.range(RUN_START, RUN_START + 128 * 512).boxed().toList(), 1);
      history.commit();
      history.reopen();
      final HOTStoredNodeObserver engine = new HOTStoredNodeObserver(history.transaction().getStorageEngineWriter());
      try (HOTIndexKind.Writer writer = HOTIndexKind.PATH.open(engine.engine())) {
        for (final int payload : new int[] {1, 2}) {
          for (int leaf = 0; leaf < 128; leaf++) {
            writer.put(RUN_START + leaf * 512L, payload);
          }
          assertTrue(engine.loadedLeaves() <= payload * 128, "a put asks for the leaf of its key once at most");
        }
      }
      assertTrue(engine.loadedNodes().size() >= 3,
          () -> "the root and more than one node below it: " + engine.loadedNodes());
      assertEquals(engine.loadedNodes().stream().distinct().toList(), engine.loadedNodes(), "every node is read once");
    }
  }

  static Stream<Arguments> versioningsAndSplitBits() {
    return Stream.of(VersioningType.values())
                 .flatMap(
                     versioning -> Stream.of(Arguments.of(versioning, 10, true), Arguments.of(versioning, 11, true),
                         Arguments.of(versioning, 11, false), Arguments.of(versioning, 12, false)));
  }

  /**
   * One new entry splits the full node it is routed through and the full root. The commit stores
   * nodes made of these halves, the root and the leaf of the new entry. The leaf that was passed
   * stays, be it full or not, and be the bit at which the new key parts from it one that the node
   * tells its keys apart by (bit 11) or a new one.
   */
  @ParameterizedTest
  @MethodSource("versioningsAndSplitBits")
  void aSplitThatReachesTheRootStoresTheHalvesAndNothingElse(final VersioningType versioning, final int splitBit,
      final boolean fullLeaf) {
    try (HOTIndexHistory history = twoFullLevels(versioning)) {
      final long passed = belowInnerNode(5);
      if (fullLeaf) {
        history.load(fullLeaf(passed, splitBit), 1);
      }
      final HOTCommittedPages before = history.commit();
      history.put(passed + (1L << splitBit), 1);
      assertEquals(3, root(history).getHeight(), "the split went through the root");
      final HOTCommittedPages after = history.commit();
      final List<StoredPage> stored = after.storedSince(before);
      assertEquals(1, stored.stream().filter(StoredPage::leaf).count(), "the new leaf");
      assertTrue(stored.size() - 1 <= 5, () -> "the halves of both nodes and the new root at most: " + stored);
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /**
   * A node far below the root has room for the leaf of the new entry. It is replaced, and each node
   * above it names a new child: these nodes and the leaf are stored.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aNewLeafFarBelowTheRootStoresTheNodesAboveItAndNoOther(final VersioningType versioning) {
    try (HOTIndexHistory history = twoFullLevels(versioning)) {
      // Splits the full node; the half with the lower keys stays a node of its own and has room.
      history.put(belowInnerNode(5) + (1L << 12), 1);
      history.commit();
      for (final long leaf : new long[] {7, 9}) {
        history.reopen();
        final HOTCommittedPages before = history.pages();
        history.put(belowInnerNode(leaf) + (1L << 12), 1);
        final List<StoredPage> stored = history.commit().storedSince(before);
        assertEquals(1, stored.stream().filter(StoredPage::leaf).count(), "the new leaf");
        assertTrue(stored.size() - 1 >= 2, () -> "the replaced node and the root at least: " + stored);
      }
      // A leaf that splits hands its node one entry more, too.
      history.load(fullLeaf(belowInnerNode(11), 10), 1);
      history.commit();
      history.reopen();
      final HOTCommittedPages before = history.pages();
      history.put(belowInnerNode(11) + 1, 1);
      final List<StoredPage> stored = history.commit().storedSince(before);
      assertEquals(2, stored.stream().filter(StoredPage::leaf).count(), "the halves of the leaf");
      assertTrue(stored.size() - 2 >= 2, () -> "the replaced node and the root at least: " + stored);
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /**
   * An uncommitted index with a full root whose first child is a full node; all other children of
   * both are leaves.
   */
  private HOTIndexHistory twoFullLevels(final VersioningType versioning) {
    final HOTIndexHistory history =
        new HOTIndexHistory(temporaryDirectory.resolve("database"), HOTIndexKind.PATH, versioning, 3);
    // A run which makes two leaves and a node over bit 11, then keys that part above that bit. Each of
    // them opens a leaf: the first ones below the node, the others beside it below a root of their own.
    final long start = TWO_LEVELS_START;
    history.load(LongStream.rangeClosed(0, HOTLeafPage.MAX_ENTRIES).map(i -> start + 4 * i).boxed().toList(), 1);
    history.load(LongStream.rangeClosed(1, 30).map(HOTUnchangedPageEdgeCaseTest::belowInnerNode).boxed().toList(), 1);
    history.load(LongStream.rangeClosed(1, 31).map(leaf -> start + (leaf << 18)).boxed().toList(), 1);
    final StorageEngineReader engine = history.transaction().getStorageEngineWriter();
    final HOTIndirectPage root = root(history);
    final HOTIndirectPage node = assertInstanceOf(HOTIndirectPage.class, engine.loadHOTPage(root.getChildReference(0)));
    assertEquals(HOTIndirectPage.MAX_NODE_ENTRIES, root.getNumChildren());
    assertEquals(HOTIndirectPage.MAX_NODE_ENTRIES, node.getNumChildren());
    assertEquals(2, root.getHeight());
    return history;
  }

  static Stream<Arguments> kindsWithPostingPagesVersioningsAndIds() {
    return Stream.of(HOTIndexKind.CAS, HOTIndexKind.VALID_TIME)
                 .flatMap(kind -> Stream.of(VersioningType.values())
                                        .flatMap(versioning -> Stream.of(RUN[0], RUN[600])
                                                                     .map(id -> Arguments.of(kind, versioning, id))));
  }

  /**
   * Values that grow leave their old bytes behind. A leaf full of such bytes is packed again and
   * takes the entry: nothing splits, and the commit stores the one leaf that changed.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aLeafFullOfReplacedValuesIsPackedAndNotSplit(final VersioningType versioning) {
    try (HOTIndexHistory history =
        new HOTIndexHistory(temporaryDirectory.resolve("database"), HOTIndexKind.TEMPORAL_AGGREGATE, versioning, 3)) {
      history.put(1, 1);
      final HOTCommittedPages before = history.commit();
      history.reopen();
      final int keys = 40;
      final byte[] key = new byte[9];
      // A leaf of a full page: the aggregates themselves split their leaves earlier (FMT-604).
      try (TemporalAggregateStorage storage =
          TemporalAggregateStorage.withFullPagesForTesting(history.transaction().getStorageEngineWriter(), 0)) {
        for (int length = 100; length <= 1000; length += 100) {
          for (byte id = 0; id < keys; id++) {
            key[8] = id;
            storage.put(key, new byte[length]);
          }
        }
      }
      final List<StoredPage> stored = history.commit().storedSince(before);
      assertEquals(1, stored.size(), () -> "the one leaf, which holds everything: " + stored);
      assertEquals(keys + 1, stored.getFirst().keys().size());
    }
  }

  /** A key that parts from all others above a full root gets a leaf and a new root beside it. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aNodeThatIsWrappedWholeIsNotStoredAgain(final VersioningType versioning) {
    try (HOTIndexHistory history = twoFullLevels(versioning)) {
      final HOTCommittedPages before = history.commit();
      history.reopen();
      history.put(1L << 40, 1);
      final List<StoredPage> stored = history.commit().storedSince(before);
      assertEquals(2, stored.size(), () -> "the new leaf and the new root: " + stored);
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /**
   * A leaf that splits gives its node one child more: another node takes its place. The transaction
   * then changes the other leaves too. The stored node still names its own pages.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theNeighboursOfASplitLeafChangeUnderTheNewNodeOnly(final VersioningType versioning) {
    try (HOTIndexHistory history =
        new HOTIndexHistory(temporaryDirectory.resolve("database"), HOTIndexKind.PATH, versioning, 3)) {
      history.load(fullLeaf(TWO_LEVELS_START, 10), 1);
      final List<Long> neighbours =
          LongStream.rangeClosed(1, 9).map(HOTUnchangedPageEdgeCaseTest::belowInnerNode).boxed().toList();
      history.load(neighbours, 1);
      history.commit();
      history.reopen();
      history.put(TWO_LEVELS_START + 1, 1);
      for (final long neighbour : neighbours) {
        history.put(neighbour, 2);
      }
      history.commit();
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /**
   * The postings of a key may live on a page of their own. A put that finds its posting there changes
   * nothing, and another one replaces that page and thereby changes the leaf that refers to it. The
   * key is the first one of the index, and thereby of its leaf, or one inside a leaf.
   */
  @ParameterizedTest
  @MethodSource("kindsWithPostingPagesVersioningsAndIds")
  void aPostingOnAPageOfItsOwnIsNewOnce(final HOTIndexKind kind, final VersioningType versioning, final long id) {
    try (HOTIndexHistory history = loaded(kind, versioning, 3)) {
      final long referenced = AbstractHOTIndexWriter.REFERENCED_CHUNK_WRITES.get();
      history.smallPostingPages(true);
      // An odd number of puts: this writer folds every second one into the page, and the last as well,
      // so nothing waits beside the page when the other writer finds it.
      for (int payload = 2; payload < 13; payload++) {
        history.put(id, payload);
      }
      assertTrue(AbstractHOTIndexWriter.REFERENCED_CHUNK_WRITES.get() > referenced, "the postings got their page");
      history.commit();
      history.smallPostingPages(false);

      for (int round = 0; round < 4; round++) {
        final HOTCommittedPages before = history.pages();
        history.put(id, 2 + round);
        assertEquals(List.of(), history.commit().storedSince(before), "a posting that is there");
        history.put(id, 20 + round);
        assertEquals(1, history.commit().storedSince(before).stream().filter(StoredPage::leaf).count(),
            "a new posting changes one leaf");
      }
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /**
   * Consolidation follows every so many puts. It restructures, so it never comes with a put that
   * changed nothing: when it is due, the next put with a change brings it.
   */
  @ParameterizedTest
  @CsvSource({"'1, 1, 1, 1, 1', 2", "'2, 3', 4", "'1, 2', 3"})
  void consolidationComesWithAPutThatChangesSomething(final String before, final int consolidating) {
    try (HOTIndexHistory history = twoFullLevels(VersioningType.SLIDING_SNAPSHOT)) {
      history.commit();
      final int leaves = leaves(history.pages()).size();
      AbstractHOTIndexWriter.setConsolidationIntervalForTesting(3);
      try {
        // The node of this leaf has nothing but leaves that fit into one another.
        final long id = belowInnerNode(5);
        for (final String payload : before.split(", ")) {
          history.put(id, Integer.parseInt(payload));
          assertEquals(leaves, history.uncommittedLeaves(), "nothing is due, or nothing changed");
        }
        history.put(id, consolidating);
        assertTrue(history.uncommittedLeaves() < leaves, "the third put or a later one, with a change");
      } finally {
        AbstractHOTIndexWriter.setConsolidationIntervalForTesting(0);
      }
      history.commit();
      history.reopen();
      history.verifyAllRevisions();
    }
  }

  /** The first id of a leaf below the inner node of {@link #twoFullLevels}. */
  private static long belowInnerNode(final long leaf) {
    return TWO_LEVELS_START + (leaf << 13);
  }

  /** As many ids from {@code first} on as a leaf takes, all alike from {@code bit} upwards. */
  private static List<Long> fullLeaf(final long first, final int bit) {
    return LongStream.range(0, HOTLeafPage.MAX_ENTRIES).map(i -> first + (i << bit - 9)).boxed().toList();
  }

  private static HOTIndirectPage root(final HOTIndexHistory history) {
    final StorageEngineReader engine = history.transaction().getStorageEngineWriter();
    return assertInstanceOf(HOTIndirectPage.class, engine.loadHOTPage(HOTIndexKind.PATH.root(engine)));
  }

  /**
   * Splits, folds, branches and consolidations around leaves that stay as they are, while every leaf
   * nobody guards is evicted at each step of an operation.
   */
  @ParameterizedTest
  @MethodSource("kindsAndVersionings")
  void structuralChangesUnderEvictionStoreOnlyWhatTheyChange(final HOTIndexKind kind, final VersioningType versioning) {
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(4);
    try (HOTIndexHistory history = loaded(kind, versioning, 2).evicting(true)) {
      for (int round = 0; round < 6; round++) {
        for (int i = 0; i < 6; i++) {
          history.put(beside(37 * i + 200 * round, 12 + 2 * i + round), 1);
          history.put(RUN[211 * i + round], 3);
          history.remove(RUN[100 * i + round], 1);
        }
        history.commit();
      }
      assertTrue(history.evictedLeaves > 0, "the adversary evicted leaves during the operations");
      history.evicting(false);
      history.reopen();
      history.verifyAllRevisions();
    } finally {
      AbstractHOTIndexWriter.setConsolidationIntervalForTesting(0);
    }
  }
}
