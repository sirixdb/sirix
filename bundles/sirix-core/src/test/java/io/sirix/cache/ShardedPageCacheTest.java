package io.sirix.cache;

import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.Arena;
import java.lang.Thread.State;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.when;
import static org.mockito.ArgumentMatchers.any;

/**
 * Tests for {@link ShardedPageCache} eviction protections:
 * <ul>
 * <li>{@link ShardedPageCache#removePage} — instance-granular removal without close, used by the
 * transaction-intent log to shield a dirty, transaction-private page from eviction.</li>
 * <li>The HOT-bit second chance of {@link ShardedPageCache#evictBytesUnderPressure(long)}, as under
 * {@code ClockSweeper.sweep()}.</li>
 * </ul>
 */
@DisplayName("ShardedPageCache eviction-protection Tests")
class ShardedPageCacheTest {

  private static final long PAGE_BYTES = 1024L;
  private static final long HOT_FIXED_HEAP_BYTES = 4L * 1024L;
  private static final long HOT_SIDE_REFERENCE_HEAP_BYTES = 144L;
  private static final long ARRAY_OVERHEAD_BYTES = 24L;

  private static PageReference keyFor(long k) {
    return new PageReference().setKey(k).setDatabaseId(0).setResourceId(0);
  }

  private static HOTLeafPage hotLeaf(Arena arena, long pageKey, int sideReferenceCount) {
    final HOTLeafPage leaf = new HOTLeafPage(pageKey, 1, IndexType.PROJECTION, arena.allocate(HOTLeafPage.DEFAULT_SIZE),
        null, new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
    for (int index = 0; index < sideReferenceCount; index++) {
      leaf.setPageReference(index, new PageReference().setKey(index + 1L));
    }
    return leaf;
  }

  private static long expectedHotLeafWeight(HOTLeafPage leaf) {
    return leaf.getActualMemorySize() + leaf.estimatedRetainedHeapBytes();
  }

  @Test
  @DisplayName("HOT leaf with no side references includes its fixed heap allowance")
  void hotLeafWithoutSideReferencesIncludesFixedHeapCharge() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final PageReference key = keyFor(101);
      final HOTLeafPage leaf = hotLeaf(arena, 101, 0);

      cache.put(key, leaf);

      assertEquals(HOTLeafPage.DEFAULT_SIZE + HOT_FIXED_HEAP_BYTES, cache.getCurrentWeightBytes());
      cache.remove(key);
      leaf.close();
    }
  }

  @Test
  @DisplayName("HOT leaf charge includes its variable common-prefix array")
  void hotLeafChargeIncludesCommonPrefix() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final PageReference key = keyFor(103);
      final byte[] commonPrefix = new byte[257];
      final HOTLeafPage leaf = new HOTLeafPage(103, 1, IndexType.CAS, arena.allocate(HOTLeafPage.DEFAULT_SIZE), null,
          new char[HOTLeafPage.MAX_ENTRIES], 0, 0, commonPrefix, commonPrefix.length);

      cache.put(key, leaf);

      assertEquals(HOTLeafPage.DEFAULT_SIZE + HOT_FIXED_HEAP_BYTES + ARRAY_OVERHEAD_BYTES + commonPrefix.length,
          cache.getCurrentWeightBytes());
      cache.remove(key);
      leaf.close();
    }
  }

  @Test
  @DisplayName("HOT leaf charge includes every retained side reference")
  void hotLeafChargeIncludesSideReferences() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final PageReference key = keyFor(102);
      final HOTLeafPage leaf = hotLeaf(arena, 102, 0);
      cache.put(key, leaf);
      final long weightWithoutSideReferences = cache.getCurrentWeightBytes();
      for (int index = 0; index < 37; index++) {
        leaf.setPageReference(index, new PageReference().setKey(index + 1L));
      }

      // A re-put is the publication boundary for a changed page and replaces the prior charge.
      cache.put(key, leaf);

      assertEquals(weightWithoutSideReferences + 37L * HOT_SIDE_REFERENCE_HEAP_BYTES, cache.getCurrentWeightBytes());
      cache.remove(key);
      leaf.close();
    }
  }

  @Test
  @DisplayName("side-reference heap charge can trigger budget eviction")
  void sideReferenceHeapChargeTriggersBudgetEviction() {
    try (Arena arena = Arena.ofConfined()) {
      // Native-only accounting would retain both 64 KiB frames at this budget. Their fixed and
      // per-reference heap charges push the tracked total past the severe-eviction threshold.
      final long nativeOnlyBudget = 2L * HOTLeafPage.DEFAULT_SIZE;
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(nativeOnlyBudget);
      final HOTLeafPage first = hotLeaf(arena, 201, 64);
      final HOTLeafPage second = hotLeaf(arena, 202, 64);
      final long oneLeafWeight = expectedHotLeafWeight(first);

      cache.put(keyFor(201), first);
      cache.put(keyFor(202), second);

      assertEquals(1L, cache.size(), "one HOT leaf must be evicted to restore the budget");
      assertEquals(oneLeafWeight, cache.getCurrentWeightBytes());
      assertTrue(first.isClosed() ^ second.isClosed(), "exactly one of the two leaves must be evicted");
      cache.clear();
    }
  }

  @Test
  @DisplayName("removing a HOT leaf subtracts its complete recorded charge")
  void removingHotLeafReturnsWeightToZero() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final PageReference key = keyFor(301);
      final HOTLeafPage leaf = hotLeaf(arena, 301, 23);
      cache.put(key, leaf);
      assertTrue(cache.getCurrentWeightBytes() > leaf.getActualMemorySize());

      cache.remove(key);

      assertEquals(0L, cache.getCurrentWeightBytes());
      assertEquals(0L, cache.size());
      leaf.close();
    }
  }

  @Test
  @DisplayName("invalid HOT replacement cannot disturb the existing mapping or charge")
  void invalidHotPutLeavesExistingWinnerUntouched() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final PageReference key = keyFor(302);
      final HOTLeafPage existing = hotLeaf(arena, 302, 3);
      final HOTLeafPage invalidReplacement = hotLeaf(arena, 303, 0);
      invalidReplacement.setCompletePageRef(invalidReplacement);
      cache.put(key, existing);
      key.setPage(existing);
      final long existingWeight = cache.getCurrentWeightBytes();

      assertThrows(IllegalStateException.class, () -> cache.put(key, invalidReplacement));

      assertSame(existing, cache.asMap().get(key));
      assertSame(existing, key.getPage());
      assertFalse(existing.isClosed());
      assertEquals(existingWeight, cache.getCurrentWeightBytes());
      invalidReplacement.close();
      cache.clear();
    }
  }

  /** MEM-202: a failed pin detaches ownership, and an in-flight replacement wins by identity. */
  @Test
  void rejectedGuardRetiresTheDetachedPageAndKeepsItsSuccessor() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(0);
    final PageReference key = keyFor(90);
    final FakePage old = spy(new FakePage(90));
    final FakePage replacement = new FakePage(91);
    cache.put(key, old);
    old.rejectGuards = true;
    assertNull(cache.getAndGuard(key));
    assertTrue(old.isClosed(), "a detached page with no guard has no remaining owner");
    assertEquals(0, cache.getCurrentWeightBytes());

    final FakePage racing = spy(new FakePage(92));
    cache.put(key, racing);
    doAnswer(_ -> {
      cache.put(key, replacement);
      replacement.clearHot();
      return false;
    }).when(racing).acquireGuard();
    assertSame(replacement, cache.getAndGuard(key));
    assertEquals(1, replacement.getGuardCount());
    assertTrue(replacement.isHot(), "a guarded hit earns a clock second chance");
    replacement.releaseGuard();
    cache.clear();
  }

  @Test
  void aLoadThatCannotPinEitherPageRetiresBothDetachedOwners() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(0);
    final PageReference key = keyFor(100);
    final FakePage old = new FakePage(100);
    final FakePage candidate = new FakePage(101);
    old.rejectGuards = true;
    candidate.rejectGuards = true;
    cache.put(key, old);
    assertNull(cache.getOrLoadAndGuard(key, _ -> candidate));
    assertTrue(old.isClosed());
    assertTrue(candidate.isClosed());
    assertEquals(0, cache.size());
    assertEquals(0, cache.getCurrentWeightBytes());
  }

  @Test
  void aSweeperKeepsAHotOrPinnedPageWithoutDetachingIt() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(1);
    final FakePage page = new FakePage(103);
    final PageReference key = keyFor(103);
    assertTrue(page.acquireGuard());
    cache.put(key, page);
    final ClockSweeper sweeper =
        new ClockSweeper(cache.getShard(key), cache, new RevisionEpochTracker(64), 100, 0, 0, 0);
    try {
      sweeper.sweep(); // hot second chance
      sweeper.sweep(); // cold but still pinned
      assertSame(page, cache.get(key));
      assertEquals(1, page.getGuardCount());
      assertEquals(0, sweeper.getPagesEvicted());
      assertEquals(PAGE_BYTES, cache.getCurrentWeightBytes());
    } finally {
      page.releaseGuard();
      cache.clear();
    }
  }

  @Test
  void aSweeperSurfacesRetirementFailureAfterDetachingOwnership() {
    final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1);
    final AssertionError failure = new AssertionError("retirement failure");
    try (Arena arena = Arena.ofConfined()) {
      final HOTLeafPage leaf = new HOTLeafPage(102, 1, IndexType.PATH, arena.allocate(HOTLeafPage.DEFAULT_SIZE), () -> {
        throw failure;
      }, new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
      assertTrue(leaf.acquireGuard());
      final PageReference key = keyFor(102);
      cache.put(key, leaf);
      leaf.releaseGuard();
      leaf.clearHot();
      final ClockSweeper sweeper =
          new ClockSweeper(cache.getShard(key), cache, new RevisionEpochTracker(64), 100, 0, 0, 0);
      assertSame(failure, assertThrows(AssertionError.class, sweeper::sweep));
      assertEquals(0, cache.size());
      assertEquals(0, cache.getCurrentWeightBytes());
      assertTrue(leaf.isClosed());
    }
  }

  @Test
  void retryingAGuardedLoadReleasesEverySupersededPin() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(0);
    final PageReference key = keyFor(93);
    final FakePage observed = spy(new FakePage(93));
    final FakePage successor = new FakePage(94);
    final FakePage loaded = new FakePage(95);
    final AtomicInteger pins = new AtomicInteger();
    doAnswer(invocation -> {
      final boolean acquired = (boolean) invocation.callRealMethod();
      if (pins.incrementAndGet() == 1) {
        cache.put(key, successor);
      }
      return acquired;
    }).when(observed).acquireGuard();
    assertSame(successor, cache.getOrLoadAndGuard(key, k -> {
      cache.put(k, observed);
      return loaded;
    }));
    assertEquals(0, observed.getGuardCount(), "the superseded observation must release its pin");
    assertTrue(observed.isClosed());
    assertTrue(loaded.isClosed(), "the unused candidate has no owner");
    assertEquals(1, successor.getGuardCount());
    successor.releaseGuard();
    cache.clear();
  }

  @Test
  void retryingACandidateLoadReleasesItsPrivatePin() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(0);
    final PageReference key = keyFor(96);
    final FakePage candidate = spy(new FakePage(96));
    final FakePage successor = new FakePage(97);
    doAnswer(invocation -> {
      final boolean acquired = (boolean) invocation.callRealMethod();
      cache.put(key, successor);
      return acquired;
    }).when(candidate).acquireGuard();
    assertSame(successor, cache.getOrLoadAndGuard(key, _ -> candidate));
    assertEquals(0, candidate.getGuardCount());
    assertTrue(candidate.isClosed());
    assertEquals(1, successor.getGuardCount());
    successor.releaseGuard();
    cache.clear();
  }

  @Test
  void guardedHitFailureReleasesThePinAndPreservesBothFailures() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(0);
    final PageReference key = keyFor(98);
    final FakePage winner = spy(new FakePage(98));
    final FakePage unused = new FakePage(99);
    final AssertionError accessFailure = new AssertionError("access failure");
    final AssertionError releaseFailure = new AssertionError("release failure");
    assertSame(accessFailure, assertThrows(AssertionError.class, () -> cache.getOrLoadAndGuard(key, k -> {
      cache.put(k, winner);
      doAnswer(_ -> {
        throw accessFailure;
      }).when(winner).markAccessed();
      doAnswer(invocation -> {
        invocation.callRealMethod();
        throw releaseFailure;
      }).when(winner).releaseGuard();
      return unused;
    })));
    assertEquals(0, winner.getGuardCount());
    assertSame(releaseFailure, accessFailure.getSuppressed()[0]);
    cache.clear();
  }

  @Test
  @DisplayName("removePage: a never-cached HOT leaf returns without touching other mappings; a stale remembered key and a non-recording page still scan")
  void removePageSkipsTheScanOnlyForNeverCachedRecordingPages() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final HOTLeafPage cached = hotLeaf(arena, 10, 1);
      final PageReference key = keyFor(10);
      cache.put(key, cached);
      assertSame(key, cached.lastCacheKey(), "admission records the key before the mapping is published");
      final long weight = cache.getCurrentWeightBytes();
      final HOTLeafPage neverCached = hotLeaf(arena, 11, 0);
      assertNull(neverCached.lastCacheKey(), "a fresh page records no key");
      cache.removePage(neverCached); // returns at the recorded-key check; no scan, nothing removed
      assertSame(cached, cache.asMap().get(keyFor(10)));
      assertEquals(weight, cache.getCurrentWeightBytes());
      // A stale remembered key must still fall back to the exact scan.
      cached.setLastCacheKey(keyFor(99));
      cache.removePage(cached);
      assertNull(cache.asMap().get(keyFor(10)), "the stale key must not defeat removal");
      assertEquals(0L, cache.getCurrentWeightBytes());
      cached.close();
      neverCached.close();
    }
  }

  @Test
  @DisplayName("containsPage: a HOT leaf that no cache admitted is answered without a walk over the entries (MEM-205)")
  @Verifies("MEM-205")
  void aPageThatNoCacheAdmittedIsNotSearchedFor() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final HOTLeafPage cached = hotLeaf(arena, 30, 0);
      final HOTLeafPage fresh = hotLeaf(arena, 31, 0);
      assertTrue(cached.neverCached(), "a new page has no admission");
      cache.put(keyFor(30), cached);
      assertFalse(cached.neverCached(), "an admission is recorded");

      fresh.setLastCacheKey(null);
      assertTrue(fresh.neverCached(), "to forget a key is no admission");
      assertFalse(cache.containsPage(fresh), "a page that was never handed to the cache is not in it");
      assertEquals(0, cache.membershipWalks(), "the answer for a page without an admission needs no walk");
      assertTrue(cache.containsPage(cached));
      assertEquals(0, cache.membershipWalks(), "a page under its remembered key is found by that key");

      final HOTLeafPage copy = cached.copy();
      assertTrue(copy.neverCached(), "a copy is another instance; the admission of its source is not its own");
      assertFalse(cache.containsPage(copy));
      assertEquals(0, cache.membershipWalks());
      copy.close();
      cache.clear();
      fresh.close();
    }
  }

  @Test
  @DisplayName("containsPage: a page that was admitted once, or records nothing, is still searched for (MEM-205)")
  @Verifies("MEM-205")
  void aPageThatWasCachedOnceIsStillSearchedFor() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final HOTLeafPage bystander = hotLeaf(arena, 40, 0);
      cache.put(keyFor(40), bystander);

      // Removed by every way a mapping ends: the key is forgotten, the admission is not.
      final HOTLeafPage removed = hotLeaf(arena, 41, 0);
      cache.put(keyFor(41), removed);
      cache.removePage(removed);
      assertNull(removed.lastCacheKey());
      assertFalse(removed.neverCached(), "removePage forgets the key, not the admission");
      assertFalse(cache.containsPage(removed));
      assertEquals(1, cache.membershipWalks(), "a page that was cached once is searched for");
      final HOTLeafPage removedByKey = hotLeaf(arena, 42, 0);
      cache.put(keyFor(42), removedByKey);
      assertSame(removedByKey, cache.removeAndGet(keyFor(42)));
      assertFalse(removedByKey.neverCached(), "removeAndGet forgets the key, not the admission");
      assertFalse(cache.containsPage(removedByKey));
      assertEquals(2, cache.membershipWalks());

      // The case a wrong "no" would turn into a freed frame under readers: the mapping is there, the
      // key is gone (another owner of the instance erased it).
      final HOTLeafPage mapped = hotLeaf(arena, 43, 0);
      cache.put(keyFor(43), mapped);
      mapped.setLastCacheKey(null);
      assertTrue(cache.containsPage(mapped), "a mapped page without its key is still found");
      assertEquals(3, cache.membershipWalks());

      // A remembered key that maps nothing says "not under this key" only.
      mapped.setLastCacheKey(keyFor(99));
      assertTrue(cache.containsPage(mapped), "a stale key does not hide the mapping");
      assertEquals(4, cache.membershipWalks());

      cache.clear();
      assertFalse(bystander.neverCached(), "clearing forgets the key, not the admission");
      removed.close();
    }

    // A page type that records no admission says nothing by having none.
    final ShardedPageCache<KeyValueLeafPage> records = new ShardedPageCache<>(1024L * 1024L);
    final KeyValueLeafPage page = mock(KeyValueLeafPage.class);
    when(page.getActualMemorySize()).thenReturn(PAGE_BYTES);
    when(page.acquireGuard()).thenReturn(true);
    final KeyValueLeafPage other = mock(KeyValueLeafPage.class);
    records.put(keyFor(50), page);
    assertTrue(records.containsPage(page));
    assertFalse(records.containsPage(other));
    assertEquals(2, records.membershipWalks(), "a record page is searched for whether it is there or not");
    records.close();

    // Nor does a page type that records its key and no admission: no key is no proof for it.
    final ShardedPageCache<FramePageStub> frames = new ShardedPageCache<>(1024L * 1024L);
    final FramePageStub frame = FramePageStub.ofFrame(60, PAGE_BYTES);
    frames.put(keyFor(60), frame);
    frame.setLastCacheKey(null);
    assertTrue(frames.containsPage(frame), "a mapped page of a type without admissions is still found");
    assertEquals(1, frames.membershipWalks());
    frames.clear();
  }

  @Test
  @DisplayName("removePage: a mapped HOT leaf whose recorded key was erased fails loudly, never skips silently")
  void removePageRefusesToTreatAStillMappedHotLeafAsNeverCached() {
    boolean assertionsEnabled = false;
    assert assertionsEnabled = true;
    assertTrue(assertionsEnabled, "the one-owner invariant is enforced by a Java assertion; tests need -ea");
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final PageReference key = keyFor(70);
      final HOTLeafPage mapped = hotLeaf(arena, 70, 0);
      cache.put(key, mapped);
      final long weight = cache.getCurrentWeightBytes();
      // A second owner of the same instance (another HOT-leaf cache holding a value-equal key)
      // erasing the key this cache published is the only way the no-key fast path can be wrong.
      mapped.setLastCacheKey(null);

      assertThrows(AssertionError.class, () -> cache.removePage(mapped),
          "a still-mapped page must not be reported as never cached");

      assertSame(mapped, cache.asMap().get(key), "the unremovable mapping must stay visible, not silently retained");
      assertEquals(weight, cache.getCurrentWeightBytes());
      cache.clear();
    }
  }

  @Test
  @DisplayName("removePage: a page type that never records its key still scans and is removed")
  void removePageStillScansForNonRecordingPages() {
    final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
    final KeyValueLeafPage page = mock(KeyValueLeafPage.class);
    when(page.getActualMemorySize()).thenReturn(PAGE_BYTES);
    when(page.acquireGuard()).thenReturn(true);
    cache.put(keyFor(20), page);
    assertSame(page, cache.asMap().get(keyFor(20)), "the mapping must exist for its removal to be observable");
    cache.removePage(page);
    assertNull(cache.asMap().get(keyFor(20)), "the exact scan must still find and remove it");
    assertEquals(0L, cache.getCurrentWeightBytes());
    cache.close();
  }

  @Test
  @DisplayName("every removal forgets the page's remembered key, so removing the same page again is a no-scan no-op")
  void removalsForgetTheRememberedKey() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      // removePage: the HOT writer's own removal before log.put removes the same instance again.
      final PageReference first = keyFor(40);
      final HOTLeafPage viaRemovePage = hotLeaf(arena, 40, 0);
      cache.put(first, viaRemovePage);
      assertSame(first, viaRemovePage.lastCacheKey());
      cache.removePage(viaRemovePage);
      assertNull(viaRemovePage.lastCacheKey(), "removePage must forget the key it removed under");
      // remove(key) with an equal, non-identical key.
      final HOTLeafPage viaRemove = hotLeaf(arena, 41, 0);
      cache.put(keyFor(41), viaRemove);
      cache.remove(keyFor(41));
      assertNull(viaRemove.lastCacheKey(), "remove(key) must forget an equal key");
      // removeAndGet(key).
      final HOTLeafPage viaRemoveAndGet = hotLeaf(arena, 42, 0);
      cache.put(keyFor(42), viaRemoveAndGet);
      assertSame(viaRemoveAndGet, cache.removeAndGet(keyFor(42)));
      assertNull(viaRemoveAndGet.lastCacheKey(), "removeAndGet must forget the key");
      // put replacing the mapping's page: the displaced page loses the key, the winner records it.
      final PageReference shared = keyFor(43);
      final HOTLeafPage displaced = hotLeaf(arena, 43, 0);
      final HOTLeafPage winner = hotLeaf(arena, 44, 0);
      cache.put(shared, displaced);
      cache.put(shared, winner);
      assertNull(displaced.lastCacheKey(), "the displaced page must forget the key it lost");
      assertSame(shared, winner.lastCacheKey());
      assertTrue(displaced.isClosed(), "the displaced page is retired by the replacement");
      // A remembered key that is not this mapping's key is left alone.
      final HOTLeafPage other = hotLeaf(arena, 45, 0);
      cache.put(keyFor(45), other);
      final PageReference foreign = keyFor(99);
      other.setLastCacheKey(foreign);
      cache.remove(keyFor(45));
      assertSame(foreign, other.lastCacheKey(), "only the removed mapping's own key is forgotten");
      // The second removal of an already removed page leaves every other mapping and charge alone.
      final HOTLeafPage bystander = hotLeaf(arena, 47, 0);
      cache.put(keyFor(47), bystander);
      final long weight = cache.getCurrentWeightBytes();
      cache.removePage(viaRemovePage);
      assertSame(bystander, cache.asMap().get(keyFor(47)));
      assertSame(winner, cache.asMap().get(shared));
      assertEquals(weight, cache.getCurrentWeightBytes());
      // clear retires the remaining pages and forgets their keys.
      cache.clear();
      assertNull(bystander.lastCacheKey(), "clear must forget the key");
      assertNull(winner.lastCacheKey(), "clear must forget the key");
      assertTrue(bystander.isClosed());
      viaRemovePage.close();
      viaRemove.close();
      viaRemoveAndGet.close();
      other.close();
    }
  }

  @Test
  @DisplayName("an evicted page forgets its remembered key")
  void evictionForgetsTheRememberedKey() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final HOTLeafPage page = hotLeaf(arena, 50, 0);
      cache.put(keyFor(50), page);
      cache.evictBytesUnderPressure(Long.MAX_VALUE);
      assertNull(cache.asMap().get(keyFor(50)), "the unguarded page must be evicted");
      assertNull(page.lastCacheKey(), "eviction must forget the key");
      assertTrue(page.isClosed());
    }
  }

  @Test
  @Timeout(20)
  @DisplayName("same-key re-publication cannot lose its remembered key to an earlier removal")
  void concurrentPutRecordsTheKeyAfterThePreviousRemovalForgetsIt() throws Exception {
    final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
    final HOTLeafPage page = mock(HOTLeafPage.class);
    final PageReference key = keyFor(55);
    final AtomicReference<PageReference> remembered = new AtomicReference<>();
    final CountDownLatch forgetting = new CountDownLatch(1);
    final CountDownLatch finishForget = new CountDownLatch(1);
    when(page.getActualMemorySize()).thenReturn(PAGE_BYTES);
    when(page.lastCacheKey()).thenAnswer(_ -> remembered.get());
    doAnswer(invocation -> {
      final PageReference newKey = invocation.getArgument(0);
      if (newKey == null) {
        forgetting.countDown();
        assertTrue(finishForget.await(5, TimeUnit.SECONDS), "the test must release key cleanup");
      }
      remembered.set(newKey);
      return null;
    }).when(page).setLastCacheKey(any());
    cache.put(key, page);

    final FutureTask<Void> removal = new FutureTask<>(() -> {
      cache.remove(key);
      return null;
    });
    final FutureTask<Void> publication = new FutureTask<>(() -> {
      cache.put(key, page);
      return null;
    });
    final Thread remover = new Thread(removal, "cache-key-remover");
    final Thread publisher = new Thread(publication, "cache-key-publisher");
    try {
      remover.start();
      assertTrue(forgetting.await(5, TimeUnit.SECONDS));
      publisher.start();
      // The removal holds CHM's per-key monitor. Wait for publication to contend on that monitor:
      // the old put recorded its key before blocking here, so cleanup could erase the new key.
      while (publisher.getState() != State.BLOCKED) {
        assertTrue(publisher.isAlive(), "publication must contend on the in-flight removal");
        if (Thread.currentThread().isInterrupted()) {
          throw new InterruptedException("interrupted while waiting for same-key contention");
        }
        Thread.yield();
      }
      finishForget.countDown();
      removal.get(5, TimeUnit.SECONDS);
      publication.get(5, TimeUnit.SECONDS);

      assertSame(page, cache.asMap().get(key));
      assertSame(key, page.lastCacheKey(), "the published mapping must record its key");
      cache.removePage(page);
      assertTrue(cache.asMap().isEmpty(), "instance removal must find the re-published HOT leaf");
      assertEquals(0L, cache.getCurrentWeightBytes());
    } finally {
      finishForget.countDown();
      remover.join(5000);
      publisher.join(5000);
      cache.close();
    }
  }

  @Test
  @Timeout(20)
  @DisplayName("removePage: a detach still inside its own compute is not reported as a lost-key violation")
  void concurrentRemovePageToleratesADetachThatAlreadyForgotTheKey() throws Exception {
    final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
    final HOTLeafPage page = mock(HOTLeafPage.class);
    final PageReference key = keyFor(56);
    final AtomicReference<PageReference> remembered = new AtomicReference<>();
    final CountDownLatch forgotten = new CountDownLatch(1);
    final CountDownLatch finishDetach = new CountDownLatch(1);
    when(page.getActualMemorySize()).thenReturn(PAGE_BYTES);
    when(page.lastCacheKey()).thenAnswer(_ -> remembered.get());
    doAnswer(invocation -> {
      final PageReference newKey = invocation.getArgument(0);
      remembered.set(newKey);
      if (newKey == null) {
        forgotten.countDown();
        assertTrue(finishDetach.await(5, TimeUnit.SECONDS), "the test must release the detach");
      }
      return null;
    }).when(page).setLastCacheKey(any());
    cache.put(key, page);

    final FutureTask<Void> detach = new FutureTask<>(() -> {
      cache.remove(key);
      return null;
    });
    final FutureTask<Void> instanceRemoval = new FutureTask<>(() -> {
      cache.removePage(page);
      return null;
    });
    final Thread detacher = new Thread(detach, "cache-key-detacher");
    final Thread remover = new Thread(instanceRemoval, "cache-instance-remover");
    try {
      detacher.start();
      assertTrue(forgotten.await(5, TimeUnit.SECONDS));
      // CHM keeps the node linked and iterable until the detach's compute RETURNS, so the mapping
      // is still visible to a scan while the page already reports no key.
      assertSame(page, cache.asMap().get(key), "the in-flight detach must still be visible");
      assertNull(page.lastCacheKey(), "the detach must already have forgotten the key");

      remover.start();
      while (remover.isAlive() && remover.getState() != State.BLOCKED) {
        if (Thread.currentThread().isInterrupted()) {
          throw new InterruptedException("interrupted while waiting for per-key contention");
        }
        Thread.yield();
      }
      finishDetach.countDown();
      detach.get(5, TimeUnit.SECONDS);
      // Confirming the sighting under the mapping's own compute lock resolves it to "already gone"
      // instead of an invariant violation no detach caused.
      instanceRemoval.get(5, TimeUnit.SECONDS);

      assertTrue(cache.asMap().isEmpty(), "the detach must still complete its removal");
      assertEquals(0L, cache.getCurrentWeightBytes());
    } finally {
      finishDetach.countDown();
      detacher.join(5000);
      remover.join(5000);
      cache.close();
    }
  }

  private enum LoadRemoval {
    CLOSED_GET, FAILED_GUARD, COMPUTED_DROP, GUARDED_DROP, COMPUTED_REPLACEMENT, GUARDED_REPLACEMENT
  }

  @ParameterizedTest
  @EnumSource(LoadRemoval.class)
  @DisplayName("closed-page cleanup and load displacement forget only the old page's key")
  void loadPathsForgetTheRemovedPagesKey(final LoadRemoval removal) {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final PageReference key = keyFor(60);
      final HOTLeafPage old = hotLeaf(arena, 60, 0);
      final HOTLeafPage replacement = hotLeaf(arena, 61, 0);
      cache.put(key, old);
      old.retire(); // model a stale mapping that cannot supply a live page or guard

      switch (removal) {
        case CLOSED_GET -> assertNull(cache.get(key));
        case FAILED_GUARD -> assertNull(cache.getAndGuard(key));
        case COMPUTED_DROP -> assertNull(cache.get(key, (_, _) -> null));
        case GUARDED_DROP -> assertNull(cache.getOrLoadAndGuard(key, _ -> null));
        case COMPUTED_REPLACEMENT -> assertSame(replacement, cache.get(key, (_, _) -> replacement));
        case GUARDED_REPLACEMENT -> {
          assertSame(replacement, cache.getOrLoadAndGuard(key, _ -> replacement));
          replacement.releaseGuard();
        }
      }

      assertNull(old.lastCacheKey(), "the detached page must forget the removed mapping's key");
      if (removal == LoadRemoval.COMPUTED_REPLACEMENT || removal == LoadRemoval.GUARDED_REPLACEMENT) {
        assertSame(key, replacement.lastCacheKey(), "displacement must preserve the winner's key");
        assertSame(replacement, cache.asMap().get(key));
        assertEquals(expectedHotLeafWeight(replacement), cache.getCurrentWeightBytes());
      } else {
        assertTrue(cache.asMap().isEmpty());
        assertEquals(0L, cache.getCurrentWeightBytes());
      }
      cache.close();
      replacement.close();
    }
  }

  @Test
  void guardedProbeOfAbsentKeyIsAPlainMiss() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      assertNull(cache.getAndGuard(keyFor(1)));
      assertTrue(cache.asMap().isEmpty(), "a probe must not create a mapping");
      assertEquals(0L, cache.getCurrentWeightBytes(), "a probe must not charge anything");
      final HOTLeafPage leaf = hotLeaf(arena, 2, 0);
      cache.put(keyFor(2), leaf);
      final HOTLeafPage guarded = cache.getAndGuard(keyFor(2));
      assertSame(leaf, guarded);
      guarded.releaseGuard();
      leaf.retire(); // a stale mapping whose guard cannot be acquired
      assertNull(cache.getAndGuard(keyFor(2)));
      assertNull(cache.asMap().get(keyFor(2)), "the guard-failure path still removes the dead mapping");
      assertEquals(0L, cache.getCurrentWeightBytes(), "and uncharges it");
    }
  }

  @Test
  @DisplayName("failed guarded admission leaves a stale existing mapping exactly accounted")
  void invalidGuardedLoadDoesNotMutateExistingMapping() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final PageReference key = keyFor(303);
      final HOTLeafPage existing = hotLeaf(arena, 303, 2);
      final HOTLeafPage invalidCandidate = hotLeaf(arena, 304, 0);
      invalidCandidate.setCompletePageRef(invalidCandidate);
      cache.put(key, existing);
      final long existingWeight = cache.getCurrentWeightBytes();
      existing.retire(); // leave a deliberately stale mapping so the loader path is exercised

      assertThrows(IllegalStateException.class, () -> cache.getOrLoadAndGuard(key, _ -> invalidCandidate));

      assertSame(existing, cache.asMap().get(key), "failed admission must not mutate CHM ownership");
      assertEquals(existingWeight, cache.getCurrentWeightBytes(),
          "failed admission must not uncharge the retained mapping");
      invalidCandidate.close();
      cache.remove(key);
    }
  }

  @Test
  @DisplayName("guarded publication failure preserves the old entry and retires the private candidate")
  void guardedPublicationFailureIsOwnershipAndChargeAtomic() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(1024L * 1024L);
    final PageReference key = keyFor(307);
    final FakePage existing = new FakePage(307);
    final FakePage candidate = new FakePage(308);
    final AssertionError publicationFailure = new AssertionError("injected publication bookkeeping failure");
    cache.put(key, existing);
    existing.rejectGuards = true;
    candidate.lastCacheKeyFailure = publicationFailure;
    final long existingWeight = cache.getCurrentWeightBytes();

    final AssertionError thrown =
        assertThrows(AssertionError.class, () -> cache.getOrLoadAndGuard(key, _ -> candidate));

    assertSame(publicationFailure, thrown);
    assertSame(existing, cache.asMap().get(key));
    assertEquals(existingWeight, cache.getCurrentWeightBytes());
    assertFalse(existing.isClosed(), "failed candidate publication must not retire the displaced entry");
    assertEquals(0, candidate.guards.get(), "candidate guard must be released exactly once");
    assertTrue(candidate.orphaned, "an unadopted candidate must lose local ownership");
    assertTrue(candidate.isClosed(), "the unadopted candidate's native frame must be reclaimed");
    cache.clear();
  }

  @Test
  @DisplayName("failed unguarded admission leaves a stale existing mapping exactly accounted")
  void invalidComputedLoadDoesNotMutateExistingMapping() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final PageReference key = keyFor(305);
      final HOTLeafPage existing = hotLeaf(arena, 305, 1);
      final HOTLeafPage invalidCandidate = hotLeaf(arena, 306, 0);
      invalidCandidate.setCompletePageRef(invalidCandidate);
      cache.put(key, existing);
      final long existingWeight = cache.getCurrentWeightBytes();
      existing.retire();

      assertThrows(IllegalStateException.class, () -> cache.get(key, (_, _) -> invalidCandidate));

      assertSame(existing, cache.asMap().get(key));
      assertEquals(existingWeight, cache.getCurrentWeightBytes());
      invalidCandidate.close();
      cache.remove(key);
    }
  }

  @Test
  @DisplayName("an Error during page retirement cannot retain a dead mapping or charge")
  void retirementErrorStillDetachesMappingAndCharge() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final PageReference key = keyFor(304);
      final HOTLeafPage page =
          new HOTLeafPage(304, 1, IndexType.PROJECTION, arena.allocate(HOTLeafPage.DEFAULT_SIZE), () -> {
            throw new AssertionError("expected release failure");
          }, new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
      cache.put(key, page);
      key.setPage(page);

      // Budget evictions run on behalf of operations on UNRELATED pages that already succeeded:
      // the retirement failure stays LOUD (monotonic counter + ERROR log) without failing that
      // caller. Owner paths (clear/remove/put) keep their throw — see the clear test below.
      final long failuresBefore = ShardedPageCache.evictionRetirementFailureCount();
      cache.evictBytesUnderPressure(Long.MAX_VALUE);
      assertTrue(ShardedPageCache.evictionRetirementFailureCount() >= failuresBefore + 1,
          "the retirement failure must surface through the eviction-failure counter, not vanish");
      assertTrue(page.isClosed());
      assertEquals(0L, cache.size());
      assertEquals(0L, cache.getCurrentWeightBytes());
      assertNull(key.getPage(), "fail-closed eviction must clear the exact stale swizzle");
    }
  }

  @Test
  void clearPublishesEveryDetachmentBeforeClosingTheFirstFrame() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(0L);
      final PageReference guardedKey = keyFor(310);
      final HOTLeafPage guarded = hotLeaf(arena, 310, 0);
      final HOTLeafPage[] unguarded = new HOTLeafPage[2];
      final Runnable onFrameRelease = () -> {
        assertEquals(0L, cache.size());
        assertEquals(0L, cache.getCurrentFrameBytes());
        assertNull(guardedKey.getPage());
        assertTrue(guarded.isOrphaned());
        assertFalse(guarded.isClosed());
        for (final HOTLeafPage leaf : unguarded) {
          assertTrue(leaf.isOrphaned(), "even the last page to retire must already be detached");
        }
      };
      cache.put(guardedKey, guarded);
      guardedKey.setPage(guarded);
      for (int i = 0; i < unguarded.length; i++) {
        final long key = 311L + i;
        unguarded[i] = new HOTLeafPage(key, 1, IndexType.PROJECTION, arena.allocate(HOTLeafPage.DEFAULT_SIZE),
            onFrameRelease, new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
        cache.put(keyFor(key), unguarded[i]);
      }
      assertTrue(guarded.acquireGuard());
      try {
        cache.clear();
        for (final HOTLeafPage leaf : unguarded) {
          assertTrue(leaf.isClosed());
        }
      } finally {
        guarded.releaseGuard();
      }
      assertTrue(guarded.isClosed());
    }
  }

  @Test
  @DisplayName("clear retires every page before propagating a retirement Error")
  void clearDrainsEveryOwnerBeforeRethrowing() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final HOTLeafPage failing =
          new HOTLeafPage(305, 1, IndexType.PROJECTION, arena.allocate(HOTLeafPage.DEFAULT_SIZE), () -> {
            throw new AssertionError("expected clear release failure");
          }, new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
      final HOTLeafPage succeeding = hotLeaf(arena, 306, 1);
      cache.put(keyFor(305), failing);
      cache.put(keyFor(306), succeeding);

      final AssertionError failure = assertThrows(AssertionError.class, cache::clear);

      assertEquals("expected clear release failure", failure.getMessage());
      assertTrue(failing.isClosed());
      assertTrue(succeeding.isClosed());
      assertEquals(0L, cache.size());
      assertEquals(0L, cache.getCurrentWeightBytes());
    }
  }

  @Test
  @DisplayName("putIfAbsent publishes its mapping and charge atomically with removal")
  void putIfAbsentAndRemoveCannotLeaveGhostCharge() throws Exception {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(1024L * 1024L);
    final PageReference key = keyFor(401);
    final CountDownLatch weightStarted = new CountDownLatch(1);
    final CountDownLatch allowWeight = new CountDownLatch(1);
    final FakePage page = new FakePage(401, weightStarted, allowWeight);
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final Future<?> insertion = executor.submit(() -> cache.putIfAbsent(key, page));
      assertTrue(weightStarted.await(5, TimeUnit.SECONDS), "putIfAbsent must reach its charge calculation");

      final CountDownLatch removalStarted = new CountDownLatch(1);
      final CountDownLatch removalReturned = new CountDownLatch(1);
      final Future<?> removal = executor.submit(() -> {
        removalStarted.countDown();
        cache.remove(key);
        removalReturned.countDown();
      });
      assertTrue(removalStarted.await(5, TimeUnit.SECONDS));

      // The mapping is not published until the compute callback (including chargeWeight) returns,
      // so same-key remove must still be waiting. The old putIfAbsent-then-charge sequence allowed
      // remove to return here, after which the delayed charge became permanently ownerless.
      final boolean removedBeforeChargeFinished = removalReturned.await(1, TimeUnit.SECONDS);
      allowWeight.countDown();
      insertion.get(5, TimeUnit.SECONDS);
      removal.get(5, TimeUnit.SECONDS);

      assertFalse(removedBeforeChargeFinished, "same-key removal must serialize behind publication and charging");
      assertEquals(0L, cache.size());
      assertEquals(0L, cache.getCurrentWeightBytes());
      page.close();
    } finally {
      allowWeight.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  @DisplayName("clear waits for an in-flight admission and retires its exact owner")
  void clearAndConcurrentAdmissionCannotLeaveMappingOrCharge() throws Exception {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(1024L * 1024L);
    final CountDownLatch weightStarted = new CountDownLatch(1);
    final CountDownLatch allowWeight = new CountDownLatch(1);
    final CountDownLatch clearStarted = new CountDownLatch(1);
    final CountDownLatch clearReturned = new CountDownLatch(1);
    final FakePage page = new FakePage(405, weightStarted, allowWeight);
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final Future<?> insertion = executor.submit(() -> cache.putIfAbsent(keyFor(405), page));
      assertTrue(weightStarted.await(5, TimeUnit.SECONDS));

      final Future<?> clearing = executor.submit(() -> {
        clearStarted.countDown();
        cache.clear();
        clearReturned.countDown();
      });
      assertTrue(clearStarted.await(5, TimeUnit.SECONDS));
      assertFalse(clearReturned.await(1, TimeUnit.SECONDS),
          "clear must establish quiescence instead of racing a half-published admission");

      allowWeight.countDown();
      insertion.get(5, TimeUnit.SECONDS);
      clearing.get(5, TimeUnit.SECONDS);

      assertEquals(0L, cache.size());
      assertEquals(0L, cache.getCurrentWeightBytes());
      assertTrue(page.isClosed(), "the admitted page must be retired before clear returns");
    } finally {
      allowWeight.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  @DisplayName("same-key HOT load replacement retires only the cache loser")
  void guardedHotLoadReplacementRetiresLoserAndPreservesReplacement() {
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1024L * 1024L);
      final PageReference key = keyFor(402);
      final HOTLeafPage loaded = hotLeaf(arena, 402, 7);
      final HOTLeafPage replacement = hotLeaf(arena, 403, 11);

      assertSame(loaded, cache.getOrLoadAndGuard(key, _ -> loaded));
      key.setPage(loaded); // model the reader's tree-reference swizzle

      cache.put(key, replacement);

      assertTrue(loaded.isOrphaned(), "the replaced HOT leaf must enter deferred teardown");
      assertFalse(loaded.isClosed(), "its live guard must retain physical ownership");
      assertNull(key.getPage(), "the replaced leaf's stale swizzle must be cleared");
      assertSame(replacement, cache.get(key));
      assertEquals(expectedHotLeafWeight(replacement), cache.getCurrentWeightBytes());

      loaded.releaseGuard();
      assertTrue(loaded.isClosed(), "the former cache page must close on its holder's final release");

      // loaded still remembers this key. An identity-conditional removePage must not remove or
      // uncharge the replacement, and must not clear a replacement swizzle.
      key.setPage(replacement);
      cache.removePage(loaded);
      assertSame(replacement, cache.get(key));
      assertSame(replacement, key.getPage());
      assertEquals(expectedHotLeafWeight(replacement), cache.getCurrentWeightBytes());
      cache.clear();
    }
  }

  @Test
  @DisplayName("late guard transfers eviction lifetime without retaining cache ownership")
  void lateGuardEvictionRemovesMappingAndChargeImmediately() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(PAGE_BYTES);
    final PageReference key = keyFor(403);
    final FakePage page = new FakePage(403);
    cache.put(key, page);

    page.clearHot(); // the page's HOT-bit second chance is spent
    page.acquireGuardAfterNextZeroObservation();
    cache.evictBytesUnderPressure(PAGE_BYTES);

    assertEquals(0L, cache.size(), "the cache must relinquish the orphaned mapping immediately");
    assertEquals(0L, cache.getCurrentWeightBytes(), "the detached page must no longer consume cache budget");
    assertTrue(page.isOrphanedForTest());
    assertFalse(page.isClosed(), "the injected late guard still owns the physical page lifetime");
    assertEquals(0, page.versionForTest(), "a page version must never drift under a live holder");

    page.releaseGuard();
    assertTrue(page.isClosed(), "the last guard must complete deferred teardown");
  }

  @Test
  @DisplayName("raw get removes a closed orphan and its recorded charge")
  void rawGetCleansClosedOrphanedMapping() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(1024L * 1024L);
    final PageReference key = keyFor(404);
    final FakePage page = new FakePage(404);
    cache.put(key, page);
    assertTrue(page.acquireGuard());

    page.retire(); // model an external owner ending cache ownership without removePage
    page.releaseGuard();
    assertTrue(page.isClosed());
    assertEquals(PAGE_BYTES, cache.getCurrentWeightBytes(), "precondition: stale charge is still recorded");

    assertNull(cache.get(key), "raw get must never expose a closed cached page");
    assertEquals(0L, cache.size());
    assertEquals(0L, cache.getCurrentWeightBytes());
  }

  @Test
  @DisplayName("asMap is a cached live view with no raw ownership-mutation escape")
  void asMapRejectsEveryMutationRouteBeforeInvokingCallbacks() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(1024L * 1024L);
    final PageReference key = keyFor(405);
    final FakePage page = new FakePage(405);
    cache.put(key, page);
    final var view = cache.asMap();
    final var entry = view.entrySet().iterator().next();
    final AtomicInteger callbacks = new AtomicInteger();

    assertSame(view, cache.asMap(), "asMap must not allocate a wrapper on each observation");
    assertThrows(UnsupportedOperationException.class, () -> view.put(key, page));
    assertThrows(UnsupportedOperationException.class, () -> view.remove(key));
    assertThrows(UnsupportedOperationException.class, () -> view.putAll(Map.of()));
    assertThrows(UnsupportedOperationException.class, view::clear);
    assertThrows(UnsupportedOperationException.class, () -> view.putIfAbsent(key, page));
    assertThrows(UnsupportedOperationException.class, () -> view.remove(key, page));
    assertThrows(UnsupportedOperationException.class, () -> view.replace(key, page));
    assertThrows(UnsupportedOperationException.class, () -> view.replace(key, page, page));
    assertThrows(UnsupportedOperationException.class, () -> view.replaceAll((_, value) -> {
      callbacks.incrementAndGet();
      return value;
    }));
    assertThrows(UnsupportedOperationException.class, () -> view.computeIfAbsent(keyFor(406), _ -> {
      callbacks.incrementAndGet();
      return page;
    }));
    assertThrows(UnsupportedOperationException.class, () -> view.computeIfPresent(key, (_, value) -> {
      callbacks.incrementAndGet();
      return value;
    }));
    assertThrows(UnsupportedOperationException.class, () -> view.compute(key, (_, value) -> {
      callbacks.incrementAndGet();
      return value;
    }));
    assertThrows(UnsupportedOperationException.class, () -> view.merge(key, page, (left, _) -> {
      callbacks.incrementAndGet();
      return left;
    }));

    assertThrows(UnsupportedOperationException.class, () -> view.keySet().remove(key));
    assertThrows(UnsupportedOperationException.class, () -> view.keySet().removeAll(Set.of(key)));
    assertThrows(UnsupportedOperationException.class, () -> view.keySet().retainAll(Set.of()));
    assertThrows(UnsupportedOperationException.class, () -> view.keySet().removeIf(ignored -> {
      callbacks.incrementAndGet();
      return true;
    }));
    assertThrows(UnsupportedOperationException.class, () -> view.values().remove(page));
    assertThrows(UnsupportedOperationException.class, () -> view.values().removeAll(Set.of(page)));
    assertThrows(UnsupportedOperationException.class, () -> view.values().retainAll(Set.of()));
    assertThrows(UnsupportedOperationException.class, () -> view.values().removeIf(ignored -> {
      callbacks.incrementAndGet();
      return true;
    }));
    assertThrows(UnsupportedOperationException.class, () -> view.entrySet().remove(entry));
    assertThrows(UnsupportedOperationException.class, () -> view.entrySet().removeAll(Set.of(entry)));
    assertThrows(UnsupportedOperationException.class, () -> view.entrySet().retainAll(Set.of()));
    assertThrows(UnsupportedOperationException.class, () -> view.entrySet().removeIf(ignored -> {
      callbacks.incrementAndGet();
      return true;
    }));
    assertThrows(UnsupportedOperationException.class, () -> {
      final var iterator = view.keySet().iterator();
      iterator.next();
      iterator.remove();
    });
    assertThrows(UnsupportedOperationException.class, () -> {
      final var iterator = view.values().iterator();
      iterator.next();
      iterator.remove();
    });
    assertThrows(UnsupportedOperationException.class, () -> {
      final var iterator = view.entrySet().iterator();
      iterator.next();
      iterator.remove();
    });
    assertThrows(UnsupportedOperationException.class, () -> entry.setValue(page));

    assertEquals(0, callbacks.get(), "unsupported mutation must fail before a user callback runs");
    assertSame(page, view.get(key));
    assertEquals(1L, cache.size());
    assertEquals(PAGE_BYTES, cache.getCurrentWeightBytes());
    assertFalse(page.isClosed());

    cache.clear();
    assertTrue(view.isEmpty(), "the observational view must remain live");
    assertTrue(page.isClosed());
  }

  @Test
  void removePageReportsAFailedKeyForgetAfterReleasingTheCharge() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(0L);
    final FakePage page = new FakePage(340);
    final PageReference key = keyFor(340);
    cache.put(key, page);
    final AssertionError failure = new AssertionError("cannot forget cache key");
    page.lastCacheKeyFailure = failure;

    assertSame(failure, assertThrows(AssertionError.class, () -> cache.removePage(page)));
    assertNull(cache.asMap().get(key));
    assertEquals(0L, cache.getCurrentFrameBytes());
    assertFalse(page.isOrphanedForTest());
    assertFalse(page.isClosed());
  }

  @Test
  @DisplayName("removePage takes a page out of the cache by instance without closing it")
  void removePageEvictsByInstanceWithoutClosing() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(1024L * 1024L);
    final PageReference key = keyFor(1);
    final FakePage page = new FakePage(1);
    cache.put(key, page);
    assertSame(page, cache.get(key), "page should be cached after put");

    cache.removePage(page);

    assertNull(cache.get(key), "page must be gone from the cache");
    assertFalse(page.isClosed(), "removePage must NOT close the page — the caller keeps ownership");
    assertEquals(0L, cache.getCurrentWeightBytes(), "tracked weight must drop back to zero");
  }

  @Test
  @DisplayName("removePage leaves other cached pages untouched and is a no-op when absent")
  void removePageNoOpWhenAbsent() {
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(1024L * 1024L);
    final PageReference keptKey = keyFor(1);
    final FakePage kept = new FakePage(1);
    cache.put(keptKey, kept);

    cache.removePage(new FakePage(99)); // not cached — must not throw or disturb anything

    assertSame(kept, cache.get(keptKey), "an unrelated cached page must be untouched");
    assertEquals(PAGE_BYTES, cache.getCurrentWeightBytes());
  }

  @Test
  @DisplayName("byte relief gives a HOT page a second chance while cold pages cover the request")
  void byteReliefHonoursHotBit() {
    // No cap: put() never evicts, so only the relief under test does.
    final ShardedPageCache<FakePage> cache = new ShardedPageCache<>(0L);
    final FakePage[] pages = new FakePage[8];
    for (int i = 0; i < pages.length; i++) {
      pages[i] = new FakePage(i);
      cache.put(keyFor(i), pages[i]); // put() sets the HOT bit
    }
    for (int i = 0; i < pages.length; i += 2) {
      pages[i].clearHot(); // every other page is cold
    }

    // The four cold pages cover the request: whatever the clock order, no HOT page has to go.
    assertEquals(4 * PAGE_BYTES, cache.evictBytesUnderPressure(4 * PAGE_BYTES));
    for (int i = 0; i < pages.length; i++) {
      assertEquals(i % 2 == 0, pages[i].isClosed(), "cold pages go, HOT pages get their second chance: page " + i);
    }
    assertEquals(4 * PAGE_BYTES, cache.getCurrentWeightBytes());

    // Nothing cold is left: the request is served from the pages whose second chance is spent.
    assertEquals(PAGE_BYTES, cache.evictBytesUnderPressure(PAGE_BYTES));
    assertEquals(3 * PAGE_BYTES, cache.getCurrentWeightBytes());
  }

  /** Minimal {@link CacheablePage} test double — fixed 1 KiB weight, software HOT bit + guards. */
  private static final class FakePage implements CacheablePage {
    private final long pageKey;
    private final CountDownLatch weightStarted;
    private final CountDownLatch allowWeight;
    private volatile boolean hot;
    private volatile boolean closed;
    private volatile boolean orphaned;
    private volatile boolean rejectGuards;
    private volatile boolean injectGuardOnNextCount;
    private volatile Error lastCacheKeyFailure;
    private volatile PageReference lastCacheKey;
    private final AtomicInteger guards = new AtomicInteger();
    private final AtomicInteger version = new AtomicInteger();

    FakePage(long pageKey) {
      this(pageKey, null, null);
    }

    FakePage(long pageKey, CountDownLatch weightStarted, CountDownLatch allowWeight) {
      this.pageKey = pageKey;
      this.weightStarted = weightStarted;
      this.allowWeight = allowWeight;
    }

    @Override
    public long getActualMemorySize() {
      if (weightStarted != null) {
        weightStarted.countDown();
        try {
          if (!allowWeight.await(5, TimeUnit.SECONDS)) {
            throw new AssertionError("timed out waiting to finish the blocked weight calculation");
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new AssertionError("weight calculation interrupted", e);
        }
      }
      return PAGE_BYTES;
    }

    @Override
    public void markAccessed() {
      hot = true;
    }

    @Override
    public boolean isHot() {
      return hot;
    }

    @Override
    public void clearHot() {
      hot = false;
    }

    @Override
    public boolean acquireGuard() {
      if (rejectGuards || closed || (orphaned && guards.get() <= 0)) {
        return false;
      }
      guards.incrementAndGet();
      return true;
    }

    @Override
    public void markOrphaned() {
      orphaned = true;
    }

    @Override
    public void releaseGuard() {
      final int remaining = guards.decrementAndGet();
      if (remaining < 0) {
        throw new IllegalStateException("guard underflow");
      }
      if (remaining == 0 && orphaned) {
        close();
      }
    }

    @Override
    public int getGuardCount() {
      if (injectGuardOnNextCount) {
        injectGuardOnNextCount = false;
        guards.incrementAndGet();
        return 0; // the evictor observed zero immediately before this simulated late acquisition
      }
      return guards.get();
    }

    @Override
    public boolean isClosed() {
      return closed;
    }

    @Override
    public void close() {
      if (guards.get() == 0) {
        closed = true;
      }
    }

    @Override
    public void incrementVersion() {
      version.incrementAndGet();
    }

    @Override
    public long getPageKey() {
      return pageKey;
    }

    @Override
    public int getRevision() {
      return 0;
    }

    @Override
    public PageReference lastCacheKey() {
      return lastCacheKey;
    }

    @Override
    public void setLastCacheKey(PageReference cacheKey) {
      if (lastCacheKeyFailure != null) {
        throw lastCacheKeyFailure;
      }
      lastCacheKey = cacheKey;
    }

    @Override
    public IndexType getIndexType() {
      return IndexType.DOCUMENT;
    }

    void acquireGuardAfterNextZeroObservation() {
      injectGuardOnNextCount = true;
    }

    boolean isOrphanedForTest() {
      return orphaned;
    }

    int versionForTest() {
      return version.get();
    }
  }
}
