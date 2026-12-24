/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.page.IndirectPage;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-303 items 1, 2, 4 and 6 over random histories of reads, writes, swizzles, added fragments and
 * removals: the budget and the entry bound hold after every step, a read returns what storage
 * holds, and an emptied cache is charged nothing.
 */
final class PageCacheHeapBudgetProperty {

  private static final int OFFSETS = 40;

  private enum Kind {
    READ, WRITE, SWIZZLE, ADD_FRAGMENT, REMOVE
  }

  private record Step(Kind kind, int offset, int other, int children, int fragments) {
  }

  @Provide
  Arbitrary<List<Step>> histories() {
    final Arbitrary<Integer> offsets = Arbitraries.integers().between(0, OFFSETS - 1);
    return Combinators.combine(Arbitraries.of(Kind.class), offsets, offsets, Arbitraries.integers().between(1, 300),
        Arbitraries.integers().between(0, 31)).as(Step::new).list().ofMinSize(1).ofMaxSize(120);
  }

  @Property(tries = 60)
  @Verifies("MEM-303")
  void limitsHoldAndReadsAreRightAfterEveryStep(@ForAll("histories") final List<Step> history,
      @ForAll @IntRange(min = 1, max = 30) final int maxEntries,
      @ForAll @IntRange(min = 0, max = 1_500_000) final int maxBytes) {
    final PageCache cache = new PageCache(maxEntries, maxBytes);
    final int[][] storage = new int[OFFSETS][];
    for (int offset = 0; offset < OFFSETS; offset++) {
      storage[offset] = new int[] {offset + 1, offset % 8};
    }
    for (final Step step : history) {
      final PageReference key = key(step.offset());
      switch (step.kind()) {
        case READ -> assertStored(storage[step.offset()], read(cache, storage, step.offset()));
        case WRITE -> {
          storage[step.offset()] = new int[] {step.children(), step.fragments()};
          cache.put(key, load(storage, step.offset()));
        }
        case SWIZZLE -> {
          final Page child = read(cache, storage, step.other());
          if (child != read(cache, storage, step.offset())) {
            ((IndirectPage) read(cache, storage, step.offset())).referenceAt(0).setPage(child);
            cache.swizzled(key(step.other()), child);
            // The child may have been evicted before it was swizzled; the next page put in settles it.
            cache.put(key(OFFSETS), new IndirectPage());
          }
        }
        case ADD_FRAGMENT -> {
          final IndirectPage page = (IndirectPage) read(cache, storage, step.offset());
          for (int child = 0; child < storage[step.offset()][0]; child++) {
            page.referenceAt(child).addPageFragment(0, 0L);
          }
          storage[step.offset()][1]++;
          cache.put(key, page);
        }
        case REMOVE -> cache.remove(key);
      }
      final long retained = RetainedHeapCounter.retainedByParentPages(cache);
      assertTrue(retained <= maxBytes, () -> retained + " B after " + step + ", the budget is " + maxBytes);
      assertTrue(cache.chargedBytes() <= maxBytes);
      assertTrue(cache.asMap().size() <= maxEntries);
    }
    for (final PageReference key : new ArrayList<>(cache.asMap().keySet())) {
      cache.remove(key);
    }
    assertEquals(0L, cache.chargedBytes());
  }

  private static PageReference key(final int offset) {
    return new PageReference().setKey(offset).setDatabaseId(1).setResourceId(1);
  }

  private static Page read(final PageCache cache, final int[][] storage, final int offset) {
    return cache.get(key(offset), (_, _) -> load(storage, offset));
  }

  private static IndirectPage load(final int[][] storage, final int offset) {
    return ParentPages.indirectPage(storage[offset][0], storage[offset][1]);
  }

  private static void assertStored(final int[] stored, final Page page) {
    final IndirectPage indirect = (IndirectPage) page;
    for (int child = 0; child < stored[0]; child++) {
      assertEquals(4096L * (child + 1), indirect.referenceAt(child).getKey());
      assertEquals(stored[1], indirect.referenceAt(child).getPageFragments().size());
    }
  }
}
