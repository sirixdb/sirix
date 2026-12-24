/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** MEM-303 item 7: the fragment list of a reference against a plain list of its entries. */
final class PageFragmentsTest {

  private record Entry(int revision, long key) {
  }

  @Provide
  Arbitrary<List<Entry>> chains() {
    final Arbitrary<Entry> entry = Combinators.combine(Arbitraries.integers(), Arbitraries.longs()).as(Entry::new);
    return entry.list().ofMaxSize(255);
  }

  @Property
  @Verifies("MEM-303")
  void theListKeepsEveryRevisionAndKeyInOrder(@ForAll("chains") final List<Entry> entries) {
    assertHolds(entries, listOf(entries));
  }

  @Property
  @Verifies("MEM-303")
  void prependCutsTheOldestAndLeavesTheOriginalAlone(@ForAll("chains") final List<Entry> entries,
      @ForAll final int revision, @ForAll final long key, @ForAll @IntRange(min = 1, max = 255) final int limit) {
    final PageFragments original = listOf(entries);
    final List<Entry> expected = new ArrayList<>(entries);
    expected.addFirst(new Entry(revision, key));
    assertHolds(expected.subList(0, Math.min(limit, expected.size())), original.prepend(revision, key, limit));
    assertHolds(entries, original);
  }

  @Property
  @Verifies("MEM-303")
  void withoutNewestDropsTheFirst(@ForAll("chains") final List<Entry> entries) {
    final PageFragments original = listOf(entries);
    if (entries.isEmpty()) {
      assertThrows(IllegalStateException.class, original::withoutNewest);
    } else {
      assertHolds(entries.subList(1, entries.size()), original.withoutNewest());
      assertHolds(entries, original);
    }
  }

  /** FMT's form: a count byte, then revision and key of each fragment. */
  @Property
  @Verifies("MEM-303")
  void theStoredFormIsACountAndTheEntries(@ForAll("chains") final List<Entry> entries) {
    final BytesOut<?> expected = Bytes.elasticOffHeapByteBuffer();
    expected.writeByte((byte) entries.size());
    for (final Entry entry : entries) {
      expected.writeInt(entry.revision());
      expected.writeLong(entry.key());
    }
    final BytesOut<?> written = Bytes.elasticOffHeapByteBuffer();
    listOf(entries).write(written);
    assertArrayEquals(expected.toByteArray(), written.toByteArray());
    final BytesIn<?> source = Bytes.wrapForRead(written.toByteArray());
    assertHolds(entries, PageFragments.read(source, source.readByte() & 0xFF));
  }

  @Test
  void moreFragmentsThanTheCountByteHoldsAreRefused() {
    PageFragments fragments = PageFragments.EMPTY;
    for (int i = 0; i < 256; i++) {
      fragments = fragments.append(i, i);
    }
    final PageFragments tooMany = fragments;
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    assertThrows(IllegalStateException.class, () -> tooMany.write(sink));
    assertEquals(0, sink.writePosition(), "nothing is written before the refusal");
  }

  @Test
  void invalidArgumentsAreRefused() {
    final PageFragments one = PageFragments.of(7, 1L << 40);
    assertThrows(IndexOutOfBoundsException.class, () -> one.revision(1));
    assertThrows(IndexOutOfBoundsException.class, () -> one.key(1));
    assertThrows(IndexOutOfBoundsException.class, () -> one.key(-1));
    assertThrows(IllegalArgumentException.class, () -> one.prepend(8, 9L, 0));
    assertThrows(NullPointerException.class, () -> new PageReference().setPageFragments(null));
  }

  @Test
  void anEmptyListIsTheSharedOne() {
    assertSame(PageFragments.EMPTY, new PageReference().getPageFragments());
    assertSame(PageFragments.EMPTY, PageFragments.of(1, 2L).withoutNewest());
    assertSame(PageFragments.EMPTY, PageFragments.read(Bytes.wrapForRead(new byte[0]), 0));
  }

  @Test
  @Verifies("MEM-303")
  void copiesOfAReferenceShareTheList() {
    final PageReference reference = new PageReference().setKey(5L).addPageFragment(3, 400L);
    final PageReference copy = new PageReference(reference);
    assertSame(reference.getPageFragments(), copy.getPageFragments());
    reference.addPageFragment(2, 300L);
    assertEquals(PageFragments.of(3, 400L), copy.getPageFragments());
    assertEquals(PageFragments.of(3, 400L).append(2, 300L), reference.getPageFragments());
  }

  /**
   * The list is part of a key of a hash map: chains that differ in one entry must not all collide.
   */
  @Test
  void chainsThatDifferHashDifferently() {
    final PageFragments chain = PageFragments.of(3, 400L);
    assertNotEquals(chain.hashCode(), PageFragments.of(4, 400L).hashCode());
    assertNotEquals(chain.hashCode(), PageFragments.of(3, 401L).hashCode());
    assertNotEquals(chain.hashCode(), PageFragments.of(3, 400L + (1L << 32)).hashCode());
    assertNotEquals(chain.hashCode(), chain.append(2, 300L).hashCode());
  }

  @Test
  void theTextNamesRevisionAndKey() {
    assertEquals("[]", PageFragments.EMPTY.toString());
    assertEquals("[revision 3 at 400, revision 2 at 300]", PageFragments.of(3, 400L).append(2, 300L).toString());
  }

  private static PageFragments listOf(final List<Entry> entries) {
    PageFragments fragments = PageFragments.EMPTY;
    for (final Entry entry : entries) {
      fragments = fragments.append(entry.revision(), entry.key());
    }
    return fragments;
  }

  private static void assertHolds(final List<Entry> expected, final PageFragments fragments) {
    assertEquals(expected.size(), fragments.size());
    assertEquals(expected.isEmpty(), fragments.isEmpty());
    for (int i = 0; i < expected.size(); i++) {
      assertEquals(expected.get(i), new Entry(fragments.revision(i), fragments.key(i)));
    }
    assertEquals(listOf(expected), fragments);
    assertEquals(listOf(expected).hashCode(), fragments.hashCode());
    assertNotEquals(fragments.append(1, 1L), fragments);
  }
}
