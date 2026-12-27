/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A structure that is built anew takes over the stored leaves that it contains again entry for
 * entry (TXN-313).
 */
@Verifies("TXN-313")
final class HOTStoredLeafReuseTest {

  /** More leaves than one node holds, so the structure has a second level. */
  private static final int LEAVES = 2 * HOTIndirectPage.MAX_NODE_ENTRIES;

  /** The value of the one entry an operation changes; as long as the stored one, so slots match. */
  private static final byte[] NEW_VALUE = {2};

  /** One leaf of the rebuilt structure: its slot and the page that was in it. */
  private record Slot(HOTIndirectPage parent, int index, HOTLeafPage leaf) {
    PageReference reference() {
      return parent.getChildReference(index);
    }
  }

  /** A rebuilt frontier does so on each of its levels, and gives the frames of the copies back. */
  @Test
  void onlyALeafWithOtherEntriesIsNew() {
    final AtomicLong pageKeys = new AtomicLong();
    final List<Slot> stored = leaves(build(pageKeys, -1));
    final List<PageReference> sources = new ArrayList<>();
    for (int i = 0; i < stored.size(); i++) {
      final PageReference reference = stored.get(i).reference();
      reference.setKey(1_000L + i);
      sources.add(reference);
    }

    final int changedLeaf = LEAVES / 2 + 3;
    final HOTIndirectPage rebuilt = build(pageKeys, changedLeaf);
    assertTrue(rebuilt.getHeight() > 1, "the new structure has inner nodes below its root");
    final List<Slot> slots = leaves(rebuilt);
    assertEquals(stored.size(), slots.size());
    call(AbstractHOTIndexWriter.class, "keepStoredLeaves", rebuilt, sources, (byte[]) null);

    for (int i = 0; i < slots.size(); i++) {
      final Slot slot = slots.get(i);
      final HOTLeafPage source = stored.get(i).leaf();
      if (i == changedLeaf) {
        assertSame(slot.leaf(), slot.reference().getPage(), "a leaf with other entries is new");
        assertTrue(slot.reference().getKey() < 0, "and has no place in the file yet");
        assertFalse(slot.leaf().isClosed());
        slot.leaf().close();
      } else {
        assertSame(source, slot.reference().getPage(), "the stored leaf " + i);
        assertEquals(1_000L + i, slot.reference().getKey(), "the place of leaf " + i + " in the file");
        assertTrue(slot.leaf().isClosed(), "the copy of leaf " + i);
      }
      source.close();
    }
  }

  /**
   * A frontier splice folds a key the operation adds into the entry a source already has for it, so
   * the rebuilt leaf has the key count and both extremes of that source and only another value. The
   * added key, not a comparison of all values, tells the two apart; without it the commit would put
   * the stored leaf back and lose the operation.
   */
  @ParameterizedTest(name = "the added key is the {0} entry of its leaf")
  @ValueSource(strings = {"first", "middle", "last"})
  void theLeafThatHoldsTheAddedKeyStaysTheRebuiltOne(final String where) {
    final AtomicLong pageKeys = new AtomicLong();
    final List<Slot> stored = leaves(build(pageKeys, -1));
    final List<PageReference> sources = new ArrayList<>();
    for (int i = 0; i < stored.size(); i++) {
      final PageReference reference = stored.get(i).reference();
      reference.setKey(1_000L + i);
      sources.add(reference);
    }

    final int changedLeaf = LEAVES / 2 + 3;
    final HOTLeafPage source = stored.get(changedLeaf).leaf();
    final int position = switch (where) {
      case "first" -> 0;
      case "last" -> source.getEntryCount() - 1;
      default -> source.getEntryCount() / 2;
    };
    final byte[] addedKey = source.getKey(position);

    final HOTIndirectPage rebuilt = buildWithValue(pageKeys, addedKey);
    final List<Slot> slots = leaves(rebuilt);
    assertEquals(stored.size(), slots.size());
    call(AbstractHOTIndexWriter.class, "keepStoredLeaves", rebuilt, sources, addedKey);

    for (int i = 0; i < slots.size(); i++) {
      final Slot slot = slots.get(i);
      final HOTLeafPage storedLeaf = stored.get(i).leaf();
      if (i == changedLeaf) {
        final HOTLeafPage kept = assertInstanceOf(HOTLeafPage.class, slot.reference().getPage());
        assertSame(slot.leaf(), kept, "the leaf that holds the added key is new");
        assertTrue(slot.reference().getKey() < 0, "and has no place in the file yet");
        assertArrayEquals(NEW_VALUE, kept.copyStoredValue(kept.findEntry(addedKey)), "with the operation's value");
        // What the match alone sees of this leaf is exactly what it sees of its source.
        assertEquals(storedLeaf.getEntryCount(), kept.getEntryCount(), "the same number of entries as its source");
        assertArrayEquals(storedLeaf.getKey(0), kept.getKey(0), "the same first key as its source");
        assertArrayEquals(storedLeaf.getKey(storedLeaf.getEntryCount() - 1), kept.getKey(kept.getEntryCount() - 1),
            "the same last key as its source");
        assertFalse(kept.isClosed());
        kept.close();
      } else {
        assertSame(storedLeaf, slot.reference().getPage(), "the stored leaf " + i);
        assertEquals(1_000L + i, slot.reference().getKey(), "the place of leaf " + i + " in the file");
        assertTrue(slot.leaf().isClosed(), "the copy of leaf " + i);
      }
      storedLeaf.close();
    }
  }

  /**
   * A frontier splice puts its stored leaves back into the rebuilt structure before it publishes it.
   * Retiring that structure after a failure in between must give back the frames of the rebuild and
   * leave the stored leaves, which the committed revision and the page cache still name, open.
   */
  @Test
  void retiringTheUnpublishedStructureKeepsTheStoredLeavesOpen() {
    final AtomicLong pageKeys = new AtomicLong();
    final List<Slot> stored = leaves(build(pageKeys, -1));
    final List<PageReference> sources = new ArrayList<>();
    for (int i = 0; i < stored.size(); i++) {
      final PageReference reference = stored.get(i).reference();
      reference.setKey(1_000L + i);
      sources.add(reference);
    }
    final byte[][] firstKeys = new byte[stored.size()][];
    for (int i = 0; i < stored.size(); i++) {
      firstKeys[i] = stored.get(i).leaf().getKey(0);
    }

    final int changedLeaf = LEAVES / 2 + 3;
    final HOTLeafPage source = stored.get(changedLeaf).leaf();
    final byte[] addedKey = source.getKey(source.getEntryCount() / 2);
    final HOTIndirectPage rebuilt = buildWithValue(pageKeys, addedKey);
    final List<Slot> slots = leaves(rebuilt);
    assertEquals(stored.size(), slots.size());
    call(AbstractHOTIndexWriter.class, "keepStoredLeaves", rebuilt, sources, addedKey);
    final HOTLeafPage keptRebuilt = slots.get(changedLeaf).leaf();
    assertFalse(keptRebuilt.isClosed(), "the rebuilt leaf at the added key is the writer's own");

    callOverload(AbstractHOTIndexWriter.class, "closeFreshHOTSubtree", new Class<?>[] {Page.class, Throwable.class},
        rebuilt, new IllegalStateException("the publication failed"));

    assertTrue(keptRebuilt.isClosed(), "the rebuilt leaf at the added key");
    for (int i = 0; i < stored.size(); i++) {
      final HOTLeafPage storedLeaf = stored.get(i).leaf();
      assertFalse(storedLeaf.isClosed(), "the stored leaf " + i);
      assertEquals(HOTLeafPage.MAX_ENTRIES, storedLeaf.getEntryCount(), "the entries of stored leaf " + i);
      assertArrayEquals(firstKeys[i], storedLeaf.getKey(0), "the first key of stored leaf " + i);
      assertArrayEquals(new byte[] {1}, storedLeaf.copyStoredValue(0), "the first value of stored leaf " + i);
      if (i != changedLeaf) {
        assertTrue(slots.get(i).leaf().isClosed(), "the copy of leaf " + i);
      }
      storedLeaf.close();
    }
  }

  /** A leaf that splits stays whole if the split parts the new key alone from all its entries. */
  @ParameterizedTest
  @CsvSource({"10 20 30, 5, false", "16 17 18, 5, true", "16 17 18, 64, true", "16 17 18, 17, false",
      "16 17 18, 16, false", "16 17 18, 18, false", "16, 16, false", "16, 17, true", "16 64, 65, false"})
  void aLeafStaysWholeWhenTheNewKeyAlonePartsFromIt(final String keys, final int newKey, final boolean whole) {
    final AtomicLong pageKeys = new AtomicLong(10);
    try (HOTLeafPage leaf = new HOTLeafPage(1, 1, IndexType.PROJECTION)) {
      for (final String key : keys.split(" ")) {
        assertTrue(leaf.put(new byte[] {Byte.parseByte(key)}, new byte[] {1}));
      }
      final PageReference leafReference = new PageReference();
      leafReference.setPage(leaf);
      final byte[] key = {(byte) newKey};
      final LongSupplier allocator = pageKeys::incrementAndGet;
      final HOTIncrementalInsert.BiNode node = (HOTIncrementalInsert.BiNode) call(HOTIncrementalInsert.class,
          "splitOffNewKey", leaf, leafReference, key, new byte[] {2}, 2, IndexType.PROJECTION, allocator);
      if (!whole) {
        assertNull(node, "the key is present, or the split cuts through the leaf");
        return;
      }
      final boolean below = newKey < leaf.getFirstKey()[0];
      assertSame(leafReference, below
          ? node.right()
          : node.left());
      try (HOTLeafPage added = assertInstanceOf(HOTLeafPage.class, (below
          ? node.left()
          : node.right()).getPage())) {
        assertEquals(1, added.getEntryCount());
        assertArrayEquals(key, added.getFirstKey());
      }
    }
  }

  /**
   * Call a static method by name: the test sources of this change have to compile without the method
   * as well, or its fail-before proof (CONV-308) could not run.
   */
  private static @Nullable Object call(final Class<?> owner, final String name, final Object... arguments) {
    return invoke(Arrays.stream(owner.getDeclaredMethods())
                        .filter(candidate -> candidate.getName().equals(name))
                        .findFirst()
                        .orElseThrow(),
        arguments);
  }

  /** As {@link #call}, for an overloaded name: {@code parameterTypes} says which one to call. */
  private static @Nullable Object callOverload(final Class<?> owner, final String name, final Class<?>[] parameterTypes,
      final Object... arguments) {
    try {
      return invoke(owner.getDeclaredMethod(name, parameterTypes), arguments);
    } catch (final NoSuchMethodException e) {
      throw new AssertionError(e);
    }
  }

  private static @Nullable Object invoke(final Method method, final Object... arguments) {
    try {
      method.setAccessible(true);
      return method.invoke(null, arguments);
    } catch (final ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  /** Full leaves over adjacent ranges; {@code leafWithoutLast} lacks its last entry. */
  private static HOTIndirectPage build(final AtomicLong pageKeys, final int leafWithoutLast) {
    final List<HOTBulkBuilder.Entry> entries = new ArrayList<>(LEAVES * HOTLeafPage.MAX_ENTRIES);
    for (int leaf = 0; leaf < LEAVES; leaf++) {
      final int count = leaf == leafWithoutLast
          ? HOTLeafPage.MAX_ENTRIES - 1
          : HOTLeafPage.MAX_ENTRIES;
      for (int i = 0; i < count; i++) {
        entries.add(new HOTBulkBuilder.Entry(key((long) leaf * HOTLeafPage.MAX_ENTRIES + i), new byte[] {1}));
      }
    }
    return assembled(entries, pageKeys);
  }

  /**
   * The same full leaves, with {@link #NEW_VALUE} under {@code changedKey}. Every value keeps its
   * length, so the leaves hold the same keys as {@link #build} does.
   */
  private static HOTIndirectPage buildWithValue(final AtomicLong pageKeys, final byte[] changedKey) {
    final List<HOTBulkBuilder.Entry> entries = new ArrayList<>(LEAVES * HOTLeafPage.MAX_ENTRIES);
    for (long ordinal = 0; ordinal < (long) LEAVES * HOTLeafPage.MAX_ENTRIES; ordinal++) {
      final byte[] key = key(ordinal);
      entries.add(new HOTBulkBuilder.Entry(key, Arrays.equals(key, changedKey)
          ? NEW_VALUE
          : new byte[] {1}));
    }
    return assembled(entries, pageKeys);
  }

  private static HOTIndirectPage assembled(final List<HOTBulkBuilder.Entry> entries, final AtomicLong pageKeys) {
    final Page root = HOTBulkBuilder.build(entries, 1, IndexType.PROJECTION, pageKeys::incrementAndGet).rootPage();
    return assertInstanceOf(HOTIndirectPage.class, root);
  }

  private static byte[] key(final long ordinal) {
    return ByteBuffer.allocate(Long.BYTES).putLong(ordinal).array();
  }

  private static List<Slot> leaves(final HOTIndirectPage root) {
    final List<Slot> leaves = new ArrayList<>(LEAVES);
    collect(root, leaves);
    return leaves;
  }

  private static void collect(final HOTIndirectPage node, final List<Slot> leaves) {
    for (int slot = 0; slot < node.getNumChildren(); slot++) {
      switch (node.getChildReference(slot).getPage()) {
        case HOTIndirectPage inner -> collect(inner, leaves);
        case HOTLeafPage leaf -> leaves.add(new Slot(node, slot, leaf));
        case null, default -> throw new IllegalStateException("slot " + slot + " has no HOT page");
      }
    }
  }
}
