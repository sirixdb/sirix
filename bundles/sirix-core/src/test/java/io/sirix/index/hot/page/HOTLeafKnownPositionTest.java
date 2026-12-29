/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.NodeReferencesSerializer;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.lang.reflect.InvocationTargetException;
import java.util.Arrays;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-313: a writer which has decided on a leaf changes it, or its copy, at the place the decision
 * found. The change has to be the one a leaf makes that searches for itself, and a place which is
 * not the place of the key has to be refused while Java assertions are on.
 */
@Verifies("TXN-313")
final class HOTLeafKnownPositionTest {

  /** More bytes than any key uses: a writer passes its reusable buffer. */
  private static final int BUFFER = 24;
  /** The bytes most keys have in common. */
  private static final int SHARED = 6;

  @BeforeAll
  static void allocator() {
    Allocators.getInstance().init(1L << 30);
  }

  private static byte[] posting(final long nodeKey) {
    final Roaring64Bitmap nodeKeys = new Roaring64Bitmap();
    nodeKeys.addLong(nodeKey);
    return NodeReferencesSerializer.serialize(new NodeReferences(nodeKeys));
  }

  private static NodeReferences references(final int count) {
    final Roaring64Bitmap nodeKeys = new Roaring64Bitmap();
    for (long nodeKey = 0; nodeKey < count; nodeKey++) {
      nodeKeys.addLong(nodeKey);
    }
    return new NodeReferences(nodeKeys);
  }

  private static boolean put(final HOTLeafPage leaf, final byte[] key, final int keyLen, final byte[] value) {
    return leaf.getIndexType().hasOpaqueValues()
        ? leaf.putOrReplace(key, keyLen, value)
        : leaf.mergeWithNodeRefs(key, keyLen, value, value.length);
  }

  /**
   * The method under test, called by name: the test sources of this change have to compile without it
   * as well, or its fail-before proof (CONV-308) could not run.
   */
  private static boolean putAt(final HOTLeafPage leaf, final int position, final byte[] key, final int keyLen,
      final byte[] value) {
    try {
      return leaf.getIndexType().hasOpaqueValues()
          ? (boolean) HOTLeafPage.class.getMethod("putOrReplaceAt", int.class, byte[].class, int.class, byte[].class)
                                       .invoke(leaf, position, key, keyLen, value)
          : (boolean) HOTLeafPage.class.getMethod("mergeWithNodeRefsAt", int.class, byte[].class, int.class,
              byte[].class, int.class)
                                       .invoke(leaf, position, key, keyLen, value, value == null
                                           ? 0
                                           : value.length);
    } catch (final InvocationTargetException failure) {
      if (failure.getCause() instanceof RuntimeException cause) {
        throw cause;
      }
      if (failure.getCause() instanceof AssertionError refusal) {
        throw refusal;
      }
      throw new IllegalStateException(failure.getCause());
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException(e); // no AssertionError: that is what a refusal throws
    }
  }

  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PATH", "CAS", "PROJECTION"})
  void theChangeIsTheOneOfALeafThatSearches(final IndexType type) {
    for (int seed = 0; seed < 12; seed++) {
      final SplittableRandom random = new SplittableRandom(seed);
      try (HOTLeafPage searching = new HOTLeafPage(1, 1, type); HOTLeafPage told = new HOTLeafPage(1, 1, type)) {
        for (int step = 0; step < 900; step++) {
          // Few distinct bytes behind a long shared start: keys come again, are prefixes of each other,
          // and now and then shorten the common prefix of the leaf.
          final byte[] key = new byte[BUFFER];
          Arrays.fill(key, 0, SHARED, (byte) 9);
          final int keyLen = SHARED + random.nextInt(1, 5);
          for (int at = SHARED; at < BUFFER; at++) {
            key[at] = (byte) random.nextInt(-3, 4);
          }
          if (random.nextInt(200) == 0) {
            key[random.nextInt(SHARED)] = (byte) random.nextInt(256);
          }
          putIntoBoth(searching, told, key, keyLen, posting(random.nextInt(300)));
        }
        assertTrue(told.getEntryCount() > 100, "entries: " + told.getEntryCount());
        assertSameEntries(searching, told);
      }
    }
  }

  /** A leaf refuses the entry too many, and then an entry it has can still get another value. */
  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PATH", "PROJECTION"})
  void aFullLeafRefusesTheEntry(final IndexType type) {
    try (HOTLeafPage searching = new HOTLeafPage(1, 1, type); HOTLeafPage told = new HOTLeafPage(1, 1, type)) {
      for (int id = 0; id < HOTLeafPage.MAX_ENTRIES; id++) {
        assertTrue(putIntoBoth(searching, told, new byte[] {1, (byte) (id >> 8), (byte) id}, 3, posting(id)));
      }
      assertFalse(putIntoBoth(searching, told, new byte[] {1, 0, 7, 7}, 4, posting(1)));
      assertTrue(putIntoBoth(searching, told, new byte[] {1, 0, 7}, 3, posting(1)));
      assertSameEntries(searching, told);
    }
  }

  /**
   * A key which shortens the common prefix makes every entry longer; without room for that the leaf
   * refuses it.
   */
  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PATH", "PROJECTION"})
  void aLeafWithoutRoomForAShorterPrefixRefusesTheKey(final IndexType type) {
    final byte[] value = NodeReferencesSerializer.serialize(references(60));
    final byte[] key = new byte[200];
    try (HOTLeafPage searching = new HOTLeafPage(1, 1, type); HOTLeafPage told = new HOTLeafPage(1, 1, type)) {
      int id = 0;
      do {
        key[198] = (byte) (id >> 8);
        key[199] = (byte) id++;
      } while (putIntoBoth(searching, told, key, 200, value));
      final int entries = told.getEntryCount();
      assertTrue(entries < HOTLeafPage.MAX_ENTRIES, "the bytes are the limit, not the entries: " + entries);
      assertFalse(putIntoBoth(searching, told, new byte[] {5}, 1, posting(1)));
      assertEquals(entries, told.getEntryCount());
      assertSameEntries(searching, told);
    }
  }

  private static boolean putIntoBoth(final HOTLeafPage searching, final HOTLeafPage told, final byte[] key,
      final int keyLen, final byte[] value) {
    final boolean stored = put(searching, key, keyLen, value);
    assertEquals(stored, putAt(told, told.findEntry(key, keyLen), key, keyLen, value));
    return stored;
  }

  private static void assertSameEntries(final HOTLeafPage searching, final HOTLeafPage told) {
    assertEquals(searching.getEntryCount(), told.getEntryCount());
    for (int slot = 0; slot < told.getEntryCount(); slot++) {
      assertArrayEquals(searching.getKey(slot), told.getKey(slot));
      assertArrayEquals(searching.copyStoredValue(slot), told.copyStoredValue(slot));
    }
  }

  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PATH", "PROJECTION"})
  void aPlaceThatIsNotTheOneOfTheKeyIsRefused(final IndexType type) {
    final byte[] value = posting(1);
    try (HOTLeafPage leaf = new HOTLeafPage(1, 1, type)) {
      for (final byte last : new byte[] {10, 20, 30}) {
        assertTrue(put(leaf, new byte[] {1, last}, 2, value));
      }
      for (final byte last : new byte[] {5, 10, 15, 20, 25, 30, 35}) {
        final byte[] key = {1, last};
        final int right = leaf.findEntry(key);
        for (int position = -5; position < 4; position++) {
          if (position != right) {
            final int wrong = position;
            assertThrows(AssertionError.class, () -> putAt(leaf, wrong, key, 2, value),
                () -> "position " + wrong + " for " + last);
          }
        }
      }
      assertEquals(3, leaf.getEntryCount(), "a refusal changes nothing");
    }
  }

  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PATH", "PROJECTION"})
  void argumentsAreChecked(final IndexType type) {
    final byte[] value = posting(1);
    try (HOTLeafPage leaf = new HOTLeafPage(1, 1, type)) {
      assertThrows(NullPointerException.class, () -> putAt(leaf, -1, null, 0, value));
      assertThrows(NullPointerException.class, () -> putAt(leaf, -1, new byte[] {1}, 1, null));
      assertThrows(IndexOutOfBoundsException.class, () -> putAt(leaf, -1, new byte[] {1}, 2, value));
      assertEquals(0, leaf.getEntryCount());
    }
  }
}
