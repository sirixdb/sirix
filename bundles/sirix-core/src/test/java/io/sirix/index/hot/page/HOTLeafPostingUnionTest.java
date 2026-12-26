/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.NodeReferencesSerializer;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.lang.reflect.InvocationTargetException;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-313: a posting the chunk already holds is no change. A writer asks the stored leaf what a
 * union would make of a chunk before it copies the leaf, so the answer has to be what the merge
 * makes of it, in every form of either side.
 */
@Verifies("TXN-313")
final class HOTLeafPostingUnionTest {

  private static final byte[] KEY = {1, 2, 3};
  private static final byte[] UNCHANGED = unchanged();

  @BeforeAll
  static void allocator() {
    Allocators.getInstance().init(1L << 30);
  }

  /** The number of postings a chunk holds: none (a tombstone), a list, a full list, a bitmap. */
  static List<Integer> storedCounts() {
    return List.of(0, 1, 63, 64, 65, 200);
  }

  /** The postings {@code from} (inclusive) to {@code to} (exclusive), as a chunk stores them. */
  private static byte[] postings(final int from, final int to) {
    return NodeReferencesSerializer.serialize(references(from, to));
  }

  private static NodeReferences references(final int from, final int to) {
    final Roaring64Bitmap nodeKeys = new Roaring64Bitmap();
    for (int nodeKey = from; nodeKey < to; nodeKey++) {
      nodeKeys.addLong(nodeKey);
    }
    return new NodeReferences(nodeKeys);
  }

  private static HOTLeafPage leafWith(final byte[] stored) {
    final HOTLeafPage leaf = new HOTLeafPage(1, 1, IndexType.PATH);
    assertTrue(leaf.put(KEY, stored));
    return leaf;
  }

  /**
   * {@link HOTLeafPage}{@code .postingUnion}, called by name: the test sources of this change have to
   * compile without it as well, or its fail-before proof (CONV-308) could not run.
   */
  private static byte @Nullable [] postingUnion(final HOTLeafPage leaf, final int index, final byte[] value,
      final int valueLen) {
    try {
      return (byte[]) HOTLeafPage.class.getMethod("postingUnion", int.class, byte[].class, int.class)
                                       .invoke(leaf, index, value, valueLen);
    } catch (final InvocationTargetException failure) {
      if (failure.getCause() instanceof RuntimeException cause) {
        throw cause;
      }
      throw new AssertionError(failure.getCause());
    } catch (final ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  private static byte[] unchanged() {
    try {
      return (byte[]) HOTLeafPage.class.getField("POSTING_UNION_UNCHANGED").get(null);
    } catch (final ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  private static byte[] merged(final HOTLeafPage leaf, final byte[] value, final int valueLen) {
    try (HOTLeafPage copy = leaf.copyForRevision(2)) {
      assertTrue(copy.mergeWithNodeRefs(KEY, KEY.length, value, valueLen));
      return copy.copyStoredValue(copy.findEntry(KEY));
    }
  }

  @ParameterizedTest
  @MethodSource("storedCounts")
  void theUnionIsUnchangedExactlyWhenEveryPostingIsThere(final int count) {
    final byte[] stored = postings(0, count);
    try (HOTLeafPage leaf = leafWith(stored)) {
      final int index = leaf.findEntry(KEY);
      for (final int from : new int[] {0, count / 2, Math.max(0, count - 1), count, count + 5}) {
        for (final int added : new int[] {1, 2, 70}) {
          final byte[] value = postings(from, from + added);
          final byte[] buffer = Arrays.copyOf(value, value.length + 9);
          Arrays.fill(buffer, value.length, buffer.length, (byte) 7);
          for (final byte[] argument : List.of(value, buffer)) {
            final byte[] union = postingUnion(leaf, index, argument, value.length);
            final byte[] merged = merged(leaf, argument, value.length);
            final String what = "postings " + from + ".." + (from + added - 1) + " into " + count;
            final NodeReferences expected = NodeReferencesSerializer.deserialize(stored);
            NodeReferencesSerializer.merge(expected, NodeReferencesSerializer.deserialize(value));
            assertEquals(expected.getNodeKeys(), NodeReferencesSerializer.deserialize(merged).getNodeKeys(), what);
            if (from + added <= count) {
              assertSame(UNCHANGED, union, what);
              assertArrayEquals(stored, merged, what);
            } else if (union != null) {
              assertArrayEquals(merged, union, what);
            } else {
              assertTrue(added == 1 && count > 0 && count < 64, "only a list takes one posting undecoded: " + what);
            }
          }
        }
      }
      assertArrayEquals(stored, leaf.copyStoredValue(index), "asking does not touch the leaf");
    }
  }

  @ParameterizedTest
  @MethodSource("storedCounts")
  void aTombstoneIsAChangeOfAChunkWithPostingsOnly(final int count) {
    final byte[] tombstone = postings(0, 0);
    try (HOTLeafPage leaf = leafWith(postings(0, count))) {
      final byte[] union = postingUnion(leaf, leaf.findEntry(KEY), tombstone, tombstone.length);
      if (count == 0) {
        assertSame(UNCHANGED, union);
      } else {
        assertArrayEquals(tombstone, union);
      }
      assertArrayEquals(tombstone, merged(leaf, tombstone, tombstone.length));
    }
  }

  /** A writer splits the leaf when a merge reports that the union does not fit. */
  @Test
  void aUnionThatDoesNotFitIsReportedAndLeavesTheLeafAsItIs() {
    final byte[] stored = postings(0, 65);
    try (HOTLeafPage leaf = leafWith(stored)) {
      final byte[] filler = new byte[1_000];
      for (byte next = 0; leaf.put(new byte[] {2, next}, filler); next++) {
        assertTrue(next < Byte.MAX_VALUE, "the leaf never got full");
      }
      final Roaring64Bitmap scattered = new Roaring64Bitmap();
      for (long nodeKey = 0; nodeKey < 2_000; nodeKey++) {
        scattered.addLong(nodeKey * 31);
      }
      final byte[] value = NodeReferencesSerializer.serialize(new NodeReferences(scattered));
      assertFalse(leaf.mergeWithNodeRefs(KEY, KEY.length, value, value.length));
      assertArrayEquals(stored, leaf.copyStoredValue(leaf.findEntry(KEY)));
    }
  }

  /** A malformed chunk must not get into a leaf, whatever the leaf holds. */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 65})
  void aMalformedValueIsRefused(final int count) {
    final byte[] unordered = {0, 2, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 3};
    try (HOTLeafPage leaf = leafWith(postings(0, count))) {
      final int index = leaf.findEntry(KEY);
      assertThrows(IllegalArgumentException.class, () -> postingUnion(leaf, index, unordered, unordered.length));
      assertThrows(IllegalArgumentException.class, () -> merged(leaf, unordered, unordered.length));
    }
  }
}
