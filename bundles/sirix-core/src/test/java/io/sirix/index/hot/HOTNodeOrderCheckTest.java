/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The writer publishes a node only if its children are in key order: a child's keys all come after
 * the keys of the child in front (I8, I12).
 */
@Verifies("FMT-309")
final class HOTNodeOrderCheckTest {
  @TempDir
  private Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** Children are separated by a bar; a child which has several leaves separates them by a plus. */
  @ParameterizedTest
  @CsvSource({"10 20 | 30, false", "10 | 20 50 | 60, false", "10 + 20 | 30, false", "10 | 20 + 30 | 40, false",
      // the last key of a leaf is not below the next child
      "10 40 | 30, true", "10 | 20 50 | 40, true", "10 30 | 30, true", "10 | 10, true", "30 | 10, true",
      // nor that of a child of several leaves
      "10 + 40 | 30, true", "10 + 30 | 30, true", "10 | 20 + 50 | 40, true",
      // whose first key counts too if the child itself is out of order
      "35 + 20 | 30, true", "30 + 20 | 30, true", "10 | 35 + 20 | 30, true",
      // a leaf in front of a child of several leaves
      "10 40 | 30 + 50, true", "10 20 | 30 + 50, false",
      // an empty leaf says nothing, and the child in front of it still counts
      "10 20 | '' | 15, true", "10 20 | '' | 30, false"})
  void theKeysOfAChildComeAfterThoseOfTheChildInFront(final String children, final boolean refused)
      throws ReflectiveOperationException {
    assertEquals(refused, refused(children));
  }

  /** The writer compares with copies of keys, in buffers which it uses again. */
  @Test
  void keysOfAnyLengthAreCompared() throws ReflectiveOperationException {
    final String shared = "10" + "ff".repeat(69);
    assertEquals(false, refused(shared + "01 " + shared + "05 | " + shared + "07"));
    assertEquals(true, refused(shared + "01 " + shared + "05 | " + shared + "03"));
    assertEquals(false, refused(shared + "01 + " + shared + "05 | " + shared + "07"));
    assertEquals(true, refused(shared + "09 + " + shared + "05 | " + shared + "07"));
    // A shorter key after a longer one: what the buffer still holds behind it does not count.
    assertEquals(false, refused(shared + " | 20 | 2001"));
    assertEquals(false, refused(shared + " | 20 + 21 | 2101"));
  }

  /**
   * A key goes into the buffer the writer has if it fits, to the last byte; only a longer one gets a
   * new buffer.
   */
  @ParameterizedTest
  @CsvSource({"3, true", "4, true", "5, false"})
  void aKeyWhichFitsAllocatesNothing(final int length, final boolean fits) throws ReflectiveOperationException {
    try (HOTLeafPage leaf = new HOTLeafPage(1, 1, IndexType.PROJECTION)) {
      final byte[] key = {9, 8, 7, 6, 5};
      final byte[] stored = Arrays.copyOf(key, length);
      assertTrue(leaf.put(stored, new byte[1]));
      final byte[] buffer = new byte[4];
      final byte[] copy = keyCopiedInto(buffer, leaf, length);
      assertEquals(fits, copy == buffer);
      assertArrayEquals(stored, Arrays.copyOf(copy, length));
    }
  }

  /** By name, so that the other tests of this module still compile on a writer without the method. */
  private static byte[] keyCopiedInto(final byte[] buffer, final HOTLeafPage leaf, final int length)
      throws ReflectiveOperationException {
    final Method method = AbstractHOTIndexWriter.class.getDeclaredMethod("keyCopiedInto", byte[].class,
        HOTLeafPage.class, int.class, int.class);
    method.setAccessible(true);
    return (byte[]) method.invoke(null, buffer, leaf, 0, length);
  }

  private boolean refused(final String children) throws ReflectiveOperationException {
    try (HOTRawTrie trie =
        new HOTRawTrie(directory.resolve("database" + databases++), IndexType.PROJECTION, VersioningType.FULL)) {
      final String[] parts = children.split("\\|");
      final PageReference[] references = new PageReference[parts.length];
      final int[] partials = new int[parts.length];
      for (int i = 0; i < parts.length; i++) {
        final String[] leaves = parts[i].split("\\+");
        references[i] = leaves.length == 1
            ? leaf(trie, leaves[0])
            : trie.node(new int[] {7}, new int[] {0, 1}, leaf(trie, leaves[0]), leaf(trie, leaves[1]));
        partials[i] = i;
      }
      return trie.refusedByTheWriter(trie.node(parts.length == 2
          ? new int[] {1}
          : new int[] {1, 2}, partials, references));
    }
  }

  private int databases;

  private static PageReference leaf(final HOTRawTrie trie, final String keys) {
    final String present = keys.replace("''", "").strip();
    return present.isEmpty()
        ? trie.leaf(1)
        : trie.leaf(1, present.split(" "));
  }
}
