/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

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
