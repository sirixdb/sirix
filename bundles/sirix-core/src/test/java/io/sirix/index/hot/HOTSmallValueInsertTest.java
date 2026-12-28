/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.ByteBuffer;
import java.nio.file.Path;

/** FMT-309 with one posting to a key: more keys than a leaf page takes, and a few far from them. */
@Verifies("FMT-309")
final class HOTSmallValueInsertTest {
  /** One key more than a leaf page has entries, so that the keys lie in two leaves of one node. */
  private static final int CLOSE_KEYS = 513;

  @TempDir
  private Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /**
   * Seed -1997636 of {@link HOTVersionedBoundPropertyTest}, reduced. The last key cuts a node between
   * two children, and the part behind the cut must not keep the branch whose zero-side is in front.
   * None of the keys can be left out.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aKeyWhichCutsANodeGoesIn(final VersioningType versioning) {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PATH, versioning)) {
      put(trie, 0x6000);
      for (int i = 0; i < CLOSE_KEYS; i++) {
        put(trie, 0x5000 + 5 * i);
      }
      trie.check();
      for (final int key : new int[] {0xe000, 0x9000, 0x1000, 0x0000, 0x3000}) {
        put(trie, key);
        trie.check();
      }
      trie.commit();
      trie.reopen();
    }
  }

  /** The key of a path index: the path node key with its sign bit flipped, and the chunk 0. */
  private static void put(final HOTRawTrie trie, final int pathNodeKey) {
    trie.put(ByteBuffer.allocate(Long.BYTES + Integer.BYTES).putLong(Long.MIN_VALUE ^ pathNodeKey).array(),
        HOTRawTrie.postings(1, pathNodeKey, 1));
  }
}
