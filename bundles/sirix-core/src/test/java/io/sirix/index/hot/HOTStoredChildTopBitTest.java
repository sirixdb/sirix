/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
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

import java.nio.file.Path;

/**
 * FMT-309, FMT-311 clause 1.2: a node made from some children of another may have a less significant
 * top bit than that one. A stored child which branches at a bit above it cannot stand there, and the
 * insert has to take another way, as it does before the commit.
 */
final class HOTStoredChildTopBitTest {
  @TempDir
  private Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** Each value fills a leaf, as a segment of a projection does. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-309")
  @Verifies("FMT-311")
  void anInsertBesideStoredNodesGoesAnotherWayWhereOneWouldStandAboveItsParent(final VersioningType versioning) {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, versioning)) {
      trie.play("01ae/40000 00e8/40000 01e7/40000 00d7/40000 0132/40000 0094/40000");
      trie.commit();
      trie.play("0074/40000");
      trie.commit();
      trie.reopen();
      trie.check();
    }
  }
}
