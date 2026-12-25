/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.api.StorageEngineReader;
import io.sirix.index.IndexType;
import io.sirix.page.IndirectPage;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.UberPage;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * MEM-303 item 9: which indirect pages of a keyed trie are known to point at record pages alone.
 */
final class KeyedTrieReaderLastLevelTest {

  private static final int LEVELS = 3;

  private final StorageEngineReader storage = mock(StorageEngineReader.class);
  private final RevisionRootPage revisionRoot = mock(RevisionRootPage.class);
  private final PageReference root = new PageReference().setKey(1L);

  /** The pages on the way to record page 0, the root first. */
  private final IndirectPage[] path = new IndirectPage[LEVELS];

  private final PageReference recordPage;

  KeyedTrieReaderLastLevelTest() {
    PageReference reference = root;
    for (int level = 0; level < LEVELS; level++) {
      path[level] = new IndirectPage();
      when(storage.dereferenceIndirectPageReference(reference)).thenReturn(path[level]);
      reference = path[level].getOrCreateReference(0).setKey(level + 2L);
    }
    recordPage = reference;
    when(storage.getCurrentMaxIndirectPageTreeLevel(IndexType.DOCUMENT, -1, revisionRoot)).thenReturn(LEVELS);
  }

  private PageReference read(final long recordPageKey) {
    return new KeyedTrieReader().getReferenceToLeafOfSubtree(storage, new UberPage(), root, recordPageKey, -1,
        IndexType.DOCUMENT, revisionRoot);
  }

  @Test
  @Verifies("MEM-303")
  void onlyThePageAReadLeavesTowardsARecordPageIsMarked() {
    for (final IndirectPage page : path) {
      assertFalse(page.pointsAtRecordPagesOnly(), "nothing is known before a read");
    }
    assertSame(recordPage, read(0));
    assertFalse(path[0].pointsAtRecordPagesOnly());
    assertFalse(path[1].pointsAtRecordPagesOnly());
    assertTrue(path[2].pointsAtRecordPagesOnly());
  }

  /** The missing child is one level above the record pages, so no page of the last level was read. */
  @Test
  @Verifies("MEM-303")
  void aReadThatEndsAboveTheLastLevelMarksNothing() {
    assertNull(read(Constants.INP_REFERENCE_COUNT));
    for (final IndirectPage page : path) {
      assertFalse(page.pointsAtRecordPagesOnly());
    }
  }

  /** A writer changes its copy: a level grows on top of it, so what was known is not carried over. */
  @Test
  @Verifies("MEM-303")
  void aCopyStartsUnmarked() {
    read(0);
    assertFalse(new IndirectPage(path[2]).pointsAtRecordPagesOnly());
  }
}
