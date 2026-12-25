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
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A frontier that is built anew takes the stored leaves over that it contains again entry for entry
 * (TXN-313), on every level of the new structure, and gives the frames of their copies back.
 */
@Verifies("TXN-313")
final class HOTFrontierRebuildKeepsStoredLeavesTest {

  /** More leaves than one node holds, so the structure has a second level. */
  private static final int LEAVES = 2 * HOTIndirectPage.MAX_NODE_ENTRIES;

  /** One leaf of the rebuilt structure: its slot and the page that was in it. */
  private record Slot(HOTIndirectPage parent, int index, HOTLeafPage leaf) {
    PageReference reference() {
      return parent.getChildReference(index);
    }
  }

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
    AbstractHOTIndexWriter.keepStoredLeaves(rebuilt, sources);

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

  /** Full leaves over adjacent ranges; {@code leafWithoutLast} lacks its last entry. */
  private static HOTIndirectPage build(final AtomicLong pageKeys, final int leafWithoutLast) {
    final List<HOTBulkBuilder.Entry> entries = new ArrayList<>(LEAVES * HOTLeafPage.MAX_ENTRIES);
    for (int leaf = 0; leaf < LEAVES; leaf++) {
      final int count = leaf == leafWithoutLast
          ? HOTLeafPage.MAX_ENTRIES - 1
          : HOTLeafPage.MAX_ENTRIES;
      for (int i = 0; i < count; i++) {
        final byte[] key = ByteBuffer.allocate(Long.BYTES).putLong((long) leaf * HOTLeafPage.MAX_ENTRIES + i).array();
        entries.add(new HOTBulkBuilder.Entry(key, new byte[] {1}));
      }
    }
    final Page root = HOTBulkBuilder.build(entries, 1, IndexType.PROJECTION, pageKeys::incrementAndGet).rootPage();
    return assertInstanceOf(HOTIndirectPage.class, root);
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
