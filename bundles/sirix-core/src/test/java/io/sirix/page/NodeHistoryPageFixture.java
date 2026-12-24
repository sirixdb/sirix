/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.DeletedNode;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.delegates.NodeDelegate;
import io.sirix.node.interfaces.DataRecord;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Pages of node history written, read and compared through the page persister. */
final class NodeHistoryPageFixture {

  static final int SLOTS = NodeHistoryImage.SLOTS;

  static final ResourceConfiguration UNSALTED =
      ResourceConfiguration.newBuilder("node-history").saltRecordPages(false).build();

  private NodeHistoryPageFixture() {}

  /** A page under modification without entries. */
  static KeyValueLeafPage workingPage(final ResourceConfiguration config, final long pageKey, final int revision) {
    return new KeyValueLeafPage(pageKey, IndexType.RECORD_TO_REVISIONS, config, revision, null, null, false);
  }

  static DataRecord record(final long nodeKey, final Object entry) {
    return entry == NodeHistoryImage.REMOVED
        ? new DeletedNode(new NodeDelegate(nodeKey, -1, null, -1, 1, (SirixDeweyID) null))
        : new RevisionReferencesNode(nodeKey, ((int[]) entry).clone());
  }

  /** Write {@code entries} into a working page, last slot first when {@code descending}. */
  static KeyValueLeafPage workingPage(final ResourceConfiguration config, final long pageKey, final int revision,
      final Object[] entries, final boolean descending) {
    final KeyValueLeafPage page = workingPage(config, pageKey, revision);
    for (int i = 0; i < SLOTS; i++) {
      final int slot = descending
          ? SLOTS - 1 - i
          : i;
      if (entries[slot] != null) {
        page.setRecord(record(pageKey * SLOTS + slot, entries[slot]));
      }
    }
    return page;
  }

  static byte[] write(final ResourceConfiguration config, final KeyValueLeafPage page) {
    try (final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
      new PagePersister().serializePage(config, sink, page, SerializationType.DATA);
      return sink.toByteArray();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static KeyValueLeafPage read(final ResourceConfiguration config, final byte[] image) {
    try {
      return (KeyValueLeafPage) new PagePersister().deserializePage(config,
          new MemorySegmentBytesIn(MemorySegment.ofArray(image)), SerializationType.DATA);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Compare what {@code page} says of each of its keys with {@code entries}. */
  static void assertSays(final Object[] entries, final KeyValueLeafPage page) {
    final long firstKey = page.getPageKey() * SLOTS;
    int count = 0;
    for (int slot = 0; slot < SLOTS; slot++) {
      final DataRecord said = page.readNodeHistory(firstKey + slot);
      final Object entry = entries[slot];
      assertEquals(entry != null, page.hasSlot(slot), "slot " + slot + " is populated");
      if (entry == null) {
        assertNull(said, "slot " + slot);
        continue;
      }
      count++;
      assertEquals(firstKey + slot, said.getNodeKey());
      if (entry == NodeHistoryImage.REMOVED) {
        assertEquals(NodeKind.DELETE, said.getKind(), "slot " + slot);
      } else {
        assertArrayEquals((int[]) entry, assertInstanceOf(RevisionReferencesNode.class, said).getRevisions(),
            "slot " + slot);
      }
    }
    assertEquals(count, page.populatedSlotCount());
  }
}
