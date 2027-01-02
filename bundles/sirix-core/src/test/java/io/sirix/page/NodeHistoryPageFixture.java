/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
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
import java.util.TreeMap;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

  /** {@link #read} from a heap array instead of a memory segment. */
  static KeyValueLeafPage readFromArray(final ResourceConfiguration config, final byte[] image) {
    try {
      return (KeyValueLeafPage) new PagePersister().deserializePage(config, new ByteArrayBytesIn(image),
          SerializationType.DATA);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The header in front of the lanes is the one every record page has. */
  static void assertHeader(final ResourceConfiguration config, final int revision, final KeyValueLeafPage page) {
    final MemorySegment frame = page.getSlottedPage();
    assertEquals(page.getPageKey(), PageLayout.getRecordPageKey(frame));
    assertEquals(revision, page.getRevision());
    assertEquals(revision, PageLayout.getRevision(frame));
    assertEquals(IndexType.RECORD_TO_REVISIONS, page.getIndexType());
    assertEquals(IndexType.RECORD_TO_REVISIONS.getID(), PageLayout.getIndexType(frame));
    assertEquals(config.areDeweyIDsStored, PageLayout.areDeweyIDsStored(frame));
    assertEquals(page.populatedSlotCount(), PageLayout.getPopulatedCount(frame));
    assertEquals(PageLayout.getHeapEnd(frame), PageLayout.getHeapUsed(frame), "the lanes have no holes");
    assertTrue(PageLayout.getHeapUsed(frame) > 0);
    assertEquals(NodeHistoryFrame.LANES + PageLayout.getHeapEnd(frame), page.getSlotMemoryByteSize());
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

  /**
   * A working page that takes entries from a page that was read holds them as if it had written them:
   * the slots asked for say what the read page says, every other slot what it said before, and the
   * header counts what the page holds, no byte of a replaced record among it. So the page takes
   * further records and writes them all.
   *
   * @param preserved a slot that is marked as taken over from an older fragment until an entry comes
   */
  static void assertEntriesMove(final boolean deweyIds, final Object[] entries, final Object[] before,
      final long[] wanted, final int preserved) {
    final long pageKey = 3;
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("history").saltRecordPages(false).useDeweyIDs(deweyIds).build();
    final Object[] expected = before.clone();
    for (int slot = 0; slot < SLOTS; slot++) {
      if ((wanted[slot >>> 6] >>> slot & 1) != 0 && entries[slot] != null) {
        expected[slot] = entries[slot];
      }
    }
    final KeyValueLeafPage page = read(config, NodeHistoryImage.of(pageKey, 12, 0, entries, new TreeMap<>()).bytes());
    final KeyValueLeafPage working = workingPage(config, pageKey, 12, before, false);
    try {
      write(config, working); // which must not be what is written at the end
      working.markSlotForPreservation(preserved);
      working.copyNodeHistoryRuns(page, wanted);
      final MemorySegment frame = working.getSlottedPage();
      int populated = 0;
      int used = 0;
      int end = 0;
      for (int slot = 0; slot < SLOTS; slot++) {
        assertEquals(expected[slot] != null, working.hasSlot(slot), "slot " + slot);
        if (expected[slot] != null) {
          populated++;
          used += PageLayout.getDirDataLength(frame, slot);
          end = Math.max(end, PageLayout.getDirHeapOffset(frame, slot) + PageLayout.getDirDataLength(frame, slot));
          final DataRecord said = config.recordPersister.deserialize(new MemorySegmentBytesIn(working.getSlot(slot)),
              pageKey * SLOTS + slot, null, config);
          if (expected[slot] == NodeHistoryImage.REMOVED) {
            assertEquals(NodeKind.DELETE, said.getKind(), "slot " + slot);
          } else {
            assertArrayEquals((int[]) expected[slot],
                assertInstanceOf(RevisionReferencesNode.class, said).getRevisions(), "slot " + slot);
          }
        }
      }
      assertEquals(populated, working.populatedSlotCount());
      assertEquals(populated, PageLayout.getPopulatedCount(frame));
      assertEquals(used, PageLayout.getHeapUsed(frame));
      assertTrue(PageLayout.getHeapEnd(frame) >= end, "records lie behind the end of the heap");
      final boolean replaced = (wanted[preserved >>> 6] >>> preserved & 1) != 0 && entries[preserved] != null;
      assertEquals(!replaced, PageLayout.isSlotPreserved(frame, preserved));
      assertArrayEquals(NodeHistoryImage.of(pageKey, 12, 0, expected, new TreeMap<>()).bytes(), write(config, working),
          "the page writes what it held before it took the entries");
      for (final int slot : new int[] {preserved, SLOTS - 1 - preserved}) {
        expected[slot] = new int[] {slot, 5_000};
        working.setRecord(record(pageKey * SLOTS + slot, expected[slot]));
      }
      assertArrayEquals(NodeHistoryImage.of(pageKey, 12, 0, expected, new TreeMap<>()).bytes(), write(config, working));
    } finally {
      working.close();
      page.close();
    }
  }

  /** Revisions whose gaps all take 20 bits and do not repeat: 81 bytes for each group of 32. */
  static int[] wide(final int first, final int length) {
    final int[] list = new int[length];
    list[0] = first;
    for (int i = 1; i < length; i++) {
      list[i] = list[i - 1] + (1 << 20) - i * i % 1009;
    }
    return list;
  }
}
