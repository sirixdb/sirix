/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.exception.SirixIOException;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage.ParkedSlots;
import io.sirix.io.Writer;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/** TXN-710 clause 4 and 6 for one leaf: what comes back is the leaf that left, or an error. */
final class ParkedHOTLeafPageTest {

  private static final int REVISION = 7;

  /** The bytes of the spill file, and the last place asked for. */
  private byte[] spilled = new byte[0];
  private long askedPlace;
  private final Writer store = store();

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Verifies("TXN-710")
  @DisplayName("a leaf comes back with its entries, its changes and its relation to the stored one")
  void aLeafComesBackAsItWas(final boolean copyOfAStoredLeaf) {
    final HOTLeafPage stored = leaf();
    final HOTLeafPage leaf = copyOfAStoredLeaf
        ? stored.copyForRevision(REVISION)
        : stored;
    final long[] olderFragments = {11L, 13L};
    leaf.clearDirtyBitmap();
    if (copyOfAStoredLeaf) {
      leaf.setCompletePageRef(stored);
    }
    assertTrue(leaf.putOrReplace(key(3), value(300)));
    leaf.setOlderFragmentChecksums(olderFragments);
    leaf.setAncestorOwnedBits(new int[] {1, 5}, new byte[] {1, 0});
    final int entries = leaf.getEntryCount();
    final int dirty = leaf.dirtyEntryCount();
    final int used = leaf.getUsedSlotsSize();
    final int revision = leaf.getRevision();
    assertTrue(dirty > 0 && dirty < entries, () -> dirty + " changed entries of " + entries);

    final ParkedSlots place = new ParkedSlots();
    leaf.park(store, place);

    assertEquals(-1L, askedPlace, "a new place");
    assertTrue(leaf.isClosed(), "its frame is free");
    final HOTLeafPage back = leaf.restoreParked(store, place);
    assertFalse(back.isClosed());
    assertEquals(entries, back.getEntryCount());
    assertEquals(used, back.getUsedSlotsSize());
    assertEquals(revision, back.getRevision());
    assertEquals(leaf.getPageKey(), back.getPageKey());
    assertEquals(IndexType.CAS, back.getIndexType());
    for (int entry = 0; entry < 20; entry++) {
      final int position = back.findEntry(key(entry));
      assertTrue(position >= 0, "entry " + entry);
      assertArrayEquals(key(entry), back.getKey(position));
      assertArrayEquals(value(entry == 3
          ? 300
          : entry), back.getValue(position));
      assertEquals(entry == 3, back.isEntryDirty(position), "whether entry " + entry + " was changed");
    }
    assertArrayEquals(olderFragments, back.getOlderFragmentChecksums());
    assertArrayEquals(new int[] {1, 5}, back.getAncestorOwnedBits());
    assertArrayEquals(new byte[] {1, 0}, back.getAncestorOwnedValues());
    if (copyOfAStoredLeaf) {
      assertNotNull(back.getCompletePageRef(), "it is still a change of a stored leaf");
      assertTrue(back.wouldEmitSparseFragment());
      stored.close();
    } else {
      assertNull(back.getCompletePageRef());
    }

    // It can change and leave again, to the same place.
    assertTrue(back.putOrReplace(key(4), value(400)));
    back.park(store, place);
    assertEquals(4_096L, askedPlace, "the same place");
    final HOTLeafPage again = back.restoreParked(store, place);
    assertArrayEquals(value(400), again.getValue(again.findEntry(key(4))));
    assertArrayEquals(value(300), again.getValue(again.findEntry(key(3))));
    again.close();
  }

  @Test
  @Verifies("TXN-710")
  @DisplayName("a changed byte of the spilled slots is refused, and the undamaged leaf can still come back")
  void aDamagedLeafDoesNotComeBack() {
    final HOTLeafPage leaf = leaf();
    final ParkedSlots place = new ParkedSlots();
    leaf.park(store, place);
    for (final int position : new int[] {0, spilled.length / 2, spilled.length - 1}) {
      spilled[position] ^= 4;
      final long frames = FrameSlotAllocator.getInstance().getActiveMemoryBytes();
      final var refusal = assertThrows(SirixIOException.class, () -> leaf.restoreParked(store, place));
      assertTrue(String.valueOf(refusal.getMessage()).contains("damaged"), refusal::toString);
      assertEquals(frames, FrameSlotAllocator.getInstance().getActiveMemoryBytes(), "the frame of the refused leaf");
      spilled[position] ^= 4;
    }
    final HOTLeafPage back = leaf.restoreParked(store, place);
    assertEquals(20, back.getEntryCount());
    back.close();
  }

  @Test
  @Verifies("TXN-710")
  @DisplayName("a leaf from which every entry was removed comes back empty and can be filled")
  void anEmptyLeafComesBack() {
    final HOTLeafPage leaf = new HOTLeafPage(43L, REVISION, IndexType.CAS);
    final ParkedSlots place = new ParkedSlots();
    leaf.park(store, place);
    final HOTLeafPage back = leaf.restoreParked(store, place);
    assertEquals(0, back.getEntryCount());
    assertTrue(back.put(key(1), value(1)));
    assertArrayEquals(value(1), back.getValue(back.findEntry(key(1))));
    back.close();
  }

  @Test
  @Verifies("TXN-710")
  @DisplayName("a leaf that somebody reads, that is closed or that left the index stays")
  void aLeafInUseStays() {
    final HOTLeafPage guarded = leaf();
    assertTrue(guarded.canBeParked());
    assertTrue(guarded.acquireGuard());
    assertFalse(guarded.canBeParked());
    assertThrows(IllegalStateException.class, () -> guarded.park(store, new ParkedSlots()));
    assertFalse(guarded.isClosed());
    guarded.releaseGuard();
    assertTrue(guarded.canBeParked());
    assertThrows(IllegalStateException.class, () -> guarded.restoreParked(store, new ParkedSlots()), "it is in memory");
    guarded.markOrphaned();
    assertFalse(guarded.canBeParked());
    guarded.close();
    final HOTLeafPage closed = leaf();
    closed.close();
    assertFalse(closed.canBeParked());
    assertThrows(IllegalStateException.class, () -> closed.park(store, new ParkedSlots()));
    assertEquals(0, spilled.length, "nothing was written");
  }

  private static HOTLeafPage leaf() {
    final HOTLeafPage leaf = new HOTLeafPage(42L, REVISION, IndexType.CAS);
    for (int entry = 0; entry < 20; entry++) {
      assertTrue(leaf.put(key(entry), value(entry)));
    }
    return leaf;
  }

  private static byte[] key(final int entry) {
    return ("a common beginning " + (char) ('a' + entry)).getBytes(StandardCharsets.UTF_8);
  }

  private static byte[] value(final int value) {
    return ("value " + value).getBytes(StandardCharsets.UTF_8);
  }

  private Writer store() {
    final Writer writer = mock(Writer.class);
    doAnswer(call -> {
      askedPlace = call.getArgument(0);
      final int length = call.getArgument(2);
      assertEquals(HOTLeafPage.DEFAULT_SIZE, (int) call.getArgument(3));
      spilled = ((MemorySegment) call.getArgument(1)).asSlice(0L, length).toArray(ValueLayout.JAVA_BYTE);
      return askedPlace < 0L
          ? 4_096L
          : askedPlace;
    }).when(writer).writeSpilledBytes(anyLong(), any(), anyInt(), anyInt());
    doAnswer(call -> {
      assertEquals(4_096L, (long) call.getArgument(0));
      final int length = call.getArgument(2);
      MemorySegment.copy(spilled, 0, call.getArgument(1), ValueLayout.JAVA_BYTE, 0L, length);
      return null;
    }).when(writer).readSpilledBytes(anyLong(), any(), anyInt());
    return writer;
  }
}
