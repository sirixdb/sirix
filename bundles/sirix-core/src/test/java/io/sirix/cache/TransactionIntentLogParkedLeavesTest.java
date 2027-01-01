/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.io.Writer;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Answers.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * TXN-710: what the transaction log knows of the index leaves that it wrote out, and of the others.
 */
@Verifies("TXN-710")
final class TransactionIntentLogParkedLeavesTest {

  /** The spill file: the bytes of each place. */
  private final Map<Long, byte[]> spilled = new HashMap<>();
  private final TransactionIntentLog log = new TransactionIntentLog(mock(BufferManager.class, RETURNS_DEEP_STUBS), 64);

  @AfterEach
  void close() {
    log.close();
  }

  @Test
  @DisplayName("every leaf leaves but the one that is read, and each comes back when it is asked for")
  void leavesLeaveAndComeBack() {
    log.setLeafStore(store());
    final PageReference[] references = new PageReference[5];
    final HOTLeafPage[] leaves = new HOTLeafPage[5];
    for (int i = 0; i < 4; i++) {
      leaves[i] = leaf(i);
      references[i] = put(leaves[i], leaves[i]);
    }
    final HOTLeafPage stored = leaf(4);
    leaves[4] = stored.copyForRevision(2);
    references[4] = put(stored, leaves[4]);
    assertTrue(leaves[1].acquireGuard());
    assertEquals(6, log.parkableHOTLeafCount(), "the stored leaf under the changed one counts too");

    log.parkHOTLeaves();

    assertEquals(4, log.parkedHOTLeafCount());
    assertEquals(0, log.parkableHOTLeafCount(), "the leaf that is read will not make the next flush due");
    assertTrue(stored.isClosed(), "nobody reads the stored leaf again");
    assertFalse(leaves[1].isClosed());
    for (int i = 0; i < 5; i++) {
      assertEquals(i != 1, log.isParkedHOTLeaf(references[i]), "leaf " + i);
      assertFalse(log.namesReleasedHOTLeafEntry(references[i]), "a parked leaf is not one that is gone: " + i);
    }
    assertSame(leaves[1], leafOf(references[1]));

    for (int i = 0; i < 5; i++) {
      final HOTLeafPage back = leafOf(references[i]);
      assertFalse(back.isClosed());
      assertArrayEquals(key(i), back.getKey(0));
      assertFalse(log.isParkedHOTLeaf(references[i]));
      assertSame(back, leafOf(references[i]), "it comes back once");
    }
    assertEquals(0, log.parkedHOTLeafCount());
    assertEquals(4, log.parkableHOTLeafCount());

    leaves[1].releaseGuard();
    log.parkHOTLeaves();
    assertEquals(5, log.parkedHOTLeafCount());
    assertEquals(0, log.parkableHOTLeafCount());
    assertEquals(5, spilled.size(), "a leaf that leaves again takes its old place");

    leafOf(references[2]).close();
    assertTrue(log.namesReleasedHOTLeafEntry(references[2]), "a pinned leaf that is closed and not parked is gone");
  }

  @Test
  @DisplayName("more leaves than the log had room for when the first one left")
  void theLogGrows() {
    log.setLeafStore(store());
    final PageReference[] references = new PageReference[200];
    for (int i = 0; i < references.length; i++) {
      final HOTLeafPage leaf = leaf(i);
      references[i] = put(leaf, leaf);
      if (i % 50 == 3) {
        log.parkHOTLeaves();
      }
    }
    log.parkHOTLeaves();
    assertEquals(references.length, log.parkedHOTLeafCount());
    for (int i = 0; i < references.length; i++) {
      assertArrayEquals(key(i), leafOf(references[i]).getKey(0));
    }
  }

  @Test
  @DisplayName("a reference of the running epoch is not taken for the parked leaf with its number")
  void anotherEpochHasOtherNumbers() {
    log.setLeafStore(store());
    final HOTLeafPage first = leaf(0);
    final PageReference parked = put(first, first);
    log.parkHOTLeaves();
    log.snapshot();
    log.cleanupSnapshot();
    final HOTLeafPage second = leaf(1);
    final PageReference current = put(second, second);
    assertEquals(parked.getLogKey(), current.getLogKey());
    assertTrue(log.isParkedHOTLeaf(parked));
    assertFalse(log.isParkedHOTLeaf(current));
    assertFalse(log.isParkedHOTLeaf(new PageReference()), "a reference that names no entry");
    assertSame(second, leafOf(current));
  }

  @Test
  @DisplayName("a leaf that was merged away leads to the leaf that took its entries, written out or not")
  void aMergedLeafLeadsToAWrittenOutOne() {
    log.setLeafStore(store());
    final HOTLeafPage first = leaf(0);
    final HOTLeafPage second = leaf(1);
    final PageReference merged = put(first, first);
    final PageReference remaining = put(second, second);
    log.parkHOTLeaves();
    leafOf(merged);
    leafOf(remaining);
    final PageReference copyInAnOlderNode = new PageReference(merged);
    log.releaseOrphanedHOTLeaves(TransactionIntentLog.indexScope(IndexType.PATH, 0), remaining, List.of(merged),
        TransactionIntentLog.RELEASE_SITE_UNKNOWN);
    log.parkHOTLeaves();
    assertTrue(log.isParkedHOTLeaf(remaining));

    assertArrayEquals(key(1), leafOf(copyInAnOlderNode).getKey(0));
    assertSame(leafOf(remaining), leafOf(copyInAnOlderNode));
  }

  @Test
  @DisplayName("after the end of a transaction nothing is known of its leaves")
  void anEmptiedLogKnowsNoLeaf() {
    log.setLeafStore(store());
    final PageReference[] committed = new PageReference[3];
    for (int i = 0; i < 3; i++) {
      final HOTLeafPage leaf = leaf(i);
      committed[i] = put(leaf, leaf);
    }
    log.parkHOTLeaves();
    assertEquals(3, log.parkedHOTLeafCount());
    for (int i = 0; i < 3; i++) {
      // The commit gave each leaf its place in the store, so the log may use their numbers again.
      assertTrue(
          PageReference.completeTransactionLogReference(committed[i].transactionLogReference(), 4_096L * (i + 1)));
    }
    log.clear();
    assertEquals(0, log.parkedHOTLeafCount());
    assertEquals(0, log.parkableHOTLeafCount());

    final PageReference[] references = new PageReference[3];
    final HOTLeafPage read = leaf(10);
    references[0] = put(read, read);
    for (int i = 1; i < 3; i++) {
      final HOTLeafPage leaf = leaf(10 + i);
      references[i] = put(leaf, leaf);
    }
    assertTrue(read.acquireGuard());
    log.parkHOTLeaves();
    assertEquals(2, log.parkedHOTLeafCount());
    assertFalse(log.isParkedHOTLeaf(references[0]));
    assertEquals(0, references[0].getLogKey(), "the number of a leaf that was parked before");
    assertSame(read, leafOf(references[0]));
    assertArrayEquals(key(12), leafOf(references[2]).getKey(0));
    read.releaseGuard();
  }

  @Test
  @DisplayName("a storage without a spill file keeps its leaves")
  void withoutASpillFileEveryLeafStays() {
    final HOTLeafPage leaf = leaf(0);
    final PageReference reference = put(leaf, leaf);
    assertEquals(0, log.parkableHOTLeafCount());
    log.parkHOTLeaves();
    assertEquals(0, log.parkedHOTLeafCount());
    assertFalse(log.isParkedHOTLeaf(reference));
    assertSame(leaf, leafOf(reference));
  }

  private PageReference put(final HOTLeafPage complete, final HOTLeafPage modified) {
    final PageReference reference = new PageReference();
    log.put(reference, PageContainer.getInstance(complete, modified));
    return reference;
  }

  private HOTLeafPage leafOf(final PageReference reference) {
    final PageContainer container = log.get(reference);
    assertNotNull(container);
    return (HOTLeafPage) container.getModified();
  }

  private static HOTLeafPage leaf(final int number) {
    final HOTLeafPage leaf = new HOTLeafPage(number, 1, IndexType.PATH);
    assertTrue(leaf.put(key(number), new byte[] {7}));
    return leaf;
  }

  private static byte[] key(final int number) {
    return new byte[] {1, (byte) number};
  }

  private Writer store() {
    final Writer store = mock(Writer.class);
    doAnswer(call -> {
      final long asked = call.getArgument(0);
      final long place = asked < 0L
          ? spilled.size() * 65_536L
          : asked;
      final MemorySegment source = call.getArgument(1);
      spilled.put(place, source.asSlice(0L, call.<Integer>getArgument(2)).toArray(ValueLayout.JAVA_BYTE));
      return place;
    }).when(store).writeSpilledBytes(anyLong(), any(), anyInt(), anyInt());
    doAnswer(call -> {
      final byte[] bytes = spilled.get(call.<Long>getArgument(0));
      final MemorySegment target = call.getArgument(1);
      MemorySegment.copy(bytes, 0, target, ValueLayout.JAVA_BYTE, 0L, call.<Integer>getArgument(2));
      return null;
    }).when(store).readSpilledBytes(anyLong(), any(), anyInt());
    return store;
  }
}
