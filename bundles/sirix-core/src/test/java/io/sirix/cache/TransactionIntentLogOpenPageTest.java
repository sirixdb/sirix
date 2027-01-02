/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * TXN-701: which record pages an epoch leaves out, and that they go on as if there had been no
 * epoch.
 */
@Verifies("TXN-701")
final class TransactionIntentLogOpenPageTest {

  /** More than any case leaves open. */
  private static final int PLENTY = 8;

  private static final int LOG_SLOTS = 64;

  private final TransactionIntentLog log =
      new TransactionIntentLog(mock(BufferManager.class, RETURNS_DEEP_STUBS), LOG_SLOTS);

  private long nextKey;

  /** A page of the log with the reference the page's parent holds. */
  private record Entry(PageReference reference, PageContainer container) {
  }

  private Entry open(final IndexType type) {
    final KeyValueLeafPage page = mock(KeyValueLeafPage.class);
    when(page.getIndexType()).thenReturn(type);
    when(page.getPageKey()).thenReturn(nextKey++);
    final Entry entry = new Entry(new PageReference(), PageContainer.getInstance(page, page));
    log.put(entry.reference, entry.container);
    return entry;
  }

  /** What the writer does with a page that an epoch has taken and that is changed again. */
  private Entry changeAgain(final Entry entry) {
    assertTrue(log.isFrozen(entry.reference));
    final KeyValueLeafPage page = mock(KeyValueLeafPage.class);
    final KeyValueLeafPage taken = (KeyValueLeafPage) entry.container.getModified();
    final IndexType type = taken.getIndexType();
    final long key = taken.getPageKey();
    when(page.getIndexType()).thenReturn(type);
    when(page.getPageKey()).thenReturn(key);
    final Entry copy = new Entry(entry.reference, PageContainer.getInstance(page, page));
    log.putCopyOfFrozen(copy.reference, copy.container);
    return copy;
  }

  /** Ends an epoch and answers the pages it takes. */
  private List<PageContainer> endEpoch(final int most) {
    finishEpoch();
    log.chooseOpenPages(most);
    final int taken = log.snapshot();
    final List<PageContainer> pages = new ArrayList<>();
    for (int i = 0; i < taken; i++) {
      if (log.getSnapshotEntry(i) != null) {
        pages.add(log.getSnapshotEntry(i));
      }
    }
    return pages;
  }

  /** The pages of the last epoch are in the file. */
  private void finishEpoch() {
    for (int i = 0; i < log.getSnapshotSize(); i++) {
      log.setSnapshotDiskOffset(i, 4_096L * (i + 1));
      log.setSnapshotHash(i, 1L, true);
    }
    log.markSnapshotFlushComplete();
    log.cleanupSnapshot();
  }

  private void assertStaysOpen(final Entry entry) {
    assertSame(entry.container, log.get(entry.reference));
    assertFalse(log.isFrozen(entry.reference));
  }

  @Test
  void theNewestPagesOfEachIndexStayOpen() {
    final Entry first = open(IndexType.DOCUMENT);
    final Entry oldName = open(IndexType.NAME);
    final Entry second = open(IndexType.DOCUMENT);
    final Entry name = open(IndexType.NAME);
    final Entry revisions = open(IndexType.RECORD_TO_REVISIONS);
    final Entry third = open(IndexType.DOCUMENT);

    assertEquals(List.of(first.container, oldName.container), endEpoch(PLENTY));
    for (final Entry entry : List.of(second, name, revisions, third)) {
      assertStaysOpen(entry);
    }
    assertEquals(4, log.liveEntryCount());

    for (final Entry entry : List.of(second, name, revisions, third)) {
      log.noteChangedInEpoch(entry.container);
    }
    final Entry fourth = open(IndexType.DOCUMENT);
    final Entry fifth = open(IndexType.DOCUMENT);
    assertEquals(List.of(second.container, third.container), endEpoch(PLENTY), "two newer pages took their place");
    for (final Entry entry : List.of(name, revisions, fourth, fifth)) {
      assertStaysOpen(entry);
    }
  }

  @Test
  void theNewestPagesAreTakenByAnEpochThatDoesNotChangeThem() {
    final Entry document = open(IndexType.DOCUMENT);
    final Entry name = open(IndexType.NAME);
    assertEquals(List.of(), endEpoch(PLENTY));
    log.noteChangedInEpoch(name.container);
    assertEquals(List.of(document.container), endEpoch(PLENTY));
    assertStaysOpen(name);
    assertEquals(List.of(name.container), endEpoch(PLENTY));
    assertEquals(0, log.liveEntryCount());
  }

  @Test
  void aPageThatWaitsForItsLargeValuesIsTakenByTheNextEpoch() {
    final Entry page = open(IndexType.NAME);
    assertEquals(List.of(page.container), endEpoch(0));
    // The epoch writes the large values of the page first and hands the page back.
    log.setSnapshotDiskOffset(0, TransactionIntentLog.SNAPSHOT_RETRY_NEXT_EPOCH);
    log.markSnapshotFlushComplete();
    log.cleanupSnapshot();
    assertStaysOpen(page);
    assertEquals(List.of(page.container), endEpoch(PLENTY), "the transaction did not change it");
  }

  @Test
  void everyCopyOfAReferenceFollowsThePageThatStaysOpen() {
    final Entry page = open(IndexType.DOCUMENT);
    final PageReference copy = new PageReference(page.reference);
    assertEquals(List.of(), endEpoch(PLENTY));
    assertSame(page.container, log.get(copy));
    final PageReference laterCopy = new PageReference(page.reference);
    log.noteChangedInEpoch(page.container);

    open(IndexType.DOCUMENT);
    open(IndexType.DOCUMENT);
    assertEquals(List.of(page.container), endEpoch(PLENTY));
    finishEpoch();
    for (final PageReference reference : List.of(page.reference, copy, laterCopy)) {
      log.get(reference);
      assertEquals(4_096L, reference.getKey(), "the page is found where the epoch wrote it");
    }
    verify((KeyValueLeafPage) page.container.getModified()).close();
  }

  @Test
  void aPageThatIsChangedAgainStaysOpenAsLongAsEveryEpochChangesIt() {
    final Entry root = open(IndexType.DOCUMENT);
    open(IndexType.DOCUMENT);
    open(IndexType.DOCUMENT);
    assertEquals(List.of(root.container), endEpoch(PLENTY), "nothing tells yet that it will change again");

    final Entry changed = changeAgain(root);
    for (int epoch = 0; epoch < 3; epoch++) {
      open(IndexType.DOCUMENT);
      open(IndexType.DOCUMENT);
      assertFalse(endEpoch(PLENTY).contains(changed.container), "epoch " + epoch);
      assertStaysOpen(changed);
      if (epoch < 2) {
        log.noteChangedInEpoch(changed.container);
      }
    }
    open(IndexType.DOCUMENT);
    open(IndexType.DOCUMENT);
    assertTrue(endEpoch(PLENTY).contains(changed.container), "the last epoch did not change it");
  }

  @Test
  void aPageThatWasOpenOnlyBecauseItWasNewIsTakenThoughItIsChanged() {
    final Entry page = open(IndexType.DOCUMENT);
    endEpoch(PLENTY);
    log.noteChangedInEpoch(page.container);
    open(IndexType.DOCUMENT);
    open(IndexType.DOCUMENT);
    assertEquals(List.of(page.container), endEpoch(PLENTY));
  }

  @ParameterizedTest
  @CsvSource({"-1, 0", "0, 0", "1, 1", "2, 2", "3, 3", "4, 4", "5, 4"})
  void noMorePagesStayOpenThanAllowed(final int most, final int open) {
    final Entry root = open(IndexType.DOCUMENT);
    final Entry name = open(IndexType.NAME);
    endEpoch(0);
    changeAgain(root);
    changeAgain(name);
    open(IndexType.DOCUMENT);
    open(IndexType.DOCUMENT);
    open(IndexType.DOCUMENT);
    assertEquals(5 - open, endEpoch(most).size());
    assertEquals(open, log.liveEntryCount());
  }

  @Test
  void aPageThatNobodyMayChangeIsTaken() {
    final Entry page = open(IndexType.DOCUMENT);
    when(((KeyValueLeafPage) page.container.getModified()).isAdoptedImmutableForFlush()).thenReturn(true);
    assertEquals(List.of(page.container), endEpoch(PLENTY));
  }

  /** An epoch may end with the last free slot of the log taken. */
  @Test
  void aFullLogLeavesItsNewestPagesOpen() {
    final List<PageContainer> older = new ArrayList<>();
    for (int i = 0; i < LOG_SLOTS - 2; i++) {
      older.add(open(IndexType.DOCUMENT).container);
    }
    final Entry last = open(IndexType.DOCUMENT);
    final Entry newest = open(IndexType.DOCUMENT);
    assertEquals(older, endEpoch(PLENTY));
    assertStaysOpen(last);
    assertStaysOpen(newest);
    assertEquals(2, log.liveEntryCount());
  }

  @Test
  void nothingIsPreparedForWritingOnAPageThatStaysOpen() {
    final Entry first = open(IndexType.DOCUMENT);
    open(IndexType.DOCUMENT);
    open(IndexType.DOCUMENT);
    log.chooseOpenPages(PLENTY);
    final List<KeyValueLeafPage> visited = new ArrayList<>();
    log.forEachActiveRecordPage(visited::add);
    assertEquals(List.of(first.container.getModified()), visited);
  }
}
