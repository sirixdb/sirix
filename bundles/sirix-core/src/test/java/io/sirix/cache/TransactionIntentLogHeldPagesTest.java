package io.sirix.cache;

import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Answers.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** TXN-314: which record pages a flush takes and which it leaves in the log. */
@Verifies("TXN-314")
final class TransactionIntentLogHeldPagesTest {

  private static final long WRITTEN_AT = 4_096L;

  private final TransactionIntentLog log = new TransactionIntentLog(mock(BufferManager.class, RETURNS_DEEP_STUBS), 8);

  @Test
  void aPageThatInsertsContinueOnStaysInTheLog() {
    final PageReference last = new PageReference();
    final KeyValueLeafPage lastPage = put(last);
    final PageReference other = new PageReference();
    final KeyValueLeafPage otherPage = put(other);

    assertEquals(List.of(otherPage), flush(lastPage));

    assertSame(lastPage, log.get(last).getModified());
    assertNull(log.get(other), "a page that was written is read from the file");
    assertEquals(WRITTEN_AT, other.getKey());
  }

  @Test
  void aCopyOfTheReferenceFindsTheHeldPage() {
    final PageReference reference = new PageReference();
    final KeyValueLeafPage page = put(reference);
    // A parent that is copied for a change copies its references.
    final PageReference copy = new PageReference(reference);

    for (int epoch = 0; epoch < 3; epoch++) {
      log.noteRecordPageChanged(reference);
      assertEquals(List.of(), flush(page));
      assertSame(page, log.get(copy).getModified(), "epoch " + epoch);
      assertSame(page, log.get(reference).getModified(), "epoch " + epoch);
    }
  }

  @Test
  void aPageThatCameBackIsWrittenOnceItRests() {
    final PageReference reference = new PageReference();
    final KeyValueLeafPage page = put(reference);
    log.noteRecordPageWrittenBefore(reference);

    assertEquals(List.of(), flush(), "written before and changed since");
    log.noteRecordPageChanged(reference);
    assertEquals(List.of(), flush(), "changed again");
    assertEquals(List.of(page), flush(), "nothing changed it since the last flush");
    assertEquals(WRITTEN_AT, reference.getKey());
  }

  @Test
  void aPageThatIsCopiedWhileItIsWrittenCountsAsWrittenBefore() {
    final PageReference reference = new PageReference();
    put(reference);
    log.holdChangingRecordPages(page -> false);
    log.snapshot();
    // The transaction changes the page while the flush still writes the frozen one.
    final KeyValueLeafPage copy = put(reference);
    log.setSnapshotDiskOffset(0, WRITTEN_AT);
    log.cleanupSnapshot();

    assertEquals(List.of(), flush());
    assertSame(copy, log.get(reference).getModified());
  }

  @Test
  void aPageOfTheFirstEpochIsWritten() {
    final KeyValueLeafPage page = put(new PageReference());

    assertEquals(List.of(page), flush());
  }

  @Test
  void aPageOfAnInterruptedFlushIsWrittenByTheNextOne() {
    final PageReference reference = new PageReference();
    final KeyValueLeafPage page = put(reference);
    log.snapshot();
    log.setSnapshotDiskOffset(0, TransactionIntentLog.SNAPSHOT_RETRY_NEXT_EPOCH);
    log.cleanupSnapshot();

    assertEquals(List.of(page), flush(), "no image of it is in the file yet");
  }

  @Test
  void heldPagesAreBoundedAndTheFirstOnesStay() {
    final int bound = TransactionIntentLog.MAX_HELD_RECORD_PAGES;
    assertEquals(16, bound);
    final List<PageReference> references = new ArrayList<>();
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    for (int i = 0; i < bound + 3; i++) {
      final PageReference reference = new PageReference();
      references.add(reference);
      pages.add(put(reference));
      log.noteRecordPageWrittenBefore(reference);
    }

    assertEquals(pages.subList(bound, bound + 3), flush());

    assertEquals(bound, log.heldEntryCount());
    for (int i = 0; i < bound; i++) {
      assertSame(pages.get(i), log.get(references.get(i)).getModified());
    }
  }

  @Test
  void aHeldPageCountsForTheNextFlushFromItsFirstChangeOn() {
    final PageReference reference = new PageReference();
    final PageReference resting = new PageReference();
    final KeyValueLeafPage page = put(reference);
    final KeyValueLeafPage restingPage = put(resting);
    put(new PageReference());
    assertEquals(3, log.liveEntryCount());

    flush(page, restingPage);
    assertEquals(0, log.liveEntryCount(), "pages that rest in the log start no flush");
    assertEquals(2, log.heldEntryCount());
    assertTrue(log.isHeldUnchanged(reference));
    assertFalse(log.isHeldUnchanged(new PageReference()));

    log.noteRecordPageWrittenBefore(reference);
    assertEquals(0, log.liveEntryCount(), "nothing changed the page yet");
    log.noteRecordPageChanged(reference);
    log.noteRecordPageChanged(reference);
    assertEquals(1, log.liveEntryCount(), "a page counts once");
    assertEquals(1, log.heldEntryCount());
    assertFalse(log.isHeldUnchanged(reference));
    assertTrue(log.isHeldUnchanged(resting));
    log.put(resting, log.get(resting));
    assertEquals(2, log.liveEntryCount());
    put(new PageReference());
    assertEquals(3, log.liveEntryCount());

    flush();
    assertEquals(1, log.heldEntryCount(), "the page that was written before and changed");
    assertEquals(0, log.liveEntryCount());
  }

  @Test
  void anImmutablePageIsNeverHeld() {
    final PageReference reference = new PageReference();
    final KeyValueLeafPage page = put(reference);
    when(page.isAdoptedImmutableForFlush()).thenReturn(true);

    assertEquals(List.of(page), flush(page));
  }

  @Test
  void aSnapshotWithoutAChoiceTakesEverything() {
    final PageReference reference = new PageReference();
    final KeyValueLeafPage page = put(reference);
    flush(page);
    assertEquals(1, log.heldEntryCount());

    log.snapshot();

    assertEquals(0, log.heldEntryCount());
    assertSame(page, log.getSnapshotEntry(0).getModified());
  }

  @Test
  void aReferenceOfAnotherEpochIsIgnored() {
    final PageReference written = new PageReference();
    put(written);
    flush();
    final PageReference reference = new PageReference();
    final KeyValueLeafPage page = put(reference);

    log.noteRecordPageWrittenBefore(written);

    assertEquals(List.of(page), flush(), "the page that takes the slot of the written one is new");
  }

  @Test
  void aPageItsReferenceNoLongerNamesIsNeitherHeldNorWritten() {
    final PageReference reference = new PageReference();
    put(reference);
    log.noteRecordPageWrittenBefore(reference);
    reference.setLogKey(Constants.NULL_ID_INT);

    log.holdChangingRecordPages(page -> true);
    final List<KeyValueLeafPage> toWrite = new ArrayList<>();
    log.forEachRecordPageToWrite(toWrite::add);
    log.snapshot();

    assertEquals(List.of(), toWrite);
    assertEquals(0, log.heldEntryCount(), "holding it would give the former state a new identity");
  }

  @Test
  void aRollbackReleasesHeldPages() {
    final PageReference reference = new PageReference();
    final KeyValueLeafPage page = put(reference);
    flush(page);

    log.clear();

    assertEquals(0, log.heldEntryCount());
    assertEquals(0, log.liveEntryCount());
    verify(page).close();

    log.noteRecordPageChanged(reference);
    assertEquals(0, log.heldEntryCount(), "the log no longer has the page");
    assertEquals(0, log.liveEntryCount());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 7, 8, 9, 15, 16, 17, 64})
  void everyNumberOfPagesIsWrittenOrHeld(final int count) {
    final List<PageReference> references = new ArrayList<>();
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      final PageReference reference = new PageReference();
      references.add(reference);
      pages.add(put(reference));
    }
    final int held = Math.min(count, TransactionIntentLog.MAX_HELD_RECORD_PAGES);

    assertEquals(pages.subList(held, count), flush(pages.toArray(KeyValueLeafPage[]::new)));

    assertEquals(held, log.heldEntryCount());
    for (int i = 0; i < held; i++) {
      assertSame(pages.get(i), log.get(references.get(i)).getModified());
    }
    assertEquals(pages.subList(0, held), flush(), "nothing changed them since");
  }

  private KeyValueLeafPage put(final PageReference reference) {
    final KeyValueLeafPage page = mock(KeyValueLeafPage.class);
    when(page.getIndexType()).thenReturn(IndexType.NAME);
    log.put(reference, PageContainer.getInstance(page, page));
    return page;
  }

  /** Flushes the log and returns the pages the flush writes. */
  private List<KeyValueLeafPage> flush(final KeyValueLeafPage... insertsContinueOn) {
    log.holdChangingRecordPages(List.of(insertsContinueOn)::contains);
    final List<KeyValueLeafPage> announced = new ArrayList<>();
    log.forEachRecordPageToWrite(announced::add);
    final int entries = log.snapshot();
    final List<KeyValueLeafPage> written = new ArrayList<>();
    for (int i = 0; i < entries; i++) {
      final PageContainer container = log.getSnapshotEntry(i);
      if (container != null) {
        written.add((KeyValueLeafPage) container.getModified());
        log.setSnapshotDiskOffset(i, WRITTEN_AT);
      }
    }
    log.cleanupSnapshot();
    assertEquals(written, announced);
    return written;
  }
}
