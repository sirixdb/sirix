package io.sirix.cache;

import io.sirix.page.IndirectPage;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Answers.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;

/**
 * FMT-311: two references name one page of the transaction log by the place they were forwarded to,
 * through the states the log itself brings about: a rollback that gives a number again, and two
 * references that a snapshot pins to one slot.
 */
@Verifies("FMT-311")
final class LogIdentityLifecycleTest {
  @Test
  void rollbackReusesActiveNumberInSameGeneration() {
    try (TransactionIntentLog log = new TransactionIntentLog(mock(BufferManager.class, RETURNS_DEEP_STUBS), 64)) {
      final PageReference old = new PageReference();
      final IndirectPage first = new IndirectPage();
      log.put(old, PageContainer.getInstance(first, first));
      final PageReference stale = new PageReference(old);
      log.clear();
      final PageReference replacement = new PageReference();
      final IndirectPage second = new IndirectPage();
      log.put(replacement, PageContainer.getInstance(second, second));
      assertEquals(stale.getLogKey(), replacement.getLogKey());
      assertEquals(stale.getActiveTilGeneration(), replacement.getActiveTilGeneration());
      assertNotSame(stale.transactionLogReference(), replacement.transactionLogReference());
      assertFalse(stale.refersToSamePage(replacement), "the old identity was abandoned, not forwarded");
    }
  }

  @Test
  void differentRawReferencesConvergeOnOnePinnedSlot() {
    try (TransactionIntentLog log = new TransactionIntentLog(mock(BufferManager.class, RETURNS_DEEP_STUBS), 64)) {
      final PageReference first = new PageReference();
      final PageReference second = new PageReference();
      final IndirectPage page = new IndirectPage();
      final PageContainer container = PageContainer.getInstance(page, page);
      log.put(first, container);
      log.put(second, container);
      final PageReference staleFirst = new PageReference(first);
      final PageReference staleSecond = new PageReference(second);
      log.snapshot();
      assertEquals(TransactionIntentLog.PINNED_GENERATION, first.getActiveTilGeneration());
      assertEquals(first.getLogKey(), second.getLogKey());
      assertNotSame(first.transactionLogReference(), second.transactionLogReference());
      assertTrue(first.refersToSamePage(second), "both current references name the one pinned slot");
      final boolean comparedBeforeRefresh = staleFirst.refersToSamePage(staleSecond);
      assertSame(log.get(staleFirst), log.get(staleSecond), "both stale references resolve to the one container");
      assertTrue(comparedBeforeRefresh, "comparison must recognize the forwarded pinned slot without mutating refs");
    }
  }
}
