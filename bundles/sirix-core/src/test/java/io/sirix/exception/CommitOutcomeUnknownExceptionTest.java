/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.exception;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The report of a commit whose outcome is unknown, as a caller reads it: what it carries, what its
 * message tells an operator, and how it is found under the wrappers of the layers above the engine
 * (TXN-705 clause 2).
 */
@Verifies("TXN-705")
final class CommitOutcomeUnknownExceptionTest {

  private static final Instant TIMESTAMP = Instant.parse("2026-03-04T05:06:07.000008Z");

  private static CommitOutcomeUnknownException report(final int revision, final Instant timestamp,
      final Throwable failure) {
    return new CommitOutcomeUnknownException("shop", "orders", revision, timestamp, false, failure);
  }

  @Test
  void itCarriesTheResourceTheRevisionTheTimestampAndTheFirstFailure() {
    final IOException firstFailure = new IOException("fsync failed");

    final CommitOutcomeUnknownException report = report(7, TIMESTAMP, firstFailure);

    assertEquals("shop", report.getDatabaseName());
    assertEquals("orders", report.getResourceName());
    assertEquals(7, report.getRevision());
    assertEquals(TIMESTAMP, report.getCommitTimestamp());
    assertFalse(report.isRefusal());
    assertSame(firstFailure, report.getCause());
  }

  @Test
  void itIsUncheckedAndNoOrdinaryIoFailure() {
    assertTrue(RuntimeException.class.isAssignableFrom(CommitOutcomeUnknownException.class));
    assertFalse(SirixIOException.class.isAssignableFrom(CommitOutcomeUnknownException.class),
        "a handler for ordinary I/O failures must not catch the unknown outcome");
  }

  @Test
  void itsMessageNamesTheCommitAndSaysNotToRetry() {
    final String message = report(7, TIMESTAMP, new IOException("fsync failed")).getMessage();

    assertTrue(message.contains("'orders'"), message);
    assertTrue(message.contains("'shop'"), message);
    assertTrue(message.contains("revision 7"), message);
    assertTrue(message.contains(TIMESTAMP.toString()), message);
    assertTrue(message.contains("unknown"), message);
    assertTrue(message.contains("Do not retry"), message);
    assertTrue(message.contains("resolveCommitOutcome"), message);
  }

  /** A refused operation is told that it wrote nothing, and that the revision is not its own. */
  @Test
  void aRefusalSaysThatNothingWasWrittenAndWhoseCommitItIs() {
    final CommitOutcomeUnknownException refusal =
        new CommitOutcomeUnknownException("shop", "orders", 7, TIMESTAMP, true, new IOException("fsync failed"));

    assertTrue(refusal.isRefusal());
    assertEquals(7, refusal.getRevision());
    final String message = refusal.getMessage();
    assertTrue(message.contains("refused and wrote nothing"), message);
    assertTrue(message.contains("another transaction"), message);
    assertTrue(message.contains("'orders'"), message);
    assertTrue(message.contains("'shop'"), message);
    assertTrue(message.contains("revision 7"), message);
    assertTrue(message.contains(TIMESTAMP.toString()), message);
    assertFalse(message.contains("Do not retry"), message);
  }

  @Test
  void theFirstRevisionOfAResourceCanBeTheCandidate() {
    assertEquals(0, report(0, TIMESTAMP, new IOException("fsync failed")).getRevision());
  }

  @Test
  void itRefusesACandidateThatCannotExist() {
    final IOException failure = new IOException("fsync failed");

    assertThrows(IllegalArgumentException.class, () -> report(-1, TIMESTAMP, failure));
    assertThrows(NullPointerException.class, () -> report(1, null, failure));
    assertThrows(NullPointerException.class, () -> report(1, TIMESTAMP, null));
    assertThrows(NullPointerException.class,
        () -> new CommitOutcomeUnknownException(null, "orders", 1, TIMESTAMP, false, failure));
    assertThrows(NullPointerException.class,
        () -> new CommitOutcomeUnknownException("shop", null, 1, TIMESTAMP, false, failure));
  }

  @Test
  void itIsFoundUnderTheWrappersOfOtherLayers() {
    final CommitOutcomeUnknownException report = report(7, TIMESTAMP, new IOException("fsync failed"));

    assertSame(report, CommitOutcomeUnknownException.findIn(report));
    assertSame(report, CommitOutcomeUnknownException.findIn(new IllegalStateException(report)));
    assertSame(report, CommitOutcomeUnknownException.findIn(
        new CompletionException(new ExecutionException(new SirixIOException("commit failed", report)))));
  }

  @Test
  void theOutermostReportIsTheOneFound() {
    final CommitOutcomeUnknownException first = report(7, TIMESTAMP, new IOException("fsync failed"));
    final CommitOutcomeUnknownException later = report(9, TIMESTAMP, first);

    assertSame(later, CommitOutcomeUnknownException.findIn(new IllegalStateException(later)));
  }

  @Test
  void anOrdinaryFailureHoldsNoReport() {
    assertNull(CommitOutcomeUnknownException.findIn(null));
    assertNull(CommitOutcomeUnknownException.findIn(new SirixIOException("disk full", new IOException("ENOSPC"))));
  }

  @Test
  void aCauseChainThatIsACycleEndsTheSearch() {
    final RuntimeException outer = new RuntimeException("outer");
    final RuntimeException inner = new RuntimeException("inner", outer);
    outer.initCause(inner);

    assertNull(CommitOutcomeUnknownException.findIn(outer));
  }
}
