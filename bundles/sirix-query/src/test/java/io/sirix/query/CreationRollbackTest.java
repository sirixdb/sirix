package io.sirix.query;

import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.spec.Verifies;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/** TXN-705 clause 5: both store error translations preserve the outcome and diagnostic details. */
@Verifies("TXN-705")
final class CreationRollbackTest {
  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void aCompletedRollbackReportsAnOrdinaryFailureWithTheOriginalDetails(final boolean translate,
      final boolean wrapped) {
    final CreationRollback rollback = new CreationRollback("shop");
    final IOException cause = new IOException("force failed");
    final CommitOutcomeUnknownException unknown = unknown(cause);
    final RuntimeException failure = wrapped
        ? new RuntimeException(unknown)
        : unknown;
    rollback.complete();

    final RuntimeException settled = translate
        ? rollback.translate(failure)
        : rollback.keep(failure);

    assertNull(CommitOutcomeUnknownException.findIn(settled));
    assertSame(cause, settled.getCause());
    assertArrayEquals(new Throwable[] {failure}, settled.getSuppressed());
  }

  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void anIncompleteRollbackKeepsTheReportAndCleanupFailure(final boolean translate, final boolean wrapped) {
    final CreationRollback rollback = new CreationRollback("shop");
    final CommitOutcomeUnknownException unknown = unknown(new IOException("force failed"));
    final RuntimeException failure = wrapped
        ? new RuntimeException(unknown)
        : unknown;
    final IOException denied = new IOException("removal denied");
    failure.addSuppressed(denied);

    final RuntimeException settled = translate
        ? rollback.translate(failure)
        : rollback.keep(failure);

    assertSame(unknown, CommitOutcomeUnknownException.findIn(settled));
    assertArrayEquals(new Throwable[] {denied}, settled.getSuppressed());
  }

  private static CommitOutcomeUnknownException unknown(final Throwable cause) {
    return new CommitOutcomeUnknownException("shop", "resource", 1, Instant.EPOCH, false, cause);
  }
}
