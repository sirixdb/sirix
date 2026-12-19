package io.sirix.access.trx;

import io.sirix.api.NodeTrx;
import io.sirix.api.Transaction;
import io.sirix.api.TransactionManager;
import io.sirix.access.trx.node.AbstractNodeTrxImpl;
import io.sirix.access.trx.node.AbstractNodeTrxImpl.PrePublicationCommitFailure;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.exception.SirixException;
import io.sirix.exception.TransactionCommitException;
import io.sirix.exception.TransactionCommitException.Outcome;

import java.util.ArrayList;
import java.util.List;

import static java.util.Objects.requireNonNull;

public final class TransactionImpl implements Transaction {

  private final List<NodeTrx> resourceTrxs;
  private final TransactionManager trxMgr;

  public TransactionImpl(TransactionManager trxMgr) {
    this.resourceTrxs = new ArrayList<>();
    this.trxMgr = requireNonNull(trxMgr);
  }

  @Override
  @SuppressWarnings("java:S1181")
  public Transaction commit() {
    assertNotInCallback();
    final int size = resourceTrxs.size();
    // Each participant's committed head before this commit: a writer's revision number is the
    // revision it builds, and after its commit it already names the next one. Reading the heads
    // precedes the commit attempt, so a refusal here leaves the facade pending like a callback
    // refusal does.
    final int[] heads = new int[size];
    for (int i = 0; i < size; i++) {
      heads[i] = resourceTrxs.get(i).getRevisionNumber() - 1;
    }
    try {
      for (int i = 0; i < size; i++) {
        final NodeTrx trx = resourceTrxs.get(i);
        try {
          if (trx instanceof AbstractNodeTrxImpl<?, ?, ?, ?, ?> participant) {
            participant.commitForCoordinator();
          } else {
            trx.commit();
          }
        } catch (final PrePublicationCommitFailure failure) {
          throw compensate(i, heads, failure.getCause(), true);
        } catch (final RuntimeException | Error failure) {
          throw compensate(i, heads, failure, false);
        }
      }
      return this;
    } finally {
      resourceTrxs.clear();
      trxMgr.closeTransaction(this);
    }
  }

  // Only collect diagnostics on the failure path. A truncation can throw after publishing the
  // target head, so a failed truncation by itself cannot establish a split outcome.
  @SuppressWarnings("java:S1181")
  private RuntimeException compensate(final int failed, final int[] heads, final Throwable cause,
      final boolean prePublication) {
    final List<CleanupFailure> cleanupFailures = new ArrayList<>();
    // Leave an uncertain write to resource recovery, and clean up its independent siblings.
    for (int i = prePublication
        ? failed
        : failed + 1; i < heads.length; i++) {
      try {
        resourceTrxs.get(i).rollback();
      } catch (final RuntimeException | Error failure) {
        cleanupFailures.add(new CleanupFailure(i, "rollback", failure));
      }
    }
    boolean split = false;
    for (int i = failed - 1; i >= 0; i--) {
      final NodeTrx trx = resourceTrxs.get(i);
      try {
        trx.truncateTo(heads[i]);
      } catch (final RuntimeException | Error failure) {
        cleanupFailures.add(new CleanupFailure(i, "truncate", failure));
        // TXN-307: this acknowledged commit made its writer terminal. Truncation on that writer
        // refuses before entering storage maintenance, so the committed head survives.
        if (trx instanceof AbstractNodeTrxImpl<?, ?, ?, ?, ?> participant && participant.hasTerminalDurableCommit()) {
          split = true;
        }
      }
    }

    final Outcome outcome;
    if (!prePublication) {
      outcome = Outcome.UNKNOWN;
    } else if (split) {
      outcome = Outcome.MIXED;
    } else if (cleanupFailures.isEmpty()) {
      outcome = Outcome.COMPENSATED;
    } else {
      outcome = Outcome.INCOMPLETE;
    }
    final TransactionCommitException primary = new TransactionCommitException(failed, outcome, cause);
    Error fatal = null;
    if (cause instanceof Error error) {
      // Propagate the fatal error itself, with the participant index and outcome riding along.
      fatal = error;
      fatal.addSuppressed(primary);
    }
    for (final CleanupFailure cleanup : cleanupFailures) {
      final String detail = "Participant " + cleanup.participant() + " " + cleanup.operation() + " failed";
      if (fatal == null && cleanup.cause() instanceof Error error) {
        // Propagate the fatal error itself while retaining the participant failure and its
        // diagnostics. The propagated error is never suppressed onto itself.
        fatal = error;
        fatal.addSuppressed(primary);
        fatal.addSuppressed(new SirixException(detail));
      } else {
        primary.addSuppressed(new SirixException(detail, cleanup.cause() == fatal
            ? null
            : cleanup.cause()));
      }
    }
    if (fatal != null) {
      throw fatal;
    }
    return primary;
  }

  private record CleanupFailure(int participant, String operation, Throwable cause) {
  }

  @Override
  public Transaction rollback() {
    assertNotInCallback();
    resourceTrxs.forEach(NodeTrx::rollback);
    resourceTrxs.clear();
    trxMgr.closeTransaction(this);
    return this;
  }

  private void assertNotInCallback() {
    for (final NodeTrx transaction : resourceTrxs) {
      if (transaction.getResourceSession() instanceof InternalResourceSession<?, ?> session) {
        session.assertNotInCommitCallback();
      }
    }
  }

  @Override
  public void close() {
    rollback();
  }

  @Override
  public Transaction add(NodeTrx writer) {
    resourceTrxs.add(requireNonNull(writer));
    return this;
  }

  @Override
  public long getId() {
    return 0;
  }
}
