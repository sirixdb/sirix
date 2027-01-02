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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

import static java.util.Objects.requireNonNull;

public final class TransactionImpl implements Transaction {

  private static final Logger LOGGER = LoggerFactory.getLogger(TransactionImpl.class);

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
      deregister();
    }
  }

  // Only collect diagnostics on the failure path. A truncation can throw after publishing the
  // target head, so a failed truncation by itself cannot establish a split outcome.
  @SuppressWarnings("java:S1181")
  private RuntimeException compensate(final int failed, final int[] heads, final Throwable cause,
      final boolean prePublication) {
    final List<CleanupFailure> cleanupFailures = new ArrayList<>();
    // Leave an uncertain write to resource recovery, and clean up its independent siblings.
    rollbackRange(prePublication
        ? failed
        : failed + 1, heads.length, cleanupFailures);
    boolean split = false;
    for (int i = failed - 1; i >= 0; i--) {
      final NodeTrx trx = resourceTrxs.get(i);
      awaitOwnNotifications(trx);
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
    return report(new TransactionCommitException(failed, outcome, cause), cleanupFailures);
  }

  /**
   * Let the callbacks of the commit that is about to be withdrawn finish: a hook's view of it is a
   * reader, and truncation refuses at once because of a reader (TXN-404). Best effort within the
   * notification close timeout; what is still open afterwards, the truncation reports.
   */
  private static void awaitOwnNotifications(final NodeTrx trx) {
    if (trx.getResourceSession() instanceof InternalResourceSession<?, ?> session) {
      try {
        session.getNotifications().awaitIdle(session.getNotifications().getCloseTimeout());
      } catch (final RuntimeException unfinished) {
        LOGGER.debug("Callbacks of the withdrawn commit did not finish", unfinished);
      }
    }
  }

  /** Rolls back every participant in {@code [start, end)} and records the ones that fail. */
  @SuppressWarnings("java:S1181")
  private void rollbackRange(final int start, final int end, final List<CleanupFailure> failures) {
    for (int i = start; i < end; i++) {
      try {
        resourceTrxs.get(i).rollback();
      } catch (final RuntimeException | Error failure) {
        failures.add(new CleanupFailure(i, "rollback", failure));
      }
    }
  }

  /**
   * Attaches the later failures to the primary one. Throws the first {@link Error} among the causes,
   * unwrapped and carrying the primary failure, instead of returning it.
   */
  private static RuntimeException report(final RuntimeException primary, final List<CleanupFailure> laterFailures) {
    Error fatal = null;
    if (primary.getCause() instanceof Error error) {
      // Propagate the fatal error itself, with the primary failure's details riding along.
      fatal = error;
      fatal.addSuppressed(primary);
    }
    for (final CleanupFailure later : laterFailures) {
      if (fatal == null && later.cause() instanceof Error error) {
        // Propagate the fatal error itself while retaining the participant failure and its
        // diagnostics. The propagated error is never suppressed onto itself.
        fatal = error;
        fatal.addSuppressed(primary);
        fatal.addSuppressed(new SirixException(later.detail()));
      } else {
        primary.addSuppressed(later.toException());
      }
    }
    if (fatal != null) {
      throw fatal;
    }
    return primary;
  }

  private record CleanupFailure(int participant, String operation, Throwable cause) {
    private String detail() {
      return "Participant " + participant + " " + operation + " failed";
    }

    private SirixException toException() {
      return new SirixException(detail(), cause);
    }
  }

  @Override
  public Transaction rollback() {
    assertNotInCallback();
    try {
      final List<CleanupFailure> failures = new ArrayList<>();
      rollbackRange(0, resourceTrxs.size(), failures);
      if (!failures.isEmpty()) {
        throw report(failures.getFirst().toException(), failures.subList(1, failures.size()));
      }
      return this;
    } finally {
      deregister();
    }
  }

  /** Ends the facade: nothing that closes it or its manager later can commit its participants. */
  private void deregister() {
    resourceTrxs.clear();
    trxMgr.closeTransaction(this);
  }

  private void assertNotInCallback() {
    for (final NodeTrx transaction : resourceTrxs) {
      // A closed writer refuses to name its session. It is in no callback, and the operation that
      // follows this check reports it.
      if (!transaction.isClosed()
          && transaction.getResourceSession() instanceof InternalResourceSession<?, ?> session) {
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
