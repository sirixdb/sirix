package io.sirix.access.trx;

import io.sirix.api.NodeTrx;
import io.sirix.api.Transaction;
import io.sirix.api.TransactionManager;
import io.sirix.access.trx.node.InternalResourceSession;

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
  public Transaction commit() {
    assertNotInCallback();
    final int size = resourceTrxs.size();
    // Each participant's committed head before this commit: a writer's revision number is the
    // revision it builds, and after its commit it already names the next one.
    final int[] heads = new int[size];
    for (int i = 0; i < size; i++) {
      heads[i] = resourceTrxs.get(i).getRevisionNumber() - 1;
    }
    int failed = size;
    for (int i = 0; i < size; i++) {
      final NodeTrx trx = resourceTrxs.get(i);
      try {
        trx.commit();
      } catch (final Exception e) {
        failed = i;
        break;
      }
    }

    if (failed < size) {
      // JAPI-108: roll back the failed and the unattempted participants, then compensate every
      // participant that committed, newest first, back to its own pre-commit head. The failed
      // participant may be the last one, so the bound is the failure index, not how far a loop
      // counter advanced.
      for (int i = failed; i < size; i++) {
        resourceTrxs.get(i).rollback();
      }
      for (int i = failed - 1; i >= 0; i--) {
        resourceTrxs.get(i).truncateTo(heads[i]);
      }
    }

    resourceTrxs.clear();
    trxMgr.closeTransaction(this);
    return this;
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
