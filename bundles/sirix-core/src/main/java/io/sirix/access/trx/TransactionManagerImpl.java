package io.sirix.access.trx;

import io.sirix.api.Transaction;
import io.sirix.api.TransactionManager;

import java.util.HashSet;
import java.util.Set;

import static java.util.Objects.requireNonNull;

public final class TransactionManagerImpl implements TransactionManager {

  private final Set<Transaction> transactions;

  public TransactionManagerImpl() {
    transactions = new HashSet<>();
  }

  @Override
  public Transaction beginTransaction() {
    final Transaction trx = new TransactionImpl(this);
    transactions.add(trx);
    return trx;
  }

  @Override
  public TransactionManager closeTransaction(final Transaction trx) {
    transactions.remove(requireNonNull(trx));
    return this;
  }

  @Override
  @SuppressWarnings("java:S1181")
  public void close() {
    final Transaction[] pending = transactions.toArray(Transaction[]::new);
    Throwable firstFailure = null;
    for (final Transaction transaction : pending) {
      try {
        transaction.commit();
      } catch (final RuntimeException | Error failure) {
        if (firstFailure == null) {
          firstFailure = failure;
        } else if (firstFailure != failure) {
          firstFailure.addSuppressed(failure);
        }
      }
    }
    if (firstFailure instanceof Error error) {
      throw error;
    }
    if (firstFailure instanceof RuntimeException exception) {
      throw exception;
    }
  }

}
