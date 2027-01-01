package io.sirix.access;

import io.sirix.access.trx.node.ImportedCommit;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceCreation;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.api.Transaction;
import io.sirix.exception.SirixThreadedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import org.jspecify.annotations.Nullable;

import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** An independently closeable reference to the process's shared database instance. */
final class DatabaseHandle<T extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>>
    implements Database<T> {
  private final Databases.OpenDatabase<T> owner;
  private final ResourceStore<T> resourceStore;
  private volatile boolean closed;
  private volatile boolean closing;

  DatabaseHandle(final Databases.OpenDatabase<T> owner, final User user) {
    this.owner = owner;
    resourceStore = owner.localDatabase.newUserResourceStore(user);
  }

  private Database<T> database() {
    if (closed || closing || !owner.database.isOpen()) {
      throw new IllegalStateException("Database handle is closing or already closed.");
    }
    return owner.database;
  }

  /** The open instance this handle shares; refused once the handle closes. */
  LocalDatabase<?, ?> localDatabase() {
    database();
    return owner.localDatabase;
  }

  @Override
  public boolean isOpen() {
    return !closed && owner.database.isOpen();
  }

  @Override
  public boolean createResource(final ResourceConfiguration config) {
    return createResource(config, null);
  }

  /** Creates a resource whose revision 0 is committed as {@code bootstrap} says, if it is given. */
  boolean createResource(final ResourceConfiguration config, final @Nullable ImportedCommit bootstrap) {
    owner.localDatabase.getNotifications().assertNotInCallback();
    Objects.requireNonNull(config, "config");
    // A cleanup callback must fail before waiting on the remover's database hold.
    database();
    try (var gate = MutationGate.acquireResource(owner.path, config.getName());
        var retirement = owner.localDatabase.getNotifications().retire()) {
      synchronized (this) {
        database();
        return owner.localDatabase.createResource(config, resourceStore, bootstrap);
      }
    }
  }

  @Override
  public boolean existsResource(final String resourceName) {
    return database().existsResource(resourceName);
  }

  @Override
  public List<Path> listResources() {
    return database().listResources();
  }

  @Override
  public T beginResourceSession(final String resourceName) {
    final LocalDatabase.OpenedSession<T> opened;
    synchronized (this) {
      database();
      opened = owner.localDatabase.beginUserResourceSession(resourceName, resourceStore);
    }
    owner.localDatabase.finishResourceOpen(opened);
    return opened.session();
  }

  @Override
  public ResourceReplacement beginResourceReplacement(final String resourceName) {
    Objects.requireNonNull(resourceName, "resourceName");
    return database().beginResourceReplacement(resourceName);
  }

  @Override
  public ResourceCreation beginResourceCreation() {
    database();
    return owner.localDatabase.beginResourceCreation(this::createStagedResource);
  }

  /** Created by the user of this handle; its name is held by the creation already. */
  private boolean createStagedResource(final ResourceConfiguration config) {
    try (var retirement = owner.localDatabase.getNotifications().retire()) {
      synchronized (this) {
        database();
        return owner.localDatabase.createResource(config, resourceStore);
      }
    }
  }

  @Override
  public Database<T> removeResource(final String resourceName) {
    owner.localDatabase.getNotifications().assertNotInCallback();
    database();
    final String canonicalName = owner.localDatabase.canonicalResourceName(resourceName);
    if (DerivedIndexMaintainer.isDerivedResourceName(canonicalName)) {
      throw new SirixUsageException("Derived resources are internal: " + canonicalName);
    }
    database().removeResource(canonicalName);
    return this;
  }

  @Override
  public void close() {
    // Only what was opened through this handle closes with it. The last one closes the database, which
    // looks at the rest.
    resourceStore.assertCanClose();
    final long started = System.nanoTime();
    final long timeout = owner.localDatabase.getNotifications().getCloseTimeout().toNanos();
    synchronized (this) {
      while (closing) {
        try {
          final long remaining = timeout - (System.nanoTime() - started);
          if (remaining <= 0) {
            throw owner.localDatabase.getNotifications().timeoutFailure();
          }
          TimeUnit.NANOSECONDS.timedWait(this, remaining);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new SirixThreadedException(e);
        }
      }
      closing = true;
    }
    // Timed writer hooks can call back through this handle; quiesce outside its admission monitor.
    try (DatabaseNotifications.Retirement ignored = owner.localDatabase.getNotifications().retire()) {
      if (closed) {
        Databases.retryInMemoryCleanup(owner);
        return;
      }
      resourceStore.close();
      try {
        Databases.releaseDatabase(owner, this);
      } catch (final RuntimeException | Error failure) {
        // TXN-615 clause 7: a close that ended the instance despite its failure released this handle;
        // one that failed during session teardown keeps it open for a retry.
        if (!owner.localDatabase.isOpen()) {
          closed = true;
        }
        throw failure;
      }
      closed = true;
    } finally {
      synchronized (this) {
        closing = false;
        notifyAll();
      }
    }
  }

  @Override
  public DatabaseConfiguration getDatabaseConfig() {
    return database().getDatabaseConfig();
  }

  @Override
  public Transaction beginTransaction() {
    return database().beginTransaction();
  }

  @Override
  public String getResourceName(final long id) {
    return database().getResourceName(id);
  }

  @Override
  public long getResourceID(final String name) {
    return database().getResourceID(name);
  }

  @Override
  public String getName() {
    return database().getName();
  }
}
