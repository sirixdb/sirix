package io.sirix.query;

import static java.util.Objects.requireNonNull;

import io.brackit.query.jdm.DocumentException;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.exception.SirixRuntimeException;
import java.nio.file.Path;
import java.nio.file.Files;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/**
 * A database one call of a store has just created and is still filling (JAPI-311). Closing it
 * removes the database unless the call {@linkplain #keep(Object) kept} it, so a creation that fails
 * leaves its name free. A resource that somebody else put into the database is never removed: then
 * the database stays, without the resources of this call. As a resource of a {@code try} statement,
 * a failure of the removal joins the failure that caused it.
 *
 * @param <S> the resource session type of the database
 */
public final class NewDatabase<S extends ResourceSession<?, ?>> implements AutoCloseable {
  private final String name;
  private final Database<S> database;
  private final Runnable removal;
  private final CreationRollback rollback;
  private final Set<String> ownResources = new HashSet<>();
  private boolean kept;

  private NewDatabase(final String name, final Database<S> database, final Runnable removal,
      final CreationRollback rollback) {
    this.name = requireNonNull(name);
    this.database = requireNonNull(database);
    this.removal = requireNonNull(removal);
    this.rollback = requireNonNull(rollback);
  }

  /**
   * Create the database {@code name}. The caller holds the exclusive mutation gate of its path until
   * the result is closed.
   *
   * @param name the name the caller gave
   * @param configuration names the path
   * @param creation creates and opens the database, or answers {@code null} if the path is taken
   * @param removal removes the database and everything its store knows of it
   * @param rollback learns whether a creation that failed left nothing behind
   * @return the open, empty database
   * @throws DocumentException if the path is taken or the filesystem refuses the creation
   */
  public static <S extends ResourceSession<?, ?>> NewDatabase<S> create(final String name,
      final DatabaseConfiguration configuration, final Function<DatabaseConfiguration, @Nullable Database<S>> creation,
      final Runnable removal, final CreationRollback rollback) {
    final Database<S> database;
    try {
      database = creation.apply(configuration);
    } catch (final SirixRuntimeException e) {
      throw new DocumentException(e, "Could not create document with name %s: %s", name, e.getMessage());
    }
    if (database == null) {
      throw TakenDatabasePath.refusal(name, configuration.getDatabaseFile());
    }
    return new NewDatabase<>(name, database, removal, rollback);
  }

  public static DocumentException translateFailure(final Throwable failure) {
    final Throwable cause = failure.getCause();
    final DocumentException translated = new DocumentException(cause == null
        ? failure
        : cause);
    for (final Throwable cleanupFailure : failure.getSuppressed()) {
      translated.addSuppressed(cleanupFailure);
    }
    return translated;
  }

  public Database<S> database() {
    return database;
  }

  /**
   * Create a resource that belongs to this call.
   *
   * @throws DocumentException if somebody else has put a resource of that name into the database; a
   *         caller who may not write that resource gets the refusal of its authorizer (REST-210)
   */
  public void createResource(final ResourceConfiguration configuration) {
    final String resource = ResourceConfiguration.canonicalResourceName(configuration.getName());
    final Path path = database.getDatabaseConfig()
                              .getDatabaseFile()
                              .resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                              .resolve(resource);
    if (Files.exists(path)) {
      throw foreignResource(configuration.getName());
    }
    final boolean created;
    try {
      created = database.createResource(configuration);
    } catch (final RuntimeException | Error failure) {
      ownResources.add(resource);
      throw failure;
    }
    if (!created) {
      if (Files.exists(path)) {
        throw foreignResource(configuration.getName());
      }
      throw new DocumentException("Could not create document with name %s: the resource %s could not be created", name,
          configuration.getName());
    }
    ownResources.add(resource);
  }

  private DocumentException foreignResource(final String resource) {
    MutationAuthorization.requireStore(name, resource, true);
    return new DocumentException(
        "Could not create document with name %s: it already holds a resource %s of another user", name, resource);
  }

  /** Announce resources that a loader is going to create for this call. */
  public void expectResources(final Collection<String> names) {
    final Set<String> stored = storedResources();
    for (final String name : names) {
      final String resource = ResourceConfiguration.canonicalResourceName(name);
      if (!stored.contains(resource)) {
        ownResources.add(resource);
      }
    }
  }

  /**
   * What the open database holds. Nobody else can fill one that is closed: the caller holds its gate.
   */
  private Set<String> storedResources() {
    final Set<String> names = new HashSet<>();
    if (database.isOpen()) {
      for (final Path resource : database.listResources()) {
        names.add(resource.getFileName().toString());
      }
    }
    return names;
  }

  /**
   * The creation is complete: the database stays.
   *
   * @param result what the call returns
   * @return {@code result}
   */
  public <R> R keep(final R result) {
    kept = true;
    return result;
  }

  @Override
  public void close() {
    if (kept) {
      return;
    }
    // An interrupt that ended the creation would also close the channels its removal needs.
    final boolean interrupted = Thread.interrupted();
    try {
      final Set<String> stored = storedResources();
      if (ownResources.containsAll(stored)) {
        removal.run();
      } else {
        stored.retainAll(ownResources);
        stored.forEach(database::removeResource);
      }
      rollback.complete();
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
