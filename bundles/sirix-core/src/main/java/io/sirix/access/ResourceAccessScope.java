package io.sirix.access;

import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import org.jspecify.annotations.Nullable;

import java.nio.file.Path;
import java.util.Objects;

/**
 * Request-scoped resource authorization. Unbound callers retain the ordinary storage contract.
 *
 * <p>
 * The bound {@link Policy} is consulted on the thread that carries the binding, at statement-level
 * boundaries only: opening or removing a database or a resource, beginning a resource replacement,
 * and admitting a writer. Nothing here runs per record.
 * </p>
 */
public final class ResourceAccessScope {
  private static final ScopedValue<Policy> POLICY = ScopedValue.newInstance();

  private ResourceAccessScope() {}

  public interface Policy {
    /** A database is about to be opened, or with {@code write} set to be created. */
    void checkDatabase(Path database, boolean write);

    /** A resource is about to be looked up, or with {@code write} set to be created. */
    void checkResource(Path database, String resource, boolean write);

    /**
     * A database is about to be removed with everything in it. The default does not tell a removal from
     * a creation.
     *
     * @param database the database directory
     * @throws RuntimeException if the removal is refused; the policy chooses the type
     */
    default void checkDatabaseRemoval(final Path database) {
      checkDatabase(database, true);
    }

    /**
     * A resource is about to be removed. The default does not tell a removal from a creation.
     *
     * @param database the database directory the resource belongs to
     * @param resource the canonical name of the resource
     * @throws RuntimeException if the removal is refused; the policy chooses the type
     */
    default void checkResourceRemoval(final Path database, final String resource) {
      checkResource(database, resource, true);
    }

    /**
     * An existing resource is about to be replaced; nothing is staged yet. The default does not tell a
     * replacement from a creation.
     *
     * @param database the database directory the resource belongs to
     * @param resource the canonical name of the resource
     * @throws RuntimeException if the replacement is refused; the policy chooses the type
     */
    default void checkResourceReplacement(final Path database, final String resource) {
      checkResource(database, resource, true);
    }

    /**
     * The caller has created {@code database}: its path was free, and its settings, the database id
     * included, are persisted. Not called for a path that was taken.
     *
     * @param database the settings of the new database
     */
    default void databaseCreated(final DatabaseConfiguration database) {}

    /**
     * The caller is creating {@code resource}: its name was free, and its settings, the incarnation id
     * included, are persisted. Called before the writer of its first revision is admitted, so a policy
     * can tell that writer from a writer on a resource somebody else created. Not called for a name
     * that was taken.
     *
     * @param resource the settings of the new resource
     */
    default void resourceCreated(final ResourceConfiguration resource) {}

    /**
     * The caller is about to access a server file, directory or URL directly, rather than through the
     * database API, for reading or writing. This includes database data files. The default permits it.
     *
     * @throws RuntimeException if the access is refused; the policy chooses the type
     */
    default void checkServerFile() {}

    void checkWrite();

    /**
     * A write through {@code session} is about to be admitted or continued. Called before the write
     * permit is taken, so a refusal leaves no trace. The default names the resource by its paths, as
     * {@link #checkResource(Path, String, boolean)} with {@code write} set; a policy that can decide
     * from the open session overrides it and avoids building those paths.
     *
     * @param session the session the write goes through
     * @throws RuntimeException if the write is refused; the policy chooses the type
     */
    default void checkWrite(final ResourceSession<?, ?> session) {
      final ResourceConfiguration config = session.getResourceConfig();
      checkResource(config.getResource().getParent().getParent(), config.getName(), true);
    }

    /**
     * {@code writer} has just been admitted as the single writer of its resource and has changed
     * nothing yet. The caller that began it has not received it. A policy that must decide on the
     * admitted writer itself, where no other writer can commit in between, decides here, for example
     * with {@link NodeTrx#checkPrecondition}.
     *
     * <p>
     * Throwing refuses the admission: the session rolls the writer back, closes it, releases the write
     * permit and rethrows, so no revision is appended, nothing the policy did on the writer stays, and
     * the next writer is admitted as if this one had never been. A failure of that cleanup is attached
     * to the refusal as suppressed; the refusal stays the one reported.
     * </p>
     *
     * @param writer the admitted writer, positioned at the document root
     * @throws RuntimeException if the admission is refused; the policy chooses the type
     */
    default void writerAdmitted(final NodeTrx writer) {}

    /**
     * Whether the policy decides on the removal of {@code resource} itself, on a writer the removal
     * admits inside its own exclusion. The default answers no, and then a removal admits no writer and
     * runs as it does for an unbound caller.
     *
     * <p>
     * A policy that answers yes is asked through {@link #writerAdmitted(NodeTrx)} at a point where no
     * session of the resource is open and none can be opened, so the head the writer is based on is the
     * head the removal destroys.
     * </p>
     *
     * @param database the database directory the resource belongs to
     * @param resource the canonical name of the resource being removed
     * @return whether the removal admits the resource's writer for this policy
     */
    default boolean checksRemoval(final Path database, final String resource) {
      return false;
    }

    /**
     * A writer begins to commit on the calling thread, whether or not the commit succeeds. Lets a
     * policy tell a request that has saved nothing yet from one that may have.
     */
    default void commitBegins() {}

    /**
     * The commit of {@code writer} on the calling thread is durable and no longer depends on how the
     * caller ends. Not called for a commit in the background, and not for the content a replacement
     * stages: that is a created resource, and {@link #removed} tells when it is given up.
     */
    default void saved(NodeTrx writer) {}

    /**
     * {@code resource}, or the whole {@code database} when it is {@code null}, was there and is gone.
     */
    default void removed(Path database, @Nullable String resource) {}
  }

  public static ScopedValue.Carrier where(final Policy policy) {
    return ScopedValue.where(POLICY, Objects.requireNonNull(policy));
  }

  public static void checkDatabase(final Path database, final boolean write) {
    if (POLICY.isBound() && !PrivateStagingDatabase.owns(database))
      POLICY.get().checkDatabase(database, write);
  }

  public static void checkResource(final Path database, final String resource, final boolean write) {
    if (POLICY.isBound() && !PrivateStagingDatabase.owns(database)) {
      POLICY.get().checkResource(database, resource, write);
    }
  }

  static void checkDatabaseRemoval(final Path database) {
    if (POLICY.isBound() && !PrivateStagingDatabase.owns(database)) {
      POLICY.get().checkDatabaseRemoval(database);
    }
  }

  static void checkResourceRemoval(final Path database, final String resource) {
    if (POLICY.isBound() && !PrivateStagingDatabase.owns(database)) {
      POLICY.get().checkResourceRemoval(database, resource);
    }
  }

  static void checkResourceReplacement(final Path database, final String resource) {
    if (POLICY.isBound() && !PrivateStagingDatabase.owns(database)) {
      POLICY.get().checkResourceReplacement(database, resource);
    }
  }

  static void databaseCreated(final DatabaseConfiguration database) {
    if (POLICY.isBound() && !PrivateStagingDatabase.owns(database.getDatabaseFile())) {
      POLICY.get().databaseCreated(database);
    }
  }

  static void resourceCreated(final ResourceConfiguration resource) {
    if (POLICY.isBound() && !PrivateStagingDatabase.owns(resource)) {
      POLICY.get().resourceCreated(resource);
    }
  }

  /**
   * Asks the bound policy before a query opens a file or URL of the server; see
   * {@link Policy#checkServerFile}. Unbound callers are not asked.
   *
   * @throws RuntimeException if the policy refuses the access
   */
  public static void checkServerFile() {
    if (POLICY.isBound()) {
      POLICY.get().checkServerFile();
    }
  }

  public static void checkWrite() {
    if (POLICY.isBound())
      POLICY.get().checkWrite();
  }

  public static void checkWrite(final ResourceSession<?, ?> session) {
    if (POLICY.isBound() && !PrivateStagingDatabase.owns(session)) {
      POLICY.get().checkWrite(session);
    }
  }

  /**
   * Tells the bound policy that {@code writer} was admitted; see {@link Policy#writerAdmitted}.
   *
   * @param writer the admitted writer
   * @throws RuntimeException if the policy refuses the admission; the caller closes the writer
   */
  public static void writerAdmitted(final NodeTrx writer) {
    if (POLICY.isBound() && !PrivateStagingDatabase.owns(writer)) {
      POLICY.get().writerAdmitted(writer);
    }
  }

  /** Tells the bound policy that a writer begins to commit; see {@link Policy#commitBegins}. */
  public static void commitBegins() {
    if (POLICY.isBound()) {
      POLICY.get().commitBegins();
    }
  }

  /**
   * Tells the bound policy that the commit of {@code writer} is durable; see {@link Policy#saved}.
   */
  public static void saved(final NodeTrx writer) {
    if (POLICY.isBound() && !PrivateStagingDatabase.owns(writer)
        && !ReplacementNames.isReplacementName(writer.getResourceSession().getResourceConfig().getName())) {
      POLICY.get().saved(writer);
    }
  }

  /**
   * Tells the bound policy that a resource a store created as {@code internal} has its own name now:
   * it is the created one from here on (TXN-407).
   */
  static void published(final Path database, final String internal, final Path resource) {
    if (POLICY.isBound()) {
      removed(database, internal);
      resourceCreated(ResourceConfiguration.deserialize(resource));
    }
  }

  /** Tells the bound policy what is gone; see {@link Policy#removed}. */
  static void removed(final Path database, final @Nullable String resource) {
    if (POLICY.isBound() && !PrivateStagingDatabase.owns(database)) {
      POLICY.get().removed(database, resource);
    }
  }

  /**
   * Whether the bound policy decides on the removal of {@code resource}; see
   * {@link Policy#checksRemoval}. Unbound callers remove without admitting a writer.
   *
   * @param database the database directory the resource belongs to
   * @param resource the canonical name of the resource being removed
   * @return whether the removal admits the resource's writer for the bound policy
   */
  public static boolean checksRemoval(final Path database, final String resource) {
    return POLICY.isBound() && !PrivateStagingDatabase.owns(database) && POLICY.get().checksRemoval(database, resource);
  }

}
