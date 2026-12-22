package io.sirix.access;

import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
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
    void checkDatabase(Path database, boolean write);

    void checkResource(Path database, String resource, boolean write);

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
  }

  public static ScopedValue.Carrier where(final Policy policy) {
    return ScopedValue.where(POLICY, Objects.requireNonNull(policy));
  }

  public static void checkDatabase(final Path database, final boolean write) {
    if (POLICY.isBound())
      POLICY.get().checkDatabase(database, write);
  }

  public static void checkResource(final Path database, final String resource, final boolean write) {
    if (POLICY.isBound()) {
      POLICY.get().checkResource(database, resource, write);
    }
  }

  public static void checkWrite() {
    if (POLICY.isBound())
      POLICY.get().checkWrite();
  }

  public static void checkWrite(final ResourceSession<?, ?> session) {
    if (POLICY.isBound()) {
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
    if (POLICY.isBound()) {
      POLICY.get().writerAdmitted(writer);
    }
  }

}
