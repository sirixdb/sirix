package io.sirix.api;

import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixUsageException;

/**
 * A staged replacement of one resource: the new content is written under
 * {@link #stagedResourceName()} and becomes {@link #targetResourceName()} atomically when
 * {@link #publish()} succeeds (TXN-405).
 *
 * <p>
 * Atomicity and recovery are specified by TXN-405 in {@code spec/TXN-transactions-durability.md}.
 * Use the handle in a try-with-resources block so {@link #close()} can clean up staging and release
 * the mutation hold:
 * </p>
 *
 * <pre>
 * try (var replacement = database.beginResourceReplacement("orders")) {
 *   writeContentInto(replacement.stagedResourceName());
 *   replacement.publish();
 * }
 * </pre>
 *
 * <p>
 * The handle holds the target's mutation hold for its lifetime, so a concurrent store, replacement
 * or removal of the same name waits for it. It is confined to the thread that opened it.
 * </p>
 *
 * @author Johannes Lichtenberger
 */
public interface ResourceReplacement extends AutoCloseable {

  /**
   * The internal resource name the new content must be written under. The name is hidden from
   * {@link Database#listResources()} and cannot be opened as a user resource.
   *
   * @return the staging resource's name
   */
  String stagedResourceName();

  /**
   * The resource this replacement will publish over.
   *
   * @return the target resource's name
   */
  String targetResourceName();

  /**
   * Publish the staged content over the target, atomically: afterwards the target name holds the new
   * content with its own history, and the replaced resource is gone.
   *
   * @throws SirixUsageException if no content was staged, the handle was already published or closed,
   *         staging is in-memory, or a session or a running backup holds the target
   * @throws SirixIOException if publication or cleanup fails; consult TXN-405 for recovery, since an
   *         exception does not establish which history was published
   */
  void publish();

  /**
   * Publish the staged content over the target as {@link #publish()} does, but only while the target
   * still holds the state a precondition was decided against: the same resource incarnation id
   * (FMT-209) and the same most recent revision.
   *
   * <p>
   * The comparison reads the target's own durable state under the publish's exclusion, after the
   * target is known to hold no session and before anything is recorded or moved, so a commit that
   * landed on the target while the new content was being staged is refused rather than discarded
   * (REST-217). A refusal publishes nothing: the target keeps its content, its history and its
   * metadata, and {@link #close()} discards the staged copy as it does for a replacement that was
   * never published.
   * </p>
   *
   * @param expectedIncarnationId the incarnation id the target must still carry
   * @param expectedHeadRevision the most recent revision the target must still be at
   * @throws SirixPreconditionFailedException if the target carries another incarnation id or another
   *         most recent revision, leaving the target and its metadata unchanged
   * @throws SirixUsageException if no content was staged, the handle was already published or closed,
   *         staging is in-memory, or a session or a running backup holds the target
   * @throws SirixIOException if publication or cleanup fails; consult TXN-405 for recovery, since an
   *         exception does not establish which history was published
   */
  void publish(long expectedIncarnationId, int expectedHeadRevision);

  /**
   * Release the handle and discard unpublished staging with its derived state. If relocation recovery
   * has failed, preserve staging for recovery at the next database open. Closing twice has no further
   * effect.
   */
  @Override
  void close();
}
