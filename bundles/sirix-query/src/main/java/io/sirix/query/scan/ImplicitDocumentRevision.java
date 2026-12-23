package io.sirix.query.scan;

import io.brackit.query.compiler.optimizer.SourceRef;
import io.sirix.api.ResourceSession;
import io.sirix.query.ImplicitRevisionResolver;

/**
 * The revision a document {@link SourceRef} reads: its own when it names one, and the store's
 * implicit revision when it names none (QRY-801).
 *
 * <p>
 * Brackit marks a {@code jn:doc}/{@code jn:open} that names no revision with
 * {@link SourceRef#LATEST_REVISION}, which is a sentinel rather than a revision: what it actually
 * reads is whatever the query's store resolves ({@link ImplicitRevisionResolver}), by default the
 * most recent revision. Resolving it to a concrete revision here leaves
 * {@link SirixVectorizedExecutor}'s source gate ONE rule — a document source matches when it names
 * the revision the executor is bound to — instead of one rule per kind of source.
 *
 * <p>
 * A source that names its revision is answered without consulting the resolver at all, which
 * QRY-801 requires, and is handed back as it came; resolving one that names none allocates a ref
 * per gate call — the gate runs per compile and per evaluation, never per scanned row.
 *
 * <p>
 * This class keeps no handler of its own: a resolver that refuses (a REST snapshot whose pinned
 * resource was replaced, say) propagates to the gate's own {@code catch}, which declines the fast
 * path — and a decline only ever costs speed, never correctness.
 */
final class ImplicitDocumentRevision {

  private ImplicitDocumentRevision() {
    // Static resolution only.
  }

  /**
   * {@code source} with a concrete revision: unchanged when it names one, else bound to the revision
   * {@code implicitRevisions} answers for {@code session}.
   *
   * @param source a {@link SourceRef.Kind#DOCUMENT} ref, so its database and resource names are set
   * @param implicitRevisions the resolver of the store whose query is being served
   * @param session the session of the resource the asking executor is bound to
   * @return a document ref naming the revision the source reads
   */
  static SourceRef resolve(final SourceRef source, final ImplicitRevisionResolver implicitRevisions,
      final ResourceSession<?, ?> session) {
    return source.opensLatestRevision()
        ? SourceRef.document(source.databaseName(), source.resourceName(), implicitRevisions.revision(session))
        : source;
  }
}
