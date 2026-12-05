package io.sirix.query.compiler.optimizer.stats;

import io.sirix.api.NodeReadOnlyTrx;

/**
 * How many nodes a resource holds, estimated without depending on its hash setting.
 *
 * <p>
 * A container record stores a descendant count only when the resource was created with
 * {@code descendantCounts} (the default). On a resource without counts {@code getDescendantCount()}
 * refuses, so a planner heuristic must test {@code hasDescendantCounts()} first and never treat a
 * missing count as "tiny document" — that would decline index routes, parallel axes and cost-based
 * annotation on exactly the large resources they exist for (QRY-702).
 *
 * <p>
 * The node-key frontier is maintained unconditionally and is an upper bound on the live node count
 * (it also counts keys of removed nodes). It provides a constant-work fallback for size heuristics,
 * avoiding a collapse of every estimate to the smallest case. Unlike the stored count, it may
 * overestimate after deletions or for a non-root cursor. It cannot serve as a live sampling
 * population: without a stored live count, sampling must retain stride 1.
 *
 * <p>
 * Size-gating decisions use this constant-work estimate without traversing descendants.
 */
public final class DocumentNodeCount {

  private DocumentNodeCount() {
    throw new AssertionError("may not be instantiated");
  }

  /**
   * An estimate of the node count behind {@code rtx}: the stored descendant count where the resource
   * keeps one, otherwise the resource's node-key frontier.
   *
   * @param rtx positioned read-only transaction
   * @return the stored descendant count or historical node-key frontier; the frontier can remain
   *         positive after all live nodes have been deleted
   */
  public static long estimate(final NodeReadOnlyTrx rtx) {
    return rtx.getResourceSession().getResourceConfig().hasDescendantCounts()
        ? rtx.getDescendantCount()
        : rtx.getMaxNodeKey();
  }
}
