package io.sirix.diff.algorithm.fmse.json;

import io.sirix.api.Axis;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.visitor.JsonNodeVisitor;
import io.sirix.axis.PostOrderAxis;
import io.sirix.diff.algorithm.JsonImportDiff;
import io.sirix.diff.algorithm.fmse.FMSEAlgorithm;
import io.sirix.diff.algorithm.fmse.NodeComparator;
import io.sirix.diff.algorithm.fmse.TreeSnapshot;
import io.sirix.exception.SirixUsageException;
import io.sirix.node.NodeKind;
import io.sirix.utils.LogWrapper;
import io.sirix.utils.Pair;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

import static java.util.Objects.requireNonNull;

/**
 * JSON implementation of the Fast Match / Edit Script (FMSE) algorithm from Chawathe et al. 1996.
 * Computes a minimum-cost edit script (with move detection) between two JSON revisions. Uses
 * fastutil primitive collections throughout for HFT-grade zero-boxing performance.
 */
public final class JsonFMSE implements JsonImportDiff, AutoCloseable {

  private static final LogWrapper LOGWRAPPER = new LogWrapper(LoggerFactory.getLogger(JsonFMSE.class));

  private static final String NAME = "Fast Matching / Edit Script (JSON)";

  /** Number of descendants in subtree of node on old revision. */
  private Long2LongOpenHashMap descendantsOldRev;

  /** Number of descendants in subtree of node on new revision. */
  private Long2LongOpenHashMap descendantsNewRev;

  /** Label visitor for old revision. */
  private JsonLabelFMSEVisitor labelOldRevVisitor;

  /** Label visitor for new revision. */
  private JsonLabelFMSEVisitor labelNewRevVisitor;

  /** Write transaction on old revision. */
  private JsonNodeTrx wtx;

  /** Set once {@link #diff} completes without throwing; gates the commit in {@link #close}. */
  private boolean diffSucceeded;

  /** Read-only transaction on new revision. */
  private JsonNodeReadOnlyTrx rtx;

  /** Start key in old revision. */
  private long oldStartKey;

  /** Start key in new revision. */
  private long newStartKey;

  private JsonFMSE() {}

  /**
   * Creates a new JsonFMSE instance.
   *
   * @return a new instance
   */
  public static JsonFMSE createInstance() {
    return new JsonFMSE();
  }

  @Override
  public void diff(final JsonNodeTrx wtx, final JsonNodeReadOnlyTrx rtx) {
    this.wtx = requireNonNull(wtx);
    this.rtx = requireNonNull(rtx);
    oldStartKey = this.wtx.getNodeKey();
    newStartKey = this.rtx.getNodeKey();
    if (this.wtx.getKind() != this.rtx.getKind()) {
      throw new SirixUsageException("The import starts on two nodes of different kinds:", this.wtx.getKind().name(),
          "and", this.rtx.getKind().name());
    }

    final int capacity = (int) Math.min(Math.max(this.wtx.getMaxNodeKey(), this.rtx.getMaxNodeKey()), 1 << 20);
    descendantsOldRev = new Long2LongOpenHashMap(capacity);
    descendantsNewRev = new Long2LongOpenHashMap(capacity);

    final var oldRevVisitor = new JsonFMSEVisitor(this.wtx, descendantsOldRev);
    final var newRevVisitor = new JsonFMSEVisitor(this.rtx, descendantsNewRev);

    labelOldRevVisitor = new JsonLabelFMSEVisitor(this.wtx);
    labelNewRevVisitor = new JsonLabelFMSEVisitor(this.rtx);

    postOrderVisit(this.wtx, oldRevVisitor);
    postOrderVisit(this.rtx, newRevVisitor);

    final JsonMatching matching = fastMatch(this.wtx, this.rtx);
    wtx.moveTo(oldStartKey);
    rtx.moveTo(newStartKey);
    final TreeSnapshot oldTree = TreeSnapshot.of(wtx);
    final TreeSnapshot newTree = TreeSnapshot.of(rtx);
    final int[] partners = TreeSnapshot.partners(oldTree, newTree, matching::reversePartner, matching::partner);
    new JsonEditScript(oldTree, newTree, partners, wtx, rtx).apply();
    diffSucceeded = true;
  }

  // ==================== Initialization ====================

  /**
   * Performs a post-order traversal, visiting each descendant and then the root node itself. Used for
   * both initialization and label collection.
   */
  private static void postOrderVisit(final JsonNodeReadOnlyTrx rtx, final JsonNodeVisitor visitor) {
    assert rtx != null;
    assert visitor != null;

    final long nodeKey = rtx.getNodeKey();
    for (final Axis axis = new PostOrderAxis(rtx); axis.hasNext();) {
      axis.nextLong();
      if (rtx.getNodeKey() == nodeKey) {
        break;
      }
      rtx.acceptVisitor(visitor);
    }
    rtx.acceptVisitor(visitor);
  }

  // ==================== Fast Match ====================

  /**
   * The fast match algorithm. Try to resolve the "good matching problem".
   */
  private JsonMatching fastMatch(final JsonNodeTrx wtx, final JsonNodeReadOnlyTrx rtx) {
    assert wtx != null;
    assert rtx != null;

    final var comparisonUtils = new JsonFMSENodeComparisonUtils(oldStartKey, newStartKey, this.wtx, this.rtx);

    // Chain all nodes with a given label together.
    postOrderVisit(wtx, labelOldRevVisitor);
    postOrderVisit(rtx, labelNewRevVisitor);

    // Do the matching job on the leaf nodes.
    final var matching = new JsonMatching(wtx, rtx);
    matching.reset();
    final NodeComparator<Long> leafComparator = new JsonLeafNodeComparator(this.wtx, this.rtx, comparisonUtils);
    FMSEAlgorithm.match(labelOldRevVisitor.getLeafLabels(), labelNewRevVisitor.getLeafLabels(), matching::add,
        leafComparator);

    // Remove roots from labels and add them to matching.
    final Map<NodeKind, List<Long>> oldLabels = labelOldRevVisitor.getLabels();
    final Map<NodeKind, List<Long>> newLabels = labelNewRevVisitor.getLabels();
    oldLabels.remove(NodeKind.JSON_DOCUMENT);
    newLabels.remove(NodeKind.JSON_DOCUMENT);

    wtx.moveTo(oldStartKey);
    rtx.moveTo(newStartKey);
    wtx.moveToParent();
    rtx.moveToParent();
    matching.add(wtx.getNodeKey(), rtx.getNodeKey());

    // Pair same-kind document containers independently of descendant overlap so the root
    // keeps its identity even when most descendants changed.
    wtx.moveTo(oldStartKey);
    rtx.moveTo(newStartKey);
    if (wtx.getKind() == NodeKind.JSON_DOCUMENT && rtx.getKind() == NodeKind.JSON_DOCUMENT && wtx.moveToFirstChild()
        && rtx.moveToFirstChild() && wtx.getKind() == rtx.getKind()
        && (wtx.getKind() == NodeKind.OBJECT || wtx.getKind() == NodeKind.ARRAY)) {
      final long oldRoot = wtx.getNodeKey();
      final long newRoot = rtx.getNodeKey();
      matching.add(oldRoot, newRoot);
      oldLabels.get(wtx.getKind()).remove(Long.valueOf(oldRoot));
      newLabels.get(rtx.getKind()).remove(Long.valueOf(newRoot));
    }
    wtx.moveTo(oldStartKey);
    rtx.moveTo(newStartKey);

    final NodeComparator<Long> innerComparator = new JsonInnerNodeComparator(matching, this.wtx, this.rtx,
        comparisonUtils, descendantsOldRev, descendantsNewRev);

    FMSEAlgorithm.match(oldLabels, newLabels, matching::add, innerComparator);

    return matching;
  }

  // ==================== Lifecycle ====================

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public void close() {
    // Commit only a fully-applied edit script; a diff() that threw partway must roll back rather
    // than durably persist a half-applied revision (try-with-resources always calls close()).
    if (wtx != null) {
      if (diffSucceeded) {
        wtx.commit();
      } else {
        wtx.rollback();
      }
    }
  }
}
