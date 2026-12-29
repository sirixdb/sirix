/**
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
package io.sirix.diff.algorithm.fmse;

import io.sirix.api.Axis;
import io.sirix.api.visitor.XmlNodeVisitor;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.axis.PostOrderAxis;
import io.sirix.diff.algorithm.ImportDiff;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import io.sirix.utils.LogWrapper;
import io.brackit.query.atomic.QNm;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static java.util.Objects.requireNonNull;

/**
 * Provides the fast match / edit script (fmes) tree to tree correction algorithm as described in
 * "Change detection in hierarchically structured information" by S. Chawathe, A. Rajaraman, H.
 * Garcia-Molina and J. Widom Stanford University, 1996 ([CRGMW95]) <br>
 * FMES is used by the <a href="http://www.logilab.org/projects/xmldiff">python script</a> xmldiff
 * from Logilab. <br>
 *
 * Based on the FMES version of Daniel Hottinger and Franziska Meyer.
 *
 * @author Johannes Lichtenberger, University of Konstanz
 *
 */
public final class FMSE implements ImportDiff, AutoCloseable {

  /** {@link LogWrapper} reference. */
  private static final LogWrapper logger = new LogWrapper(LoggerFactory.getLogger(FMSE.class));

  /** Algorithm name. */
  private static final String NAME = "Fast Matching / Edit Script";

  /**
   * Number of descendants in subtree of node on old revision.
   */
  private Map<Long, Long> descendantsOldRev;

  /**
   * Number of descendants in subtree of node on new revision.
   */
  private Map<Long, Long> descendantsNewRev;

  /** {@link XmlNodeVisitor} implementation to collect label/nodes on old revision. */
  private LabelFMSEVisitor labelOldRevVisitor;

  /** {@link XmlNodeVisitor} implementation to collect label/nodes on new revision. */
  private LabelFMSEVisitor labelNewRevVisitor;

  /** Sirix {@link XmlNodeTrx}. */
  private XmlNodeTrx wtx;

  /** Sirix {@link XmlNodeReadOnlyTrx}. */
  private XmlNodeReadOnlyTrx rtx;

  /** Start key of old revision. */
  private long oldStartKey;

  /** Start key of new revision. */
  private long newStartKey;

  /** Unique identifier for elements. */
  private final QNm idName;

  /** Path summary reader for the old revision. */
  private PathSummaryReader oldPathSummary;

  /** Path summary reader for the new revision. */
  private PathSummaryReader newPathSummary;

  /** Set once {@link #diff} completes without throwing; gates the commit in {@link #close}. */
  private boolean diffSucceeded;

  /** The node comparison factory to check leaf/inner nodes for a matching candidate. */
  private final NodeComparisonFactory nodeComparisonFactory;

  /**
   * Private constructor.
   *
   * @param idName unique identifier for elements
   * @param nodeComparisonFactory the node comparison factory to use
   */
  private FMSE(final QNm idName, final NodeComparisonFactory nodeComparisonFactory) {
    this.idName = idName;
    this.nodeComparisonFactory = requireNonNull(nodeComparisonFactory);
  }

  /**
   * Create a new instance with a unique identifier used to match element nodes.
   *
   * @param idName the unique identifier name
   * @param nodeComparisonFactory the node comparison factory to use
   * @return a new instance
   */
  public static FMSE createWithIdentifier(final QNm idName, final NodeComparisonFactory nodeComparisonFactory) {
    return new FMSE(idName, nodeComparisonFactory);
  }

  /**
   * Create a new instance.
   *
   * @param nodeComparisonFactory the node comparison factory to use
   * @return a new instance
   */
  public static FMSE createInstance(final NodeComparisonFactory nodeComparisonFactory) {
    return new FMSE(null, nodeComparisonFactory);
  }

  @Override
  public void diff(final XmlNodeTrx wtx, final XmlNodeReadOnlyTrx rtx) {
    this.wtx = requireNonNull(wtx);
    this.rtx = requireNonNull(rtx);
    oldStartKey = this.wtx.getNodeKey();
    newStartKey = this.rtx.getNodeKey();
    if (this.wtx.getKind() != this.rtx.getKind()) {
      throw new SirixUsageException("The import starts on two nodes of different kinds:", this.wtx.getKind().name(),
          "and", this.rtx.getKind().name());
    }
    descendantsOldRev = new HashMap<>();
    descendantsNewRev = new HashMap<>();

    oldPathSummary = this.wtx.getPathSummary();
    newPathSummary = this.rtx.getResourceSession().openPathSummary(this.rtx.getRevisionNumber());

    final var oldRevVisitor = new FMSEVisitor(this.wtx, descendantsOldRev);
    final var newRevVisitor = new FMSEVisitor(this.rtx, descendantsNewRev);

    labelOldRevVisitor = new LabelFMSEVisitor(this.wtx);
    labelNewRevVisitor = new LabelFMSEVisitor(this.rtx);
    init(this.wtx, oldRevVisitor);
    init(this.rtx, newRevVisitor);

    final Matching matching = fastMatch(this.wtx, this.rtx);
    wtx.moveTo(oldStartKey);
    rtx.moveTo(newStartKey);
    final TreeSnapshot oldTree = TreeSnapshot.of(wtx);
    final TreeSnapshot newTree = TreeSnapshot.of(rtx);
    final int[] partners = TreeSnapshot.partners(oldTree, newTree, key -> orNone(matching.reversePartner(key)),
        key -> orNone(matching.partner(key)));
    new XmlEditScript(oldTree, newTree, partners, wtx, rtx).apply();
    diffSucceeded = true;
  }

  private static long orNone(final Long partner) {
    return partner == null
        ? TreeSnapshot.NONE
        : partner;
  }

  /**
   * The fast match algorithm. Try to resolve the "good matching problem".
   *
   * @param wtx {@link XmlNodeTrx} implementation reference on old revision
   * @param rtx {@link XmlNodeReadOnlyTrx} implementation reference on new revision
   * @return {@link Matching} reference with matched nodes
   * @throws SirixException if anything in sirix fails
   */
  private Matching fastMatch(final XmlNodeTrx wtx, final XmlNodeReadOnlyTrx rtx) {
    assert wtx != null;
    assert rtx != null;

    final FMSENodeComparisonUtils nodeComparisonUtils = new FMSENodeComparisonUtils(oldStartKey, newStartKey, wtx, rtx);

    // Chain all nodes with a given label l in tree T together.
    getLabels(wtx, labelOldRevVisitor);
    getLabels(rtx, labelNewRevVisitor);

    // Do the matching job on the leaf nodes.
    final Matching matching = new Matching(wtx, rtx);
    matching.reset();
    match(labelOldRevVisitor.getLeafLabels(), labelNewRevVisitor.getLeafLabels(), matching,
        new LeafNodeComparator(idName, this.wtx, this.rtx, oldPathSummary, newPathSummary, nodeComparisonUtils));

    // Remove roots ('/') from labels and append them to mapping.
    final Map<NodeKind, List<Long>> oldLabels = labelOldRevVisitor.getLabels();
    final Map<NodeKind, List<Long>> newLabels = labelNewRevVisitor.getLabels();
    oldLabels.remove(NodeKind.XML_DOCUMENT);
    newLabels.remove(NodeKind.XML_DOCUMENT);

    wtx.moveTo(oldStartKey);
    rtx.moveTo(newStartKey);
    wtx.moveToParent();
    rtx.moveToParent();
    matching.add(wtx.getNodeKey(), rtx.getNodeKey());

    final NodeComparator<Long> innerNodeComparator =
        nodeComparisonFactory.createInnerNodeEqualityChecker(idName, matching, wtx, rtx,
            new FMSENodeComparisonUtils(oldStartKey, newStartKey, wtx, rtx), descendantsOldRev, descendantsNewRev);

    match(oldLabels, newLabels, matching, innerNodeComparator);

    return matching;
  }

  /**
   * Actual matching.
   *
   * @param oldLabels nodes in tree1, sorted by node type (element, attribute, text, comment, ...)
   * @param newLabels nodes in tree2, sorted by node type (element, attribute, text, comment, ...)
   * @param matching {@link Matching} reference
   * @param cmp functional class
   */
  private static void match(final Map<NodeKind, List<Long>> oldLabels, final Map<NodeKind, List<Long>> newLabels,
      final Matching matching, final NodeComparator<Long> cmp) {
    FMSEAlgorithm.match(oldLabels, newLabels, matching::add, cmp);
  }

  /**
   * Initialize data structures.
   *
   * @param rtx {@link XmlNodeReadOnlyTrx} reference on old revision
   * @param visitor {@link XmlNodeVisitor} reference
   * @throws SirixException if anything in sirix fails
   */
  private static void init(final XmlNodeReadOnlyTrx rtx, final XmlNodeVisitor visitor) {
    assert visitor != null;

    final long nodeKey = rtx.getNodeKey();
    for (final Axis axis = new PostOrderAxis(rtx); axis.hasNext();) {
      axis.nextLong();
      if (axis.asXmlNodeReadTrx().getNodeKey() == nodeKey) {
        break;
      }
      axis.asXmlNodeReadTrx().acceptVisitor(visitor);
    }
    rtx.acceptVisitor(visitor);
  }

  /**
   * Creates a flat list of all nodes by doing an in-order-traversal. NOTE: Since this is not a binary
   * tree, we use post-order-traversal (wrong in paper). For each node type (element, attribute, text,
   * comment, ...) there is a separate list.
   *
   * @param rtx {@link XmlNodeReadOnlyTrx} reference
   * @param visitor {@link LabelFMSEVisitor} used to save node type/list
   */
  private static void getLabels(final XmlNodeReadOnlyTrx rtx, final LabelFMSEVisitor visitor) {
    assert rtx != null;
    assert visitor != null;

    final long nodeKey = rtx.getNodeKey();
    for (final var axis = new PostOrderAxis(rtx); axis.hasNext();) {
      axis.nextLong();
      if (axis.asXmlNodeReadTrx().getNodeKey() == nodeKey) {
        break;
      }
      axis.asXmlNodeReadTrx().acceptVisitor(visitor);
    }
    rtx.acceptVisitor(visitor);
  }

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public void close() {
    try {
      // Commit only a fully-applied edit script. If diff() threw partway through, the mutations so
      // far must be rolled back — try-with-resources otherwise commits a half-applied, corrupt
      // revision (neither the old nor the new document). Guard wtx too: close() before a successful
      // diff() (wtx == null) must not NPE.
      if (wtx != null) {
        if (diffSucceeded) {
          wtx.commit();
        } else {
          wtx.rollback();
        }
      }
    } finally {
      if (oldPathSummary != null) {
        oldPathSummary.close();
      }
      if (newPathSummary != null) {
        newPathSummary.close();
      }
    }
  }
}
