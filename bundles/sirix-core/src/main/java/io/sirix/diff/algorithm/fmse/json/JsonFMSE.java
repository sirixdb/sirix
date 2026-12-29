package io.sirix.diff.algorithm.fmse.json;

import io.sirix.api.Axis;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.visitor.JsonNodeVisitor;
import io.sirix.axis.ChildAxis;
import io.sirix.axis.LevelOrderAxis;
import io.sirix.axis.PostOrderAxis;
import io.sirix.axis.visitor.DeleteJsonFMSEVisitor;
import io.sirix.axis.visitor.VisitorDescendantAxis;
import io.sirix.diff.algorithm.JsonImportDiff;
import io.sirix.diff.algorithm.fmse.FMSEAlgorithm;
import io.sirix.diff.algorithm.fmse.NodeComparator;
import io.sirix.diff.algorithm.fmse.Util;
import io.sirix.exception.SirixException;
import io.sirix.node.NodeKind;
import io.sirix.utils.LogWrapper;
import io.sirix.utils.Pair;
import java.util.Objects;
import it.unimi.dsi.fastutil.longs.Long2BooleanOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.objects.Object2LongOpenHashMap;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.function.LongUnaryOperator;

import static java.util.Objects.requireNonNull;

/**
 * JSON implementation of the Fast Match / Edit Script (FMSE) algorithm from Chawathe et al. 1996.
 * Computes a minimum-cost edit script (with move detection) between two JSON revisions. Uses
 * fastutil primitive collections throughout for HFT-grade zero-boxing performance.
 */
public final class JsonFMSE implements JsonImportDiff, AutoCloseable {

  private static final LogWrapper LOGWRAPPER = new LogWrapper(LoggerFactory.getLogger(JsonFMSE.class));

  private static final String NAME = "Fast Matching / Edit Script (JSON)";

  /** Tracks new-revision keys to prevent inserting the same node twice. */
  private Long2BooleanOpenHashMap alreadyInserted;

  /** The total matching M' between nodes as described in the paper. */
  private JsonMatching totalMatching;

  /** Stores the in-order property for each node in the old revision. */
  private Long2BooleanOpenHashMap inOrderOldRev;

  /** Stores the in-order property for each node in the new revision. */
  private Long2BooleanOpenHashMap inOrderNewRev;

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

  private final PrimitiveValue primitiveValue = new PrimitiveValue();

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

    final int capacity = (int) Math.min(Math.max(this.wtx.getMaxNodeKey(), this.rtx.getMaxNodeKey()), 1 << 20);
    descendantsOldRev = new Long2LongOpenHashMap(capacity);
    descendantsNewRev = new Long2LongOpenHashMap(capacity);
    inOrderOldRev = new Long2BooleanOpenHashMap(capacity);
    inOrderNewRev = new Long2BooleanOpenHashMap(capacity);
    alreadyInserted = new Long2BooleanOpenHashMap(capacity);

    final var oldRevVisitor = new JsonFMSEVisitor(this.wtx, inOrderOldRev, descendantsOldRev);
    final var newRevVisitor = new JsonFMSEVisitor(this.rtx, inOrderNewRev, descendantsNewRev);

    labelOldRevVisitor = new JsonLabelFMSEVisitor(this.wtx);
    labelNewRevVisitor = new JsonLabelFMSEVisitor(this.rtx);

    postOrderVisit(this.wtx, oldRevVisitor);
    postOrderVisit(this.rtx, newRevVisitor);

    final var fastMatching = fastMatch(this.wtx, this.rtx);
    totalMatching = new JsonMatching(fastMatching);
    firstFMESStep(this.wtx, this.rtx);
    secondFMESStep(this.wtx, this.rtx);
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

    final var matching = new JsonMatching(wtx, rtx);
    matching.reset();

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
      matching.add(wtx.getNodeKey(), rtx.getNodeKey());
      if (wtx.getKind() == NodeKind.OBJECT) {
        // Before the match by similarity: a name says more about identity than an equal value elsewhere.
        matchFieldsByName(LongArrayList.of(wtx.getNodeKey(), rtx.getNodeKey()), wtx, rtx, matching);
      }
      removeMatched(labelOldRevVisitor, matching::partner);
      removeMatched(labelNewRevVisitor, matching::reversePartner);
    }
    wtx.moveTo(oldStartKey);
    rtx.moveTo(newStartKey);

    // Do the matching job on the leaf nodes.
    final NodeComparator<Long> leafComparator = new JsonLeafNodeComparator(this.wtx, this.rtx, comparisonUtils);
    FMSEAlgorithm.match(labelOldRevVisitor.getLeafLabels(), labelNewRevVisitor.getLeafLabels(), matching::add,
        leafComparator);

    final NodeComparator<Long> innerComparator = new JsonInnerNodeComparator(matching, this.wtx, this.rtx,
        comparisonUtils, descendantsOldRev, descendantsNewRev);

    // The objects matched here, old key before new key. Their fields follow them.
    final LongArrayList matchedObjects = new LongArrayList();
    FMSEAlgorithm.match(oldLabels, newLabels, (oldKey, newKey) -> {
      matching.add(oldKey, newKey);
      wtx.moveTo(oldKey);
      if (isObject(wtx.getKind())) {
        matchedObjects.add(oldKey);
        matchedObjects.add(newKey);
      }
    }, innerComparator);
    matchFieldsByName(matchedObjects, wtx, rtx, matching);

    return matching;
  }

  /**
   * Matches the members of matched objects that have the same name and the same kind, and goes on
   * below members that are objects themselves (JAPI-308). A member leaves a partner it has in another
   * object: it belongs to its own object first. A name that occurs more than once stands for its
   * first occurrence.
   *
   * @param pending pairs of matched objects, old key before new key; empty afterwards
   */
  private static void matchFieldsByName(final LongArrayList pending, final JsonNodeReadOnlyTrx oldRtx,
      final JsonNodeReadOnlyTrx newRtx, final JsonMatching matching) {
    while (!pending.isEmpty()) {
      final long newObject = pending.popLong();
      final long oldObject = pending.popLong();
      oldRtx.moveTo(oldObject);
      newRtx.moveTo(newObject);
      // A pair is out of date if a member of an object around it took one of the two.
      if (!matching.contains(oldObject, newObject) || !oldRtx.moveToFirstChild() || !newRtx.moveToFirstChild()) {
        continue;
      }
      // One map per object: clearing a shared one would cost the size of the largest object each time.
      final Object2LongOpenHashMap<String> oldFields = new Object2LongOpenHashMap<>();
      do {
        oldFields.putIfAbsent(oldRtx.getName().getLocalName(), oldRtx.getNodeKey());
      } while (oldRtx.moveToRightSibling());
      do {
        // Removed whether it matches or not, so that a second occurrence finds nothing. Nothing is 0, the
        // key of the document root, which is no field.
        final long oldKey = oldFields.removeLong(newRtx.getName().getLocalName());
        final long newKey = newRtx.getNodeKey();
        if (oldKey != 0 && !matching.contains(oldKey, newKey) && oldRtx.moveTo(oldKey)
            && oldRtx.getKind() == newRtx.getKind()) {
          matching.remove(oldKey);
          matching.remove(matching.reversePartner(newKey));
          matching.add(oldKey, newKey);
          if (newRtx.getKind() == NodeKind.OBJECT_NAMED_OBJECT) {
            pending.add(oldKey);
            pending.add(newKey);
          }
        }
      } while (newRtx.moveToRightSibling());
    }
  }

  private static boolean isObject(final NodeKind kind) {
    return kind == NodeKind.OBJECT || kind == NodeKind.OBJECT_NAMED_OBJECT;
  }

  /** Takes the nodes that have a partner out of the lists the match by similarity works on. */
  private static void removeMatched(final JsonLabelFMSEVisitor labels, final LongUnaryOperator partner) {
    for (final List<Long> keys : labels.getLabels().values()) {
      keys.removeIf(key -> partner.applyAsLong(key) != JsonMatching.NO_PARTNER);
    }
    for (final List<Long> keys : labels.getLeafLabels().values()) {
      keys.removeIf(key -> partner.applyAsLong(key) != JsonMatching.NO_PARTNER);
    }
  }

  // ==================== First FMES Step (update/insert/align/move) ====================

  /**
   * First step of the edit script algorithm. Combines the update, insert, align and move phases.
   */
  private void firstFMESStep(final JsonNodeTrx wtx, final JsonNodeReadOnlyTrx rtx) {
    assert wtx != null;
    assert rtx != null;

    wtx.moveTo(oldStartKey);
    rtx.moveTo(newStartKey);

    for (final Axis axis = new LevelOrderAxis.Builder(rtx).includeSelf().build(); axis.hasNext();) {
      axis.nextLong();
      final long nodeKey = rtx.getNodeKey();
      doFirstFSMEStep(wtx, rtx);
      rtx.moveTo(nodeKey);
    }
  }

  /**
   * Do the actual first step of FSME.
   */
  private void doFirstFSMEStep(final JsonNodeTrx wtx, final JsonNodeReadOnlyTrx rtx) {
    assert wtx != null;
    assert rtx != null;

    // 2(a) - Parent of x.
    final long key = rtx.getNodeKey();
    final long x = rtx.getNodeKey();
    rtx.moveToParent();
    final long y = rtx.getNodeKey();

    final long z = totalMatching.reversePartner(y);
    long w = totalMatching.reversePartner(x);

    wtx.moveTo(oldStartKey);

    // 2(b) - insert
    if (w == JsonMatching.NO_PARTNER) {
      // x has no partner.
      assert z != JsonMatching.NO_PARTNER;
      inOrderNewRev.put(x, true);
      final int k = findPos(x, wtx, rtx);
      assert k > -1;
      w = emitInsert(x, z, k, wtx, rtx);
    } else if (x != oldStartKey) {
      // 2(c) not the root (x has a partner in M').
      if (wtx.moveTo(w) && rtx.moveTo(x) && wtx.getKind() == rtx.getKind()
          && !JsonFMSENodeComparisonUtils.typedValuesEqual(w, x, wtx, rtx)) {
        emitUpdate(w, x, wtx, rtx);
      }

      wtx.moveTo(w);
      wtx.moveToParent();
      final long v = wtx.getNodeKey();
      if (!totalMatching.contains(v, y) && wtx.moveTo(w) && rtx.moveTo(x)) {
        assert z != JsonMatching.NO_PARTNER;
        inOrderNewRev.put(x, true);
        final int k = findPos(x, wtx, rtx);
        assert k > -1;
        emitMove(w, z, k, wtx, rtx);
      }
    }

    alignChildren(w, x, wtx, rtx);
    rtx.moveTo(key);
  }

  // ==================== Second FMES Step (delete) ====================

  /**
   * Second step of the edit script algorithm. This is the delete phase.
   */
  private void secondFMESStep(final JsonNodeTrx wtx, final JsonNodeReadOnlyTrx rtx) throws SirixException {
    assert wtx != null;
    assert rtx != null;
    wtx.moveTo(oldStartKey);
    // noinspection StatementWithEmptyBody
    for (@SuppressWarnings("unused")
    final long nodeKey : VisitorDescendantAxis.newBuilder(wtx)
                                              .includeSelf()
                                              .visitor(new DeleteJsonFMSEVisitor(wtx, totalMatching, oldStartKey))
                                              .build());
  }

  // ==================== Align Children ====================

  /**
   * Aligns the children of node w (old tree) according to the children of node x (new tree).
   */
  private void alignChildren(final long w, final long x, final JsonNodeTrx wtx, final JsonNodeReadOnlyTrx rtx) {
    assert w >= 0;
    assert x >= 0;
    assert wtx != null;
    assert rtx != null;

    wtx.moveTo(w);
    rtx.moveTo(x);

    // Mark all children of w and all children of x "out of order".
    markOutOfOrder(wtx, inOrderOldRev);
    markOutOfOrder(rtx, inOrderNewRev);

    // 2
    final List<Long> first = commonChildren(w, x, wtx, rtx, false);
    final List<Long> second = commonChildren(x, w, rtx, wtx, true);

    // 3 && 4
    final List<Pair<Long, Long>> s =
        Util.longestCommonSubsequence(first, second, (pX, pY) -> totalMatching.contains(pX, pY));

    // 5
    final Long2LongOpenHashMap seen = new Long2LongOpenHashMap(s.size());
    seen.defaultReturnValue(JsonMatching.NO_PARTNER);
    for (final Pair<Long, Long> p : s) {
      final long first0 = p.getFirst();
      final long second0 = p.getSecond();
      inOrderOldRev.put(first0, true);
      inOrderNewRev.put(second0, true);
      seen.put(first0, second0);
    }

    // 6
    for (final Long a : first) {
      final long aKey = a;
      wtx.moveTo(aKey);
      final long b = totalMatching.partner(aKey);
      if (seen.get(aKey) == JsonMatching.NO_PARTNER && b != JsonMatching.NO_PARTNER && rtx.moveTo(b)) {
        inOrderOldRev.put(aKey, true);
        inOrderNewRev.put(b, true);
        final int k = findPos(b, wtx, rtx);
        LOGWRAPPER.debug("Move in align children: {}", k);
        emitMove(aKey, w, k, wtx, rtx);
      }
    }
  }

  /**
   * Mark children out of order.
   */
  private static void markOutOfOrder(final JsonNodeReadOnlyTrx rtx, final Long2BooleanOpenHashMap inOrder) {
    for (final Axis axis = new ChildAxis(rtx); axis.hasNext();) {
      axis.nextLong();
      inOrder.put(rtx.getNodeKey(), false);
    }
  }

  /**
   * The sequence of children of n whose partners are children of o. This is used by alignChildren().
   */
  private List<Long> commonChildren(final long n, final long o, final JsonNodeReadOnlyTrx firstRtx,
      final JsonNodeReadOnlyTrx secondRtx, final boolean reverse) {
    assert n >= 0;
    assert o >= 0;
    assert firstRtx != null;
    assert secondRtx != null;

    final LongArrayList retVal = new LongArrayList();
    firstRtx.moveTo(n);
    if (firstRtx.hasFirstChild()) {
      firstRtx.moveToFirstChild();
      do {
        final long partner;
        if (reverse) {
          partner = totalMatching.reversePartner(firstRtx.getNodeKey());
        } else {
          partner = totalMatching.partner(firstRtx.getNodeKey());
        }
        if (partner != JsonMatching.NO_PARTNER) {
          secondRtx.moveTo(partner);
          if (secondRtx.getParentKey() == o) {
            retVal.add(firstRtx.getNodeKey());
          }
        }
      } while (firstRtx.hasRightSibling() && firstRtx.moveToRightSibling());
    }
    return retVal;
  }

  // ==================== Emit Move ====================

  /**
   * Emits the move of node "child" to the pos-th child of node "parent".
   */
  private void emitMove(final long child, final long parent, final int pos, final JsonNodeTrx wtx,
      final JsonNodeReadOnlyTrx rtx) {
    assert child >= 0;
    assert parent >= 0;
    assert wtx != null;
    assert rtx != null;
    assert pos >= 0;

    boolean moved = wtx.moveTo(parent);
    assert moved;

    if (pos == 0) {
      if (wtx.getFirstChildKey() == child) {
        LOGWRAPPER.error("Something went wrong: First child and child may never be the same!");
      } else {
        if (wtx.moveTo(child)) {
          // JSON_DOCUMENT is in the allowed kinds for moveSubtreeToFirstChild,
          // so no special case is needed (unlike XML where document root required copy).
          wtx.moveTo(parent);
          wtx.moveTo(wtx.moveSubtreeToFirstChild(child).getNodeKey());
        }
      }
    } else {
      assert wtx.hasFirstChild();
      wtx.moveToFirstChild();

      for (int i = 1; i < pos; i++) {
        assert wtx.hasRightSibling();
        wtx.moveToRightSibling();
      }

      // Move.
      assert wtx.getNodeKey() != child;

      wtx.moveTo(wtx.moveSubtreeToRightSibling(child).getNodeKey());
    }
  }

  // ==================== Emit Update ====================

  /**
   * Emit an update.
   */
  private static void emitUpdate(final long fromNode, final long toNode, final JsonNodeTrx wtx,
      final JsonNodeReadOnlyTrx rtx) {
    assert fromNode >= 0;
    assert toNode >= 0;
    assert wtx != null;
    assert rtx != null;

    wtx.moveTo(fromNode);
    rtx.moveTo(toNode);

    switch (rtx.getKind()) {
      case STRING_VALUE -> wtx.setStringValue(rtx.getValue());
      case NUMBER_VALUE -> wtx.setNumberValue(rtx.getNumberValue());
      case BOOLEAN_VALUE -> wtx.setBooleanValue(rtx.getBooleanValue());
      // Fused OBJECT_NAMED_* records carry BOTH the key name AND the primitive value on
      // the same record. Update the name first if it changed, THEN the value. Without the
      // name step a rename (e.g. old_name → new_name) would leave the old key on disk
      // because setStringValue/setNumberValue/setBooleanValue only touch the payload.
      case OBJECT_NAMED_STRING -> {
        updateFusedNameIfChanged(wtx, rtx);
        wtx.setStringValue(rtx.getValue());
      }
      case OBJECT_NAMED_NUMBER -> {
        updateFusedNameIfChanged(wtx, rtx);
        wtx.setNumberValue(rtx.getNumberValue());
      }
      case OBJECT_NAMED_BOOLEAN -> {
        updateFusedNameIfChanged(wtx, rtx);
        wtx.setBooleanValue(rtx.getBooleanValue());
      }
      case OBJECT_NAMED_NULL, OBJECT_NAMED_OBJECT, OBJECT_NAMED_ARRAY -> {
        // Null has no primitive value; structural fused records (OBJECT_NAMED_OBJECT/ARRAY)
        // carry their child sub-tree separately — only the name can change here.
        updateFusedNameIfChanged(wtx, rtx);
      }
      case NULL_VALUE -> {
        // null = null, no-op
      }
      case OBJECT, ARRAY -> {
        // No intrinsic value to update.
      }
      // $CASES-OMITTED$
      default -> {
      }
    }
  }

  /**
   * When two fused OBJECT_NAMED_* records were matched but have different key names, rename the
   * wtx-side record to match rtx. A no-op if both sides already carry the same name.
   */
  private static void updateFusedNameIfChanged(final JsonNodeTrx wtx, final JsonNodeReadOnlyTrx rtx) {
    final var oldName = wtx.getName();
    final var newName = rtx.getName();
    if (oldName == null || newName == null) {
      return;
    }
    final String oldLocal = oldName.getLocalName();
    final String newLocal = newName.getLocalName();
    if (!Objects.equals(oldLocal, newLocal)) {
      wtx.setObjectKeyName(newLocal);
    }
  }

  // ==================== Emit Insert ====================

  /**
   * Emit an insert operation.
   */
  private long emitInsert(final long child, final long parent, final int pos, final JsonNodeTrx wtx,
      final JsonNodeReadOnlyTrx rtx) {
    assert child >= 0;
    assert parent >= 0;
    assert wtx != null;
    assert rtx != null;

    // Return the old-revision key (not the new-revision key "child") since the caller
    // uses this return value as an old-revision key (e.g., in alignChildren(w, x, wtx, rtx)).
    if (alreadyInserted.containsKey(child) && alreadyInserted.get(child)) {
      final long oldKey = totalMatching.reversePartner(child);
      assert oldKey != JsonMatching.NO_PARTNER : "Already-inserted node must have a partner";
      return oldKey;
    }

    wtx.moveTo(parent);
    rtx.moveTo(child);

    long oldKey;

    if (pos == 0) {
      oldKey = insertAsFirstChild(wtx, rtx);
    } else {
      assert wtx.hasFirstChild();
      wtx.moveToFirstChild();
      for (int i = 0; i < pos - 1; i++) {
        assert wtx.hasRightSibling();
        wtx.moveToRightSibling();
      }
      oldKey = insertAsRightSibling(wtx, rtx);
    }

    // Insert only this node. Descendants are processed by the level-order edit pass, which
    // can move already matched nodes here instead of copying them and discarding their identity.
    process(oldKey, child);

    return oldKey;
  }

  /**
   * Insert a node as the first child of the current wtx position.
   */
  private long insertAsFirstChild(final JsonNodeTrx wtx, final JsonNodeReadOnlyTrx rtx) {
    return switch (rtx.getKind()) {
      case OBJECT -> wtx.insertObjectAsFirstChild().getNodeKey();
      case ARRAY -> wtx.insertArrayAsFirstChild().getNodeKey();
      case OBJECT_NAMED_OBJECT ->
        wtx.insertObjectRecordAsFirstChild(rtx.getName().getLocalName(), ObjectValue.INSTANCE).getNodeKey();
      case OBJECT_NAMED_ARRAY ->
        wtx.insertObjectRecordAsFirstChild(rtx.getName().getLocalName(), ArrayValue.INSTANCE).getNodeKey();
      case OBJECT_NAMED_BOOLEAN, OBJECT_NAMED_NUMBER, OBJECT_NAMED_STRING, OBJECT_NAMED_NULL -> {
        primitiveValue.bind(rtx);
        yield wtx.insertObjectRecordAsFirstChild(rtx.getName().getLocalName(), primitiveValue).getNodeKey();
      }
      case STRING_VALUE -> wtx.insertStringValueAsFirstChild(rtx.getValue()).getNodeKey();
      case NUMBER_VALUE -> wtx.insertNumberValueAsFirstChild(rtx.getNumberValue()).getNodeKey();
      case BOOLEAN_VALUE -> wtx.insertBooleanValueAsFirstChild(rtx.getBooleanValue()).getNodeKey();
      case NULL_VALUE -> wtx.insertNullValueAsFirstChild().getNodeKey();
      default -> throw new IllegalStateException("Unexpected node kind: " + rtx.getKind());
    };
  }

  /**
   * Insert a node as the right sibling of the current wtx position.
   */
  private long insertAsRightSibling(final JsonNodeTrx wtx, final JsonNodeReadOnlyTrx rtx) {
    return switch (rtx.getKind()) {
      case OBJECT -> wtx.insertObjectAsRightSibling().getNodeKey();
      case ARRAY -> wtx.insertArrayAsRightSibling().getNodeKey();
      case OBJECT_NAMED_OBJECT ->
        wtx.insertObjectRecordAsRightSibling(rtx.getName().getLocalName(), ObjectValue.INSTANCE).getNodeKey();
      case OBJECT_NAMED_ARRAY ->
        wtx.insertObjectRecordAsRightSibling(rtx.getName().getLocalName(), ArrayValue.INSTANCE).getNodeKey();
      case OBJECT_NAMED_BOOLEAN, OBJECT_NAMED_NUMBER, OBJECT_NAMED_STRING, OBJECT_NAMED_NULL -> {
        primitiveValue.bind(rtx);
        yield wtx.insertObjectRecordAsRightSibling(rtx.getName().getLocalName(), primitiveValue).getNodeKey();
      }
      case STRING_VALUE -> wtx.insertStringValueAsRightSibling(rtx.getValue()).getNodeKey();
      case NUMBER_VALUE -> wtx.insertNumberValueAsRightSibling(rtx.getNumberValue()).getNodeKey();
      case BOOLEAN_VALUE -> wtx.insertBooleanValueAsRightSibling(rtx.getBooleanValue()).getNodeKey();
      case NULL_VALUE -> wtx.insertNullValueAsRightSibling().getNodeKey();
      default -> throw new IllegalStateException("Unexpected node kind: " + rtx.getKind());
    };
  }

  private static final class PrimitiveValue implements ObjectRecordValue<Object> {
    private NodeKind kind;
    private Object value;

    private void bind(final JsonNodeReadOnlyTrx reader) {
      kind = switch (reader.getKind()) {
        case OBJECT_NAMED_BOOLEAN -> NodeKind.BOOLEAN_VALUE;
        case OBJECT_NAMED_NUMBER -> NodeKind.NUMBER_VALUE;
        case OBJECT_NAMED_STRING -> NodeKind.STRING_VALUE;
        case OBJECT_NAMED_NULL -> NodeKind.NULL_VALUE;
        default -> throw new IllegalArgumentException("Expected a primitive object record");
      };
      value = switch (kind) {
        case BOOLEAN_VALUE -> Boolean.valueOf(reader.getBooleanValue());
        case NUMBER_VALUE -> reader.getNumberValue();
        case STRING_VALUE -> reader.getValue();
        default -> null;
      };
    }

    @Override
    public NodeKind getKind() {
      return kind;
    }

    @Override
    public Object getValue() {
      return value;
    }
  }

  // ==================== Find Position ====================

  /**
   * The position of node x in the destination tree (tree2).
   *
   * @param x a node in the second (new) document
   * @param wtx write transaction on old revision
   * @param rtx read-only transaction on new revision
   * @return its position, with respect to already inserted/deleted nodes
   */
  private int findPos(final long x, final JsonNodeTrx wtx, final JsonNodeReadOnlyTrx rtx) {
    assert x >= 0;
    assert wtx != null;
    assert rtx != null;

    rtx.moveTo(x);
    final long nodeKey = rtx.getNodeKey();

    // 1 - Let y = p(x) in T2.
    rtx.moveToParent();

    // 2 - If x is the leftmost child of y that is marked "in order", return 0.
    if (rtx.hasFirstChild()) {
      rtx.moveToFirstChild();
      final long v = rtx.getNodeKey();
      if (inOrderNewRev.get(v) && v == x) {
        return 0;
      }
    }

    // 3 - Find v in T2 where v is the rightmost sibling of x that is to the left
    // of x and is marked "in order".
    rtx.moveTo(nodeKey);
    if (!rtx.hasLeftSibling()) {
      // x is the first child — no left sibling is "in order" to the left of x.
      return 0;
    }
    rtx.moveToLeftSibling();
    long v = rtx.getNodeKey();
    while (!inOrderNewRev.get(v) && rtx.hasLeftSibling()) {
      rtx.moveToLeftSibling();
      v = rtx.getNodeKey();
    }

    // Check if we found an "in order" node.
    if (!inOrderNewRev.get(v)) {
      // No left sibling is "in order" — insert at position 0.
      return 0;
    }

    // 4 - Let u be the partner of v in T1
    long u = totalMatching.reversePartner(v);
    int i = -1;
    if (u != JsonMatching.NO_PARTNER) {
      final boolean moved = wtx.moveTo(u);
      assert moved;

      // Suppose u is the i-th child of its parent (counting from left to right)
      // that is marked "in order". Return i+1.
      final long toNodeKey = u;
      wtx.moveToParent();
      wtx.moveToFirstChild();
      do {
        u = wtx.getNodeKey();
        i++;
      } while (u != toNodeKey && wtx.hasRightSibling() && wtx.moveToRightSibling());
    }

    return i + 1;
  }

  // ==================== Internal Bookkeeping ====================

  /**
   * Process nodes and update data structures.
   */
  private void process(final long oldKey, final long newKey) {
    alreadyInserted.put(newKey, true);
    final long partner = totalMatching.partner(oldKey);
    if (partner != JsonMatching.NO_PARTNER) {
      totalMatching.remove(oldKey);
    }
    final long reversePartner = totalMatching.reversePartner(newKey);
    if (reversePartner != JsonMatching.NO_PARTNER) {
      totalMatching.remove(reversePartner);
    }
    totalMatching.add(oldKey, newKey);
    inOrderOldRev.put(oldKey, true);
    inOrderNewRev.put(newKey, true);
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
