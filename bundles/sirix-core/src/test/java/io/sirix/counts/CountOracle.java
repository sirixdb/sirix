/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.util.EnumSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The independent oracle of TXN-901: it counts the records of every subtree by walking first-child
 * and right-sibling links, never by reading a stored count, and expects 0 for every leaf.
 *
 * <p>
 * Every record reached through first-child and right-sibling links is counted. That is exactly
 * TXN-901's definition: every JSON document record counts once (a fused object member is one
 * record, so its synthetic primitive child is skipped), and the XML {@code ELEMENT}, {@code TEXT},
 * {@code COMMENT} and {@code PROCESSING_INSTRUCTION} records are the children of an element, while
 * its {@code ATTRIBUTE} and {@code NAMESPACE} records are not reached by child links at any depth.
 */
public final class CountOracle {

  /** FMT-501's container records. */
  public static final Set<NodeKind> CONTAINERS =
      EnumSet.of(NodeKind.OBJECT, NodeKind.ARRAY, NodeKind.OBJECT_NAMED_OBJECT, NodeKind.OBJECT_NAMED_ARRAY,
          NodeKind.JSON_DOCUMENT, NodeKind.ELEMENT, NodeKind.XML_DOCUMENT);

  private CountOracle() {
    throw new AssertionError("no instances");
  }

  /** Whether {@code kind} is a container record under FMT-501. */
  public static boolean isContainer(final NodeKind kind) {
    return CONTAINERS.contains(kind);
  }

  /**
   * The oracle's counts: node key to the number of counted records below it, for every counted record
   * reachable from the document root (leaves map to 0). The cursor ends on the document root.
   */
  public static <T extends NodeReadOnlyTrx & NodeCursor> Long2LongOpenHashMap expectedCounts(final T rtx) {
    final Long2LongOpenHashMap counts = new Long2LongOpenHashMap();
    rtx.moveToDocumentRoot();
    final long root = rtx.getNodeKey();
    counts.put(root, subtree(rtx, root, counts) - 1);
    rtx.moveTo(root);
    return counts;
  }

  /** Counted records of the subtree rooted at {@code key}, the root included. */
  private static <T extends NodeReadOnlyTrx & NodeCursor> long subtree(final T rtx, final long key,
      final Long2LongOpenHashMap counts) {
    // Iterative postorder over first-child/right-sibling links, so deep fixtures cannot overflow.
    final LongArrayList stack = new LongArrayList();
    final LongArrayList children = new LongArrayList();
    stack.add(key);
    final Long2LongOpenHashMap size = new Long2LongOpenHashMap();
    final Long2LongOpenHashMap expanded = new Long2LongOpenHashMap();
    while (!stack.isEmpty()) {
      final long current = stack.getLong(stack.size() - 1);
      assertTrue(rtx.moveTo(current), "oracle lost node " + current);
      if (!expanded.containsKey(current)) {
        expanded.put(current, 1);
        children.clear();
        if (rtx.moveToFirstChild()) {
          do {
            if (!isSynthetic(rtx)) {
              children.add(rtx.getNodeKey());
            }
          } while (rtx.moveToRightSibling());
        }
        for (int i = children.size() - 1; i >= 0; i--) {
          stack.add(children.getLong(i));
        }
        size.put(current, 1);
        continue;
      }
      stack.removeLong(stack.size() - 1);
      final long own = size.get(current);
      counts.put(current, own - 1);
      if (current != key) {
        assertTrue(rtx.moveTo(current));
        rtx.moveToParent();
        size.addTo(rtx.getNodeKey(), own);
      }
    }
    return size.get(key);
  }

  private static <T extends NodeReadOnlyTrx & NodeCursor> boolean isSynthetic(final T rtx) {
    return rtx instanceof JsonNodeReadOnlyTrx json && json.isFusedSyntheticChild();
  }

  /**
   * Asserts that every counted record's stored count, as {@code getDescendantCount()} reports it,
   * equals the oracle: the subtree count for containers and 0 for leaves.
   */
  public static <T extends NodeReadOnlyTrx & NodeCursor> void assertExact(final T rtx, final String context) {
    final Long2LongOpenHashMap expected = expectedCounts(rtx);
    for (final long key : expected.keySet()) {
      assertTrue(rtx.moveTo(key), context + ": node " + key + " vanished");
      final NodeKind kind = (NodeKind) rtx.getKind();
      final long oracle = isContainer(kind)
          ? expected.get(key)
          : 0L;
      assertEquals(oracle, rtx.getDescendantCount(),
          context + ": TXN-901 count of " + kind + " node " + key + " (oracle walks first-child/right-sibling)");
    }
    rtx.moveToDocumentRoot();
  }

  /** The oracle's count of the document root: the number of counted records in the revision. */
  public static <T extends NodeReadOnlyTrx & NodeCursor> long recordsInRevision(final T rtx) {
    rtx.moveToDocumentRoot();
    final long root = rtx.getNodeKey();
    final long count = expectedCounts(rtx).get(root);
    rtx.moveTo(root);
    return count;
  }

  /**
   * TXN-901 for the path summary: every path node stores the number of path nodes below it, counted
   * by walking the path summary's own first-child/right-sibling links.
   */
  public static Long2LongOpenHashMap expectedPathCounts(final PathSummaryReader reader) {
    final long saved = reader.getNodeKey();
    reader.moveToDocumentRoot();
    final long root = reader.getNodeKey();
    final LongArrayList order = new LongArrayList();
    final LongArrayList stack = new LongArrayList();
    stack.add(root);
    while (!stack.isEmpty()) {
      final long key = stack.removeLong(stack.size() - 1);
      order.add(key);
      assertTrue(reader.moveTo(key));
      if (reader.moveToFirstChild()) {
        do {
          stack.add(reader.getNodeKey());
        } while (reader.moveToRightSibling());
      }
    }
    final Long2LongOpenHashMap below = new Long2LongOpenHashMap();
    for (int i = order.size() - 1; i >= 0; i--) {
      final long key = order.getLong(i);
      assertTrue(reader.moveTo(key));
      final long own = below.get(key);
      below.putIfAbsent(key, own);
      if (key != root && reader.moveToParent()) {
        below.addTo(reader.getNodeKey(), own + 1);
      }
    }
    below.remove(root);
    reader.moveTo(saved);
    return below;
  }

  public static void assertPathSummaryExact(final PathSummaryReader reader, final String context) {
    final long saved = reader.getNodeKey();
    final Long2LongOpenHashMap expected = expectedPathCounts(reader);
    for (final long key : expected.keySet()) {
      assertTrue(reader.moveTo(key));
      assertEquals(expected.get(key), reader.getPathNode().getDescendantCount(),
          context + ": TXN-901 path-summary count of path node " + key);
    }
    reader.moveTo(saved);
  }
}
