package io.sirix.query.json;

import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.path.JsonPathText;
import io.sirix.node.NodeKind;
import org.jspecify.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.concurrent.atomic.AtomicReferenceArray;

import static java.util.Objects.requireNonNull;

/**
 * The paths of stored JSON items, from the root of their document on, with the position of every
 * array element (QRY-931).
 *
 * <p>
 * An array holds no positions, so a position is counted along the siblings. One instance serves one
 * query and remembers the element counted last for each array layer: asked for the elements in
 * either direction, each count takes one step from its neighbour. The items of a write transaction
 * can move between two calls and are always counted from the start.
 * </p>
 */
public final class JsonItemPaths {

  /**
   * Array layers with a remembered position of their own; deeper ones share, which costs only time.
   */
  private static final int LAYERS = 8;

  private static final String ARRAY_LAYER = "[]";

  private final AtomicReferenceArray<@Nullable Counted> lastCounted = new AtomicReferenceArray<>(LAYERS);

  /** An element whose position is known; a stored revision never changes, so neither does it. */
  private record Counted(JsonResourceSession session, int revision, long nodeKey, int position) {
  }

  /**
   * The path of a node. The cursor is on that node again afterwards.
   *
   * @param rtx the transaction, its cursor on the node
   * @return the path, or {@code null} for a node without a step of its own: a document, or the root
   *         of one that is no array
   */
  public @Nullable String pathOf(final JsonNodeReadOnlyTrx rtx) {
    requireNonNull(rtx);
    final long nodeKey = rtx.getNodeKey();
    final ArrayDeque<String> names = new ArrayDeque<>();
    try {
      NodeKind kind = rtx.getKind();
      if (isArray(kind)) {
        names.addFirst(ARRAY_LAYER);
      }
      int arrayLayer = 0;
      while (kind != NodeKind.JSON_DOCUMENT) {
        if (kind.playsObjectKeyRole()) {
          names.addFirst(rtx.getName().getLocalName());
        } else if (isArray(rtx.getParentKind())) {
          final long element = rtx.getNodeKey();
          names.addFirst("[" + positionOf(rtx, arrayLayer++ % LAYERS) + "]");
          rtx.moveTo(element);
        }
        rtx.moveToParent();
        kind = rtx.getKind();
      }
    } finally {
      rtx.moveTo(nodeKey);
    }
    return names.isEmpty()
        ? null
        : JsonPathText.printNames(names.toArray(new String[0]));
  }

  private static boolean isArray(final NodeKind kind) {
    return kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY;
  }

  /** The number of siblings in front of the node under the cursor, which is left anywhere. */
  private int positionOf(final JsonNodeReadOnlyTrx rtx, final int layer) {
    if (rtx instanceof JsonNodeTrx) {
      return countFromStart(rtx);
    }
    final long nodeKey = rtx.getNodeKey();
    final JsonResourceSession session = rtx.getResourceSession();
    final int revision = rtx.getRevisionNumber();
    final Counted known = lastCounted.get(layer);
    final int position = known != null && known.session == session && known.revision == revision
        ? countFromNeighbour(rtx, nodeKey, known)
        : countFromStart(rtx);
    lastCounted.set(layer, new Counted(session, revision, nodeKey, position));
    return position;
  }

  private static int countFromStart(final JsonNodeReadOnlyTrx rtx) {
    int position = 0;
    while (rtx.moveToLeftSibling()) {
      position++;
    }
    return position;
  }

  /**
   * Step to both sides by turns until the known element or the start of the array is met, so that a
   * known element beside this one is found at once on either side.
   */
  private static int countFromNeighbour(final JsonNodeReadOnlyTrx rtx, final long nodeKey, final Counted known) {
    if (nodeKey == known.nodeKey) {
      return known.position;
    }
    long left = nodeKey;
    long right = nodeKey;
    boolean rightOpen = true;
    int steps = 0;
    while (true) {
      rtx.moveTo(left);
      if (!rtx.moveToLeftSibling()) {
        return steps;
      }
      steps++;
      left = rtx.getNodeKey();
      if (left == known.nodeKey) {
        return known.position + steps;
      }
      if (rightOpen) {
        rtx.moveTo(right);
        rightOpen = rtx.moveToRightSibling();
        right = rtx.getNodeKey();
        if (right == known.nodeKey) {
          return known.position - steps;
        }
      }
    }
  }
}
