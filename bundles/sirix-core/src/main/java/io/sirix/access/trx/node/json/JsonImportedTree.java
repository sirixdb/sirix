package io.sirix.access.trx.node.json;

import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.service.json.replay.JsonReplayGraphValidator;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;

/**
 * Checks that the nodes of a loaded document form one tree (FMT-603), in document order and with
 * one frame per open ancestor instead of one per node.
 *
 * <p>
 * Every step follows a link whose other end names the node it came from. A node names one
 * predecessor only, so no node is reached twice; when the number of reached nodes is the number of
 * loaded ones, none is left outside the tree.
 */
final class JsonImportedTree {

  /** What an open ancestor promises about its children, and what was found so far. */
  private static final class Frame {
    private long key;
    private NodeKind kind = NodeKind.JSON_DOCUMENT;
    private long lastChild;
    private long statedChildren;
    private long statedDescendants;
    private long children;
    private long descendants;
    private @Nullable SirixDeweyID deweyID;
  }

  private final JsonNodeReadOnlyTrx cursor;
  private final long nodes;
  private final Runnable onNode;
  private final boolean childCounts;
  private final boolean descendantCounts;
  private final boolean deweyIDs;
  private final ArrayList<Frame> frames = new ArrayList<>();
  private int depth;

  private JsonImportedTree(final JsonNodeReadOnlyTrx cursor, final long nodes, final Runnable onNode) {
    this.cursor = cursor;
    this.nodes = nodes;
    this.onNode = onNode;
    final var config = cursor.getResourceSession().getResourceConfig();
    childCounts = config.storeChildCount();
    descendantCounts = config.hasDescendantCounts();
    deweyIDs = config.areDeweyIDsStored;
  }

  /**
   * @param cursor a cursor over the loaded document; its position changes
   * @param nodes the number of nodes the document has
   * @param onNode called with the cursor on each node, which it has to leave there
   * @throws IllegalStateException if the nodes form no tree
   */
  static void check(final JsonNodeReadOnlyTrx cursor, final long nodes, final Runnable onNode) {
    new JsonImportedTree(cursor, nodes, onNode).check();
  }

  private void check() {
    if (!cursor.moveTo(0) || cursor.getKind() != NodeKind.JSON_DOCUMENT || cursor.getParentKey() != -1
        || cursor.getLeftSiblingKey() != -1 || cursor.getRightSiblingKey() != -1
        || cursor.getFirstChildKey() != cursor.getLastChildKey()) {
      throw new IllegalStateException("The document has no valid root");
    }
    open();
    long reached = 1;
    long next = cursor.getFirstChildKey();
    long left = -1;
    while (depth > 0) {
      final Frame parent = frames.get(depth - 1);
      if (next == -1) {
        close(parent, left);
        if (depth == 0) {
          break;
        }
        // The closed node was the last one visited in its own parent: continue behind it.
        left = parent.key;
        cursor.moveTo(left);
        next = cursor.getRightSiblingKey();
        continue;
      }
      enter(next, left, parent);
      reached++;
      if (reached > nodes) {
        break;
      }
      onNode.run();
      final long firstChild = cursor.getFirstChildKey();
      parent.children++;
      if (firstChild == -1) {
        requireNoChildren(next);
        parent.descendants++;
        left = next;
        next = cursor.getRightSiblingKey();
      } else {
        open();
        left = -1;
        next = firstChild;
      }
    }
    if (reached != nodes) {
      throw new IllegalStateException("The tree has " + reached + " nodes, but the revision has " + nodes);
    }
  }

  private void enter(final long key, final long left, final Frame parent) {
    if (!cursor.moveTo(key)) {
      throw new IllegalStateException("Node " + key + ", which node " + parent.key + " needs, does not exist");
    }
    if (cursor.getParentKey() != parent.key || cursor.getLeftSiblingKey() != left
        || !JsonReplayGraphValidator.compatible(parent.kind, cursor.getKind())) {
      throw new IllegalStateException("Node " + key + " is no child of node " + parent.key + " behind node " + left);
    }
    if (deweyIDs) {
      checkDeweyID(key, left, parent);
    }
  }

  private void checkDeweyID(final long key, final long left, final Frame parent) {
    final SirixDeweyID id = cursor.getDeweyID();
    if (id == null || parent.deweyID == null || !id.isDescendantOf(parent.deweyID)) {
      throw new IllegalStateException("The DeweyID of node " + key + " is not below the one of node " + parent.key);
    }
    if (left != -1) {
      cursor.moveTo(left);
      final SirixDeweyID leftID = cursor.getDeweyID();
      cursor.moveTo(key);
      if (leftID == null || leftID.compareTo(id) >= 0) {
        throw new IllegalStateException("The DeweyID of node " + key + " is not behind the one of node " + left);
      }
    }
  }

  private void requireNoChildren(final long key) {
    if (cursor.getLastChildKey() != -1 || (childCounts && cursor.getChildCount() != 0)
        || (descendantCounts && cursor.getDescendantCount() != 0)) {
      throw new IllegalStateException("Node " + key + " counts children, but has none");
    }
  }

  private void open() {
    if (depth == frames.size()) {
      frames.add(new Frame());
    }
    final Frame frame = frames.get(depth++);
    frame.key = cursor.getNodeKey();
    frame.kind = cursor.getKind();
    frame.lastChild = cursor.getLastChildKey();
    frame.statedChildren = childCounts
        ? cursor.getChildCount()
        : 0;
    frame.statedDescendants = descendantCounts
        ? cursor.getDescendantCount()
        : 0;
    frame.children = 0;
    frame.descendants = 0;
    frame.deweyID = deweyIDs
        ? cursor.getDeweyID()
        : null;
  }

  private void close(final Frame frame, final long lastVisited) {
    if (frame.lastChild != lastVisited || (childCounts && frame.statedChildren != frame.children)
        || (descendantCounts && frame.statedDescendants != frame.descendants)) {
      throw new IllegalStateException("The last child or the counts of node " + frame.key + " are wrong");
    }
    depth--;
    if (depth > 0) {
      frames.get(depth - 1).descendants += frame.descendants + 1;
    }
  }
}
