/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.axis;

import io.sirix.api.NodeCursor;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.longs.LongArrayList;

/**
 * The nodes of the {@link PrecedingAxis} in document order (QRY-954). The axis goes forward from
 * the root to the context node and reads each node once; it holds the ancestors of the context node
 * and the siblings that it has still to visit, and not the nodes of the axis.
 */
public final class PrecedingInDocumentOrderAxis extends AbstractAxis {

  private static final long NULL_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();

  /**
   * The context node, or its element if it is an attribute or a namespace, below its ancestors; the
   * next one is last.
   */
  private LongArrayList path;

  /** The right siblings of the nodes that the walk has gone down from. */
  private LongArrayList rightSiblings;

  private boolean isFirst;

  /**
   * Constructor.
   *
   * @param cursor cursor to iterate with; it stands on the context node
   */
  public PrecedingInDocumentOrderAxis(final NodeCursor cursor) {
    super(cursor);
  }

  @Override
  public void reset(final long nodeKey) {
    super.reset(nodeKey);
    isFirst = true;
    if (path == null) { // called by the constructor of the superclass
      path = new LongArrayList();
      rightSiblings = new LongArrayList();
    } else {
      path.clear();
      rightSiblings.clear();
    }
  }

  @Override
  protected long nextKey() {
    final NodeCursor cursor = getCursor();
    long key;
    if (isFirst) {
      isFirst = false;
      // What precedes an attribute or a namespace is what precedes its element, an ancestor (QRY-810).
      FollowingAxis.moveToOwner(cursor);
      do {
        path.add(cursor.getNodeKey());
      } while (cursor.moveToParent());
      key = path.getLong(path.size() - 1);
    } else {
      key = behind(cursor);
    }
    // The ancestors are not on the axis. Each of them has the next one, or the context node, below it.
    while (key == path.getLong(path.size() - 1)) {
      path.popLong();
      if (path.isEmpty()) {
        return done();
      }
      cursor.moveTo(key);
      key = cursor.getFirstChildKey();
    }
    return key;
  }

  /** The node behind the one of the cursor; there is one, as the context node is not reached. */
  private long behind(final NodeCursor cursor) {
    final long firstChild = cursor.getFirstChildKey();
    final long rightSibling = cursor.getRightSiblingKey();
    if (firstChild == NULL_KEY) {
      return rightSibling == NULL_KEY
          ? rightSiblings.popLong()
          : rightSibling;
    }
    if (rightSibling != NULL_KEY) {
      rightSiblings.add(rightSibling);
    }
    return firstChild;
  }
}
