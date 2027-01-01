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

package io.sirix.axis;

import io.sirix.api.NodeCursor;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.LongArrayList;

/**
 * <p>
 * Iterate over all nodes that follow a given node in document order and are none of its
 * descendants. An attribute and a namespace have no descendants and stand before the children of
 * their element, so the axis begins with these children. Attributes and namespaces themselves are
 * not on the axis.
 * </p>
 */
public final class FollowingAxis extends AbstractAxis {

  /** Determines if it's the first node. */
  private boolean isFirst;

  /** Stack to save right sibling keys (primitive long, no autoboxing). */
  private LongArrayList rightSiblingStack;

  /**
   * Constructor initializing internal state.
   *
   * @param cursor cursor to iterate with
   */
  public FollowingAxis(final NodeCursor cursor) {
    super(cursor);
    isFirst = true;
    rightSiblingStack = new LongArrayList();
  }

  @Override
  public void reset(final long nodeKey) {
    super.reset(nodeKey);
    isFirst = true;
    if (rightSiblingStack == null) {
      rightSiblingStack = new LongArrayList();
    } else {
      rightSiblingStack.clear();
    }
  }

  @Override
  protected long nextKey() {
    final NodeCursor cursor = getCursor();
    final long currKey = cursor.getNodeKey();

    // An attribute or a namespace stands between its element and the element's children: these come
    // first, then what follows the element (QRY-810).
    final boolean descend = !isFirst || moveToOwner(cursor) && cursor.hasFirstChild();
    isFirst = false;

    if (!descend) {
      /*
       * The first following is either a right sibling, or the right sibling of the first ancestor that
       * has a right sibling. Note: ancestors and descendants are no following node!
       */
      if (cursor.hasRightSibling()) {
        cursor.moveToRightSibling();
        final long key = cursor.getNodeKey();

        if (cursor.hasRightSibling()) {
          // Push right sibling on a stack to reduce path traversal.
          rightSiblingStack.add(cursor.getRightSiblingKey());
        }

        cursor.moveTo(currKey);
        return key;
      }

      // Try to find the right sibling of one of the ancestors.
      while (cursor.hasParent()) {
        cursor.moveToParent();
        if (cursor.hasRightSibling()) {
          cursor.moveToRightSibling();
          final long key = cursor.getNodeKey();

          if (cursor.hasRightSibling()) {
            rightSiblingStack.add(cursor.getRightSiblingKey());
          }
          cursor.moveTo(currKey);
          return key;
        }
      }

      // CurrentNode is last key in the document order.
      return done();
    }

    // Step down the tree in document order.
    if (cursor.hasFirstChild()) {
      cursor.moveToFirstChild();
      final long key = cursor.getNodeKey();

      if (cursor.hasRightSibling()) {
        // Push right sibling on a stack to reduce path traversal.
        rightSiblingStack.add(cursor.getRightSiblingKey());
      }

      cursor.moveTo(currKey);
      return key;
    }

    if (rightSiblingStack.isEmpty()) {
      // Try to find the right sibling of one of the ancestors.
      while (cursor.hasParent()) {
        cursor.moveToParent();
        if (cursor.hasRightSibling()) {
          cursor.moveToRightSibling();
          final long key = cursor.getNodeKey();

          if (cursor.hasRightSibling()) {
            // Push right sibling on a stack to reduce path
            // traversal.
            rightSiblingStack.add(cursor.getRightSiblingKey());
          }

          cursor.moveTo(currKey);
          return key;
        }
      }
    } else {
      // Get root key of sibling subtree.
      cursor.moveTo(rightSiblingStack.popLong());
      final long key = cursor.getNodeKey();

      if (cursor.hasRightSibling()) {
        // Push right sibling on a stack to reduce path traversal.
        rightSiblingStack.add(cursor.getRightSiblingKey());
      }

      cursor.moveTo(currKey);
      return key;
    }

    return done();
  }

  /** Moves from an attribute or a namespace to its element; the cursor stays on any other node. */
  static boolean moveToOwner(final NodeCursor cursor) {
    final NodeKind kind = cursor.getKind();
    return (kind == NodeKind.ATTRIBUTE || kind == NodeKind.NAMESPACE) && cursor.moveToParent();
  }
}
