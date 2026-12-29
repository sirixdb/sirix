package io.sirix.diff.algorithm.fmse;

import io.brackit.query.atomic.QNm;
import io.sirix.api.Movement;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.util.Objects;

import static java.util.Objects.requireNonNull;

/**
 * The edit script for XML.
 *
 * <p>
 * The writer joins two texts as soon as they become neighbours: the left one takes the value of
 * both and the right one is gone. Between two steps of a script such neighbours are common although
 * neither document has any, so a separator is put between them until the script is done.
 */
final class XmlEditScript extends EditScript {

  /** Content of the comments that separate two texts for the time of the script. */
  private static final String SEPARATOR = "separator";

  private final XmlNodeTrx wtx;

  private final XmlNodeReadOnlyTrx rtx;

  private final LongArrayList separators = new LongArrayList();

  XmlEditScript(final TreeSnapshot oldTree, final TreeSnapshot newTree, final int[] oldOfNew, final XmlNodeTrx wtx,
      final XmlNodeReadOnlyTrx rtx) {
    super(oldTree, newTree, oldOfNew);
    this.wtx = requireNonNull(wtx);
    this.rtx = requireNonNull(rtx);
  }

  @Override
  protected void update(final long key, final long partner) {
    wtx.moveTo(key);
    rtx.moveTo(partner);
    switch (rtx.getKind()) {
      case ELEMENT -> {
        wtx.setName(rtx.getName());
        updateNamespaces(key, partner);
        updateAttributes(key, partner);
      }
      case TEXT, COMMENT -> updateValue();
      case PROCESSING_INSTRUCTION -> {
        wtx.setName(rtx.getName());
        updateValue();
      }
      // $CASES-OMITTED$
      default -> {
        // The document node has no content of its own.
      }
    }
  }

  private void updateValue() {
    final String value = rtx.getValue();
    if (!wtx.getValue().equals(value)) {
      wtx.setValue(value);
    }
  }

  private void updateNamespaces(final long key, final long partner) {
    for (int i = wtx.getNamespaceCount() - 1; i >= 0; i--) {
      wtx.moveToNamespace(i);
      if (!hasNamespace(rtx, partner, wtx.getName())) {
        wtx.remove();
      }
      wtx.moveTo(key);
    }
    for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
      rtx.moveToNamespace(i);
      final QNm name = rtx.getName();
      if (!hasNamespace(wtx, key, name)) {
        wtx.insertNamespace(name, Movement.TOPARENT);
      }
      rtx.moveTo(partner);
    }
  }

  private static boolean hasNamespace(final XmlNodeReadOnlyTrx trx, final long element, final QNm name) {
    boolean found = false;
    for (int i = 0, count = trx.getNamespaceCount(); i < count && !found; i++) {
      trx.moveToNamespace(i);
      final QNm other = trx.getName();
      found = Objects.equals(other.getPrefix(), name.getPrefix())
          && Objects.equals(other.getNamespaceURI(), name.getNamespaceURI());
      trx.moveTo(element);
    }
    return found;
  }

  private void updateAttributes(final long key, final long partner) {
    for (int i = wtx.getAttributeCount() - 1; i >= 0; i--) {
      wtx.moveToAttribute(i);
      if (!rtx.moveToAttributeByName(wtx.getName())) {
        wtx.remove();
      }
      rtx.moveTo(partner);
      wtx.moveTo(key);
    }
    for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
      rtx.moveToAttribute(i);
      if (wtx.moveToAttributeByName(rtx.getName())) {
        wtx.setName(rtx.getName());
        updateValue();
      } else {
        wtx.insertAttribute(rtx.getName(), rtx.getValue());
      }
      wtx.moveTo(key);
      rtx.moveTo(partner);
    }
  }

  @Override
  protected long insertNode(final long node, final long parent, final long left) {
    rtx.moveTo(node);
    final QNm name = rtx.getName();
    if (left == NO_KEY) {
      wtx.moveTo(parent);
      wtx.insertElementAsFirstChild(name);
    } else {
      wtx.moveTo(left);
      wtx.insertElementAsRightSibling(name);
    }
    final long key = wtx.getNodeKey();
    for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
      rtx.moveToNamespace(i);
      wtx.insertNamespace(rtx.getName(), Movement.TOPARENT);
      rtx.moveTo(node);
    }
    for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
      rtx.moveToAttribute(i);
      wtx.insertAttribute(rtx.getName(), rtx.getValue(), Movement.TOPARENT);
      rtx.moveTo(node);
    }
    return key;
  }

  @Override
  protected long insertSubtree(final long node, final long parent, final long left) {
    rtx.moveTo(node);
    if (rtx.getKind() == NodeKind.TEXT) {
      separateFromTextBehind(parent, left);
    }
    if (left == NO_KEY) {
      wtx.moveTo(parent);
      return wtx.copySubtreeAsFirstChild(rtx).getNodeKey();
    }
    wtx.moveTo(parent);
    if (wtx.getKind() == NodeKind.XML_DOCUMENT && rtx.getKind() == NodeKind.ELEMENT) {
      // A copy refuses to put an element beside the root element, and here the old root still stands.
      return insertRootElement(node, parent, left);
    }
    wtx.moveTo(left);
    return wtx.copySubtreeAsRightSibling(rtx).getNodeKey();
  }

  private long insertRootElement(final long node, final long parent, final long left) {
    final long key = insertNode(node, parent, left);
    long last = NO_KEY;
    for (boolean more = rtx.moveToFirstChild(); more; more = rtx.hasRightSibling() && rtx.moveToRightSibling()) {
      if (last == NO_KEY) {
        wtx.moveTo(key);
        wtx.copySubtreeAsFirstChild(rtx);
      } else {
        wtx.moveTo(last);
        wtx.copySubtreeAsRightSibling(rtx);
      }
      last = wtx.getNodeKey();
    }
    return key;
  }

  @Override
  protected void move(final long key, final long parent, final long left) {
    wtx.moveTo(key);
    if (wtx.getParentKey() == parent && wtx.getLeftSiblingKey() == left) {
      return;
    }
    if (wtx.getKind() == NodeKind.TEXT) {
      separateFromTextBehind(parent, left);
    } else {
      separateNeighbours();
    }

    if (left != NO_KEY) {
      wtx.moveTo(left);
      wtx.moveSubtreeToRightSibling(key);
      return;
    }
    wtx.moveTo(parent);
    if (wtx.getKind() == NodeKind.XML_DOCUMENT) {
      // Nothing can be moved to the first place below the document node, only behind something.
      separators.add(wtx.insertCommentAsFirstChild(SEPARATOR).getNodeKey());
      wtx.moveSubtreeToRightSibling(key);
    } else {
      wtx.moveSubtreeToFirstChild(key);
    }
  }

  /** Keeps the two neighbours of the current node apart, which is about to leave. */
  private void separateNeighbours() {
    if (!wtx.hasLeftSibling() || !wtx.hasRightSibling()) {
      return;
    }
    final long key = wtx.getNodeKey();
    wtx.moveToRightSibling();
    if (wtx.getKind() == NodeKind.TEXT) {
      wtx.moveTo(key);
      wtx.moveToLeftSibling();
      if (wtx.getKind() == NodeKind.TEXT) {
        separators.add(wtx.insertCommentAsRightSibling(SEPARATOR).getNodeKey());
      }
    }
  }

  /**
   * Keeps the text that is about to arrive behind {@code left} apart from a text that stands there.
   */
  private void separateFromTextBehind(final long parent, final long left) {
    final boolean occupied;
    if (left == NO_KEY) {
      wtx.moveTo(parent);
      occupied = wtx.hasFirstChild();
      wtx.moveToFirstChild();
    } else {
      wtx.moveTo(left);
      occupied = wtx.hasRightSibling();
      wtx.moveToRightSibling();
    }
    if (occupied && wtx.getKind() == NodeKind.TEXT) {
      separators.add(wtx.insertCommentAsLeftSibling(SEPARATOR).getNodeKey());
    }
  }

  @Override
  protected void remove(final LongArrayList keys) {
    // Texts first: a text that is left between two others never becomes the neighbour of one.
    for (int i = 0; i < keys.size(); i++) {
      wtx.moveTo(keys.getLong(i));
      if (wtx.getKind() == NodeKind.TEXT) {
        wtx.remove();
        keys.set(i, NO_KEY);
      }
    }
    for (int i = 0; i < keys.size(); i++) {
      if (keys.getLong(i) != NO_KEY) {
        wtx.moveTo(keys.getLong(i));
        wtx.remove();
      }
    }
    for (int i = 0; i < separators.size(); i++) {
      // One that stood in a removed subtree is gone.
      if (wtx.moveTo(separators.getLong(i))) {
        wtx.remove();
      }
    }
  }
}
