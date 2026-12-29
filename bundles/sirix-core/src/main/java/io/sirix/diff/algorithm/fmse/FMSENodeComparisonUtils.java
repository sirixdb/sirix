package io.sirix.diff.algorithm.fmse;

import io.sirix.access.Utils;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.brackit.query.atomic.QNm;

import org.jspecify.annotations.Nullable;

import java.util.Objects;

class FMSENodeComparisonUtils {

  /**
   * Max length for Levenshtein comparsion.
   */
  private static final int MAX_LENGTH = 50;

  private final long oldStartKey;

  private final long newStartKey;

  private final XmlNodeReadOnlyTrx oldRtx;

  private final XmlNodeReadOnlyTrx newRtx;

  FMSENodeComparisonUtils(final long oldStartKey, final long newStartKey, final XmlNodeReadOnlyTrx oldRtx,
      final XmlNodeReadOnlyTrx newRtx) {
    this.oldStartKey = oldStartKey;
    this.newStartKey = newStartKey;
    this.oldRtx = oldRtx;
    this.newRtx = newRtx;
  }

  /**
   * Compares the values of two nodes. Values are the text content, if the nodes do have child nodes
   * or the name for inner nodes such as element or attribute (an attribute has one child: the value).
   *
   * @param x first node
   * @param y second node
   * @param oldRtx the transactional cursor on the old revision
   * @param newRtx the transactional cursor on the new revision
   * @return true iff the values of the nodes are equal
   */
  boolean nodeValuesEqual(final long x, final long y, final XmlNodeReadOnlyTrx oldRtx,
      final XmlNodeReadOnlyTrx newRtx) {
    assert x >= 0;
    assert y >= 0;
    assert oldRtx != null;
    assert newRtx != null;

    final String a = getNodeValue(x, oldRtx);
    final String b = getNodeValue(y, newRtx);

    return Objects.equals(a, b);
  }

  /**
   * Calculate ratio between 0 and 1 between two String values for {@code text-nodes} denoted.
   *
   * @param oldValue value of first node
   * @param newValue value of second node
   * @return ratio between 0 and 1, whereas 1 is a complete match and 0 denotes that the Strings are
   *         completely different
   */
  float calculateRatio(final String oldValue, final String newValue) {
    assert oldValue != null;
    assert newValue != null;
    float ratio;

    if (oldValue.length() > MAX_LENGTH || newValue.length() > MAX_LENGTH) {
      ratio = Util.quickRatio(oldValue, newValue);
    } else {
      ratio = Levenshtein.getSimilarity(oldValue, newValue);
    }

    return ratio;
  }

  /**
   * Check if ancestors are considered equal (with attributes).
   *
   * @param oldKey start key in old revision
   * @param newKey start key in new revision
   * @return {@code true} if all ancestors up to the start keys are considered equal, {@code false}
   *         otherwise
   */
  boolean checkAncestors(final long oldKey, final long newKey) {
    assert oldKey >= 0;
    assert newKey >= 0;

    oldRtx.moveTo(oldKey);
    newRtx.moveTo(newKey);

    boolean retVal = true;

    if (oldRtx.hasParent() && newRtx.hasParent()) {
      do {
        oldRtx.moveToParent();
        newRtx.moveToParent();

        if (oldRtx.hasAttributes() && newRtx.hasAttributes() && !checkAttributes()) {
          return false;
        }
      } while (oldRtx.getNodeKey() != oldStartKey && newRtx.getNodeKey() != newStartKey && oldRtx.hasParent()
          && newRtx.hasParent() && calculateRatio(getNodeValue(oldRtx.getNodeKey(), oldRtx),
              getNodeValue(newRtx.getNodeKey(), newRtx)) >= 0.7f);
      retVal = (!oldRtx.hasParent() || oldRtx.getNodeKey() == oldStartKey)
          && (!newRtx.hasParent() || newRtx.getNodeKey() == newStartKey);
    } else {
      retVal = false;
    }

    oldRtx.moveTo(oldKey);
    newRtx.moveTo(newKey);

    return retVal;
  }

  boolean checkAttributes() {
    final long newNodeKey = newRtx.getNodeKey();
    final long oldNodeKey = oldRtx.getNodeKey();
    for (int i = 0, attCount = oldRtx.getAttributeCount(); i < attCount; i++) {
      oldRtx.moveToAttribute(i);
      final QNm name = oldRtx.getName();

      if (newRtx.moveToAttributeByName(name) && (calculateRatio(getNodeValue(oldRtx.getNodeKey(), oldRtx),
          getNodeValue(newRtx.getNodeKey(), newRtx)) < 0.7f
          || calculateRatio(oldRtx.getValue(), newRtx.getValue()) < 0.7f)) {
        newRtx.moveTo(newNodeKey);
        oldRtx.moveTo(oldNodeKey);
        return false;
      }

      newRtx.moveTo(newNodeKey);
      oldRtx.moveTo(oldNodeKey);
    }

    newRtx.moveTo(newNodeKey);
    oldRtx.moveTo(oldNodeKey);
    return true;
  }

  /** What the id attributes above two nodes say about them. */
  enum AncestorIds {
    /** The nearest ids are the same: both nodes belong to the same identified element. */
    SAME,

    /** The nearest ids differ, or only one of the nodes is below an identified element. */
    DIFFERENT,

    /** Neither node is below an identified element. */
    ABSENT
  }

  /**
   * Compares the nearest ancestors that carry an id.
   *
   * @param oldKey start key in old revision
   * @param newKey start key in new revision
   * @param id name of the id attribute
   * @return what the ids say
   */
  AncestorIds compareAncestorIds(final long oldKey, final long newKey, final QNm id) {
    assert oldKey >= 0;
    assert newKey >= 0;
    final String oldId = nearestAncestorId(oldRtx, oldKey, oldStartKey, id);
    final String newId = nearestAncestorId(newRtx, newKey, newStartKey, id);
    if (oldId == null && newId == null) {
      return AncestorIds.ABSENT;
    }
    return Objects.equals(oldId, newId)
        ? AncestorIds.SAME
        : AncestorIds.DIFFERENT;
  }

  /** The id of the nearest ancestor that has one, up to the start of the import, or {@code null}. */
  private static @Nullable String nearestAncestorId(final XmlNodeReadOnlyTrx rtx, final long key, final long startKey,
      final QNm id) {
    String value = null;
    rtx.moveTo(key);
    while (value == null && rtx.getNodeKey() != startKey && rtx.hasParent()) {
      rtx.moveToParent();
      value = idOf(rtx, id);
    }
    rtx.moveTo(key);
    return value;
  }

  /**
   * Reads the id of the current element and leaves the cursor on it. The lookup of an attribute moves
   * the cursor to it, and the parent of that attribute is the element again: a caller that climbs
   * from there does not get any higher.
   *
   * @param rtx the cursor
   * @param id name of the id attribute
   * @return the id, or {@code null} if the current node is no element or has none
   */
  static @Nullable String idOf(final XmlNodeReadOnlyTrx rtx, final QNm id) {
    if (!rtx.isElement()) {
      return null;
    }
    final long element = rtx.getNodeKey();
    final String value = rtx.moveToAttributeByName(id)
        ? rtx.getValue()
        : null;
    rtx.moveTo(element);
    return value;
  }

  /**
   * Get node value of current node which is the string representation of {@link QName}s in the form
   * {@code prefix:localName} or the value of {@link TextNode}s.
   *
   * @param nodeKey node from which to get the value
   * @param rtx {@link XmlNodeReadOnlyTrx} implementation reference
   * @return string value of current node
   */
  String getNodeValue(final long nodeKey, final XmlNodeReadOnlyTrx rtx) {
    assert nodeKey >= 0;
    assert rtx != null;
    rtx.moveTo(nodeKey);
    return switch (rtx.getKind()) {
      case ELEMENT, NAMESPACE, ATTRIBUTE -> Utils.buildName(rtx.getName());
      case TEXT, COMMENT -> rtx.getValue();
      case PROCESSING_INSTRUCTION -> rtx.getName().getLocalName() + " " + rtx.getValue();
      default -> "";
    };
  }
}
