package io.sirix.query.function.xml.temporal;

import static java.util.Objects.requireNonNull;

import io.brackit.query.jdm.DocumentException;
import io.sirix.access.XmlValidTimePath;
import io.sirix.access.XmlValidTimePaths;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.query.function.ValidTimeSupport;
import it.unimi.dsi.fastutil.longs.LongArrays;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

/**
 * Finds and reads the two valid-time bounds of an XML element (VER-402). An instance keeps scratch
 * storage for one scan and is not shared between threads. Every method moves the transaction's
 * cursor.
 */
public final class XmlValidTimeBounds {
  private static final byte[] EMPTY = new byte[0];

  private final XmlValidTimePaths paths;

  /**
   * The attribute keys of the current element, so its attributes are visited without returning to it.
   */
  private long[] attributeKeys = new long[8];

  XmlValidTimeBounds(final XmlValidTimePaths paths) {
    this.paths = requireNonNull(paths);
  }

  /**
   * Whether the element under the cursor contains a point.
   *
   * @param rtx a transaction positioned on an element
   * @param point the point
   * @param strictEnd whether the end itself is outside
   */
  boolean contains(final XmlNodeReadOnlyTrx rtx, final Instant point, final boolean strictEnd) {
    return paths.attributes()
        ? attributesContain(rtx, point, strictEnd)
        : childrenContain(rtx, point, strictEnd);
  }

  private boolean attributesContain(final XmlNodeReadOnlyTrx rtx, final Instant point, final boolean strictEnd) {
    final int count = rtx.getAttributeCount();
    // Grows by half at least, and only for an element with more attributes than any before it.
    attributeKeys = LongArrays.grow(attributeKeys, count, 0);
    for (int i = 0; i < count; i++) {
      attributeKeys[i] = rtx.getAttributeKey(i);
    }
    int from = ValidTimeSupport.UNBOUNDED;
    int to = ValidTimeSupport.UNBOUNDED;
    // Attribute names are unique within an element.
    for (int i = 0; i < count; i++) {
      moveTo(rtx, attributeKeys[i]);
      if (isNamed(rtx, paths.from())) {
        from = ValidTimeSupport.compare(point, rawValue(rtx));
      } else if (isNamed(rtx, paths.to())) {
        to = ValidTimeSupport.compare(point, rawValue(rtx));
      }
    }
    return ValidTimeSupport.contains(from, to, false, strictEnd);
  }

  private boolean childrenContain(final XmlNodeReadOnlyTrx rtx, final Instant point, final boolean strictEnd) {
    int from = ValidTimeSupport.UNBOUNDED;
    int to = ValidTimeSupport.UNBOUNDED;
    // The first child of a name is the bound even if it does not parse.
    boolean fromMissing = true;
    boolean toMissing = true;
    for (boolean child = rtx.moveToFirstChild(); child && (fromMissing || toMissing); child =
        rtx.moveToRightSibling()) {
      if (!rtx.isElement()) {
        continue;
      }
      if (fromMissing && isNamed(rtx, paths.from())) {
        fromMissing = false;
        from = ValidTimeSupport.compare(point, stringValue(rtx));
      } else if (toMissing && isNamed(rtx, paths.to())) {
        toMissing = false;
        to = ValidTimeSupport.compare(point, stringValue(rtx));
      }
    }
    return ValidTimeSupport.contains(from, to, false, strictEnd);
  }

  /**
   * The text of one bound of the node under the cursor.
   *
   * @param rtx a transaction positioned on any node
   * @param path the configured path of the bound
   * @return the text, empty if the node is no element or has no such bound; neither is an instant
   */
  public static String text(final XmlNodeReadOnlyTrx rtx, final XmlValidTimePath path) {
    if (!rtx.isElement()) {
      return "";
    }
    if (path.attribute()) {
      final long element = rtx.getNodeKey();
      for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
        moveTo(rtx, rtx.getAttributeKey(i));
        if (isNamed(rtx, path)) {
          return rtx.getValue();
        }
        moveTo(rtx, element);
      }
      return "";
    }
    for (boolean child = rtx.moveToFirstChild(); child; child = rtx.moveToRightSibling()) {
      if (rtx.isElement() && isNamed(rtx, path)) {
        return new String(stringValue(rtx), StandardCharsets.UTF_8);
      }
    }
    return "";
  }

  /** By namespace URI and local name; the prefix carries no meaning. */
  private static boolean isNamed(final XmlNodeReadOnlyTrx rtx, final XmlValidTimePath path) {
    if (!path.localName().equals(rtx.nameForKey(rtx.getLocalNameKey()))) {
      return false;
    }
    final String namespaceUri = rtx.getNamespaceURI();
    return namespaceUri == null
        ? path.namespaceUri().isEmpty()
        : path.namespaceUri().equals(namespaceUri);
  }

  /** The string value of the element under the cursor, which stays on it. */
  private static byte[] stringValue(final XmlNodeReadOnlyTrx rtx) {
    final long element = rtx.getNodeKey();
    if (!rtx.moveToFirstChild()) {
      return EMPTY;
    }
    // One text is what a bound written as an element usually holds; its bytes need no copy.
    final byte[] value = rtx.isText() && !rtx.hasRightSibling()
        ? rawValue(rtx)
        : joinedTexts(rtx, element);
    moveTo(rtx, element);
    return value;
  }

  private static byte[] joinedTexts(final XmlNodeReadOnlyTrx rtx, final long element) {
    moveTo(rtx, element);
    final StringBuilder texts = new StringBuilder();
    for (final DescendantAxis descendants = new DescendantAxis(rtx); descendants.hasNext();) {
      descendants.nextLong();
      if (rtx.isText()) {
        texts.append(rtx.getValue());
      }
    }
    return texts.toString().getBytes(StandardCharsets.UTF_8);
  }

  private static byte[] rawValue(final XmlNodeReadOnlyTrx rtx) {
    final byte[] value = rtx.getRawValue();
    return value == null
        ? EMPTY
        : value;
  }

  static void moveTo(final XmlNodeReadOnlyTrx rtx, final long nodeKey) {
    if (!rtx.moveTo(nodeKey)) {
      throw new DocumentException("Node no longer exists: %s", nodeKey);
    }
  }
}
