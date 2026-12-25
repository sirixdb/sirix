package io.sirix.service.validtime;

import io.brackit.query.atomic.QNm;
import io.sirix.access.XmlValidTimePath;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import org.jspecify.annotations.Nullable;

import javax.xml.XMLConstants;
import java.util.HashSet;
import java.util.Set;

/**
 * Finds and writes the attributes and child elements that a step names. A name is a namespace URI
 * and a local name; the prefix carries no meaning.
 */
final class XmlNames {
  private XmlNames() {}

  /** Whether the attribute or element at the cursor has the name of the step. */
  static boolean isNamed(final XmlNodeReadOnlyTrx rtx, final XmlValidTimePath step) {
    if (!step.localName().equals(rtx.nameForKey(rtx.getLocalNameKey()))) {
      return false;
    }
    final String namespaceUri = rtx.getNamespaceURI();
    return step.namespaceUri()
               .equals(namespaceUri == null
                   ? XMLConstants.NULL_NS_URI
                   : namespaceUri);
  }

  /** Moves from an element to its attribute of that name, or answers {@code false} and stays. */
  static boolean moveToAttribute(final XmlNodeReadOnlyTrx rtx, final XmlValidTimePath step) {
    for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
      rtx.moveToAttribute(i);
      if (isNamed(rtx, step)) {
        return true;
      }
      rtx.moveToParent();
    }
    return false;
  }

  /**
   * The text of the element at the cursor, which stays there.
   *
   * @return the text, empty for an element without children, or {@code null} if it has any other
   *         child than one text
   */
  static @Nullable String text(final XmlNodeReadOnlyTrx rtx) {
    if (!rtx.moveToFirstChild()) {
      return "";
    }
    final String text = rtx.isText() && !rtx.hasRightSibling()
        ? rtx.getValue()
        : null;
    rtx.moveToParent();
    return text;
  }

  /**
   * The name to write for a step below the element {@code parent}, with the prefix of the nearest
   * declaration that is in scope there.
   *
   * @return the name, or {@code null} if its namespace has no prefix in scope that it could use
   */
  static @Nullable QNm nameInScope(final XmlNodeReadOnlyTrx rtx, final long parent, final XmlValidTimePath step) {
    final String namespaceUri = step.namespaceUri();
    if (step.attribute() && namespaceUri.isEmpty()) {
      return new QNm(namespaceUri, "", step.localName());
    }
    if (namespaceUri.equals(XMLConstants.XML_NS_URI)) {
      return new QNm(namespaceUri, XMLConstants.XML_NS_PREFIX, step.localName());
    }
    // A declaration further out is hidden by one of the same prefix.
    final Set<String> prefixes = new HashSet<>();
    rtx.moveTo(parent);
    do {
      final long element = rtx.getNodeKey();
      for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
        rtx.moveToNamespace(i);
        final QNm declaration = rtx.getName();
        final String prefix = declaration.getPrefix();
        // The default namespace does not apply to attributes.
        if (prefixes.add(prefix) && declaration.getNamespaceURI().equals(namespaceUri)
            && !(step.attribute() && prefix.isEmpty())) {
          return new QNm(namespaceUri, prefix, step.localName());
        }
        rtx.moveTo(element);
      }
    } while (rtx.moveToParent() && rtx.isElement());
    // Without a default namespace, an element without a prefix is in no namespace.
    return namespaceUri.isEmpty() && !prefixes.contains("")
        ? new QNm(namespaceUri, "", step.localName())
        : null;
  }

  /** Adds an attribute, or an element with this text as the last child, to {@code parent}. */
  static void add(final XmlNodeTrx wtx, final long parent, final XmlValidTimePath step, final QNm name,
      final String text) {
    wtx.moveTo(parent);
    if (step.attribute()) {
      wtx.insertAttribute(name, text);
      return;
    }
    if (wtx.moveToLastChild()) {
      wtx.insertElementAsRightSibling(name);
    } else {
      wtx.insertElementAsFirstChild(name);
    }
    setText(wtx, text);
  }

  /** Gives the element at the cursor, which has at most one text and nothing else, another text. */
  static void setText(final XmlNodeTrx wtx, final String text) {
    if (wtx.moveToFirstChild()) {
      wtx.setValue(text);
    } else if (!text.isEmpty()) {
      wtx.insertTextAsFirstChild(text);
    }
  }
}
