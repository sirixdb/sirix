package io.sirix.query.node;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Scope;
import io.brackit.query.jdm.Stream;
import org.jspecify.annotations.Nullable;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.exception.SirixException;

import javax.xml.XMLConstants;

/**
 * Namespace scope anchored to a stored XML element. Nodes share the transaction cursor, so scope
 * operations reposition it to the owning element even when other node accesses have moved it.
 * Prefix resolution searches local declarations before ancestors. Namespace reads preserve the
 * caller's transaction cursor.
 *
 * @author Johannes Lichtenberger
 *
 */
public final class SirixScope implements Scope {

  /** Sirix {@link XmlNodeReadOnlyTrx}. */
  private final XmlNodeReadOnlyTrx rtx;

  /** Owning element, independent of the shared transaction cursor. */
  private final long nodeKey;

  /**
   * Constructor.
   *
   * @param node database node
   */
  public SirixScope(final XmlDBNode node) {
    // Assertion instead of requireNonNull(...) (part of internal API).
    assert node != null;
    rtx = node.getTrx();
    nodeKey = node.getNodeKey();
  }

  @Override
  public Stream<String> localPrefixes() {
    final long currentNodeKey = rtx.getNodeKey();
    final int namespaces;
    try {
      rtx.moveTo(nodeKey);
      namespaces = rtx.getNamespaceCount();
    } finally {
      rtx.moveTo(currentNodeKey);
    }
    return new Stream<>() {
      private int index;

      @Override
      public @Nullable String next() throws DocumentException {
        if (index < namespaces) {
          final long currentNodeKey = rtx.getNodeKey();
          try {
            rtx.moveTo(nodeKey);
            rtx.moveToNamespace(index++);
            final int prefixKey = rtx.getPrefixKey();
            return prefixKey == -1
                ? ""
                : rtx.nameForKey(prefixKey);
          } finally {
            rtx.moveTo(currentNodeKey);
          }
        }
        return null;
      }

      @Override
      public void close() {}
    };
  }

  @Override
  @SuppressWarnings("NullAway") // The empty prefix always resolves to a URI, possibly the empty URI.
  public String defaultNS() {
    return resolvePrefix("");
  }

  @Override
  public void addPrefix(final String prefix, final String uri) {
    if (rtx instanceof final XmlNodeTrx wtx) {
      wtx.moveTo(nodeKey);
      try {
        wtx.insertNamespace(new QNm(uri, prefix, ""));
      } catch (final SirixException e) {
        throw new DocumentException(e);
      } finally {
        wtx.moveTo(nodeKey);
      }
    }
  }

  @Override
  public @Nullable String resolvePrefix(final @Nullable String prefix) {
    if ("xml".equals(prefix)) {
      return XMLConstants.XML_NS_URI;
    }
    final String resolvedPrefix = prefix == null
        ? ""
        : prefix;
    final long currentNodeKey = rtx.getNodeKey();
    try {
      rtx.moveTo(nodeKey);
      while (rtx.isElement()) {
        for (int i = 0, namespaces = rtx.getNamespaceCount(); i < namespaces; i++) {
          rtx.moveToNamespace(i);
          final int prefixKey = rtx.getPrefixKey();
          if (prefixKey == -1
              ? resolvedPrefix.isEmpty()
              : resolvedPrefix.equals(rtx.nameForKey(prefixKey))) {
            return rtx.getValue();
          }
          rtx.moveToParent();
        }
        if (!rtx.moveToParent()) {
          break;
        }
      }
    } finally {
      rtx.moveTo(currentNodeKey);
    }
    return resolvedPrefix.isEmpty()
        ? ""
        : null;
  }

  /**
   * Makes the name of an attribute that is about to be stored on the element stand for its namespace
   * there: a prefix nobody declares is declared on the element, and a name that has a namespace but
   * no prefix gets one (QRY-908).
   *
   * @param name the name of the attribute, which is in a namespace
   * @return the name to store
   * @throws DocumentException if the prefix stands for another namespace at the element
   */
  QNm bindAttribute(final QNm name) {
    final String uri = name.getNamespaceURI();
    if (!name.getPrefix().isEmpty()) {
      final String bound = resolvePrefix(name.getPrefix());
      if (bound == null) {
        addPrefix(name.getPrefix(), uri);
      } else if (!bound.equals(uri)) {
        throw new DocumentException(
            "err:XUDY0023: The prefix of attribute '%s' stands for '%s' at the element, not '%s'", name, bound, uri);
      }
      return name;
    }
    for (int i = 1;; i++) {
      final String prefix = "ns_" + i;
      final String bound = resolvePrefix(prefix);
      if (bound == null) {
        addPrefix(prefix, uri);
      }
      if (bound == null || bound.equals(uri)) {
        return new QNm(uri, prefix, name.getLocalName());
      }
    }
  }

  @Override
  public void setDefaultNS(final String uri) {
    addPrefix("", uri);
  }
}
