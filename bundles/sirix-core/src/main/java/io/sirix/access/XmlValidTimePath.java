package io.sirix.access;

import static java.util.Objects.requireNonNull;

import io.sirix.utils.XMLToken;
import java.nio.charset.StandardCharsets;

/**
 * Where one valid-time bound of an XML record is: an attribute or a direct child element of the
 * record element (CONF-112). The spellings are {@code @name}, {@code @Q{uri}name}, {@code name} and
 * {@code Q{uri}name}.
 *
 * @param attribute {@code true} for an attribute, {@code false} for a direct child element
 * @param namespaceUri the namespace URI, empty for no namespace
 * @param localName the local name, an NCName
 */
public record XmlValidTimePath(boolean attribute, String namespaceUri, String localName) {

  private static final String BRACED_URI = "Q{";

  public XmlValidTimePath {
    requireNonNull(namespaceUri);
    requireNonNull(localName);
  }

  /**
   * Parses one configured path.
   *
   * @param path the path as configured
   * @return the parsed path
   * @throws IllegalArgumentException if the path is not one step of the forms above; the message
   *         names the path
   */
  public static XmlValidTimePath parse(final String path) {
    final boolean attribute = requireNonNull(path, "path must not be null").startsWith("@");
    final String name = attribute
        ? path.substring(1)
        : path;
    if (!name.startsWith(BRACED_URI)) {
      return step(path, attribute, "", name);
    }
    final int end = name.indexOf('}');
    if (end == -1) {
      throw refused(path);
    }
    final String namespaceUri = name.substring(BRACED_URI.length(), end);
    if (namespaceUri.contains("{")) {
      throw refused(path);
    }
    return step(path, attribute, namespaceUri, name.substring(end + 1));
  }

  private static XmlValidTimePath step(final String path, final boolean attribute, final String namespaceUri,
      final String localName) {
    // Everything a longer path, a prefix, a wildcard or a predicate needs is no NCName character.
    if (!XMLToken.isNCName(localName.getBytes(StandardCharsets.UTF_8))) {
      throw refused(path);
    }
    return new XmlValidTimePath(attribute, namespaceUri, localName);
  }

  private static IllegalArgumentException refused(final String path) {
    return new IllegalArgumentException(
        "Valid-time path '" + path + "' of an XML resource must be one step relative to "
            + "the record element: @name, @Q{uri}name, name or Q{uri}name");
  }
}
