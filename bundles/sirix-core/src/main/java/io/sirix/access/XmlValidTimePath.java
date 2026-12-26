package io.sirix.access;

import static java.util.Objects.requireNonNull;

import io.sirix.utils.XMLToken;
import java.nio.charset.StandardCharsets;
import org.jspecify.annotations.Nullable;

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
    final XmlValidTimePath step = parseOrNull(path);
    if (step == null) {
      throw refused(path);
    }
    return step;
  }

  /**
   * Parses one configured path without raising. A configuration may hold a JSON path, or a path of a
   * resource created before CONF-112, and those must not cost an exception wherever they are read.
   *
   * @param path the path as configured
   * @return the parsed path, or {@code null} if it is not one step of the forms above
   */
  public static @Nullable XmlValidTimePath parseOrNull(final String path) {
    final boolean attribute = requireNonNull(path, "path must not be null").startsWith("@");
    final String name = attribute
        ? path.substring(1)
        : path;
    if (!name.startsWith(BRACED_URI)) {
      return step(attribute, "", name);
    }
    final int end = name.indexOf('}');
    if (end == -1) {
      return null;
    }
    final String namespaceUri = name.substring(BRACED_URI.length(), end);
    if (namespaceUri.contains("{")) {
      return null;
    }
    return step(attribute, namespaceUri, name.substring(end + 1));
  }

  private static @Nullable XmlValidTimePath step(final boolean attribute, final String namespaceUri,
      final String localName) {
    // Everything a longer path, a prefix, a wildcard or a predicate needs is no NCName character.
    return XMLToken.isNCName(localName.getBytes(StandardCharsets.UTF_8))
        ? new XmlValidTimePath(attribute, namespaceUri, localName)
        : null;
  }

  private static IllegalArgumentException refused(final String path) {
    return new IllegalArgumentException(
        "Valid-time path '" + path + "' of an XML resource must be one step relative to "
            + "the record element: @name, @Q{uri}name, name or Q{uri}name");
  }
}
