package io.sirix.durability;

import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * A JSON document as plain Java objects. It knows node keys, names and values and nothing of pages,
 * so a value the store loses or changes stays visible as a difference.
 */
final class JsonModel {

  enum Kind {
    OBJECT, ARRAY, STRING, NUMBER, BOOLEAN, NULL
  }

  /** One node. {@code name} is the name of a member and {@code null} for an array element. */
  static final class Node {
    long key = -1;
    @Nullable
    String name;
    final Kind kind;
    /** The text of a string, the literal of a number, {@code true} or {@code false}. */
    @Nullable
    String value;
    /** Which write of the history gave the node its name and value; VER-207 defines a change by it. */
    long write;
    /**
     * Whether the document holds the number as a double, which a literal with an exponent can become.
     */
    boolean binary;
    final List<Node> children = new ArrayList<>();

    Node(final @Nullable String name, final Kind kind, final @Nullable String value) {
      this.name = name;
      this.kind = kind;
      this.value = value;
    }

    Node copy() {
      final Node copy = new Node(name, kind, value);
      copy.key = key;
      copy.write = write;
      copy.binary = binary;
      for (final Node child : children) {
        copy.children.add(child.copy());
      }
      return copy;
    }

    @Nullable
    Node member(final String member) {
      for (final Node child : children) {
        if (member.equals(child.name)) {
          return child;
        }
      }
      return null;
    }

    /** The member every record has. */
    Node always(final String member) {
      return requireNonNull(member(member), member);
    }

    /** The value of a string, a number or a boolean. */
    String text() {
      return requireNonNull(value, "value");
    }

    BigDecimal number() {
      return new BigDecimal(text());
    }

    /** The JSON text of the value, without the name of a member. */
    void write(final StringBuilder json) {
      switch (kind) {
        case STRING -> quote(text(), json);
        case NUMBER, BOOLEAN -> json.append(value);
        case NULL -> json.append("null");
        case ARRAY -> {
          json.append('[');
          for (int i = 0; i < children.size(); i++) {
            if (i > 0) {
              json.append(',');
            }
            children.get(i).write(json);
          }
          json.append(']');
        }
        case OBJECT -> {
          json.append('{');
          for (int i = 0; i < children.size(); i++) {
            if (i > 0) {
              json.append(',');
            }
            quote(requireNonNull(children.get(i).name, "name"), json);
            json.append(':');
            children.get(i).write(json);
          }
          json.append('}');
        }
      }
    }

    String json() {
      final StringBuilder json = new StringBuilder();
      write(json);
      return json.toString();
    }
  }

  private JsonModel() {}

  static Node string(final @Nullable String name, final String value) {
    return new Node(name, Kind.STRING, value);
  }

  /**
   * A number read from JSON text. A literal with an exponent is kept as a double if the shortest text
   * of that double says the same number.
   */
  static Node number(final @Nullable String name, final String literal) {
    final Node node = new Node(name, Kind.NUMBER, literal);
    final double binary = Double.parseDouble(literal);
    node.binary = literal.chars().anyMatch(c -> c == 'e' || c == 'E') && Double.isFinite(binary)
        && new BigDecimal(Double.toString(binary)).compareTo(node.number()) == 0;
    return node;
  }

  private static void quote(final String text, final StringBuilder json) {
    json.append('"');
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (c == '"' || c == '\\') {
        json.append('\\').append(c);
      } else if (c < ' ' || Character.isSurrogate(c)) {
        json.append(String.format("\\u%04x", (int) c));
      } else {
        json.append(c);
      }
    }
    json.append('"');
  }
}
