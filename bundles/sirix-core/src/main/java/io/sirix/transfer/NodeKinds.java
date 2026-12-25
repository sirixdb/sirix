package io.sirix.transfer;

import io.sirix.node.NodeKind;
import org.jspecify.annotations.Nullable;

/** The names of the node kinds in an export (FMT-601). A field and its value are one node. */
final class NodeKinds {

  private NodeKinds() {}

  static String name(final NodeKind kind) {
    return switch (kind) {
      case JSON_DOCUMENT -> "document";
      case OBJECT, OBJECT_NAMED_OBJECT -> "object";
      case ARRAY, OBJECT_NAMED_ARRAY -> "array";
      case STRING_VALUE, OBJECT_NAMED_STRING -> "string";
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> "number";
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> "boolean";
      case NULL_VALUE, OBJECT_NAMED_NULL -> "null";
      default -> throw new IllegalArgumentException("The export form has no node of kind " + kind);
    };
  }

  /** The kind of a class of the path summary: a field of an object, or the elements of an array. */
  static String pathName(final NodeKind kind) {
    return switch (kind) {
      case JSON_DOCUMENT -> "document";
      case OBJECT_NAMED_OBJECT -> "field";
      case ARRAY -> "array";
      default -> throw new IllegalArgumentException("The export form has no path of kind " + kind);
    };
  }

  /** The kind of a class of the path summary, or {@code null} if there is none of that name. */
  static @Nullable NodeKind pathKind(final String name) {
    return switch (name) {
      case "document" -> NodeKind.JSON_DOCUMENT;
      case "field" -> NodeKind.OBJECT_NAMED_OBJECT;
      case "array" -> NodeKind.ARRAY;
      default -> null;
    };
  }

  /** The kind of a node, or {@code null} if there is none of that name. */
  static @Nullable NodeKind kind(final String name, final boolean isField) {
    return switch (name) {
      case "document" -> isField
          ? null
          : NodeKind.JSON_DOCUMENT;
      case "object" -> isField
          ? NodeKind.OBJECT_NAMED_OBJECT
          : NodeKind.OBJECT;
      case "array" -> isField
          ? NodeKind.OBJECT_NAMED_ARRAY
          : NodeKind.ARRAY;
      case "string" -> isField
          ? NodeKind.OBJECT_NAMED_STRING
          : NodeKind.STRING_VALUE;
      case "number" -> isField
          ? NodeKind.OBJECT_NAMED_NUMBER
          : NodeKind.NUMBER_VALUE;
      case "boolean" -> isField
          ? NodeKind.OBJECT_NAMED_BOOLEAN
          : NodeKind.BOOLEAN_VALUE;
      case "null" -> isField
          ? NodeKind.OBJECT_NAMED_NULL
          : NodeKind.NULL_VALUE;
      default -> null;
    };
  }
}
