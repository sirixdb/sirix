package io.sirix.diff;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * A plain model of JAPI-306: it applies the operations of a flat JSON diff to a copy of the first
 * revision and requires the second one, node keys included. It reads both revisions node by node
 * and shares no code with the comparison under test.
 */
public final class JsonDiffReplay {

  /** One JSON value or object member, with the key the database gave it. */
  public static final class Node {
    final long key;
    final String type;
    final String name;
    final Object value;
    final List<Node> children = new ArrayList<>();
    Node parent;

    private Node(final long key, final String type, final String name, final Object value) {
      this.key = key;
      this.type = type;
      this.name = name;
      this.value = value;
    }

    public long key() {
      return key;
    }

    public String type() {
      return type;
    }

    public String name() {
      return name;
    }

    public Object value() {
      return value;
    }

    public List<Node> children() {
      return children;
    }

    public Node parent() {
      return parent;
    }

    private void add(final int index, final Node child) {
      children.add(index, child);
      child.parent = this;
    }

    private void write(final StringBuilder out, final boolean withKeys) {
      if (withKeys) {
        out.append('#').append(key).append(' ');
      }
      if (name != null) {
        out.append('"').append(name).append("\":");
      }
      switch (type) {
        case "object", "array", "document" -> {
          out.append(type.charAt(0)).append('(');
          for (int i = 0; i < children.size(); i++) {
            if (i > 0) {
              out.append(", ");
            }
            children.get(i).write(out, withKeys);
          }
          out.append(')');
        }
        case "string" -> out.append('\'').append(value).append('\'');
        default -> out.append(value);
      }
    }

    @Override
    public String toString() {
      final StringBuilder out = new StringBuilder();
      write(out, true);
      return out.toString();
    }

    /** The content without node keys. */
    public String content() {
      final StringBuilder out = new StringBuilder();
      write(out, false);
      return out.toString();
    }
  }

  /** One revision, or the working copy an application changes. */
  public static final class Tree {
    final Node document = new Node(0, "document", null, null);
    final Map<Long, Node> nodes = new HashMap<>();

    private Tree() {
      nodes.put(0L, document);
    }

    private Node copy(final Node source, final Set<Long> without) {
      final Node copy = new Node(source.key, source.type, source.name, source.value);
      nodes.put(copy.key, copy);
      for (final Node child : source.children) {
        if (!without.contains(child.key)) {
          copy.add(copy.children.size(), copy(child, without));
        }
      }
      return copy;
    }

    public Node node(final long key) {
      return nodes.get(key);
    }

    public Node document() {
      return document;
    }

    @Override
    public String toString() {
      return document.toString();
    }
  }

  private JsonDiffReplay() {
    throw new AssertionError("no instances");
  }

  // ------------------------------------------------------------------ revisions

  public static Tree read(final JsonResourceSession session, final int revision) {
    try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
      final Tree tree = new Tree();
      reader.moveToDocumentRoot();
      readChildren(reader, tree, tree.document);
      return tree;
    }
  }

  private static void readChildren(final JsonNodeReadOnlyTrx reader, final Tree tree, final Node parent) {
    if (!reader.moveToFirstChild()) {
      return;
    }
    boolean more = true;
    while (more) {
      final Node node = node(reader);
      tree.nodes.put(node.key, node);
      parent.add(parent.children.size(), node);
      readChildren(reader, tree, node);
      reader.moveTo(node.key);
      more = reader.moveToRightSibling();
    }
    reader.moveTo(parent.key);
  }

  private static Node node(final JsonNodeReadOnlyTrx reader) {
    final NodeKind kind = reader.getKind();
    final String name = kind.isFusedAnyNamed()
        ? reader.getName().getLocalName()
        : null;
    final long key = reader.getNodeKey();
    return switch (kind) {
      case OBJECT, OBJECT_NAMED_OBJECT -> new Node(key, "object", name, null);
      case ARRAY, OBJECT_NAMED_ARRAY -> new Node(key, "array", name, null);
      case STRING_VALUE, OBJECT_NAMED_STRING -> new Node(key, "string", name, reader.getValue());
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER ->
        new Node(key, "number", name, number(String.valueOf(reader.getNumberValue())));
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> new Node(key, "boolean", name, reader.getBooleanValue());
      case NULL_VALUE, OBJECT_NAMED_NULL -> new Node(key, "null", name, null);
      default -> throw new AssertionError("not a JSON document node: " + kind);
    };
  }

  /**
   * The value a JSON number literal denotes, whatever its spelling: 1, 1.0, 1.00 and 1e0 are one
   * value.
   */
  static BigDecimal number(final String literal) {
    final BigDecimal value = new BigDecimal(literal);
    return value.signum() == 0
        ? BigDecimal.ZERO
        : value.stripTrailingZeros();
  }

  // ------------------------------------------------------------------ application

  /** The operations of a flat diff in their envelope. */
  public static JsonArray operations(final String diff) {
    return JsonParser.parseString(diff).getAsJsonObject().getAsJsonArray("diffs");
  }

  /**
   * Applies {@code operations} to {@code before} and requires {@code after}. Refuses an operation
   * that changes nothing, that another operation already contains, or that names a node its revision
   * does not hold.
   *
   * @param withData whether fragments must carry their content
   */
  public static void assertYields(final Tree before, final Tree after, final JsonArray operations,
      final boolean withData) {
    final Set<Long> removed = new HashSet<>();
    final Set<Long> inserted = new HashSet<>();
    final Set<Long> paired = new HashSet<>();
    final Map<Long, JsonObject> updates = new HashMap<>();
    for (final JsonElement element : operations) {
      final var entry = element.getAsJsonObject().entrySet().iterator().next();
      final JsonObject payload = entry.getValue().getAsJsonObject();
      switch (entry.getKey()) {
        case "delete" -> once(removed, before, key(payload, "nodeKey"), "deleted");
        case "insert" -> {
          final long key = key(payload, "nodeKey");
          once(inserted, after, key, "inserted");
          assertPayload(after.nodes.get(key), payload, withData);
        }
        case "replace" -> {
          final long oldKey = key(payload, "oldNodeKey");
          final long newKey = key(payload, "newNodeKey");
          require(oldKey != newKey, "node " + oldKey + " is replaced by itself");
          once(removed, before, oldKey, "replaced");
          once(inserted, after, newKey, "a replacement");
          paired.add(oldKey);
          paired.add(newKey);
          assertPayload(after.nodes.get(newKey), payload, withData);
        }
        case "update" -> require(updates.put(key(payload, "nodeKey"), payload) == null, "updated twice: " + payload);
        default -> throw new AssertionError("unknown operation " + element);
      }
    }
    assertOutermost(before, removed, "deleted");
    assertOutermost(after, inserted, "inserted");
    updates.forEach((key, payload) -> assertUpdate(before, after, key, payload, removed));

    final String result = apply(before, after, operations, updates, Set.of(), true).toString();
    require(after.toString().equals(result), "the result differs from the second revision:\n" + result);

    for (final long key : removed) {
      if (inserted.contains(key) && !paired.contains(key)) {
        final Tree without = apply(before, after, operations, updates, Set.of(key), false);
        require(without == null || !sameSiblings(without.nodes.get(key), after.nodes.get(key)),
            "node " + key + " is reported as moved but holds its place without the operation");
      }
    }
  }

  /** Whether a node has the same parent and siblings, whatever names and values they hold. */
  private static boolean sameSiblings(final Node result, final Node expected) {
    return result != null && result.parent.key == expected.parent.key
        && result.parent.children.stream()
                                 .map(Node::key)
                                 .toList()
                                 .equals(expected.parent.children.stream().map(Node::key).toList());
  }

  private static void once(final Set<Long> keys, final Tree tree, final long key, final String what) {
    require(key > 0 && tree.nodes.containsKey(key), "node " + key + " is " + what + " but absent from its revision");
    require(keys.add(key), "node " + key + " is " + what + " twice");
  }

  private static void assertOutermost(final Tree tree, final Set<Long> keys, final String what) {
    for (final long key : keys) {
      for (Node node = tree.nodes.get(key).parent; node != null; node = node.parent) {
        require(!keys.contains(node.key), "node " + key + " is " + what + " inside " + what + " node " + node.key);
      }
    }
  }

  private static void assertUpdate(final Tree before, final Tree after, final long key, final JsonObject payload,
      final Set<Long> removed) {
    final Node old = before.nodes.get(key);
    require(old != null && after.nodes.containsKey(key), "node " + key + " is updated but not in both revisions");
    for (Node node = old; node != null; node = node.parent) {
      require(!removed.contains(node.key), "node " + key + " is updated inside removed node " + node.key);
    }
    boolean changes = false;
    if (payload.has("name")) {
      require(!payload.get("name").getAsString().equals(old.name), "the name does not change: " + payload);
      changes = true;
    }
    if (payload.has("type") || payload.has("value")) {
      require(payload.get("type").getAsString().equals(old.type), "an update changes the type: " + payload);
      require(!Objects.equals(value(old.type, payload.get("value")), old.value),
          "the value does not change: " + payload);
      changes = true;
    }
    require(changes, "an update of nothing: " + payload);
  }

  private static void assertPayload(final Node node, final JsonObject payload, final boolean withData) {
    final String type = payload.get("type").getAsString();
    if (node.name == null && !"object".equals(node.type) && !"array".equals(node.type)) {
      require(type.equals(node.type), "wrong type: " + payload);
      require(Objects.equals(value(type, payload.get("data")), node.value), "wrong data: " + payload);
      return;
    }
    require("jsonFragment".equals(type), "wrong type: " + payload);
    if (withData) {
      final StringBuilder expected = new StringBuilder();
      if (node.name != null) {
        expected.append("o(");
      }
      node.write(expected, false);
      if (node.name != null) {
        expected.append(')');
      }
      final StringBuilder actual = new StringBuilder();
      parsed(JsonParser.parseString(payload.get("data").getAsString()), null).write(actual, false);
      require(expected.toString().equals(actual.toString()), "wrong data, expected " + expected + ": " + payload);
    }
  }

  private static Node parsed(final JsonElement element, final String name) {
    if (element.isJsonObject()) {
      final Node object = new Node(-1, "object", name, null);
      element.getAsJsonObject()
             .entrySet()
             .forEach(member -> object.add(object.children.size(), parsed(member.getValue(), member.getKey())));
      return object;
    }
    if (element.isJsonArray()) {
      final Node array = new Node(-1, "array", name, null);
      element.getAsJsonArray().forEach(item -> array.add(array.children.size(), parsed(item, null)));
      return array;
    }
    final String type = element.isJsonNull()
        ? "null"
        : element.getAsJsonPrimitive().isBoolean()
            ? "boolean"
            : element.getAsJsonPrimitive().isNumber()
                ? "number"
                : "string";
    return new Node(-1, type, name, value(type, element));
  }

  private static Object value(final String type, final JsonElement element) {
    return switch (type) {
      case "null" -> {
        require(element == null || element.isJsonNull(), "null carries a value");
        yield null;
      }
      case "boolean" -> element.getAsBoolean();
      case "number" -> number(element.getAsString());
      case "string" -> element.getAsString();
      default -> throw new AssertionError("not a primitive type: " + type);
    };
  }

  /** @return the result, or null when {@code strict} is false and an insertion finds no place */
  private static Tree apply(final Tree before, final Tree after, final JsonArray operations,
      final Map<Long, JsonObject> updates, final Set<Long> ignored, final boolean strict) {
    final Set<Long> removed = new HashSet<>();
    final Map<Long, Long> replacements = new HashMap<>();
    final List<JsonObject> insertions = new ArrayList<>();
    for (final JsonElement element : operations) {
      final JsonObject operation = element.getAsJsonObject();
      if (operation.has("delete")) {
        final long key = key(operation.getAsJsonObject("delete"), "nodeKey");
        if (!ignored.contains(key)) {
          removed.add(key);
        }
      } else if (operation.has("insert")) {
        final JsonObject insert = operation.getAsJsonObject("insert");
        if (!ignored.contains(key(insert, "nodeKey"))) {
          insertions.add(insert);
        }
      } else if (operation.has("replace")) {
        final JsonObject replace = operation.getAsJsonObject("replace");
        replacements.put(key(replace, "oldNodeKey"), key(replace, "newNodeKey"));
      }
    }
    final Tree result = new Tree();
    rebuild(before.document, result.document, result, after, removed, replacements, updates);

    // An insertion names its place by a node of the second revision, which another one may supply.
    boolean progress = true;
    while (progress && !insertions.isEmpty()) {
      progress = insertions.removeIf(insert -> place(result, after, insert));
    }
    if (!insertions.isEmpty()) {
      require(!strict, "no place for " + insertions);
      return null;
    }
    return result;
  }

  private static void rebuild(final Node source, final Node target, final Tree result, final Tree after,
      final Set<Long> removed, final Map<Long, Long> replacements, final Map<Long, JsonObject> updates) {
    for (final Node child : source.children) {
      if (removed.contains(child.key)) {
        continue;
      }
      final Long replacement = replacements.get(child.key);
      if (replacement != null) {
        target.add(target.children.size(), result.copy(after.nodes.get(replacement), Set.of()));
        continue;
      }
      final JsonObject update = updates.get(child.key);
      final Node copy = new Node(child.key, child.type, update != null && update.has("name")
          ? update.get("name").getAsString()
          : child.name,
          update != null && update.has("type")
              ? value(child.type, update.get("value"))
              : child.value);
      result.nodes.put(copy.key, copy);
      target.add(target.children.size(), copy);
      rebuild(child, copy, result, after, removed, replacements, updates);
    }
  }

  private static boolean place(final Tree result, final Tree after, final JsonObject insert) {
    final Node anchor = result.nodes.get(key(insert, "insertPositionNodeKey"));
    if (anchor == null) {
      return false;
    }
    final Node node = after.nodes.get(key(insert, "nodeKey"));
    if ("asFirstChild".equals(insert.get("insertPosition").getAsString())) {
      anchor.add(0, result.copy(node, Set.of()));
    } else {
      require(anchor.parent != null, "no sibling of the document: " + insert);
      anchor.parent.add(anchor.parent.children.indexOf(anchor) + 1, result.copy(node, Set.of()));
    }
    return true;
  }

  private static long key(final JsonObject payload, final String name) {
    return payload.get(name).getAsLong();
  }

  private static void require(final boolean holds, final String message) {
    if (!holds) {
      throw new AssertionError(message);
    }
  }
}
