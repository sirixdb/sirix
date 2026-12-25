package io.sirix.service.validtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.axis.DescendantAxis;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads stored JSON through the plain cursor, for tests: the value as a tree, and the node key of
 * every member and element by its JSON Pointer.
 */
final class StoredJson {
  private static final JsonNodeFactory NODES = JsonNodeFactory.withExactBigDecimals(true);
  private static final JsonMapper MAPPER =
      JsonMapper.builder().nodeFactory(NODES).enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).build();

  private StoredJson() {}

  /** The tree of a JSON text; numbers keep the way they are written. */
  static JsonNode parse(final String json) {
    try {
      return MAPPER.readTree(json);
    } catch (final JsonProcessingException e) {
      throw new IllegalArgumentException(json, e);
    }
  }

  /** The value below {@code nodeKey}; refuses an object with a repeated name. */
  static JsonNode read(final JsonNodeReadOnlyTrx rtx, final long nodeKey) {
    return read(rtx, nodeKey, "", null);
  }

  /** The value below {@code nodeKey}, with the node key of everything in it added to {@code keys}. */
  static JsonNode read(final JsonNodeReadOnlyTrx rtx, final long nodeKey, final String pointer,
      final @Nullable Map<String, Long> keys) {
    if (!rtx.moveTo(nodeKey)) {
      throw new IllegalArgumentException("no node " + nodeKey);
    }
    if (keys != null) {
      keys.put(pointer, nodeKey);
    }
    if (rtx.isObject()) {
      final ObjectNode object = NODES.objectNode();
      for (long child = rtx.getFirstChildKey(); rtx.moveTo(child); child = rtx.getRightSiblingKey()) {
        final String name = rtx.getName().getLocalName();
        final JsonNode value = read(rtx, child, pointer + "/" + name.replace("~", "~0").replace("/", "~1"), keys);
        if (object.replace(name, value) != null) {
          throw new IllegalStateException("repeated name " + name);
        }
        rtx.moveTo(child);
      }
      return object;
    }
    if (rtx.isArray()) {
      final ArrayNode array = NODES.arrayNode();
      for (long child = rtx.getFirstChildKey(); rtx.moveTo(child); child = rtx.getRightSiblingKey()) {
        array.add(read(rtx, child, pointer + "/" + array.size(), keys));
        rtx.moveTo(child);
      }
      return array;
    }
    if (rtx.isStringValue()) {
      return NODES.textNode(rtx.getValue());
    }
    if (rtx.isNumberValue()) {
      return parse(rtx.getNumberValue().toString());
    }
    return rtx.isBooleanValue()
        ? NODES.booleanNode(rtx.getBooleanValue())
        : NODES.nullNode();
  }

  /** The node key of the value at a JSON Pointer below {@code nodeKey}. */
  static long key(final JsonNodeReadOnlyTrx rtx, final long nodeKey, final String pointer) {
    final Map<String, Long> keys = new HashMap<>();
    read(rtx, nodeKey, "", keys);
    final Long key = keys.get(pointer);
    if (key == null) {
      throw new IllegalArgumentException("nothing at " + pointer);
    }
    return key;
  }

  /** The node keys of the children of {@code nodeKey}, in order. */
  static List<Long> childKeys(final JsonNodeReadOnlyTrx rtx, final long nodeKey) {
    final List<Long> keys = new ArrayList<>();
    rtx.moveTo(nodeKey);
    for (long child = rtx.getFirstChildKey(); rtx.moveTo(child); child = rtx.getRightSiblingKey()) {
      keys.add(child);
    }
    return keys;
  }

  /** Every node of the document with its key, kind, name and value, repeated names included. */
  static String readLoosely(final JsonNodeReadOnlyTrx rtx) {
    final StringBuilder nodes = new StringBuilder();
    final long cursor = rtx.getNodeKey();
    rtx.moveToDocumentRoot();
    for (final DescendantAxis axis = new DescendantAxis(rtx); axis.hasNext();) {
      nodes.append(axis.nextLong())
           .append(' ')
           .append(rtx.getKind())
           .append(' ')
           .append(rtx.getName())
           .append(' ')
           .append(rtx.getValue())
           .append('\n');
    }
    rtx.moveTo(cursor);
    return nodes.toString();
  }
}
