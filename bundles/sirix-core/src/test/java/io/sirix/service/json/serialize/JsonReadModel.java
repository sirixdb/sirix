package io.sirix.service.json.serialize;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The answer REST-224 gives a read of a stored JSON document, derived from the text of the document
 * alone: no engine class is asked. The core, CLI and REST tests hold the answers they receive
 * against it.
 *
 * <p>
 * A freshly imported document numbers its nodes in document order from 1; a member is one node. An
 * edited one is modelled by its text and the keys its nodes have, in document order. Of the
 * metadata only {@code nodeKey} is compared; REST-215 and REST-222 own the other fields.
 */
public final class JsonReadModel {

  /** The documents of the REST-224 tables: small, and rich in empty containers. */
  public static final List<String> DOCUMENTS = List.of("{}", "[]", "{\"a\":{}}", "{\"a\":[]}", "[{}]", "[[]]",
      "{\"k0\":1}", "[7]", "[{},[],{\"a\":{}},1]", "{\"e\":{},\"m\":1,\"n\":\"x\"}", "{\"m\":1,\"e\":{},\"n\":\"x\"}",
      "{\"m\":1,\"n\":\"x\",\"e\":{}}", "{\"e\":[],\"m\":1,\"n\":\"x\"}", "{\"m\":1,\"e\":[],\"n\":\"x\"}",
      "{\"m\":1,\"n\":\"x\",\"e\":[]}", "[{},1,2]", "[1,{},2]", "[1,2,{}]", "[[],1,2]", "[1,[],2]", "[1,2,[]]",
      "{\"a\":{\"b\":{\"c\":{}}}}", "[[[]],{\"a\":[{}]}]", "{\"a\":{},\"b\":{}}", "{\"a\":[{\"b\":true},null],\"c\":2}",
      "[{\"a\":1},2,3]", "1", "-2.5", "\"text\"", "true", "null");

  private static final ObjectMapper MAPPER = JsonMapper.builder()
                                                       .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
                                                       .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                                                       .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                                                       .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                                                       .build();

  private static final JsonNodeFactory JSON = MAPPER.getNodeFactory();

  /** The {@code withMetaData} modes. */
  public enum Metadata {
    NONE(null), NODE_KEY("nodeKey"), NODE_KEY_AND_CHILD_COUNT("nodeKeyAndChildCount"), FULL("true");

    private final String parameter;

    Metadata(final String parameter) {
      this.parameter = parameter;
    }
  }

  /**
   * The parameters of one read, named as REST names them. {@code null} leaves a parameter out;
   * {@code nodeId} 0 addresses the whole document.
   */
  public record Read(Metadata withMetaData, long nodeId, Long maxLevel, Long maxChildren, Long numberOfNodes,
      boolean prettyPrint, Integer nextTopLevelNodes, Long startNodeKey) {

    /** A read of a whole document or subtree. */
    public static Read of(final Metadata withMetaData, final long nodeId, final Long maxLevel, final Long maxChildren,
        final Long numberOfNodes, final boolean prettyPrint) {
      return new Read(withMetaData, nodeId, maxLevel, maxChildren, numberOfNodes, prettyPrint, null, null);
    }

    /** The same read of one page of records: the first page when {@code cursor} is {@code null}. */
    public Read page(final int records, final Long cursor) {
      return new Read(withMetaData, nodeId, maxLevel, maxChildren, numberOfNodes, prettyPrint, records, cursor);
    }

    /** The query string of the REST request. */
    public String queryString() {
      final StringJoiner query = new StringJoiner("&");
      if (withMetaData != Metadata.NONE) {
        query.add("withMetaData=" + withMetaData.parameter);
      }
      if (nodeId != 0) {
        query.add("nodeId=" + nodeId);
      }
      if (prettyPrint) {
        query.add("prettyPrint=true");
      }
      add(query, "maxLevel", maxLevel);
      add(query, "maxChildren", maxChildren);
      add(query, "numberOfNodes", numberOfNodes);
      add(query, "nextTopLevelNodes", nextTopLevelNodes);
      add(query, "startNodeKey", startNodeKey);
      return query.toString();
    }

    private static void add(final StringJoiner query, final String name, final Number value) {
      if (value != null) {
        query.add(name + "=" + value);
      }
    }
  }

  private static final class Node {
    private final long key;
    private final String name;
    private final JsonNode stored;
    private final Node parent;
    private final List<Node> children = new ArrayList<>();

    private Node(final long key, final String name, final JsonNode stored, final Node parent) {
      this.key = key;
      this.name = name;
      this.stored = stored;
      this.parent = parent;
    }

    /** What the node counts against {@code numberOfNodes}: a name and its value are two. */
    private int count() {
      return name == null
          ? 1
          : 2;
    }
  }

  /** Every node by its key, in document order; 0 is the document itself. */
  private final Map<Long, Node> nodes = new LinkedHashMap<>();

  /** @param document the JSON text that was imported as the first revision of a resource */
  public JsonReadModel(final String document) {
    this(document, LongStream.iterate(1, key -> key + 1).iterator());
  }

  /**
   * @param document the JSON text a revision holds
   * @param keys the keys its nodes have, in document order
   */
  public JsonReadModel(final String document, final Iterator<Long> keys) {
    final Node root = new Node(0, null, JSON.arrayNode(), null);
    nodes.put(0L, root);
    add(null, parse(document), root, keys);
  }

  private void add(final String name, final JsonNode stored, final Node parent, final Iterator<Long> keys) {
    final Node node = new Node(keys.next(), name, stored, parent);
    nodes.put(node.key, node);
    parent.children.add(node);
    if (stored.isObject()) {
      stored.properties().forEach(member -> add(member.getKey(), member.getValue(), node, keys));
    } else {
      stored.forEach(element -> add(null, element, node, keys));
    }
  }

  /** The keys of all nodes, the document's 0 included, in document order. */
  public List<Long> keys() {
    return List.copyOf(nodes.keySet());
  }

  /**
   * The number of nodes below the document; in a fresh import they have the keys 1 to this number.
   */
  public int size() {
    return nodes.size() - 1;
  }

  /** The keys of the children of a node, in document order. */
  public List<Long> childrenOf(final long nodeKey) {
    return node(nodeKey).children.stream().map(child -> child.key).toList();
  }

  /** @throws AssertionError if REST-224 does not give this read this answer */
  public void check(final Read read, final String answer) {
    final JsonNode parsed;
    try {
      parsed = parse(answer);
    } catch (final IllegalArgumentException e) {
      throw new AssertionError(describe(read) + " is not valid JSON: " + answer, e);
    }
    final JsonNode expected = answer(read);
    final JsonNode actual = read.withMetaData == Metadata.NONE
        ? parsed
        : withNodeKeysOnly(parsed);
    if (!expected.equals(actual)) {
      throw new AssertionError(describe(read) + "\n  expected " + expected + "\n  but was  " + actual);
    }
    if (read.prettyPrint && read.nextTopLevelNodes == null) {
      checkLayout(answer);
    }
  }

  /**
   * @throws AssertionError if the white space of a pretty-printed answer is not the one of REST-224
   */
  public static void checkLayout(final String answer) {
    assertEquals(layout(withoutWhiteSpace(answer)), answer);
  }

  /** Lays out a JSON text without white space as REST-224 states it for {@code prettyPrint}. */
  private static String layout(final String compact) {
    final var laidOut = new StringBuilder();
    int depth = 0;
    boolean inString = false;
    for (int i = 0; i < compact.length(); i++) {
      final char character = compact.charAt(i);
      if (inString || character == '"') {
        laidOut.append(character);
        if (character == '\\') {
          laidOut.append(compact.charAt(++i));
        } else if (character == '"') {
          inString = !inString;
        }
      } else if (character == '{' || character == '[') {
        laidOut.append(character);
        if (compact.charAt(i + 1) == character + 2) {
          laidOut.append(compact.charAt(++i));
        } else {
          line(laidOut, ++depth);
        }
      } else if (character == '}' || character == ']') {
        line(laidOut, --depth);
        laidOut.append(character);
      } else if (character == ',') {
        laidOut.append(character);
        line(laidOut, depth);
      } else {
        laidOut.append(character == ':'
            ? ": "
            : character);
      }
    }
    return laidOut.toString();
  }

  private static void line(final StringBuilder laidOut, final int depth) {
    laidOut.append('\n').repeat("  ", depth);
  }

  private static String withoutWhiteSpace(final String answer) {
    final var compact = new StringBuilder();
    boolean inString = false;
    for (int i = 0; i < answer.length(); i++) {
      final char character = answer.charAt(i);
      if (inString && character == '\\') {
        compact.append(character).append(answer.charAt(++i));
        continue;
      }
      if (character == '"') {
        inString = !inString;
      }
      if (inString || !Character.isWhitespace(character)) {
        compact.append(character);
      }
    }
    return compact.toString();
  }

  private String describe(final Read read) {
    return nodes.get(0L).children.getFirst().stored + " read with [" + read.queryString() + "]";
  }

  private Node node(final long nodeKey) {
    return nodes.get(nodeKey);
  }

  private JsonNode answer(final Read read) {
    final Node addressed = read.nodeId == 0
        ? node(0).children.getFirst()
        : node(read.nodeId);
    if (read.nextTopLevelNodes == null) {
      return new Extent(read).write(addressed);
    }
    if (read.startNodeKey != null && read.startNodeKey > 0) {
      return nextPage(read);
    }
    final boolean scalar = addressed.stored.isValueNode();
    final List<Node> records = scalar
        ? List.of(addressed)
        : addressed.children;
    if (read.withMetaData != Metadata.NONE) {
      return wrap(addressed, records(read, records));
    }
    if (scalar) {
      return new Extent(read).write(addressed);
    }
    final ArrayNode page = records(read, records);
    JsonNode container = page;
    if (addressed.stored.isObject()) {
      final ObjectNode members = JSON.objectNode();
      page.forEach(member -> members.setAll((ObjectNode) member));
      container = members;
    }
    return named(addressed, container);
  }

  private JsonNode nextPage(final Read read) {
    if (read.startNodeKey == read.nodeId) {
      return JSON.objectNode().set("value", JSON.arrayNode());
    }
    final Node last = node(read.startNodeKey);
    final List<Node> siblings = last.parent.children;
    final ArrayNode page = records(read, siblings.subList(siblings.indexOf(last) + 1, siblings.size()));
    return read.withMetaData == Metadata.NONE
        ? JSON.objectNode().set("value", page)
        : wrap(last.parent, page);
  }

  private static ArrayNode records(final Read read, final List<Node> nodes) {
    final ArrayNode page = JSON.arrayNode();
    nodes.stream().limit(read.nextTopLevelNodes).forEach(node -> page.add(new Extent(read).write(node)));
    return page;
  }

  private static JsonNode named(final Node node, final JsonNode value) {
    return node.name == null
        ? value
        : JSON.objectNode().set(node.name, value);
  }

  private static JsonNode wrap(final Node node, final JsonNode value) {
    final ObjectNode wrapped = JSON.objectNode();
    if (node.name != null) {
      wrapped.put("key", node.name);
    }
    wrapped.set("metadata", JSON.objectNode().set("nodeKey", key(node.key)));
    wrapped.set("value", value);
    return wrapped;
  }

  /** What the limits of a read leave of one subtree. */
  private static final class Extent {
    private final boolean metadata;
    private final long maxLevel;
    private final long maxChildren;
    private long nodesLeft;

    private Extent(final Read read) {
      metadata = read.withMetaData != Metadata.NONE;
      maxLevel = limit(read.maxLevel);
      maxChildren = limit(read.maxChildren);
      nodesLeft = limit(read.numberOfNodes);
    }

    private static long limit(final Long value) {
      return value == null || value < 1
          ? Long.MAX_VALUE
          : value;
    }

    /** The addressed node: always written, on level 1. */
    private JsonNode write(final Node node) {
      nodesLeft -= node.count();
      return written(node, 1);
    }

    private JsonNode written(final Node node, final long level) {
      final JsonNode value = node.stored.isValueNode()
          ? node.stored
          : container(node, level);
      return metadata
          ? wrap(node, value)
          : named(node, value);
    }

    private JsonNode container(final Node node, final long level) {
      final boolean object = node.stored.isObject();
      final ArrayNode elements = JSON.arrayNode();
      final ObjectNode members = JSON.objectNode();
      for (int i = 0; level < maxLevel && i < Math.min(node.children.size(), maxChildren); i++) {
        final Node child = node.children.get(i);
        if (child.count() > nodesLeft) {
          // Nothing behind a node that does not fit is written. With metadata a container whose
          // first child does not fit is the exception: only its own children are left out.
          if (!metadata || i > 0) {
            nodesLeft = 0;
          }
          break;
        }
        nodesLeft -= child.count();
        final JsonNode value = written(child, level + 1);
        if (object && !metadata) {
          members.setAll((ObjectNode) value);
        } else {
          elements.add(value);
        }
      }
      return object && elements.isEmpty()
          ? members
          : elements;
    }
  }

  /** The metadata form with {@code nodeKey} as its only metadata field. */
  private static JsonNode withNodeKeysOnly(final JsonNode answer) {
    if (answer.isArray()) {
      final ArrayNode reduced = JSON.arrayNode();
      answer.forEach(element -> reduced.add(withNodeKeysOnly(element)));
      return reduced;
    }
    if (!answer.isObject()) {
      return answer;
    }
    final ObjectNode reduced = JSON.objectNode();
    answer.properties().forEach(member -> {
      if (member.getKey().equals("metadata")) {
        final JsonNode nodeKey = member.getValue().path("nodeKey");
        reduced.set("metadata", JSON.objectNode().set("nodeKey", nodeKey));
      } else {
        reduced.set(member.getKey(), withNodeKeysOnly(member.getValue()));
      }
    });
    return reduced;
  }

  private static JsonNode key(final long nodeKey) {
    return parse(Long.toString(nodeKey));
  }

  private static JsonNode parse(final String json) {
    final JsonNode parsed;
    try {
      parsed = MAPPER.readTree(json);
    } catch (final JsonProcessingException e) {
      throw new IllegalArgumentException(e);
    }
    if (parsed == null || parsed.isMissingNode()) {
      throw new IllegalArgumentException("no JSON value");
    }
    return parsed;
  }
}
