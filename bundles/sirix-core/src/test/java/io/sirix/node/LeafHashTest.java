package io.sirix.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.json.BooleanNode;
import io.sirix.node.json.NullNode;
import io.sirix.node.json.NumberNode;
import io.sirix.node.json.StringNode;
import io.sirix.node.xml.AttributeNode;
import io.sirix.node.xml.CommentNode;
import io.sirix.node.xml.PINode;
import io.sirix.node.xml.TextNode;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/** TXN-909 clause 3: a leaf's hash is derived from its present fields in every representation. */
final class LeafHashTest {
  private static final ResourceConfiguration CONFIG =
      ResourceConfiguration.newBuilder("leaves").hashKind(HashType.ROLLING).build();
  private static final ResourceConfiguration STRING_WIRE =
      ResourceConfiguration.newBuilder("string-wire").hashKind(HashType.NONE).build();

  @ParameterizedTest
  @EnumSource(value = NodeKind.class, names = {"TEXT", "COMMENT", "PROCESSING_INSTRUCTION", "ATTRIBUTE", "STRING_VALUE",
      "NUMBER_VALUE", "BOOLEAN_VALUE", "NULL_VALUE"})
  void hashesFollowFieldsAndCannotBeOverridden(final NodeKind kind) {
    final Node node = create(kind, CONFIG.nodeHashFunction);
    final FlyweightNode flyweight = (FlyweightNode) node;
    try (final var bytes = Bytes.elasticHeapByteBuffer()) {
      final long original = node.computeHash(bytes);
      assertEquals(original, node.getHash(), "the constructor's hash argument cannot override the own hash");
      node.setHash(~original);
      assertEquals(original, node.getHash(), "setHash cannot override the current fields");
      node.setParentKey(12);
      final long changed = node.computeHash(bytes);
      assertNotEquals(original, changed);
      assertEquals(changed, node.getHash());
      final Node snapshot = (Node) flyweight.toSnapshot();
      assertEquals(kind, snapshot.getKind());
      assertEquals(13, snapshot.getNodeKey());
      assertEquals(12, snapshot.getParentKey());
      assertEquals(2, snapshot.getPreviousRevisionNumber());
      assertEquals(3, snapshot.getLastModifiedRevisionNumber());
      node.setParentKey(11);
      assertEquals(changed, snapshot.getHash(), "a snapshot keeps its own inputs independently");
      if (node instanceof ValueNode value) {
        value.setRawValue("changed".getBytes(StandardCharsets.UTF_8));
        assertArrayEquals("old".getBytes(StandardCharsets.UTF_8), ((ValueNode) snapshot).getRawValue());
        assertNotEquals(original, node.getHash());
      }

      final long beforeBinding = node.computeHash(bytes);
      final MemorySegment page = MemorySegment.ofArray(new byte[4096]);
      flyweight.serializeToHeap(page, 0);
      flyweight.bind(page, 0, 13, 0);
      assertEquals(beforeBinding, node.getHash());
      if (node instanceof StructNode structural) {
        structural.setLeftSiblingKey(14);
        assertEquals(14, structural.getLeftSiblingKey());
      } else {
        ((NameNode) node).setLocalNameKey(30);
        assertEquals(30, ((NameNode) node).getLocalNameKey());
      }
      final long rebound = node.computeHash(bytes);
      assertNotEquals(beforeBinding, rebound);
      node.setHash(beforeBinding);
      assertEquals(rebound, node.getHash());
      assertEquals(rebound, ((Node) flyweight.toSnapshot()).getHash());
      flyweight.unbind();
      assertFalse(flyweight.isBound());
      assertEquals(rebound, node.getHash());

      bytes.clear();
      kind.serialize(bytes, node, CONFIG);
      final byte[] wire = bytes.toByteArray();
      final Node decoded = (Node) kind.deserialize(Bytes.wrapForRead(wire), 13, null, CONFIG);
      assertEquals(rebound, decoded.getHash(), "wire decoding reports the same current own hash");
      final Node reused = create(kind, CONFIG.nodeHashFunction);
      reused.setHash(~rebound);
      read(reused, Bytes.wrapForRead(wire));
      assertEquals(rebound, reused.getHash(), "singleton decoding replaces all hash inputs");
      assertEquals(rebound, ((Node) ((FlyweightNode) reused).toSnapshot()).getHash());
    }
  }

  @ParameterizedTest
  @EnumSource(value = NodeKind.class, names = {"TEXT", "COMMENT", "PROCESSING_INSTRUCTION", "ATTRIBUTE", "STRING_VALUE",
      "NUMBER_VALUE", "BOOLEAN_VALUE", "NULL_VALUE"})
  void aLeafWithoutAHashFunctionReportsZero(final NodeKind kind) {
    final Node node = create(kind, null);
    assertEquals(0, node.getHash());
    node.setHash(99);
    assertEquals(0, node.getHash());
    assertEquals(0, ((Node) ((FlyweightNode) node).toSnapshot()).getHash());
  }

  private static Node create(final NodeKind kind, final LongHashFunction function) {
    final byte[] value = "old".getBytes(StandardCharsets.UTF_8);
    return switch (kind) {
      case TEXT -> new TextNode(13, 11, 2, 3, 17, 15, 99, value, false, function, (byte[]) null);
      case COMMENT -> new CommentNode(13, 11, 2, 3, 17, 15, 99, value, false, function, (byte[]) null);
      case PROCESSING_INSTRUCTION -> new PINode(13, 11, 2, 3, 17, 15, -1, -1, 0, 0, 99, 19, 23, 29, 31, value, false,
          function, (byte[]) null, new QNm("urn:test", "p", "pi"));
      case ATTRIBUTE -> new AttributeNode(13, 11, 2, 3, 19, 23, 29, 31, 99, value, function, (byte[]) null,
          new QNm("urn:test", "p", "attribute"));
      case STRING_VALUE -> new StringNode(13, 11, 2, 3, 17, 15, 99, value, function, (byte[]) null);
      case NUMBER_VALUE -> new NumberNode(13, 11, 2, 3, 17, 15, 99, 42L, function, (byte[]) null);
      case BOOLEAN_VALUE -> new BooleanNode(13, 11, 2, 3, 17, 15, 99, true, function, (byte[]) null);
      case NULL_VALUE -> new NullNode(13, 11, 2, 3, 17, 15, 99, function, (byte[]) null);
      default -> throw new AssertionError(kind);
    };
  }

  private static void read(final Node node, final BytesIn<?> source) {
    switch (node) {
      case TextNode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, CONFIG);
      case CommentNode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, CONFIG);
      case PINode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, CONFIG);
      case AttributeNode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, CONFIG);
      case StringNode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, STRING_WIRE);
      case NumberNode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, CONFIG);
      case BooleanNode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, CONFIG);
      case NullNode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, CONFIG);
      default -> throw new AssertionError(node.getKind());
    }
  }
}
