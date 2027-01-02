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
import io.sirix.utils.Compression;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.util.zip.Deflater;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/** TXN-909 clause 3: a leaf's hash is derived from its present fields in every representation. */
final class LeafHashTest {
  private static final ResourceConfiguration CONFIG =
      ResourceConfiguration.newBuilder("leaves").hashType(HashType.ROLLING).build();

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
        // The key of a name is no input: another name can get it (TXN-909 clause 7).
        ((NameNode) node).setLocalNameKey(30);
        assertEquals(30, ((NameNode) node).getLocalNameKey());
        assertEquals(beforeBinding, node.computeHash(bytes));
        node.setParentKey(10);
        assertEquals(10, node.getParentKey());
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

  /**
   * A text, a comment and a processing instruction bound to a page hash the value the page stores,
   * straight from it. The hash must be the one of the same record held in memory, for the lengths at
   * which the stored length changes its width (63 to 64 and 8,191 to 8,192 bytes), for an empty value
   * and for a value stored compressed, which is hashed uncompressed like every other.
   */
  @ParameterizedTest
  @CsvSource({"TEXT,0,false", "TEXT,1,false", "TEXT,63,false", "TEXT,64,false", "TEXT,8191,false", "TEXT,8192,false",
      "TEXT,64,true", "TEXT,8192,true", "COMMENT,0,false", "COMMENT,1,false", "COMMENT,63,false", "COMMENT,64,false",
      "COMMENT,8191,false", "COMMENT,8192,false", "COMMENT,64,true", "COMMENT,8192,true",
      "PROCESSING_INSTRUCTION,0,false", "PROCESSING_INSTRUCTION,1,false", "PROCESSING_INSTRUCTION,63,false",
      "PROCESSING_INSTRUCTION,64,false", "PROCESSING_INSTRUCTION,8191,false", "PROCESSING_INSTRUCTION,8192,false",
      "PROCESSING_INSTRUCTION,64,true", "PROCESSING_INSTRUCTION,8192,true"})
  void aBoundLeafHashesTheValueItsPageStores(final NodeKind kind, final int length, final boolean compressed) {
    final byte[] value = new byte[length];
    for (int i = 0; i < length; i++) {
      value[i] = (byte) ('a' + i % 7);
    }
    try (final var bytes = Bytes.elasticHeapByteBuffer()) {
      final long inMemory = create(kind, CONFIG.nodeHashFunction, value, false).computeHash(bytes);
      final Node bound = bind(create(kind, CONFIG.nodeHashFunction, compressed
          ? Compression.compress(value, Deflater.HUFFMAN_ONLY)
          : value, compressed));
      assertEquals(inMemory, bound.computeHash(bytes), "bound, before the value is read");
      assertEquals(inMemory, bound.getHash());
      assertArrayEquals(value, ((ValueNode) bound).getRawValue());
      assertEquals(inMemory, bound.computeHash(bytes), "bound, after the value is read");
      assertEquals(inMemory, ((Node) ((FlyweightNode) bound).toSnapshot()).getHash());

      if (length > 0) {
        final byte[] other = value.clone();
        other[length - 1]++;
        final Node otherBound = bind(create(kind, CONFIG.nodeHashFunction, other, false));
        assertNotEquals(inMemory, otherBound.computeHash(bytes), "the last stored byte is part of the hash");
        assertEquals(create(kind, CONFIG.nodeHashFunction, other, false).computeHash(bytes),
            otherBound.computeHash(bytes));
      }
    }
  }

  /**
   * The same for a record as a page holds it: behind another record, and with keys far enough apart
   * that every link field before the value takes several bytes. Where the stored value starts depends
   * on both.
   */
  @ParameterizedTest
  @EnumSource(value = NodeKind.class, names = {"TEXT", "COMMENT", "PROCESSING_INSTRUCTION"})
  void aBoundLeafBehindAnotherRecordHashesItsOwnStoredValue(final NodeKind kind) {
    final long nodeKey = 5_000_000_013L;
    final byte[] value = "the value of the second record".getBytes(StandardCharsets.UTF_8);
    try (final var bytes = Bytes.elasticHeapByteBuffer()) {
      final long inMemory = createWithFarLinks(kind, nodeKey, value).computeHash(bytes);
      final MemorySegment page = MemorySegment.ofArray(new byte[16 * 1024]);
      final FlyweightNode first =
          (FlyweightNode) create(kind, CONFIG.nodeHashFunction, "first".getBytes(StandardCharsets.UTF_8), false);
      final int recordBase = first.serializeToHeap(page, 0);
      first.bind(page, 0, 13, 0);
      final Node second = createWithFarLinks(kind, nodeKey, value);
      ((FlyweightNode) second).serializeToHeap(page, recordBase);
      ((FlyweightNode) second).bind(page, recordBase, nodeKey, 1);

      assertEquals(inMemory, second.computeHash(bytes));
      assertEquals(inMemory, second.getHash());
      assertArrayEquals(value, ((ValueNode) second).getRawValue());
      assertEquals(
          create(kind, CONFIG.nodeHashFunction, "first".getBytes(StandardCharsets.UTF_8), false).computeHash(bytes),
          ((Node) first).computeHash(bytes), "the first record still hashes its own value");
    }
  }

  private static Node createWithFarLinks(final NodeKind kind, final long nodeKey, final byte[] value) {
    final LongHashFunction function = CONFIG.nodeHashFunction;
    return switch (kind) {
      case TEXT ->
        new TextNode(nodeKey, 7, 70_000, 90_000, 3_000_000_000L, 40_000, 99, value, false, function, (byte[]) null);
      case COMMENT ->
        new CommentNode(nodeKey, 7, 70_000, 90_000, 3_000_000_000L, 40_000, 99, value, false, function, (byte[]) null);
      case PROCESSING_INSTRUCTION -> new PINode(nodeKey, 7, 70_000, 90_000, 3_000_000_000L, 40_000, -1, -1, 0, 0, 99,
          1_000_000, 70_001, 70_002, 70_003, value, false, function, (byte[]) null, new QNm("urn:test", "p", "pi"));
      default -> throw new AssertionError(kind);
    };
  }

  private static Node bind(final Node node) {
    final FlyweightNode flyweight = (FlyweightNode) node;
    final MemorySegment page = MemorySegment.ofArray(new byte[16 * 1024]);
    flyweight.serializeToHeap(page, 0);
    flyweight.bind(page, 0, 13, 0);
    return node;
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
    return create(kind, function, "old".getBytes(StandardCharsets.UTF_8), false);
  }

  private static Node create(final NodeKind kind, final LongHashFunction function, final byte[] value,
      final boolean compressed) {
    return switch (kind) {
      case TEXT -> new TextNode(13, 11, 2, 3, 17, 15, 99, value, compressed, function, (byte[]) null);
      case COMMENT -> new CommentNode(13, 11, 2, 3, 17, 15, 99, value, compressed, function, (byte[]) null);
      case PROCESSING_INSTRUCTION -> new PINode(13, 11, 2, 3, 17, 15, -1, -1, 0, 0, 99, 19, 23, 29, 31, value,
          compressed, function, (byte[]) null, new QNm("urn:test", "p", "pi"));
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
      case StringNode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, CONFIG);
      case NumberNode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, CONFIG);
      case BooleanNode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, CONFIG);
      case NullNode value -> value.readFrom(source, 13, null, CONFIG.nodeHashFunction, CONFIG);
      default -> throw new AssertionError(node.getKind());
    }
  }
}
