package io.sirix.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.vector.VectorIndexMetadataNode;
import io.sirix.index.vector.VectorNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.json.NumberNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.node.json.StringNode;
import io.sirix.node.xml.AttributeNode;
import io.sirix.node.xml.CommentNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.node.xml.PINode;
import io.sirix.node.xml.TextNode;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-246 for the lengths and the numbers of entries inside a record: each one is compared with the
 * bytes that remain of the record before anything is allocated by it, and the refusal names it.
 */
@Verifies("FMT-246")
final class StoredLengthConformanceTest {

  private static final ResourceConfiguration CONFIG =
      ResourceConfiguration.newBuilder("lengths").buildPathStatistics(true).build();
  private static final LongHashFunction HASH = CONFIG.nodeHashFunction;

  /** Shorter than 64 bytes, so that its length takes one byte in every encoding. */
  private static final byte[] VALUE = "a value of thirty-two characters".getBytes(StandardCharsets.UTF_8);
  private static final BigInteger NUMBER = new BigInteger("-123456789012345678901234567890");
  private static final long KEY = 13;

  /** How a length is written. */
  private enum Form {
    SIGNED_VARINT, VARINT, INT
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(value = NodeKind.class,
      names = {"TEXT", "COMMENT", "PROCESSING_INSTRUCTION", "ATTRIBUTE", "STRING_VALUE", "OBJECT_NAMED_STRING"})
  @DisplayName("the length of a value is compared with the bytes behind it")
  void valueLengths(final NodeKind kind) {
    final byte[] image = image(record(kind));
    final int length = indexOf(image, VALUE) - 1;
    refuseEach(image, length, Form.SIGNED_VARINT, 1, "value", source -> deserialize(kind, source));
    refuseEach(image, length, Form.SIGNED_VARINT, 1, "value", source -> readInto(kind, source));
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(value = NodeKind.class, names = {"NUMBER_VALUE", "OBJECT_NAMED_NUMBER"})
  @DisplayName("the length of an arbitrary-precision number is compared with the bytes behind it")
  void numberLengths(final NodeKind kind) {
    for (final Number number : new Number[] {NUMBER, new BigDecimal(NUMBER, 7)}) {
      final byte[] image = image(kind == NodeKind.NUMBER_VALUE
          ? new NumberNode(KEY, 11, 2, 3, 17, 15, 0, number, HASH, (byte[]) null)
          : new ObjectNamedNumberNode(KEY, 11, 17, 15, 5, 6, 2, 3, 0, number, HASH, (byte[]) null));
      final int length = indexOf(image, NUMBER.toByteArray()) - 1;
      refuseEach(image, length, Form.VARINT, 1, "number", source -> deserialize(kind, source));
      refuseEach(image, length, Form.VARINT, 1, "number", source -> readInto(kind, source));
    }
  }

  @Test
  @DisplayName("the numbers of attributes and namespaces of an element are compared with the bytes behind them")
  void elementCounts() {
    // The keys of three attributes and two namespaces are the last bytes: 3, a, a, a, 2, n, n.
    final byte[] image = image(new ElementNode(KEY, 11, 2, 3, 17, 15, -1, -1, 0, 0, 0, 19, 23, 29, 31, HASH,
        (byte[]) null, LongArrayList.of(14, 15, 16), LongArrayList.of(12, 11), new QNm("urn:test", "p", "e")));
    final int namespaces = image.length - 3;
    final int attributes = namespaces - 4;
    assertEquals(6, image[attributes]);
    assertEquals(4, image[namespaces]);
    for (final Consumer<BytesIn<?>> read : Arrays.<Consumer<BytesIn<?>>>asList(
        source -> deserialize(NodeKind.ELEMENT, source), source -> readInto(NodeKind.ELEMENT, source))) {
      refuseEach(image, attributes, Form.SIGNED_VARINT, 1, "attributes", read);
      refuseEach(image, namespaces, Form.SIGNED_VARINT, 1, "namespaces", read);
    }
  }

  @Test
  @DisplayName("the length of a symbol table is compared with the bytes behind it")
  void symbolTableLength() {
    final byte[] image = image(new FsstSymbolTableNode(KEY, VALUE));
    refuseEach(image, indexOf(image, VALUE) - Integer.BYTES, Form.INT, 1, "",
        source -> deserialize(NodeKind.FSST_SYMBOL_TABLE, source));
  }

  @Test
  @DisplayName("the dimension of a vector and its numbers of neighbours are compared with the bytes behind them")
  void vectorCounts() {
    final byte[] image = image(new VectorNode(KEY, KEY + 1, new float[] {1.5f, 2.5f, 3.5f}, 0,
        new long[][] {{4, 9}}, new int[] {2}, 1, false));
    // Version, document key, dimension, three floats, layer, number of neighbours.
    final int dimension = 2;
    final int neighbours = dimension + 1 + 3 * Float.BYTES + 1;
    assertEquals(3, image[dimension]);
    assertEquals(2, image[neighbours]);
    refuseEach(image, dimension, Form.VARINT, Float.BYTES, "vector",
        source -> deserialize(NodeKind.VECTOR_NODE, source));
    refuseEach(image, neighbours, Form.VARINT, 1, "neighbours", source -> deserialize(NodeKind.VECTOR_NODE, source));
  }

  @Test
  @DisplayName("the length of the name of a distance is compared with the bytes behind it")
  void distanceTypeLength() {
    final byte[] image = image(new VectorIndexMetadataNode(KEY, 4, 1, 3, "COSINE", 7, 1));
    refuseEach(image, indexOf(image, "COSINE".getBytes(StandardCharsets.UTF_8)) - 1, Form.VARINT, 1, "distance type",
        source -> deserialize(NodeKind.VECTOR_INDEX_METADATA, source));
  }

  @Test
  @DisplayName("the length of a joined history is compared with the bytes behind it")
  void joinedHistoryLength() {
    // Form, length, length of the own list, and one byte of it.
    final byte[] image = {RevisionReferencesNode.JOINED_FORM, 3, 0, 0, 0, 1, 0, 7};
    for (final int length : new int[] {4, Integer.MAX_VALUE, 1, 0, -1, Integer.MIN_VALUE}) {
      final byte[] changed = replace(image, 1, Form.INT, length);
      assertRefused("joined history", () -> deserialize(NodeKind.REVISION_REFERENCES_NODE, input(changed)));
    }
  }

  @Property
  @Label("a length is accepted exactly when it is not negative and not above what remains")
  void lengthsAgainstPlainArithmetic(@ForAll final long length, @ForAll @IntRange final int remaining,
      @ForAll final byte nearby) {
    for (final long stored : new long[] {length, (long) remaining + nearby, nearby}) {
      final boolean fits = stored >= 0 && stored <= remaining;
      if (fits) {
        assertEquals(stored, StoredLength.require(stored, remaining, "part"));
      } else {
        assertRefused("part", () -> StoredLength.require(stored, remaining, "part"));
      }
    }
  }

  @Property
  @Label("a number of entries is accepted exactly when the smallest entries fit into what remains")
  void entriesAgainstPlainArithmetic(@ForAll final long count, @ForAll @IntRange(min = 1, max = 16) final int size,
      @ForAll @IntRange final int remaining, @ForAll final byte nearby) {
    for (final long stored : new long[] {count, remaining / size + nearby, nearby}) {
      final boolean fits = stored >= 0
          && BigInteger.valueOf(stored).multiply(BigInteger.valueOf(size)).compareTo(BigInteger.valueOf(remaining)) <= 0;
      if (fits) {
        assertEquals(stored, StoredLength.requireEntries(stored, size, remaining, "parts"));
      } else {
        assertRefused("parts", () -> StoredLength.requireEntries(stored, size, remaining, "parts"));
      }
    }
  }

  /** The intact record is read; every length that cannot be right is refused by the name of its field. */
  private static void refuseEach(final byte[] image, final int position, final Form form, final int entryBytes,
      final String field, final Consumer<BytesIn<?>> read) {
    read.accept(input(image));
    final int width = form == Form.INT
        ? Integer.BYTES
        : 1;
    final int remaining = image.length - position - width;
    for (final long stored : new long[] {remaining / entryBytes + 1, Integer.MAX_VALUE, -1, Integer.MIN_VALUE}) {
      if (stored < 0 && form == Form.VARINT) {
        continue; // This form has no sign.
      }
      final byte[] changed = replace(image, position, form, stored);
      assertRefused(field, () -> read.accept(input(changed)));
    }
    if (form == Form.VARINT) {
      // One bit above an int: cut to 32 bits it would be the right length again.
      final byte[] changed = replace(image, position, form, (1L << 32) + image[position]);
      assertRefused(field, () -> read.accept(input(changed)));
    }
  }

  private static void assertRefused(final String field, final Executable read) {
    final IllegalStateException refusal = assertThrows(IllegalStateException.class, read);
    assertTrue(refusal.getMessage().contains(field), refusal.getMessage());
  }

  private static byte[] replace(final byte[] image, final int position, final Form form, final long stored) {
    final byte[] number = switch (form) {
      case SIGNED_VARINT -> varint((stored << 1 ^ stored >> 63) & 0xFFFF_FFFFL);
      case VARINT -> varint(stored);
      case INT -> ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt((int) stored).array();
    };
    final int width = form == Form.INT
        ? Integer.BYTES
        : 1;
    return ByteBuffer.allocate(image.length - width + number.length)
                     .put(image, 0, position)
                     .put(number)
                     .put(image, position + width, image.length - position - width)
                     .array();
  }

  private static byte[] varint(final long number) {
    final byte[] bytes = new byte[10];
    int length = 0;
    long rest = number;
    while (rest >>> 7 != 0) {
      bytes[length++] = (byte) (rest | 0x80);
      rest >>>= 7;
    }
    bytes[length++] = (byte) rest;
    return Arrays.copyOf(bytes, length);
  }

  private static int indexOf(final byte[] image, final byte[] part) {
    for (int start = 0; start <= image.length - part.length; start++) {
      if (Arrays.equals(image, start, start + part.length, part, 0, part.length)) {
        return start;
      }
    }
    throw new AssertionError("the image does not hold the bytes");
  }

  private static byte[] image(final DataRecord record) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    ((NodeKind) record.getKind()).serialize(sink, record, CONFIG);
    return sink.bytesForRead().toByteArray();
  }

  private static BytesIn<?> input(final byte[] image) {
    return Bytes.wrapForRead(image);
  }

  private static DataRecord deserialize(final NodeKind kind, final BytesIn<?> source) {
    return kind.deserialize(source, KEY, null, CONFIG);
  }

  private static DataRecord record(final NodeKind kind) {
    return switch (kind) {
      case TEXT -> new TextNode(KEY, 11, 2, 3, 17, 15, 0, VALUE, false, HASH, (byte[]) null);
      case COMMENT -> new CommentNode(KEY, 11, 2, 3, 17, 15, 0, VALUE, false, HASH, (byte[]) null);
      case PROCESSING_INSTRUCTION -> new PINode(KEY, 11, 2, 3, 17, 15, -1, -1, 0, 0, 0, 19, 23, 29, 31, VALUE, false,
          HASH, (byte[]) null, new QNm("urn:test", "p", "pi"));
      case ATTRIBUTE -> new AttributeNode(KEY, 11, 2, 3, 19, 23, 29, 31, 0, VALUE, HASH, (byte[]) null,
          new QNm("urn:test", "p", "a"));
      case STRING_VALUE -> new StringNode(KEY, 11, 2, 3, 17, 15, 0, VALUE, HASH, (byte[]) null);
      case OBJECT_NAMED_STRING ->
        new ObjectNamedStringNode(KEY, 11, 17, 15, 5, 6, 2, 3, 0, VALUE, HASH, (byte[]) null);
      default -> throw new AssertionError(kind);
    };
  }

  /** Read through one of the objects that are used again for each record, up to the last field. */
  private static void readInto(final NodeKind kind, final BytesIn<?> source) {
    switch (kind) {
      case TEXT -> {
        final TextNode node = new TextNode(KEY, HASH);
        node.readFrom(source, KEY, null, HASH, CONFIG);
        assertArrayEquals(VALUE, node.getRawValue());
      }
      case COMMENT -> {
        final CommentNode node = new CommentNode(KEY, HASH);
        node.readFrom(source, KEY, null, HASH, CONFIG);
        assertArrayEquals(VALUE, node.getRawValue());
      }
      case PROCESSING_INSTRUCTION -> {
        final PINode node = new PINode(KEY, HASH);
        node.readFrom(source, KEY, null, HASH, CONFIG);
        assertArrayEquals(VALUE, node.getRawValue());
      }
      case ATTRIBUTE -> {
        final AttributeNode node = new AttributeNode(KEY, HASH);
        node.readFrom(source, KEY, null, HASH, CONFIG);
        assertArrayEquals(VALUE, node.getRawValue());
      }
      case STRING_VALUE -> {
        final StringNode node = new StringNode(KEY, HASH);
        node.readFrom(source, KEY, null, HASH, CONFIG);
        assertArrayEquals(VALUE, node.getRawValue());
      }
      case OBJECT_NAMED_STRING -> {
        final ObjectNamedStringNode node = new ObjectNamedStringNode(KEY, HASH);
        node.readFrom(source, KEY, null, HASH, CONFIG);
        assertArrayEquals(VALUE, node.getRawValue());
      }
      case NUMBER_VALUE -> {
        final NumberNode node = new NumberNode(KEY, HASH);
        node.readFrom(source, KEY, null, HASH, CONFIG);
        node.getValue();
      }
      case OBJECT_NAMED_NUMBER -> {
        final ObjectNamedNumberNode node = new ObjectNamedNumberNode(KEY, HASH);
        node.readFrom(source, KEY, null, HASH, CONFIG);
        node.getValue();
      }
      case ELEMENT -> {
        final ElementNode node = new ElementNode(KEY, HASH);
        node.readFrom(source, KEY, null, HASH, CONFIG);
        assertEquals(3, node.getAttributeCount());
        assertEquals(2, node.getNamespaceCount());
      }
      default -> throw new AssertionError(kind);
    }
  }
}
