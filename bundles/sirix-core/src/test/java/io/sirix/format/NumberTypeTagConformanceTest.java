/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.NumberTypeTag;
import io.sirix.node.json.NumberNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NodeFieldLayout;
import io.sirix.page.PageLayout;
import io.sirix.settings.Fixed;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.Stream;

import static io.sirix.cache.MemorySegmentAllocator.SIXTYFOUR_KB;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-219: every number payload starts with one tag byte from one table, in the record codec and in
 * the slotted-heap images of {@code NUMBER_VALUE} and {@code OBJECT_NAMED_NUMBER} alike.
 *
 * <p>
 * The expected tags below are written by hand from the requirement's table. They are deliberately
 * not read from {@link NumberTypeTag} or from any encoder under test, so renumbering the code
 * cannot make this test agree with itself.
 */
final class NumberTypeTagConformanceTest {

  /** FMT-219 table, by hand: Double 0, Float 1, Integer 2, Long 3, BigInteger 4, BigDecimal 5. */
  private static final int DOUBLE = 0;
  private static final int FLOAT = 1;
  private static final int INTEGER = 2;
  private static final int LONG = 3;
  private static final int BIG_INTEGER = 4;
  private static final int BIG_DECIMAL = 5;
  /** Not a number type: the fused record's "number lives in the overflow page" descriptor. */
  private static final int OVERFLOW_DESCRIPTOR = 0x7F;

  /**
   * 2^100 written with one fractional digit: binary64 holds the value exactly, while its unscaled
   * form needs fourteen bytes, so both the double and the exact-decimal column decline it.
   */
  private static final BigDecimal EXACT_DOUBLE_WIDE_UNSCALED =
      new BigDecimal("1267650600228229401496703205376.0");

  private static final int CAPACITY = 512;
  private static final long NODE_KEY = 71L;
  private static final long PARENT_KEY = 43L;
  private static final long RIGHT_SIBLING_KEY = 72L;
  private static final long LEFT_SIBLING_KEY = 69L;
  private static final int NAME_KEY = 12_345;
  private static final long PATH_NODE_KEY = 9L;
  private static final int PREVIOUS_REVISION = 3;
  private static final int LAST_MODIFIED_REVISION = 17;
  private static final LongHashFunction HASH = LongHashFunction.xx3();

  static Stream<Arguments> numbers() {
    final BigInteger wide = BigInteger.TWO.pow(64).add(BigInteger.ONE);
    return Stream.of(Arguments.of(0.0d, DOUBLE), Arguments.of(-0.0d, DOUBLE), Arguments.of(1.5d, DOUBLE),
        Arguments.of(Double.NaN, DOUBLE), Arguments.of(Double.POSITIVE_INFINITY, DOUBLE),
        Arguments.of(Double.NEGATIVE_INFINITY, DOUBLE), Arguments.of(Double.MIN_VALUE, DOUBLE),
        Arguments.of(Double.MAX_VALUE, DOUBLE), Arguments.of(-Double.MAX_VALUE, DOUBLE),
        Arguments.of(Double.longBitsToDouble(0x7ff8_0000_0000_1234L), DOUBLE), Arguments.of(0.0f, FLOAT),
        Arguments.of(-0.0f, FLOAT), Arguments.of(2.25f, FLOAT), Arguments.of(Float.NaN, FLOAT),
        Arguments.of(Float.POSITIVE_INFINITY, FLOAT), Arguments.of(Float.NEGATIVE_INFINITY, FLOAT),
        Arguments.of(Float.MIN_VALUE, FLOAT), Arguments.of(Float.MAX_VALUE, FLOAT), Arguments.of(0, INTEGER),
        Arguments.of(-1, INTEGER), Arguments.of(63, INTEGER), Arguments.of(64, INTEGER), Arguments.of(-65, INTEGER),
        Arguments.of(Integer.MIN_VALUE, INTEGER), Arguments.of(Integer.MAX_VALUE, INTEGER), Arguments.of(0L, LONG),
        Arguments.of(-1L, LONG), Arguments.of((long) Integer.MAX_VALUE + 1L, LONG),
        Arguments.of((long) Integer.MIN_VALUE - 1L, LONG), Arguments.of(Long.MIN_VALUE, LONG),
        Arguments.of(Long.MAX_VALUE, LONG), Arguments.of(BigInteger.ZERO, BIG_INTEGER),
        Arguments.of(BigInteger.ONE.negate(), BIG_INTEGER), Arguments.of(wide, BIG_INTEGER),
        Arguments.of(wide.negate(), BIG_INTEGER),
        Arguments.of(BigInteger.valueOf(Long.MIN_VALUE).subtract(BigInteger.ONE), BIG_INTEGER),
        Arguments.of(BigInteger.TWO.pow(1023), BIG_INTEGER),
        Arguments.of(BigInteger.TWO.pow(1023).negate(), BIG_INTEGER),
        Arguments.of(new BigDecimal("-12.5"), BIG_DECIMAL),
        Arguments.of(new BigDecimal(BigInteger.TWO.pow(1023), 300), BIG_DECIMAL),
        Arguments.of(BigDecimal.ZERO, BIG_DECIMAL), Arguments.of(new BigDecimal("19.99"), BIG_DECIMAL),
        Arguments.of(new BigDecimal("-0.000"), BIG_DECIMAL), Arguments.of(new BigDecimal(wide, 7), BIG_DECIMAL),
        Arguments.of(new BigDecimal(wide.negate(), 40), BIG_DECIMAL),
        Arguments.of(new BigDecimal(BigInteger.ONE, -3), BIG_DECIMAL),
        Arguments.of(new BigDecimal(BigInteger.valueOf(-5), Integer.MIN_VALUE), BIG_DECIMAL),
        Arguments.of(new BigDecimal(BigInteger.valueOf(5), Integer.MAX_VALUE), BIG_DECIMAL),
        Arguments.of(EXACT_DOUBLE_WIDE_UNSCALED, BIG_DECIMAL));
  }

  @Test
  void theSharedConstantsAreTheTable() {
    assertEquals(DOUBLE, NumberTypeTag.DOUBLE);
    assertEquals(FLOAT, NumberTypeTag.FLOAT);
    assertEquals(INTEGER, NumberTypeTag.INTEGER);
    assertEquals(LONG, NumberTypeTag.LONG);
    assertEquals(BIG_INTEGER, NumberTypeTag.BIG_INTEGER);
    assertEquals(BIG_DECIMAL, NumberTypeTag.BIG_DECIMAL);
    assertEquals(OVERFLOW_DESCRIPTOR, NumberTypeTag.OVERFLOW_DESCRIPTOR);
    assertEquals(OVERFLOW_DESCRIPTOR, ObjectNamedNumberNode.PAYLOAD_TYPE_OVERFLOW);
  }

  @ParameterizedTest
  @MethodSource("numbers")
  void recordCodecTagsTheTypeFromTheTableAndRoundTrips(final Number value, final int expectedTag) {
    final byte[] payload = codecPayload(value);

    assertEquals(expectedTag, payload[0] & 0xFF, describe(value) + ": record codec tag");
    final BytesIn<?> input = Bytes.wrapForRead(payload);
    assertSameNumber(value, NodeKind.deserializeNumber(input));
    assertEquals(0, input.remaining(), describe(value) + ": complete codec payload consumed");
  }

  @ParameterizedTest
  @MethodSource("numbers")
  void numberValueHeapImageTagsTheTypeFromTheTableAndRoundTrips(final Number value, final int expectedTag) {
    final MemorySegment segment = reusedFrame();
    final int[] offsets = new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT];
    final int length = NumberNode.writeNewRecord(segment, 0L, offsets, NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY,
        LEFT_SIBLING_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, value);

    final long payloadStart = numberValuePayloadStart(segment);
    assertEquals(expectedTag, segment.get(ValueLayout.JAVA_BYTE, payloadStart) & 0xFF,
        describe(value) + ": NUMBER_VALUE heap tag");
    assertTrue(payloadStart < length, "the payload lies inside the written record");
    assertSameNumber(value, bindNumberValue(segment).getValue());
  }

  @ParameterizedTest
  @MethodSource("numbers")
  void objectNamedNumberHeapImageTagsTheTypeFromTheTableAndRoundTrips(final Number value, final int expectedTag) {
    final MemorySegment segment = reusedFrame();
    final int[] offsets = new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT];
    ObjectNamedNumberNode.writeNewRecord(segment, 0L, offsets, NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY,
        LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, 0L, value);

    assertEquals(expectedTag, segment.get(ValueLayout.JAVA_BYTE, objectNamedNumberPayloadStart(segment)) & 0xFF,
        describe(value) + ": OBJECT_NAMED_NUMBER heap tag");
    assertSameNumber(value, bindFusedNumber(segment).getValue());
  }

  /**
   * FMT-219's body definitions, worked by hand into bytes: little-endian IEEE 754 for Double and
   * Float, zigzag varints for Integer and Long, an unsigned varint length and the big-endian two's
   * complement bytes of {@code BigInteger.toByteArray()} for BigInteger, and that BigInteger body of
   * the unscaled value followed by the zigzag scale for BigDecimal.
   */
  static Stream<Arguments> payloadVectors() {
    final String twoPow1023 = "8101" + "0080" + "00".repeat(127);
    return Stream.of(Arguments.of(1.5d, "00000000000000f83f"), Arguments.of(-0.0d, "000000000000000080"),
        Arguments.of(2.25f, "0100001040"), Arguments.of(-0.0f, "0100000080"), Arguments.of(0, "0200"),
        Arguments.of(-1, "0201"), Arguments.of(64, "028001"), Arguments.of(Integer.MAX_VALUE, "02feffffff0f"),
        Arguments.of(Integer.MIN_VALUE, "02ffffffff0f"), Arguments.of(0L, "0300"), Arguments.of(-1L, "0301"),
        Arguments.of(1L << 31, "038080808010"), Arguments.of(Long.MIN_VALUE, "03ffffffffffffffffff01"),
        Arguments.of(Long.MAX_VALUE, "03feffffffffffffffff01"), Arguments.of(BigInteger.ZERO, "040100"),
        Arguments.of(BigInteger.ONE.negate(), "0401ff"), Arguments.of(BigInteger.valueOf(128), "04020080"),
        Arguments.of(BigInteger.TWO.pow(64).add(BigInteger.ONE), "0409010000000000000001"),
        Arguments.of(BigInteger.TWO.pow(64).add(BigInteger.ONE).negate(), "0409feffffffffffffffff"),
        Arguments.of(BigInteger.TWO.pow(1023), "04" + twoPow1023), Arguments.of(new BigDecimal("19.99"), "050207cf04"),
        Arguments.of(new BigDecimal("-12.5"), "05018302"), Arguments.of(new BigDecimal("-0.000"), "05010006"),
        Arguments.of(new BigDecimal(BigInteger.ONE, -3), "05010105"),
        Arguments.of(new BigDecimal(BigInteger.valueOf(5), Integer.MAX_VALUE), "050105feffffff0f"),
        Arguments.of(new BigDecimal(BigInteger.valueOf(-5), Integer.MIN_VALUE), "0501fbffffffff0f"),
        Arguments.of(new BigDecimal(BigInteger.ONE.shiftLeft(63), 1), "0509008000000000000000" + "02"),
        Arguments.of(new BigDecimal(BigInteger.TWO.pow(1023), 300), "05" + twoPow1023 + "d804"));
  }

  @ParameterizedTest
  @MethodSource("payloadVectors")
  void everyEncodingWritesTheSpecifiedPayloadBytes(final Number value, final String expectedHex) {
    assertEquals(expectedHex, HexFormat.of().formatHex(codecPayload(value)), describe(value) + ": record codec");
    final MemorySegment numberValue = reusedFrame();
    final int numberValueLength =
        NumberNode.writeNewRecord(numberValue, 0L, new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT], NODE_KEY,
            PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, value);
    final long numberValueStart = numberValuePayloadStart(numberValue);
    assertEquals(
        expectedHex, HexFormat.of()
                              .formatHex(numberValue.asSlice(numberValueStart, numberValueLength - numberValueStart)
                                                    .toArray(ValueLayout.JAVA_BYTE)),
        describe(value) + ": NUMBER_VALUE heap");
    assertSameNumber(value, bindNumberValue(numberValue).getValue());
    final MemorySegment fused = reusedFrame();
    final int fusedLength = ObjectNamedNumberNode.writeNewRecord(fused, 0L,
        new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT], NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY,
        LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, 0L, value);
    final long fusedStart = objectNamedNumberPayloadStart(fused);
    assertEquals(expectedHex,
        HexFormat.of().formatHex(fused.asSlice(fusedStart, fusedLength - fusedStart).toArray(ValueLayout.JAVA_BYTE)),
        describe(value) + ": OBJECT_NAMED_NUMBER heap");
  }

  /**
   * One payload format: for every type the whole payload, tag and body, is the same bytes in the
   * record codec and in both slotted-heap images, and it ends the heap record.
   */
  @ParameterizedTest
  @MethodSource("numbers")
  void everyPayloadIsTheSameBytesInEveryEncoding(final Number value, final int expectedTag) {
    final byte[] codec = codecPayload(value);
    final MemorySegment numberValue = reusedFrame();
    final int numberValueLength =
        NumberNode.writeNewRecord(numberValue, 0L, new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT], NODE_KEY,
            PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, value);
    final MemorySegment fused = reusedFrame();
    final int fusedLength = ObjectNamedNumberNode.writeNewRecord(fused, 0L,
        new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT], NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY,
        LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, 0L, value);

    assertEquals(HexFormat.of().formatHex(codec),
        HexFormat.of()
                 .formatHex(numberValue.asSlice(numberValuePayloadStart(numberValue)).toArray(ValueLayout.JAVA_BYTE), 0,
                     codec.length),
        describe(value) + ": NUMBER_VALUE heap payload");
    assertEquals(numberValueLength, numberValuePayloadStart(numberValue) + codec.length,
        describe(value) + ": the payload ends the NUMBER_VALUE record");
    assertEquals(HexFormat.of().formatHex(codec),
        HexFormat.of()
                 .formatHex(fused.asSlice(objectNamedNumberPayloadStart(fused)).toArray(ValueLayout.JAVA_BYTE), 0,
                     codec.length),
        describe(value) + ": OBJECT_NAMED_NUMBER heap payload");
    assertEquals(fusedLength, objectNamedNumberPayloadStart(fused) + codec.length,
        describe(value) + ": the payload ends the OBJECT_NAMED_NUMBER record");
  }

  @ParameterizedTest
  @ValueSource(ints = {Integer.MIN_VALUE, -65, -1, 0, 63, 64, Integer.MAX_VALUE})
  void primitiveIntWritersUseTheIntegerTag(final int value) {
    final MemorySegment numberValue = reusedFrame();
    NumberNode.writeNewIntRecord(numberValue, 0L, new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT], NODE_KEY,
        PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, value);
    assertEquals(INTEGER, numberValue.get(ValueLayout.JAVA_BYTE, numberValuePayloadStart(numberValue)));
    assertSameNumber(value, bindNumberValue(numberValue).getValue());

    final MemorySegment fused = reusedFrame();
    ObjectNamedNumberNode.writeNewIntRecord(fused, 0L, new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT],
        NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION,
        LAST_MODIFIED_REVISION, 0L, value);
    assertEquals(INTEGER, fused.get(ValueLayout.JAVA_BYTE, objectNamedNumberPayloadStart(fused)));
    assertSameNumber(Integer.valueOf(value), bindFusedNumber(fused).getValue());
  }

  @ParameterizedTest
  @ValueSource(
      longs = {Long.MIN_VALUE, (long) Integer.MIN_VALUE - 1L, -1L, 0L, (long) Integer.MAX_VALUE + 1L, Long.MAX_VALUE})
  void primitiveLongWritersUseTheLongTag(final long value) {
    final MemorySegment numberValue = reusedFrame();
    NumberNode.writeNewLongRecord(numberValue, 0L, new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT], NODE_KEY,
        PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, value);
    assertEquals(LONG, numberValue.get(ValueLayout.JAVA_BYTE, numberValuePayloadStart(numberValue)));
    assertSameNumber(value, bindNumberValue(numberValue).getValue());

    final MemorySegment fused = reusedFrame();
    ObjectNamedNumberNode.writeNewLongRecord(fused, 0L, new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT],
        NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION,
        LAST_MODIFIED_REVISION, 0L, value);
    assertEquals(LONG, fused.get(ValueLayout.JAVA_BYTE, objectNamedNumberPayloadStart(fused)));
    assertSameNumber(Long.valueOf(value), bindFusedNumber(fused).getValue());
  }

  @ParameterizedTest
  @ValueSource(ints = {6, 7, OVERFLOW_DESCRIPTOR, 0x80, 0xFF})
  void recordCodecRefusesATagOutsideTheTableNamingIt(final int tag) {
    final BytesIn<?> input = Bytes.wrapForRead(new byte[] {(byte) tag, 0, 0, 0, 0, 0, 0, 0, 0});
    final SirixIOException refusal = assertThrows(SirixIOException.class, () -> NodeKind.deserializeNumber(input));
    assertTrue(refusal.getMessage().contains("tag " + tag), refusal.getMessage());
  }

  @ParameterizedTest
  @ValueSource(ints = {6, 7, OVERFLOW_DESCRIPTOR, 0x80, 0xFF})
  void numberValueHeapDecoderRefusesATagOutsideTheTableNamingIt(final int tag) {
    final MemorySegment segment = reusedFrame();
    NumberNode.writeNewIntRecord(segment, 0L, new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT], NODE_KEY, PARENT_KEY,
        RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, 0);
    segment.set(ValueLayout.JAVA_BYTE, numberValuePayloadStart(segment), (byte) tag);

    final NumberNode node = bindNumberValue(segment);
    final SirixIOException refusal = assertThrows(SirixIOException.class, node::getValue);
    assertTrue(refusal.getMessage().contains("tag " + tag), refusal.getMessage());
  }

  @ParameterizedTest
  @ValueSource(ints = {6, 0x80, 0xFF})
  void fusedValueReadRefusesATagOutsideTheTableNamingIt(final int tag) {
    final MemorySegment segment = reusedFrame();
    ObjectNamedNumberNode.writeNewIntRecord(segment, 0L, new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT],
        NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION,
        LAST_MODIFIED_REVISION, 0L, 0);
    segment.set(ValueLayout.JAVA_BYTE, objectNamedNumberPayloadStart(segment), (byte) tag);

    final ObjectNamedNumberNode node = bindFusedNumber(segment);
    final SirixIOException refusal = assertThrows(SirixIOException.class, node::getValue);
    assertTrue(refusal.getMessage().contains("tag " + tag), refusal.getMessage());
  }

  /**
   * 0x7F is no number type: the fused record's value read must refuse it as a descriptor bound inline
   * instead of resolved through the record's overflow page.
   */
  @Test
  void fusedValueReadRefusesAnInlineOverflowDescriptor() {
    final MemorySegment segment = reusedFrame();
    ObjectNamedNumberNode.writeNewIntRecord(segment, 0L, new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT],
        NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION,
        LAST_MODIFIED_REVISION, 0L, 0);
    segment.set(ValueLayout.JAVA_BYTE, objectNamedNumberPayloadStart(segment), (byte) OVERFLOW_DESCRIPTOR);

    final ObjectNamedNumberNode node = bindFusedNumber(segment);
    final IllegalStateException refusal = assertThrows(IllegalStateException.class, node::getValue);
    assertTrue(refusal.getMessage().contains("OverflowPage"), refusal.getMessage());
  }

  /**
   * A partial reader recognizes its types by the table and declines the others: the fused record's
   * primitive read, over a heap node, a lazily decoded record image and a page-bound image, returns
   * exactly what the full decoder returns for {@code Integer} and {@code Long}, and nothing for any
   * other type.
   */
  @ParameterizedTest
  @MethodSource("numbers")
  void fusedPrimitiveReadAgreesWithTheFullDecoder(final Number value, final int expectedTag) {
    assertPrimitiveRead(value, expectedTag, unboundFusedNode(value), "heap node");

    final MemorySegment segment = reusedFrame();
    ObjectNamedNumberNode.writeNewRecord(segment, 0L, new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT],
        NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION,
        LAST_MODIFIED_REVISION, 0L, value);
    final ObjectNamedNumberNode bound = bindFusedNumber(segment);
    assertPrimitiveRead(value, expectedTag, bound, "page-bound");

    final ResourceConfiguration configuration = new ResourceConfiguration.Builder("numbers").build();
    final BytesOut<?> output = Bytes.elasticHeapByteBuffer();
    configuration.recordPersister.serialize(output, unboundFusedNode(value), configuration);
    final BytesIn<?> input = Bytes.wrapForRead(output.toByteArray());
    assertEquals(NodeKind.OBJECT_NAMED_NUMBER.getId(), input.readByte(), "record codec kind");
    final ObjectNamedNumberNode lazy = new ObjectNamedNumberNode(NODE_KEY, HASH);
    lazy.readFrom(input, NODE_KEY, null, HASH, configuration);
    assertPrimitiveRead(value, expectedTag, lazy, "lazily decoded");
  }

  /**
   * The fused record's hash reads integral payloads straight off the page by their tags; it must
   * equal the hash of the same record held as a decoded value, for every type.
   */
  @ParameterizedTest
  @MethodSource("numbers")
  void fusedHashIsTheSameBoundOrDecoded(final Number value, final int expectedTag) {
    final MemorySegment segment = reusedFrame();
    ObjectNamedNumberNode.writeNewRecord(segment, 0L, new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT],
        NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION,
        LAST_MODIFIED_REVISION, 0L, value);
    final ObjectNamedNumberNode bound = bindFusedNumber(segment);

    assertEquals(unboundFusedNode(value).computeHash(Bytes.threadLocalHashBuffer()),
        bound.computeHash(Bytes.threadLocalHashBuffer()), describe(value) + ": page-bound hash");
  }

  /**
   * The page's fused-number slot readers decline every type they do not serve, and return the stored
   * value exactly for the types they do (integral column, double column, exact-decimal column). The
   * overflow descriptor is no type they serve, so each declines it with its own sentinel.
   */
  @Test
  void fusedSlotReadersAgreeWithTheFullDecoder() {
    final List<Arguments> cases = numbers().toList();
    final ResourceConfiguration configuration = new ResourceConfiguration.Builder("numbers").build();
    try (final Arena arena = Arena.ofConfined();
        final KeyValueLeafPage page =
            new KeyValueLeafPage(0L, IndexType.DOCUMENT, configuration, 1, arena.allocate(SIXTYFOUR_KB), null)) {
      for (int slot = 0; slot < cases.size(); slot++) {
        final Number value = (Number) cases.get(slot).get()[0];
        final ObjectNamedNumberNode node = new ObjectNamedNumberNode(slot, PARENT_KEY,
            Fixed.NULL_NODE_KEY.getStandardProperty(), Fixed.NULL_NODE_KEY.getStandardProperty(), NAME_KEY,
            PATH_NODE_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, 0L, value, HASH, (byte[]) null);
        node.setWriteSingleton(true);
        page.serializeNewRecord(node, slot, slot);
      }
      final int[] scale = new int[1];
      for (int slot = 0; slot < cases.size(); slot++) {
        final Number value = (Number) cases.get(slot).get()[0];
        final int tag = (Integer) cases.get(slot).get()[1];
        final String what = describe(value);

        final long integral = page.getFusedObjectNamedNumberValueLongFromSlot(slot);
        if (tag == INTEGER || tag == LONG) {
          assertEquals(value.longValue(), integral, what + ": integral column");
        } else {
          assertEquals(Long.MIN_VALUE, integral, what + ": the integral column declines");
        }

        final double dbl = page.getFusedObjectNamedNumberValueDoubleFromSlot(slot);
        if (tag == DOUBLE || tag == FLOAT) {
          assertEquals(Double.doubleToLongBits(value.doubleValue()), Double.doubleToLongBits(dbl),
              what + ": double column");
        } else if (tag == BIG_DECIMAL) {
          assertTrue(Double.isNaN(dbl) || ((BigDecimal) value).compareTo(new BigDecimal(dbl)) == 0,
              what + ": the double column carries a decimal only exactly, got " + dbl);
        } else {
          assertTrue(Double.isNaN(dbl), what + ": the double column declines, got " + dbl);
        }

        assertEquals(tag == BIG_DECIMAL, page.isFusedObjectNamedNumberDecimalSlot(slot), what + ": decimal slot");
        final long unscaled = page.getFusedObjectNamedNumberValueDecimalFromSlot(slot, scale);
        if (tag != BIG_DECIMAL) {
          assertEquals(KeyValueLeafPage.DECIMAL_SCALE_UNAVAILABLE, scale[0], what + ": the decimal column declines");
        } else if (scale[0] != KeyValueLeafPage.DECIMAL_SCALE_UNAVAILABLE) {
          assertEquals(value, BigDecimal.valueOf(unscaled, scale[0]), what + ": exact decimal column");
        }
      }
      // A decimal that fits the column must not be declined (19.99: unscaled 1999, scale 2).
      final int priceSlot = indexOf(cases, new BigDecimal("19.99"));
      assertEquals(1999L, page.getFusedObjectNamedNumberValueDecimalFromSlot(priceSlot, scale));
      assertEquals(2, scale[0]);
      // Likewise for the double column: -12.5 has an exact binary64 image, so the column serves it
      // and may not answer NaN.
      final int exactSlot = indexOf(cases, new BigDecimal("-12.5"));
      assertEquals(-12.5d, page.getFusedObjectNamedNumberValueDoubleFromSlot(exactSlot),
          "the double column carries a decimal with an exact double image");
      final int wideSlot = indexOf(cases, EXACT_DOUBLE_WIDE_UNSCALED);
      assertEquals(0, EXACT_DOUBLE_WIDE_UNSCALED.compareTo(new BigDecimal(Math.scalb(1.0d, 100))),
          "the declined decimal is 2^100");
      assertTrue(Double.isNaN(page.getFusedObjectNamedNumberValueDoubleFromSlot(wideSlot)),
          "the double column turns away an unscaled form wider than twelve bytes before testing exactness");
      page.getFusedObjectNamedNumberValueDecimalFromSlot(wideSlot, scale);
      assertEquals(KeyValueLeafPage.DECIMAL_SCALE_UNAVAILABLE, scale[0],
          "the exact-decimal column turns away an unscaled value wider than a long");

      final int descriptorSlot = cases.size();
      final ObjectNamedNumberNode descriptor = new ObjectNamedNumberNode(descriptorSlot, PARENT_KEY,
          Fixed.NULL_NODE_KEY.getStandardProperty(), Fixed.NULL_NODE_KEY.getStandardProperty(), NAME_KEY, PATH_NODE_KEY,
          PREVIOUS_REVISION, LAST_MODIFIED_REVISION, 0L, 0, HASH, (byte[]) null);
      descriptor.setWriteSingleton(true);
      page.serializeNewRecord(descriptor, descriptorSlot, descriptorSlot);
      final MemorySegment slotted = page.getSlottedPage();
      final long descriptorBase = PageLayout.HEAP_START + PageLayout.getDirHeapOffset(slotted, descriptorSlot);
      final long descriptorPayload =
          PageLayout.dataRegionStart(descriptorBase, NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT)
              + PageLayout.readFieldOffset(slotted, descriptorBase, NodeFieldLayout.OBJNAMEDNUM_PAYLOAD);
      slotted.set(ValueLayout.JAVA_BYTE, descriptorPayload, (byte) OVERFLOW_DESCRIPTOR);

      assertEquals(Long.MIN_VALUE, page.getFusedObjectNamedNumberValueLongFromSlot(descriptorSlot),
          "the integral column declines an overflow descriptor");
      assertTrue(Double.isNaN(page.getFusedObjectNamedNumberValueDoubleFromSlot(descriptorSlot)),
          "the double column declines an overflow descriptor");
      assertFalse(page.isFusedObjectNamedNumberDecimalSlot(descriptorSlot),
          "an overflow descriptor is not a decimal slot");
      page.getFusedObjectNamedNumberValueDecimalFromSlot(descriptorSlot, scale);
      assertEquals(KeyValueLeafPage.DECIMAL_SCALE_UNAVAILABLE, scale[0],
          "the decimal column declines an overflow descriptor");
    }
  }

  /** A heap frame as pages hand them out: reused, so a writer must set every byte of its image. */
  private static MemorySegment reusedFrame() {
    final byte[] frame = new byte[CAPACITY];
    Arrays.fill(frame, (byte) 0xA5);
    return MemorySegment.ofArray(frame);
  }

  private static ObjectNamedNumberNode unboundFusedNode(final Number value) {
    return new ObjectNamedNumberNode(NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY,
        PREVIOUS_REVISION, LAST_MODIFIED_REVISION, 0L, value, HASH, (byte[]) null);
  }

  private static void assertPrimitiveRead(final Number value, final int tag, final ObjectNamedNumberNode node,
      final String how) {
    final long[] out = {Long.MIN_VALUE + 1};
    final byte kind = node.readPrimitiveNumber(out, 0);
    if (tag == INTEGER) {
      assertEquals(PrimitiveNumberValue.INT, kind, describe(value) + " " + how);
      assertEquals(value.longValue(), out[0], describe(value) + " " + how);
    } else if (tag == LONG) {
      assertEquals(PrimitiveNumberValue.LONG, kind, describe(value) + " " + how);
      assertEquals(value.longValue(), out[0], describe(value) + " " + how);
    } else {
      assertEquals(PrimitiveNumberValue.NONE, kind, describe(value) + " " + how + ": declined");
      assertEquals(Long.MIN_VALUE + 1, out[0], describe(value) + " " + how + ": output untouched");
    }
  }

  private static int indexOf(final List<Arguments> cases, final Number value) {
    for (int i = 0; i < cases.size(); i++) {
      if (value.equals(cases.get(i).get()[0])) {
        return i;
      }
    }
    throw new IllegalArgumentException(String.valueOf(value));
  }

  private static byte[] codecPayload(final Number value) {
    final BytesOut<?> output = Bytes.elasticHeapByteBuffer();
    NodeKind.serializeNumber(value, output);
    return output.toByteArray();
  }

  private static long numberValuePayloadStart(final MemorySegment record) {
    return 1L + NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT
        + (record.get(ValueLayout.JAVA_BYTE, 1L + NodeFieldLayout.NUMVAL_PAYLOAD) & 0xFF);
  }

  private static long objectNamedNumberPayloadStart(final MemorySegment record) {
    return 1L + NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT
        + (record.get(ValueLayout.JAVA_BYTE, 1L + NodeFieldLayout.OBJNAMEDNUM_PAYLOAD) & 0xFF);
  }

  private static NumberNode bindNumberValue(final MemorySegment segment) {
    final NumberNode node = new NumberNode(NODE_KEY, HASH);
    node.bind(segment, 0L, NODE_KEY, 0);
    return node;
  }

  private static ObjectNamedNumberNode bindFusedNumber(final MemorySegment segment) {
    final ObjectNamedNumberNode node = new ObjectNamedNumberNode(NODE_KEY, HASH);
    node.bind(segment, 0L, NODE_KEY, 0);
    return node;
  }

  /**
   * Same Java type and an equal value. {@code Double} and {@code Float} compare their raw bits, so a
   * negative zero or a NaN payload that changed on the way would fail.
   */
  private static void assertSameNumber(final Number expected, final Number actual) {
    assertEquals(expected.getClass(), actual.getClass(), describe(expected) + ": decoded Java type");
    switch (expected) {
      case Double d -> assertEquals(Double.doubleToRawLongBits(d), Double.doubleToRawLongBits((Double) actual),
          describe(expected) + ": decoded raw bits");
      case Float f -> assertEquals(Float.floatToRawIntBits(f), Float.floatToRawIntBits((Float) actual),
          describe(expected) + ": decoded raw bits");
      default -> assertEquals(expected, actual, describe(expected) + ": decoded value");
    }
  }

  private static String describe(final Number value) {
    return value.getClass().getSimpleName() + " " + value;
  }
}
