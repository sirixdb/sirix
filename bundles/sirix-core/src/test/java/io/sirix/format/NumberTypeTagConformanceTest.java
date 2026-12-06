/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import io.sirix.exception.SirixIOException;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.NumberTypeTag;
import io.sirix.node.json.NumberNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.page.NodeFieldLayout;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.HexFormat;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
        Arguments.of(BigDecimal.ZERO, BIG_DECIMAL), Arguments.of(new BigDecimal("19.99"), BIG_DECIMAL),
        Arguments.of(new BigDecimal("-0.000"), BIG_DECIMAL), Arguments.of(new BigDecimal(wide, 7), BIG_DECIMAL),
        Arguments.of(new BigDecimal(wide.negate(), 40), BIG_DECIMAL),
        Arguments.of(new BigDecimal(BigInteger.ONE, -3), BIG_DECIMAL),
        Arguments.of(new BigDecimal(BigInteger.valueOf(-5), Integer.MIN_VALUE), BIG_DECIMAL),
        Arguments.of(new BigDecimal(BigInteger.valueOf(5), Integer.MAX_VALUE), BIG_DECIMAL));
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
    final MemorySegment segment = MemorySegment.ofArray(new byte[CAPACITY]);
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
    final MemorySegment segment = MemorySegment.ofArray(new byte[CAPACITY]);
    final int[] offsets = new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT];
    ObjectNamedNumberNode.writeNewRecord(segment, 0L, offsets, NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY,
        LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, 0L, value);

    assertEquals(expectedTag, segment.get(ValueLayout.JAVA_BYTE, objectNamedNumberPayloadStart(segment)) & 0xFF,
        describe(value) + ": OBJECT_NAMED_NUMBER heap tag");
    final ObjectNamedNumberNode node = new ObjectNamedNumberNode(NODE_KEY, HASH);
    node.bind(segment, 0L, NODE_KEY, 0);
    assertSameNumber(value, node.getValue());
  }

  @ParameterizedTest
  @MethodSource("numbers")
  void everyEncodingCarriesTheSameTagForTheSameValue(final Number value, final int expectedTag) {
    final MemorySegment numberValue = MemorySegment.ofArray(new byte[CAPACITY]);
    NumberNode.writeNewRecord(numberValue, 0L, new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT], NODE_KEY, PARENT_KEY,
        RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, value);
    final MemorySegment fused = MemorySegment.ofArray(new byte[CAPACITY]);
    ObjectNamedNumberNode.writeNewRecord(fused, 0L, new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT], NODE_KEY,
        PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION,
        LAST_MODIFIED_REVISION, 0L, value);

    final byte codecTag = codecPayload(value)[0];
    assertEquals(codecTag, numberValue.get(ValueLayout.JAVA_BYTE, numberValuePayloadStart(numberValue)),
        describe(value) + ": NUMBER_VALUE heap tag equals the record codec tag");
    assertEquals(codecTag, fused.get(ValueLayout.JAVA_BYTE, objectNamedNumberPayloadStart(fused)),
        describe(value) + ": OBJECT_NAMED_NUMBER heap tag equals the record codec tag");
  }

  /**
   * The table's summary column: for the four fixed and varint types the whole payload, not only its
   * tag, is the same in every encoding. (The {@code BigInteger} and {@code BigDecimal} bodies are not
   * specified by FMT-219 and are excluded.)
   */
  @ParameterizedTest
  @MethodSource("numbers")
  void fixedAndVarintPayloadsAreTheSameBytesInEveryEncoding(final Number value, final int expectedTag) {
    if (expectedTag == BIG_INTEGER || expectedTag == BIG_DECIMAL) {
      return;
    }
    final byte[] codec = codecPayload(value);
    final MemorySegment numberValue = MemorySegment.ofArray(new byte[CAPACITY]);
    final int numberValueLength =
        NumberNode.writeNewRecord(numberValue, 0L, new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT], NODE_KEY,
            PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, value);
    final MemorySegment fused = MemorySegment.ofArray(new byte[CAPACITY]);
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
    final MemorySegment numberValue = MemorySegment.ofArray(new byte[CAPACITY]);
    NumberNode.writeNewIntRecord(numberValue, 0L, new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT], NODE_KEY,
        PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, value);
    assertEquals(INTEGER, numberValue.get(ValueLayout.JAVA_BYTE, numberValuePayloadStart(numberValue)));
    assertSameNumber(value, bindNumberValue(numberValue).getValue());

    final MemorySegment fused = MemorySegment.ofArray(new byte[CAPACITY]);
    ObjectNamedNumberNode.writeNewIntRecord(fused, 0L, new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT],
        NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION,
        LAST_MODIFIED_REVISION, 0L, value);
    assertEquals(INTEGER, fused.get(ValueLayout.JAVA_BYTE, objectNamedNumberPayloadStart(fused)));
  }

  @ParameterizedTest
  @ValueSource(
      longs = {Long.MIN_VALUE, (long) Integer.MIN_VALUE - 1L, -1L, 0L, (long) Integer.MAX_VALUE + 1L, Long.MAX_VALUE})
  void primitiveLongWritersUseTheLongTag(final long value) {
    final MemorySegment numberValue = MemorySegment.ofArray(new byte[CAPACITY]);
    NumberNode.writeNewLongRecord(numberValue, 0L, new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT], NODE_KEY,
        PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, value);
    assertEquals(LONG, numberValue.get(ValueLayout.JAVA_BYTE, numberValuePayloadStart(numberValue)));
    assertSameNumber(value, bindNumberValue(numberValue).getValue());

    final MemorySegment fused = MemorySegment.ofArray(new byte[CAPACITY]);
    ObjectNamedNumberNode.writeNewLongRecord(fused, 0L, new int[NodeFieldLayout.OBJECT_NAMED_NUMBER_FIELD_COUNT],
        NODE_KEY, PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, NAME_KEY, PATH_NODE_KEY, PREVIOUS_REVISION,
        LAST_MODIFIED_REVISION, 0L, value);
    assertEquals(LONG, fused.get(ValueLayout.JAVA_BYTE, objectNamedNumberPayloadStart(fused)));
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
    final MemorySegment segment = MemorySegment.ofArray(new byte[CAPACITY]);
    NumberNode.writeNewIntRecord(segment, 0L, new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT], NODE_KEY, PARENT_KEY,
        RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, 0);
    segment.set(ValueLayout.JAVA_BYTE, numberValuePayloadStart(segment), (byte) tag);

    final NumberNode node = bindNumberValue(segment);
    final SirixIOException refusal = assertThrows(SirixIOException.class, node::getValue);
    assertTrue(refusal.getMessage().contains("tag " + tag), refusal.getMessage());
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
