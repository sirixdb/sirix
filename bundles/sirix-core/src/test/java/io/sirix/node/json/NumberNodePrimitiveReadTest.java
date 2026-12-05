package io.sirix.node.json;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue;
import io.sirix.node.Bytes;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.page.NodeFieldLayout;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.math.BigDecimal;
import java.math.BigInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** REST-303/305: reading an integral payload preserves its value and Java numeric type. */
final class NumberNodePrimitiveReadTest {
  private static final long KEY = 71;
  private static final LongHashFunction HASH = LongHashFunction.xx3();
  private static final ResourceConfiguration CONFIG =
      ResourceConfiguration.newBuilder("numbers").hashKind(HashType.NONE).build();

  @Test
  void integersAndLongsRetainTheirTypeAndValueInEveryRepresentation() {
    final Number[] inputs = {Integer.MIN_VALUE, -1, 0, Integer.MAX_VALUE, Long.MIN_VALUE, -1L, 0L, Long.MAX_VALUE};
    for (final Number input : inputs) {
      for (int representation = 0; representation < 4; representation++) {
        final NumberNode node = node(input, representation);
        final long[] result = {123, 456, 789};
        final byte type = input instanceof Integer
            ? PrimitiveNumberValue.INT
            : PrimitiveNumberValue.LONG;
        assertEquals(type, node.readPrimitiveNumber(result, 1));
        assertEquals(input.longValue(), result[1]);
        assertEquals(123, result[0]);
        assertEquals(789, result[2]);
        assertEquals(input, node.getValue(), "primitive access must preserve the ordinary numeric value");
        assertEquals(type, node.readPrimitiveNumber(result, 1), "also after ordinary value materialization");
        assertEquals(input.longValue(), result[1]);
        assertThrows(IndexOutOfBoundsException.class, () -> node.readPrimitiveNumber(result, -1));
        assertThrows(IndexOutOfBoundsException.class, () -> node.readPrimitiveNumber(result, result.length));
      }
    }
  }

  @Test
  void nonIntegralRepresentationsDeclineWithoutLosingTheirOrdinaryValue() {
    final Number[] inputs = {1.5, 1.5f, new BigInteger("9223372036854775808"), new BigDecimal("1.234567890123456789")};
    for (final Number input : inputs) {
      for (int representation = 0; representation < 4; representation++) {
        final NumberNode node = node(input, representation);
        assertEquals(PrimitiveNumberValue.NONE, node.readPrimitiveNumber(new long[1], 0));
        assertEquals(input, node.getValue());
        assertEquals(PrimitiveNumberValue.NONE, node.readPrimitiveNumber(new long[1], 0));
      }
    }
  }

  private static NumberNode node(final Number value, final int representation) {
    final NumberNode node = new NumberNode(KEY, 43, -1, 17, 72, 69, 0, value, HASH, (byte[]) null);
    if (representation == 0) {
      return node;
    }
    if (representation == 1 || representation == 2) {
      try (var bytes = Bytes.elasticHeapByteBuffer()) {
        NodeKind.NUMBER_VALUE.serialize(bytes, node, CONFIG);
        final NumberNode lazy = new NumberNode(KEY, HASH);
        lazy.readFrom(representation == 1
            ? Bytes.wrapForRead(bytes.toByteArray())
            : new ByteArrayBytesIn(bytes.toByteArray()), KEY, null, HASH, CONFIG);
        return lazy;
      }
    }
    final MemorySegment segment = MemorySegment.ofArray(new byte[256]);
    NumberNode.writeNewRecord(segment, 0, new int[NodeFieldLayout.NUMBER_VALUE_FIELD_COUNT], KEY, 43, 72, 69, -1, 17,
        value);
    final NumberNode bound = new NumberNode(KEY, HASH);
    bound.bind(segment, 0, KEY, 0);
    return bound;
  }
}
