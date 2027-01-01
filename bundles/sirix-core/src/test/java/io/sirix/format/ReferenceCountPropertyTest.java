package io.sirix.format;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.path.summary.PathNode;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.HashCountEntryNode;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.math.BigInteger;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * FMT-502: whatever is added and taken away, the counts are the exact numbers, also when the record
 * is stored and read again after every step.
 */
@Verifies("FMT-502")
final class ReferenceCountPropertyTest {

  private static final BigInteger LIMIT = BigInteger.valueOf(Long.MAX_VALUE);

  private static final ResourceConfiguration CONFIGURATION = new ResourceConfiguration.Builder("counts").build();

  /** A step: 0 takes one away, 1 adds one, any other number is added as a batch. */
  @Provide
  Arbitrary<List<Long>> steps() {
    return Arbitraries.oneOf(Arbitraries.of(0L, 1L), Arbitraries.longs().between(2, 300),
        Arbitraries.of((1L << 31) - 2, 1L << 31, (1L << 32) + 1, Long.MAX_VALUE - 3, Long.MAX_VALUE))
                      .list()
                      .ofMaxSize(40);
  }

  @SuppressWarnings("unchecked")
  private static <T extends DataRecord> T stored(final T dataRecord) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    final NodeKind kind = (NodeKind) dataRecord.getKind();
    kind.serialize(sink, dataRecord, CONFIGURATION);
    return (T) kind.deserialize(sink.asBytesIn(), dataRecord.getNodeKey(), null, CONFIGURATION);
  }

  @Property(tries = 500)
  void countsAreExactIntegers(@ForAll("steps") final List<Long> steps) {
    PathNode path = new PathNode(null, NodeKind.ELEMENT, 1L, 1, 1L, 0L, 0, 0, (SirixDeweyID) null, -1L, -1L, -1L, -1L,
        0L, 0L, 0, 0, 0, 0L);
    HashCountEntryNode name = new HashCountEntryNode(1L, 1L);
    BigInteger expected = BigInteger.ONE;
    for (final long step : steps) {
      final BigInteger next = step == 0
          ? expected.subtract(BigInteger.ONE)
          : expected.add(BigInteger.valueOf(step));
      if (next.signum() < 0) {
        continue;
      }
      final PathNode pathNow = path;
      final HashCountEntryNode nameNow = name;
      if (next.compareTo(LIMIT) > 0) {
        assertThrows(ArithmeticException.class, () -> add(pathNow, nameNow, step, true));
        assertThrows(ArithmeticException.class, () -> add(pathNow, nameNow, step, false));
      } else {
        add(path, name, step, true);
        add(path, name, step, false);
        expected = next;
      }
      path = stored(path);
      name = stored(name);
      assertEquals(expected, BigInteger.valueOf(path.getReferences()));
      assertEquals(expected, BigInteger.valueOf(name.getValue()));
    }
  }

  private static void add(final PathNode path, final HashCountEntryNode name, final long step, final boolean toPath) {
    if (toPath) {
      if (step == 0) {
        path.decrementReferenceCount();
      } else if (step == 1) {
        path.incrementReferenceCount();
      } else {
        path.addReferences(step);
      }
    } else if (step == 0) {
      name.decrementValue();
    } else if (step == 1) {
      name.incrementValue();
    } else {
      name.incrementValueBy(step);
    }
  }
}
