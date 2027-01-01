package io.sirix.format;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.index.path.summary.PathNode;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.HashCountEntryNode;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The stored counts of paths and names are exact 64-bit numbers of variable length (FMT-502). The
 * images are written by hand from the requirement.
 */
@Verifies("FMT-502")
final class ReferenceCountConformanceTest {

  private static final HexFormat HEX = HexFormat.of();

  /**
   * What stands in front of the count in the image of {@link #pathNode}: every field up to the kind.
   */
  private static final String PATH_HEAD =
      "010000000000000000" + "ff".repeat(32) + "0000000000000000" + "00" + "000000000000000000000000" + "00" + "01";

  /** What stands behind it: the level, 1. */
  private static final String PATH_TAIL = "01000000";

  private static final long I32_LIMIT = Integer.MAX_VALUE;

  private static ResourceConfiguration configuration() {
    return new ResourceConfiguration.Builder("counts").hashType(HashType.NONE).build();
  }

  private static PathNode pathNode(final long references) {
    return new PathNode(null, NodeKind.ELEMENT, references, 1, 1L, 0L, 0, 0, (SirixDeweyID) null, -1L, -1L, -1L, -1L,
        0L, 0L, 0, 0, 0, 0L);
  }

  private static byte[] image(final DataRecord dataRecord) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    ((NodeKind) dataRecord.getKind()).serialize(sink, dataRecord, configuration());
    return sink.toByteArray();
  }

  private static DataRecord read(final NodeKind kind, final String image) {
    return kind.deserialize(Bytes.wrapForRead(HEX.parseHex(image)), 1L, null, configuration());
  }

  @ParameterizedTest
  @CsvSource({"1, 01", "127, 7f", "128, 8001", "16383, ff7f", "16384, 808001", "2147483647, ffffffff07",
      "2147483648, 8080808008", "9223372036854775807, ffffffffffffffff7f"})
  @DisplayName("both records store the count as the shortest unsigned LEB128 number and read it back")
  void imagesAreTheHandWrittenOnes(final long count, final String field) {
    assertArrayEquals(HEX.parseHex(field), image(new HashCountEntryNode(1L, count)), "name count");
    assertEquals(count, ((HashCountEntryNode) read(NodeKind.HASH_NAME_COUNT_TO_NAME_ENTRY, field)).getValue(),
        "name count");

    assertArrayEquals(HEX.parseHex(PATH_HEAD + field + PATH_TAIL), image(pathNode(count)), "path");
    final PathNode path = (PathNode) read(NodeKind.PATH, PATH_HEAD + field + PATH_TAIL);
    assertEquals(count, path.getReferences(), "path");
    assertEquals(1, path.getLevel(), "the level stands behind the count");
  }

  @ParameterizedTest
  @ValueSource(strings = {"8000", "ff00", "80", "ffffff", "", "80808080808080808001", "ffffffffffffffffff01"})
  @DisplayName("a count that is not minimal, does not end or is above 2^63 - 1 is refused")
  void malformedCountsAreRefused(final String field) {
    assertThrows(IllegalStateException.class, () -> read(NodeKind.HASH_NAME_COUNT_TO_NAME_ENTRY, field));
    assertThrows(IllegalStateException.class, () -> read(NodeKind.PATH, PATH_HEAD + field));
  }

  @Test
  @DisplayName("counting past 2^31 - 1 is exact, counting past 2^63 - 1 fails and changes nothing")
  void incrementsAreExact() {
    final PathNode path = pathNode(I32_LIMIT);
    path.incrementReferenceCount();
    assertEquals(I32_LIMIT + 1, path.getReferences());
    path.addReferences(5_000_000_000L);
    assertEquals(I32_LIMIT + 1 + 5_000_000_000L, path.getReferences());
    path.setReferenceCount(Long.MAX_VALUE);
    assertThrows(ArithmeticException.class, path::incrementReferenceCount);
    assertThrows(ArithmeticException.class, () -> path.addReferences(2));
    assertEquals(Long.MAX_VALUE, path.getReferences());

    final HashCountEntryNode name = new HashCountEntryNode(1L, I32_LIMIT);
    name.incrementValue();
    assertEquals(I32_LIMIT + 1, name.getValue());
    name.incrementValueBy(5_000_000_000L);
    assertEquals(I32_LIMIT + 1 + 5_000_000_000L, name.getValue());
    final HashCountEntryNode full = new HashCountEntryNode(1L, Long.MAX_VALUE);
    assertThrows(ArithmeticException.class, full::incrementValue);
    assertThrows(ArithmeticException.class, () -> full.incrementValueBy(2));
    assertEquals(Long.MAX_VALUE, full.getValue());
  }

  @Test
  @DisplayName("a batch that is not positive is refused")
  void batchesArePositive() {
    final PathNode path = pathNode(3);
    final HashCountEntryNode name = new HashCountEntryNode(1L, 3);
    for (final long delta : new long[] {0, -1, Long.MIN_VALUE}) {
      assertThrows(IllegalArgumentException.class, () -> path.addReferences(delta));
      assertThrows(IllegalArgumentException.class, () -> name.incrementValueBy(delta));
    }
    assertEquals(3, path.getReferences());
    assertEquals(3, name.getValue());
  }

  @Test
  @DisplayName("a count that is 0 is not lowered")
  void nothingUnusedIsCountedDown() {
    final PathNode path = pathNode(1);
    path.decrementReferenceCount();
    assertThrows(IllegalStateException.class, path::decrementReferenceCount);
    assertEquals(0, path.getReferences());
    final HashCountEntryNode name = new HashCountEntryNode(1L, 1);
    name.decrementValue();
    assertThrows(IllegalStateException.class, name::decrementValue);
    assertEquals(0, name.getValue());
  }
}
