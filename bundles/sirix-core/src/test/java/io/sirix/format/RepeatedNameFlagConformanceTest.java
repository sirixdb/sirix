package io.sirix.format;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.index.path.summary.PathNode;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The flag of a repeated member name is the high bit of the kind byte of a path-summary record
 * (FMT-506). The images are written by hand from the requirement.
 */
@Verifies("FMT-506")
final class RepeatedNameFlagConformanceTest {

  private static final HexFormat HEX = HexFormat.of();

  /** Every field in front of the kind byte in the image of {@link #pathNode}. */
  private static final String HEAD =
      "010000000000000000" + "ff".repeat(32) + "0000000000000000" + "00" + "000000000000000000000000" + "00";

  /** The count 3 and the level 1. */
  private static final String TAIL = "03" + "01000000";

  /** The kind of an object member, 52, without and with the flag. */
  private static final String MEMBER = "34";
  private static final String REPEATED_MEMBER = "b4";

  private static ResourceConfiguration configuration() {
    return new ResourceConfiguration.Builder("flag").hashType(HashType.NONE).build();
  }

  private static PathNode pathNode(final NodeKind kind) {
    return new PathNode(null, kind, 3, 1, 1L, 0L, 0, 0, (SirixDeweyID) null, -1L, -1L, -1L, -1L, 0L, 0L, 0, 0, 0, 0L);
  }

  private static byte[] image(final PathNode node) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    NodeKind.PATH.serialize(sink, node, configuration());
    return sink.toByteArray();
  }

  private static PathNode read(final String kindByte) {
    return (PathNode) NodeKind.PATH.deserialize(Bytes.wrapForRead(HEX.parseHex(HEAD + kindByte + TAIL)), 1L, null,
        configuration());
  }

  @Test
  @DisplayName("a path class without a repeated name has its kind alone in the byte")
  void withoutTheFlag() {
    assertArrayEquals(HEX.parseHex(HEAD + MEMBER + TAIL), image(pathNode(NodeKind.OBJECT_NAMED_OBJECT)));

    final PathNode read = read(MEMBER);
    assertFalse(read.isNameRepeated());
    assertEquals(NodeKind.OBJECT_NAMED_OBJECT, read.getPathKind());
  }

  @Test
  @DisplayName("the flag is the high bit, and the kind, the count and the level read back as without it")
  void withTheFlag() {
    final PathNode node = pathNode(NodeKind.OBJECT_NAMED_OBJECT);
    node.setNameRepeated();
    assertArrayEquals(HEX.parseHex(HEAD + REPEATED_MEMBER + TAIL), image(node));

    final PathNode read = read(REPEATED_MEMBER);
    assertTrue(read.isNameRepeated());
    assertEquals(NodeKind.OBJECT_NAMED_OBJECT, read.getPathKind());
    assertEquals(3, read.getReferences());
    assertEquals(1, read.getLevel());
  }

  @ParameterizedTest
  @EnumSource(value = NodeKind.class, names = {"ELEMENT", "ATTRIBUTE", "NAMESPACE", "PROCESSING_INSTRUCTION", "ARRAY"})
  @DisplayName("no other path class has the flag: a reader refuses the record, a writer never makes it")
  void onlyMembersHaveTheFlag(final NodeKind kind) {
    assertThrows(IllegalStateException.class, () -> read(HEX.toHexDigits((byte) (kind.getId() | 0x80))));
    assertEquals(kind, read(HEX.toHexDigits(kind.getId())).getPathKind(), "without the flag the record is right");

    final PathNode node = pathNode(kind);
    assertThrows(IllegalStateException.class, node::setNameRepeated);
    assertFalse(node.isNameRepeated());
  }

  @ParameterizedTest
  @ValueSource(strings = {"7f", "ff", "80", "fe"})
  @DisplayName("a byte that names no kind is refused, with the flag and without it")
  void unknownKindsAreRefused(final String kindByte) {
    assertThrows(IllegalStateException.class, () -> read(kindByte));
  }
}
