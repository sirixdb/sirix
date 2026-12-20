package io.sirix.node;

import io.sirix.access.ResourceConfiguration;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class IntegerHistoryEncodingTest {
  private static final ResourceConfiguration ON =
      ResourceConfiguration.newBuilder("prices").storeIntegerHistory(true).build();
  private static final ResourceConfiguration OFF = ResourceConfiguration.newBuilder("prices").build();

  private static byte[] encode(final RevisionReferencesNode node, final ResourceConfiguration config) {
    final var sink = Bytes.elasticHeapByteBuffer();
    NodeKind.REVISION_REFERENCES_NODE.serialize(sink, node, config);
    return sink.toByteArray();
  }

  private static RevisionReferencesNode decode(final byte[] bytes, final ResourceConfiguration config) {
    return (RevisionReferencesNode) NodeKind.REVISION_REFERENCES_NODE.deserialize(Bytes.wrapForRead(bytes), 42, null,
        config);
  }

  @Test
  void entryIdentityIncludesValuesAndDeletion() {
    assertThrows(IllegalArgumentException.class, () -> RevisionReferencesNode.integer(-1, 1, 1));
    assertThrows(IllegalArgumentException.class, () -> RevisionReferencesNode.integer(0, 0, 1));
    final var first = RevisionReferencesNode.integer(0, 1, 1);
    final var zero = first.withChange(2, 0, false);
    final var removed = first.withChange(2, null, true);
    final var other = first.withChange(2, 1, false);
    final var plain = new RevisionReferencesNode(0, new int[] {1, 2});
    for (final var node : new RevisionReferencesNode[] {removed, other, plain}) {
      assertNotEquals(zero, node);
      assertNotEquals(zero.hashCode(), node.hashCode());
    }
    assertEquals(zero.hashCode(), first.withChange(2, 0, false).hashCode());
    assertFalse(removed.withChange(3, 3, false).hasIntegerHistory());
  }

  @Test
  void exactWidthsAndRevisionBoundary() {
    for (long value : new long[] {Short.MIN_VALUE, Short.MAX_VALUE, -32769, 32768, Integer.MIN_VALUE, Integer.MAX_VALUE,
        2147483648L, -2147483649L, Long.MIN_VALUE, Long.MAX_VALUE}) {
      final int width = value == (short) value
          ? 2
          : value == (int) value
              ? 4
              : 8;
      for (int revision : new int[] {1, 65535, 65536, Integer.MAX_VALUE}) {
        final var node = RevisionReferencesNode.integer(42, revision, value);
        final var bytes = encode(node, ON);
        assertEquals(6 + width + (revision > 65535
            ? 4
            : 2), bytes.length);
        assertEquals(node, decode(bytes, ON));
        assertEquals(value, decode(bytes, ON).integerAt(0));
      }
    }
  }

  @Test
  void coveredBytesAndLegacyListsAreUnambiguous() {
    final var node = RevisionReferencesNode.integer(42, 1, -1).withChange(2, null, true);
    final var bytes = encode(node, ON);
    assertEquals("00feffffff320100ffff02000000", HexFormat.of().formatHex(bytes));
    assertTrue(decode(bytes, ON).endsWithDeletion());
    assertThrows(IllegalStateException.class, () -> decode(bytes, OFF));
    assertThrows(IllegalStateException.class, () -> encode(node, OFF));
    final var empty = new RevisionReferencesNode(42, new int[0]);
    assertEquals(empty, decode(encode(empty, OFF), ON));
    final var plain = new RevisionReferencesNode(42, new int[] {1, 2});
    assertArrayEquals(encode(plain, OFF), encode(plain, ON));
    assertEquals(plain, decode(encode(plain, OFF), ON));
  }

  @Test
  void refuseInconsistentBytes() {
    for (String hex : new String[] {"01feffffff320100ffff02000000", "0000000080", "00fffeffff", "00ffffffff52",
        "00ffffffff13", "00ffffffff1200000000", "00feffffff120200000001000000", "00ffffffff3201000100"}) {
      assertThrows(RuntimeException.class, () -> decode(HexFormat.of().parseHex(hex), ON), hex);
    }
  }

  @Test
  void longHistoryReturnsToTheOrdinaryRevisionList() {
    var node = RevisionReferencesNode.integer(42, 1, 1);
    for (int i = 2; i <= 256; i++)
      node = node.withChange(i, i, false);
    assertTrue(decode(encode(node, ON), ON).hasIntegerHistory());
    final var plain = node.withChange(257, 257, false);
    assertFalse(plain.hasIntegerHistory());
    final var recovered = decode(encode(plain, ON), ON);
    assertEquals(257, recovered.getRevisions().length);
    for (int i = 0; i < 257; i++)
      assertEquals(i + 1, recovered.getRevisions()[i]);
    assertTrue(node.hasIntegerHistory());
    assertFalse(node.withChange(257, 1.2, false).hasIntegerHistory());
  }
}
