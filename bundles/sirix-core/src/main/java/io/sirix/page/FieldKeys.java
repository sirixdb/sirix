/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.DeltaVarIntCodec;
import io.sirix.node.LE;
import io.sirix.settings.Fixed;

import java.lang.foreign.MemorySegment;

/**
 * Name, parent and path of the field records of a page in the slotted form. The encoder of a page needs all three of every
 * field. This finds the record once, where a question for each of them finds it three times.
 */
final class FieldKeys {

  /** No path, or one that is no positive {@code int}. */
  static final int NO_PATH = -1;

  private static final long NO_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();
  /** The bit of each byte that says that the number goes on. */
  private static final long GOES_ON = 0x8080_8080_8080_8080L;

  private FieldKeys() {}

  /**
   * Read the keys of one field.
   *
   * @param page a page in the slotted form that has the record in its heap
   * @param kind the kind of the record, one of the fields of an object
   * @param nodeKey the node key of the record
   * @param to the place in the three arrays
   */
  static void read(final MemorySegment page, final int slot, final int kind, final long nodeKey, final int to,
      final int[] names, final long[] parents, final int[] paths) {
    final long offsets = PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(page, slot)) + 1;
    final long fields = offsets + NodeFieldLayout.fieldCountForKind(kind);
    // The offsets of the first eight fields. Each kind has at least eight bytes here: the shortest has seven fields.
    final long first = page.get(LE.LONG, offsets);
    final int name = KeyValueLeafPage.isFusedStructuralKindId(kind)
        ? NodeFieldLayout.FUSED_STRUCTURAL_NAME_KEY_FIELD
        : NodeFieldLayout.FUSED_PRIMITIVE_NAME_KEY_FIELD;
    parents[to] = key(varint(page, fields + (first & 0xFF)), nodeKey);
    final long stored = varint(page, fields + (first >>> name * Byte.SIZE & 0xFF));
    names[to] = (int) (stored >>> 1 ^ -(stored & 1));
    final long path =
        key(varint(page, fields + (first >>> NodeFieldLayout.pathNodeKeyFieldIndexForKind(kind) * Byte.SIZE & 0xFF)),
            nodeKey);
    paths[to] = path > 0 && path <= Integer.MAX_VALUE
        ? (int) path
        : NO_PATH;
  }

  private static long key(final long stored, final long nodeKey) {
    final long code = stored - 1;
    return stored == 0
        ? NO_KEY
        : nodeKey + (code >>> 1 ^ -(code & 1));
  }

  /** A varint, read in one go if it has at most eight bytes. Names take five as a rule. */
  static long varint(final MemorySegment page, final long at) {
    if (at + Long.BYTES <= page.byteSize()) {
      final long word = page.get(LE.LONG, at);
      if ((word & 0x80) == 0) {
        return word & 0x7F;
      }
      final long ends = ~word & GOES_ON;
      if (ends != 0) {
        // The bytes up to the first that does not go on, and of these seven bits each, moved together.
        long bits = word & (ends ^ ends - 1) & ~GOES_ON;
        bits = bits & 0x007F_007F_007F_007FL | (bits & 0x7F00_7F00_7F00_7F00L) >>> 1;
        bits = bits & 0x0000_3FFF_0000_3FFFL | (bits & 0x3FFF_0000_3FFF_0000L) >>> 2;
        return bits & 0x0FFF_FFFFL | (bits & 0x0FFF_FFFF_0000_0000L) >>> 4;
      }
    }
    return DeltaVarIntCodec.readVarLongFromSegment(page, at);
  }
}
