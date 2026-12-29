/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Set;

/**
 * A record of a document page as plain values, and its image in the slotted form written from the
 * layout that the specification gives (FMT-216 to FMT-219).
 *
 * @param links the node keys of parent, right and left sibling, first and last child, -1 for none
 * @param descendants -1 in a resource without descendant counts
 * @param value the stored value with everything in front of it, or {@code null}
 */
@SuppressWarnings("ArrayRecordComponent")
public record RowRecordFixture(int slot, int kind, long[] links, long children, long descendants, int name, int path,
    int previous, int last, byte @Nullable [] value) {

  private static final Set<Integer> WITH_NAME = Set.of(48, 49, 50, 51, 52, 53);
  private static final Set<Integer> WITH_PATH = Set.of(25, 48, 49, 50, 51, 52, 53);
  private static final Set<Integer> CONTAINERS = Set.of(24, 25, 31, 52, 53);

  /** A removed marker. */
  public static RowRecordFixture removed(final int slot) {
    return new RowRecordFixture(slot, 5, new long[] {-1, -1, -1, -1, -1}, 0, 0, 0, 0, 0, 0, null);
  }

  public RowRecordFixture withChildren(final long count) {
    return new RowRecordFixture(slot, kind, links, count, descendants, name, path, previous, last, value);
  }

  /** A stored text that is not compressed. */
  public static byte[] text(final byte[] bytes) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(0);
    ShapeFixture.varint(out, 2L * bytes.length);
    out.writeBytes(bytes);
    return out.toByteArray();
  }

  public static byte[] text(final String text) {
    return text(text.getBytes(StandardCharsets.UTF_8));
  }

  /** The text of {@link #text(byte[])}. */
  public static byte[] textOf(final byte[] stored) {
    int at = 1;
    while (stored[at++] < 0) {
      // The varint of the length goes on.
    }
    return Arrays.copyOfRange(stored, at, stored.length);
  }

  /** A stored number of tag Integer (2) or Long (3). */
  public static byte[] number(final int tag, final long number) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(tag);
    ShapeFixture.varint(out, (number << 1) ^ (number >> 63));
    return out.toByteArray();
  }

  /** The image: the kind, a byte for the start of each field, and the fields. */
  public byte[] image(final long firstKey) {
    if (kind == 5) {
      return new byte[] {5};
    }
    final ByteArrayOutputStream table = new ByteArrayOutputStream();
    final ByteArrayOutputStream fields = new ByteArrayOutputStream();
    table.write(kind);
    final long key = firstKey + slot;
    if (kind != 31) {
      link(table, fields, links[0], key);
      link(table, fields, links[1], key);
      link(table, fields, links[2], key);
    }
    if (CONTAINERS.contains(kind)) {
      link(table, fields, links[3], key);
      link(table, fields, links[4], key);
    }
    if (kind == 31) {
      counts(table, fields);
    }
    if (WITH_NAME.contains(kind)) {
      signed(table, fields, name);
    }
    if (WITH_PATH.contains(kind)) {
      link(table, fields, path, key);
    }
    signed(table, fields, previous);
    signed(table, fields, last);
    if (CONTAINERS.contains(kind)) {
      table.write(fields.size());
      fields.writeBytes(new byte[8]);
      if (kind != 31) {
        counts(table, fields);
      }
    }
    if (value != null) {
      table.write(fields.size());
      fields.writeBytes(value);
    }
    table.writeBytes(fields.toByteArray());
    return table.toByteArray();
  }

  private void counts(final ByteArrayOutputStream table, final ByteArrayOutputStream fields) {
    signed(table, fields, children);
    table.write(fields.size());
    if (descendants >= 0) {
      ShapeFixture.varint(fields, descendants);
    }
  }

  private static void signed(final ByteArrayOutputStream table, final ByteArrayOutputStream fields, final long value) {
    table.write(fields.size());
    ShapeFixture.varint(fields, (value << 1) ^ (value >> 63));
  }

  private static void link(final ByteArrayOutputStream table, final ByteArrayOutputStream fields, final long target,
      final long key) {
    table.write(fields.size());
    final long distance = target - key;
    ShapeFixture.varint(fields, target == -1
        ? 0
        : ((distance << 1) ^ (distance >> 63)) + 1);
  }
}
