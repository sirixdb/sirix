/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.DeweyIDEncoder;
import org.jspecify.annotations.Nullable;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Set;

/**
 * A record of a document page as plain values, and its image in the slotted form written from the
 * layout that the specification gives (FMT-215 to FMT-219, FMT-501).
 *
 * @param links the node keys of parent, right and left sibling, first and last child, -1 for none
 * @param descendants -1 in a resource without descendant counts
 * @param value the stored value with everything in front of it, or {@code null}
 * @param xml what a record of XML has besides
 * @param hash the stored hash, 0 for a kind without one
 */
@SuppressWarnings("ArrayRecordComponent")
public record RowRecordFixture(int slot, int kind, long[] links, long children, long descendants, int name, int path,
    int previous, int last, byte @Nullable [] value, Xml xml, long hash, int @Nullable [] label) {

  /** The rest of the name of a record of XML, and the node keys of the namespaces and attributes of an element. */
  public record Xml(int prefix, int uri, long[] namespaces, long[] attributes) {
    static final Xml NONE = new Xml(-1, -1, new long[0], new long[0]);
  }

  public RowRecordFixture(final int slot, final int kind, final long[] links, final long children, final long descendants,
      final int name, final int path, final int previous, final int last, final byte @Nullable [] value) {
    this(slot, kind, links, children, descendants, name, path, previous, last, value, Xml.NONE, 0, null);
  }

  private static final Set<Integer> WITH_NAME = Set.of(48, 49, 50, 51, 52, 53);
  private static final Set<Integer> WITH_PATH = Set.of(25, 48, 49, 50, 51, 52, 53);
  static final Set<Integer> WITH_HASH = Set.of(1, 9, 13, 24, 25, 31, 52, 53);
  private static final Set<Integer> CONTAINERS = Set.of(9, 24, 25, 31, 52, 53);

  /** A removed marker. */
  public static RowRecordFixture removed(final int slot) {
    return new RowRecordFixture(slot, 5, new long[] {-1, -1, -1, -1, -1}, 0, 0, 0, 0, 0, 0, null);
  }

  public RowRecordFixture withChildren(final long count) {
    return new RowRecordFixture(slot, kind, links, count, descendants, name, path, previous, last, value, xml, hash, label);
  }

  /** The record with a hash if its kind stores one (FMT-262, hashes). */
  public RowRecordFixture withHash(final long stored) {
    return WITH_HASH.contains(kind)
        ? new RowRecordFixture(slot, kind, links, children, descendants, name, path, previous, last, value, xml, stored, label)
        : this;
  }

  /** The record with a label: its divisions without the first one of every DeweyID, which is implied. */
  public RowRecordFixture withLabel(final int @Nullable... divisions) {
    return new RowRecordFixture(slot, kind, links, children, descendants, name, path, previous, last, value, xml, hash, divisions);
  }

  /** The record as a resource without labels has it. */
  public RowRecordFixture withoutLabel() {
    return withLabel((int[]) null);
  }

  /** The bytes of the label as the slotted form has them, none for one without a division. */
  public byte[] labelBytes() {
    if (label == null) {
      return new byte[0];
    }
    final int[] divisions = new int[label.length + 1];
    divisions[0] = 1;
    System.arraycopy(label, 0, divisions, 1, label.length);
    return DeweyIDEncoder.encode(divisions);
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
    if (kind == 1 || kind == 2 || kind == 7 || kind == 13) {
      return qualifiedImage(table, fields, key);
    }
    if (kind != 31 && kind != 9) {
      link(table, fields, links[0], key);
      link(table, fields, links[1], key);
      link(table, fields, links[2], key);
    }
    if (CONTAINERS.contains(kind)) {
      link(table, fields, links[3], key);
      link(table, fields, links[4], key);
    }
    if (kind == 31 || kind == 9) {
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
      fields.writeBytes(ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN).putLong(hash).array());
      if (kind != 31 && kind != 9) {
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

  /** The image of an element, an attribute, a processing instruction or a namespace. */
  private byte[] qualifiedImage(final ByteArrayOutputStream table, final ByteArrayOutputStream fields, final long key) {
    final boolean hasSiblings = kind == 1 || kind == 7;
    for (int which = 0; which < (hasSiblings
        ? 5
        : 1); which++) {
      link(table, fields, links[which], key);
    }
    link(table, fields, path, key);
    signed(table, fields, xml.prefix);
    signed(table, fields, name);
    signed(table, fields, xml.uri);
    signed(table, fields, previous);
    signed(table, fields, last);
    if (kind == 7) {
      signed(table, fields, 0);
      table.write(fields.size()); // the descendant count of a leaf has no bytes
    }
    table.write(fields.size());
    if (value != null) {
      fields.writeBytes(value);
    } else {
      fields.writeBytes(ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN).putLong(hash).array());
    }
    if (kind == 1) {
      counts(table, fields);
      table.write(fields.size());
      keys(fields, xml.attributes, key);
      keys(fields, xml.namespaces, key);
    }
    table.writeBytes(fields.toByteArray());
    return table.toByteArray();
  }

  private static void keys(final ByteArrayOutputStream fields, final long[] keys, final long key) {
    ShapeFixture.varint(fields, 2L * keys.length);
    for (final long target : keys) {
      link(new ByteArrayOutputStream(), fields, target, key);
    }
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
