/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.interfaces.Page;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/** Shapes as plain records, and their bytes written down from the tables of FMT-266. */
public final class ShapeFixture {

  static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("shapes").build();

  static final int NONE = ShapeEntry.NONE;
  static final int LISTED = ShapeEntry.LISTED;
  static final int AS_ROOT = ShapeEntry.AS_ROOT;
  static final int LANE = ShapeEntry.IN_LANE;

  private static final int[] KINDS = {25, 27, 28, 29, 30, 48, 49, 50, 51, 52, 53};

  private ShapeFixture() {}

  private static final int[] XML_KINDS = {1, 1, 1, 2, 2, 3, 3, 7, 8, 13};

  /**
   * What a record of XML has besides: the rest of its name, and the links of an element to its namespaces and attributes. The path of a text is not
   * stored: it is that of its parent in the shape.
   */
  public record Qualified(int prefix, int uri, List<Integer> namespaces, List<Integer> attributes) {

    static final Qualified NONE = new Qualified(-1, -1, List.of(), List.of());

    List<Integer> keys() {
      final List<Integer> keys = new ArrayList<>(namespaces);
      keys.addAll(attributes);
      return keys;
    }
  }

  /** One record of a shape; a link is a distance or one of the marks. */
  public record Entry(int kind, int valueClass, int parent, int right, int left, int first, int last, int name,
      int path, int children, int descendants, Qualified qualified) {

    Entry(final int kind, final int valueClass, final int parent, final int right, final int left, final int first,
        final int last, final int name, final int path, final int children, final int descendants) {
      this(kind, valueClass, parent, right, left, first, last, name, path, children, descendants, Qualified.NONE);
    }

    static Entry leaf(final int kind, final int valueClass, final int parent, final int right, final int left,
        final int name, final int path) {
      return new Entry(kind, valueClass, parent, right, left, NONE, NONE, name, path, 0, 0);
    }

    private long[] longs(final int valueIndex, final int hashesInFront) {
      return new long[] {ShapeEntry.head(kind, valueClass, valueIndex, path), ShapeEntry.name(name, parent, right),
          ShapeEntry.links(left, first, last, hashesInFront), ShapeEntry.counts(children, descendants)};
    }
  }

  /** Damage a table: give a record behind the first one of a shape a parent that no writer stores. */
  public static void setParent(final ShapeTable table, final int shape, final int recordIndex, final int distance) {
    final long[] entries = table.entries();
    final int at = table.firstLong(shape) + recordIndex * ShapeEntry.LONGS + ShapeEntry.NAME;
    entries[at] = ShapeEntry.name(ShapeEntry.nameKey(entries[at]), distance, ShapeEntry.rightSibling(entries[at]));
  }

  /** How many bytes a shape takes in the table of a resource. */
  public static int storedBytes(final ShapeTable table, final int shape) {
    final long[] entries = table.entries();
    final int size = ShapeExtension.sizeOf(entries, table.firstLong(shape), table.records(shape));
    return ShapeCodec.write(entries, table.firstLong(shape), size, new byte[ShapeCodec.maxBytes(size)], 0);
  }

  private static boolean isContainer(final int kind) {
    return kind == 1 || kind == 9 || kind == 24 || kind == 25 || kind == 31 || kind == 52 || kind == 53;
  }

  private static boolean hasName(final int kind) {
    return kind >= 48 || isQualified(kind);
  }

  private static boolean hasPath(final int kind) {
    return kind == 25 || kind >= 48 || isQualified(kind);
  }

  private static boolean isQualified(final int kind) {
    return kind == 1 || kind == 2 || kind == 7 || kind == 13;
  }

  private static boolean hasSiblings(final int kind) {
    return kind != 2 && kind != 5 && kind != 9 && kind != 13 && kind != 31;
  }

  /** The classes of FMT-266 that a kind can have, empty for a kind without a value. */
  static int[] classes(final int kind) {
    return switch (kind) {
      case 27, 48 -> new int[] {2};
      case 28, 49 -> new int[] {1, 8, 9, 11, 13};
      case 2, 3, 7, 8, 30, 50 -> new int[] {3, 4, 5, 6, 7, 10, 12};
      default -> new int[0];
    };
  }

  /** A shape. */
  public record Shape(List<Entry> entries) {

    /** The bytes by the table of FMT-266. */
    byte[] bytes() {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      varint(out, entries.size());
      for (int i = 0; i < entries.size(); i++) {
        final Entry entry = entries.get(i);
        out.write(entry.kind);
        if (classes(entry.kind).length > 0) {
          out.write(entry.valueClass);
        }
        if (i > 0 && entry.kind != 5) {
          link(out, entry.parent);
        }
        if (i > 0 && hasSiblings(entry.kind)) {
          link(out, entry.right);
          link(out, entry.left);
        }
        if (isContainer(entry.kind)) {
          link(out, entry.first);
          link(out, entry.last);
        }
        if (hasName(entry.kind)) {
          varint(out, zigZag(entry.name));
        }
        if (hasPath(entry.kind)) {
          varint(out, zigZag(entry.path));
        }
        if (isContainer(entry.kind)) {
          varint(out, entry.children + 1L);
          varint(out, entry.descendants == ShapeEntry.COUNT_LISTED
              ? 0
              : entry.descendants == ShapeEntry.COUNT_ABSENT
                  ? 1
                  : entry.descendants + 2L);
        }
        if (isQualified(entry.kind)) {
          varint(out, zigZag(entry.qualified.prefix));
          varint(out, zigZag(entry.qualified.uri));
        }
        if (entry.kind == 1) {
          varint(out, entry.qualified.namespaces.size());
          varint(out, entry.qualified.attributes.size());
          entry.qualified.keys().forEach(key -> link(out, key));
        }
      }
      return out.toByteArray();
    }

    /** The records as they are kept in memory. */
    long[] longs() {
      long[] longs = new long[entries.size() * ShapeEntry.LONGS];
      int values = 0;
      int hashes = 0;
      for (int i = 0; i < entries.size(); i++) {
        final Entry entry = entries.get(i);
        System.arraycopy(entry.longs(entry.valueClass == 0
            ? ShapeEntry.NO_VALUE
            : values++, hashes), 0, longs, i * ShapeEntry.LONGS, ShapeEntry.LONGS);
        if (RowRecordFixture.WITH_HASH.contains(entry.kind)) {
          hashes++;
        }
      }
      int end = longs.length;
      for (int i = 0; i < entries.size(); i++) {
        final Qualified qualified = entries.get(i).qualified;
        final List<Integer> keys = qualified.keys();
        final int start = end;
        end += ShapeExtension.longs(qualified.prefix, qualified.uri, keys.size());
        longs = Arrays.copyOf(longs, end);
        ShapeExtension.write(longs, i * ShapeEntry.LONGS, start, qualified.prefix, qualified.uri,
            qualified.namespaces.size(), qualified.attributes.size());
        for (int key = 0; key < keys.size(); key++) {
          ShapeExtension.writeKey(longs, i * ShapeEntry.LONGS, key, keys.get(key));
        }
      }
      return Arrays.copyOf(longs, (end + 3) / 4 * 4);
    }

    /** The records and what stands behind them. */
    int size() {
      return ShapeExtension.size(entries.size(), longs().length - entries.size() * ShapeEntry.LONGS);
    }
  }

  static long zigZag(final int value) {
    return ((long) value << 1 ^ (long) value >> 63);
  }

  private static void link(final ByteArrayOutputStream out, final int link) {
    varint(out, link == NONE
        ? 0
        : link == LISTED
            ? 1
            : link == AS_ROOT
                ? 2
                : zigZag(link) + 2);
  }

  static void varint(final ByteArrayOutputStream out, final long value) {
    long rest = value;
    while (rest >>> 7 != 0) {
      out.write((int) ((rest & 127) | 128));
      rest >>>= 7;
    }
    out.write((int) rest);
  }

  /** A row of an object with one field; two of them differ when their name keys do. */
  public static Shape named(final int name) {
    return new Shape(List.of(new Entry(24, 0, LANE, LANE, LANE, 1, 1, 0, 0, 1, 1),
        Entry.leaf(50, 3, -1, NONE, NONE, name, 7)));
  }

  /** Any shape that the rules allow. */
  static Shape random(final Random random, final int maxRecords) {
    final int start = random.nextInt(12);
    final List<Entry> entries = new ArrayList<>();
    if (start == 0) {
      final int removed = 1 << random.nextInt(7);
      for (int i = 0; i < removed; i++) {
        entries.add(new Entry(5, 0, NONE, NONE, NONE, NONE, NONE, 0, 0, 0, 0));
      }
      return new Shape(entries);
    }
    final int records = 1 + random.nextInt(maxRecords);
    for (int i = 0; i < records; i++) {
      final int kind = i > 0
          ? KINDS[random.nextInt(KINDS.length)]
          : start == 1
              ? 31
              : start < 8
                  ? 24
                  : KINDS[random.nextInt(KINDS.length)];
      final int[] classes = classes(kind);
      final boolean siblings = i > 0;
      final int own = kind == 31
          ? NONE
          : LANE;
      final int last = isContainer(kind)
          ? link(random, i, records, false)
          : NONE;
      entries.add(new Entry(kind, classes.length == 0
          ? 0
          : classes[random.nextInt(classes.length)],
          siblings
              ? link(random, i, records, true)
              : own,
          siblings
              ? link(random, i, records, false)
              : own,
          siblings
              ? link(random, i, records, false)
              : own,
          isContainer(kind)
              ? link(random, i, records, false)
              : NONE,
          last, hasName(kind)
              ? integer(random)
              : 0,
          hasPath(kind)
              ? integer(random)
              : 0,
          !isContainer(kind)
              ? 0
              : last == LISTED || random.nextInt(5) == 0
                  ? ShapeEntry.COUNT_LISTED
                  : random.nextInt(8) == 0
                      ? 1_024
                      : random.nextInt(5),
          !isContainer(kind)
              ? 0
              : last == LISTED
                  ? -1 - random.nextInt(2)
                  : random.nextInt(Math.max(64, records - 1 - i) + 3) - 2));
    }
    return new Shape(entries);
  }

  /** Any shape of XML that the rules allow. */
  static Shape randomXml(final Random random, final int maxRecords) {
    final int records = 1 + random.nextInt(maxRecords);
    final boolean isDocument = random.nextInt(8) == 0;
    final List<Entry> entries = new ArrayList<>();
    for (int i = 0; i < records; i++) {
      final int kind = i == 0 && isDocument
          ? 9
          : XML_KINDS[random.nextInt(XML_KINDS.length)];
      final int[] classes = classes(kind);
      final int parent = kind == 9
          ? NONE
          : i == 0
              ? LANE
              : link(random, i, records, true);
      final int last = isContainer(kind)
          ? link(random, i, records, false)
          : NONE;
      final int path = isQualified(kind)
          ? integer(random)
          : (kind == 3 || kind == 8) && parent < 0 && i + parent >= 0
              ? entries.get(i + parent).path
              : 0;
      entries.add(new Entry(kind, classes.length == 0
          ? 0
          : classes[random.nextInt(classes.length)], parent, sibling(random, kind, i, records),
          sibling(random, kind, i, records), isContainer(kind)
              ? link(random, i, records, false)
              : NONE,
          last, isQualified(kind)
              ? integer(random)
              : 0,
          path, !isContainer(kind)
              ? 0
              : last == LISTED || random.nextInt(5) == 0
                  ? ShapeEntry.COUNT_LISTED
                  : random.nextInt(5),
          !isContainer(kind)
              ? 0
              : last == LISTED
                  ? -1 - random.nextInt(2)
                  : random.nextInt(Math.max(64, records - 1 - i) + 3) - 2,
          new Qualified(isQualified(kind) && random.nextBoolean()
              ? integer(random)
              : -1, isQualified(kind) && random.nextBoolean()
                  ? integer(random)
                  : -1, keys(random, kind, i, records, entries), keys(random, kind, i, records, entries))));
    }
    return new Shape(entries);
  }

  private static int sibling(final Random random, final int kind, final int recordIndex, final int records) {
    return !hasSiblings(kind)
        ? NONE
        : recordIndex == 0
            ? LANE
            : link(random, recordIndex, records, false);
  }

  private static List<Integer> keys(final Random random, final int kind, final int recordIndex, final int records,
      final List<Entry> entries) {
    // Two long lists for this record are always within the limit of 8,000.
    final boolean hasRoom = entries.stream().mapToInt(entry -> entry.qualified.keys().size()).sum() < 5_000;
    final List<Integer> keys = new ArrayList<>();
    for (int left = kind != 1
        ? 0
        : hasRoom && random.nextInt(30) == 0
            ? random.nextInt(900)
            : random.nextInt(4); left > 0; left--) {
      final int key = link(random, recordIndex, records, false);
      keys.add(key == NONE
          ? LISTED
          : key);
    }
    return keys;
  }

  private static int integer(final Random random) {
    return switch (random.nextInt(8)) {
      case 0 -> Integer.MIN_VALUE;
      case 1 -> Integer.MAX_VALUE;
      case 2 -> random.nextInt();
      default -> random.nextInt(300) - 100;
    };
  }

  private static int link(final Random random, final int recordIndex, final int records, final boolean parent) {
    final int mark = random.nextInt(6);
    if (mark == 0) {
      return NONE;
    }
    if (mark == 1) {
      return LISTED;
    }
    if (mark == 2 && parent) {
      return AS_ROOT;
    }
    if (mark == 3) {
      // Out of the row, as far as a shape can say.
      final int distance = 1 + random.nextInt(64);
      return random.nextBoolean()
          ? distance
          : -distance;
    }
    final int target = random.nextInt(records);
    return (target >= recordIndex
        ? target + 1
        : target) - recordIndex;
  }

  /** Read a shape through the interface that a page reader uses. */
  static Shape shape(final ShapeTable table, final int number) {
    return shape(table, table.entries(), number);
  }

  private static Shape shape(final ShapeTable table, final long[] longs, final int number) {
    final List<Entry> entries = new ArrayList<>();
    int values = 0;
    for (int recordIndex = 0, at = table.firstLong(number); recordIndex < table.records(number); recordIndex++,
        at += 4) {
      final int valueClass = ShapeEntry.valueClass(longs[at]);
      final int index = ShapeEntry.valueIndex(longs[at]);
      if (index != (valueClass == 0
          ? ShapeEntry.NO_VALUE
          : values++)) {
        throw new AssertionError("shape " + number + ", record " + recordIndex + ": value index " + index);
      }
      entries.add(new Entry(ShapeEntry.kind(longs[at]), valueClass, ShapeEntry.parent(longs[at + 1]),
          ShapeEntry.rightSibling(longs[at + 1]), ShapeEntry.leftSibling(longs[at + 2]),
          ShapeEntry.firstChild(longs[at + 2]), ShapeEntry.lastChild(longs[at + 2]),
          ShapeEntry.nameKey(longs[at + 1]), ShapeEntry.pathNodeKey(longs[at]),
          ShapeEntry.childCount(longs[at + 3]), ShapeEntry.descendantCount(longs[at + 3]), qualified(longs, at)));
    }
    if (table.values(number) != values) {
      throw new AssertionError("shape " + number + ": " + table.values(number) + " values, not " + values);
    }
    return new Shape(entries);
  }

  private static Qualified qualified(final long[] longs, final int entry) {
    final int namespaces = ShapeExtension.namespaces(longs, entry);
    final List<Integer> keys = new ArrayList<>();
    for (int index = 0; index < namespaces + ShapeExtension.attributes(longs, entry); index++) {
      keys.add(ShapeExtension.key(longs, entry, index));
    }
    return new Qualified(ShapeExtension.prefixKey(longs, entry), ShapeExtension.uriKey(longs, entry),
        List.copyOf(keys.subList(0, namespaces)), List.copyOf(keys.subList(namespaces, keys.size())));
  }

  /** Every shape of a table. */
  public static List<Shape> shapes(final ShapeTable table) {
    final List<Shape> shapes = new ArrayList<>(table.size());
    final long[] longs = table.entries(); // once, for it looks at every shape
    for (int number = 0; number < table.size(); number++) {
      shapes.add(shape(table, longs, number));
    }
    return shapes;
  }

  /** Add a shape as the encoder of a page does. */
  public static int add(final ShapeAppender appender, final Shape shape) {
    final ShapeBatch batch = new ShapeBatch();
    batch(batch, shape);
    appender.find(batch);
    if (batch.numbers[0] == ShapeBatch.NEW && !appender.addNew(batch)) {
      return -1;
    }
    return batch.numbers[0];
  }

  /** Put a shape into a batch. */
  static int batch(final ShapeBatch batch, final Shape shape) {
    final long[] longs = shape.longs();
    batch.reserve(longs.length);
    System.arraycopy(longs, 0, batch.entries, batch.nextLong(), longs.length);
    return batch.add(shape.size());
  }

  /** Read a table with all of its shapes, as a writer does that adds some. */
  public static ShapeTable read(final ShapeTable known, final PageReference head, final ShapeTable.PageSource source) {
    return ShapeTable.of(known, source.read(head), head, source).complete();
  }

  /** The shapes of an appender as a reader finds them that opens the store: none is loaded. */
  public static ShapeTable stored(final ShapeAppender appender) {
    final ShapeTablePage page = appender.page();
    final PageReference head = new PageReference().setKey(4_096);
    head.setHash(1);
    return ShapeTable.of(ShapeTable.EMPTY, page(image(page)), head, reference -> {
      throw new AssertionError("The only segment is read");
    });
  }

  static byte[] concat(final List<Shape> shapes) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (final Shape shape : shapes) {
      out.writeBytes(shape.bytes());
    }
    return out.toByteArray();
  }

  static byte[] image(final ShapeTablePage page) {
    try (final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
      new PagePersister().serializePage(CONFIG, sink, page, SerializationType.DATA);
      return sink.toByteArray();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Read a page and check all of its shapes, as a tool does. */
  static ShapeTablePage page(final byte[] image) {
    final ShapeTablePage page = unchecked(image);
    page.requireShapes();
    return page;
  }

  /** Read a page as a reader does that checks the shapes that it uses. */
  static ShapeTablePage unchecked(final byte[] image) {
    try {
      final Page page =
          new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(image), SerializationType.DATA);
      return (ShapeTablePage) page;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
