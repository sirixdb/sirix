/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.xml.ElementNode;
import org.jspecify.annotations.Nullable;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import static java.nio.charset.StandardCharsets.ISO_8859_1;

/**
 * What a column form would make of the document pages of an XML resource, which have only the slotted form today: a
 * lane for each field of a kind of node, distances instead of keys, one code for name and path, and the texts behind
 * each other. Each page is read back and compared with its records field by field.
 *
 * <pre>
 * GapXml &lt;database directory&gt; &lt;resource&gt; &lt;file for the bodies&gt; [revision]
 * </pre>
 *
 * Any field of any record is one or two reads of a lane, so a move costs no search.
 */
public final class GapXml {

  private static final int RECORDS = 1_024;
  private static final int KIND = 0;
  private static final int NAME = 1;
  private static final int PARENT = 2;
  private static final int LEFT = 3;
  private static final int RIGHT = 4;
  private static final int FIRST = 5;
  private static final int LAST = 6;
  private static final int CHILDREN = 7;
  private static final int DESCENDANTS = 8;
  private static final int ATTRIBUTES = 9;
  private static final int NAMESPACES = 10;
  private static final int PREVIOUS = 11;
  private static final int MODIFIED = 12;
  private static final int HASH = 13;
  private static final int FIELDS = 14;
  private static final String[] NAMES = {"kind", "name and path", "parent", "left sibling", "right sibling", "first child",
      "last child", "children", "descendants", "attributes", "namespaces", "previous revision", "last revision", "hash"};
  private static final long NONE = -1;

  /** The records of a page: all fields of a record as numbers, keys as they are. */
  private static final class Records {
    final long[][] field = new long[FIELDS][RECORDS];
    final byte[][] value = new byte[RECORDS][];
    final byte[][] dewey = new byte[RECORDS][];
    long first;

    boolean isEqual(final Records other) {
      return Arrays.deepEquals(field, other.field) && Arrays.deepEquals(value, other.value)
          && Arrays.deepEquals(dewey, other.dewey);
    }
  }

  /** What the resource knows of a name: prefix, local name, namespace and path. A page has them once for each. */
  private final Map<String, Integer> tuples = new HashMap<>();
  private final Map<String, Long> bits = new LinkedHashMap<>();
  private final boolean hashed;
  private long records;

  private GapXml(final boolean hashed) {
    this.hashed = hashed;
  }

  public static void main(final String[] args) throws Exception {
    if (args.length < 3) {
      throw new IllegalArgumentException("usage: GapXml <database directory> <resource> <bodies> [revision]");
    }
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(Path.of(args[0]).toAbsolutePath());
        XmlResourceSession session = database.beginResourceSession(args[1]);
        XmlNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(args.length > 3 ? Integer.parseInt(args[3]) : 1);
        DataOutputStream out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(Path.of(args[2]))))) {
      final GapXml census = new GapXml(session.getResourceConfig().hashType != HashType.NONE);
      final long last = trx.getMaxNodeKey();
      long bytes = 0;
      int pages = 0;
      for (long page = 0; page * RECORDS <= last; page++) {
        final Records records = census.read(trx, page * RECORDS);
        final byte[] body = census.encode(records);
        if (!census.decode(body, records.first).isEqual(records)) {
          throw new IllegalStateException("page " + page + " gives other records");
        }
        out.writeInt(body.length);
        out.write(body);
        bytes += body.length;
        pages++;
      }
      System.out.println(bytes + "\tbytes\t" + pages + "\tpages\t" + census.records + "\trecords");
      census.bits.forEach((what, number) -> System.out.println((number >> 3) + "\t" + what));
    }
    System.exit(0);
  }

  private Records read(final XmlNodeReadOnlyTrx trx, final long first) {
    final Records records = new Records();
    records.first = first;
    for (int i = 0; i < RECORDS; i++) {
      final DataRecord record = trx.getStorageEngineReader().getRecord(first + i, IndexType.DOCUMENT, -1);
      final long[][] field = records.field;
      for (int f = PARENT; f <= LAST; f++) {
        field[f][i] = NONE;
      }
      if (record == null || record.getKind() == NodeKind.DELETE) {
        continue;
      }
      this.records++;
      field[KIND][i] = ((NodeKind) record.getKind()).getId();
      field[PREVIOUS][i] = record.getPreviousRevisionNumber();
      field[MODIFIED][i] = record.getLastModifiedRevisionNumber();
      records.dewey[i] = record.getDeweyIDAsBytes();
      if (record instanceof ImmutableNode node) {
        field[PARENT][i] = node.getParentKey();
        // A resource without hashes stores none, and a node works one out when it is asked.
        field[HASH][i] = hashed
            ? node.getHash()
            : 0;
      }
      if (record instanceof StructNode node) {
        field[LEFT][i] = node.getLeftSiblingKey();
        field[RIGHT][i] = node.getRightSiblingKey();
        field[FIRST][i] = node.getFirstChildKey();
        field[LAST][i] = node.getLastChildKey();
        field[CHILDREN][i] = node.getChildCount();
        field[DESCENDANTS][i] = node.getDescendantCount();
      }
      if (record instanceof ImmutableNameNode node) {
        final String tuple = node.getPrefixKey() + " " + node.getLocalNameKey() + ' ' + node.getURIKey() + ' ' + node.getPathNodeKey();
        final Integer known = tuples.putIfAbsent(tuple, tuples.size() + 1);
        field[NAME][i] = known == null
            ? tuples.size()
            : known;
      }
      if (record instanceof ElementNode element) {
        field[ATTRIBUTES][i] = element.getAttributeCount();
        field[NAMESPACES][i] = element.getNamespaceCount();
        for (int a = 0; a < element.getAttributeCount(); a++) {
          if (element.getAttributeKey(a) != first + i + 1 + element.getNamespaceCount() + a) {
            add("elements whose attributes are elsewhere", 128);
          }
        }
      }
      if (record instanceof ValueNode node) {
        records.value[i] = node.getRawValue();
      }
    }
    return records;
  }

  private void add(final String what, final long number) {
    bits.merge(what, number, Long::sum);
  }

  /**
   * What a field is from others of the page: the numbers that a lane has are the distances from this. A key that is
   * not there counts as one that nothing expects.
   */
  private static long expected(final long[][] field, final int f, final int i, final long first) {
    final long key = first + i;
    return switch (f) {
      // Where a record has no such field the number is the one that stands for none.
      case PARENT -> key;
      case LEFT -> key;
      case RIGHT -> field[DESCENDANTS][i] == 0 && field[ATTRIBUTES][i] == 0 && field[NAMESPACES][i] == 0
          ? key + 1
          : key;
      case FIRST -> field[CHILDREN][i] == 0
          ? NONE
          : key + 1 + field[ATTRIBUTES][i] + field[NAMESPACES][i];
      case LAST -> field[CHILDREN][i] <= 1
          ? field[FIRST][i]
          : key;
      case DESCENDANTS -> field[CHILDREN][i];
      case MODIFIED -> field[PREVIOUS][i];
      default -> 0;
    };
  }

  /** The order in which a reader finds the fields, for an expected value needs the ones in front. */
  private static final int[] ORDER =
      {NAME, CHILDREN, DESCENDANTS, ATTRIBUTES, NAMESPACES, PARENT, LEFT, RIGHT, FIRST, LAST, PREVIOUS, MODIFIED, HASH};

  private byte[] encode(final Records records) {
    final GapColumn.Bits out = new GapColumn.Bits(new byte[1 << 14]);
    long at = lane(out, records.field[KIND], RECORDS);
    add("lane " + NAMES[KIND], at);
    final int[] of = new int[RECORDS];
    for (final int kind : kinds(records.field[KIND])) {
      final int count = ofKind(records.field[KIND], kind, of);
      for (final int f : ORDER) {
        final long[] lane = new long[count];
        for (int i = 0; i < count; i++) {
          final long number = records.field[f][of[i]];
          final long expected = expected(records.field, f, of[i], records.first);
          lane[i] = f >= PARENT && f <= LAST && number == NONE && expected != NONE
              ? 0
              : zigzag(number - expected) + (f >= PARENT && f <= LAST && expected != NONE ? 1 : 0);
        }
        add("lane " + NodeKind.getKind((byte) kind) + ' ' + NAMES[f], lane(out, lane, count));
      }
    }
    texts(out, records.value, "values");
    texts(out, relative(records), "dewey");
    return out.done();
  }

  private Records decode(final byte[] body, final long first) {
    final Records records = new Records();
    records.first = first;
    final GapColumn.Bits in = new GapColumn.Bits(body);
    System.arraycopy(lane(in, RECORDS), 0, records.field[KIND], 0, RECORDS);
    for (int f = PARENT; f <= LAST; f++) {
      Arrays.fill(records.field[f], NONE);
    }
    final int[] of = new int[RECORDS];
    for (final int kind : kinds(records.field[KIND])) {
      final int count = ofKind(records.field[KIND], kind, of);
      for (final int f : ORDER) {
        final long[] lane = lane(in, count);
        for (int i = 0; i < count; i++) {
          final long expected = expected(records.field, f, of[i], first);
          final boolean isKey = f >= PARENT && f <= LAST && expected != NONE;
          records.field[f][of[i]] = isKey && lane[i] == 0
              ? NONE
              : unzigzag(lane[i] - (isKey ? 1 : 0)) + expected;
        }
      }
    }
    System.arraycopy(texts(in), 0, records.value, 0, RECORDS);
    final byte[][] suffixes = texts(in);
    for (int i = 0; i < RECORDS; i++) {
      final byte[] suffix = suffixes[i];
      if (suffix != null) {
        final byte[] parent = parentId(records, i);
        final int shared = suffix[0] & 0xFF;
        final byte[] id = Arrays.copyOf(shared == 0 ? new byte[0] : parent, shared + suffix.length - 1);
        System.arraycopy(suffix, 1, id, shared, suffix.length - 1);
        records.dewey[i] = id;
      }
    }
    return records;
  }

  private static byte @Nullable [] parentId(final Records records, final int i) {
    final long parent = records.field[PARENT][i];
    return parent >= records.first && parent < records.first + i
        ? records.dewey[(int) (parent - records.first)]
        : null;
  }

  /** Each identifier without what it shares with the one of its parent, and how much that is. */
  private static byte[][] relative(final Records records) {
    final byte[][] suffixes = new byte[RECORDS][];
    for (int i = 0; i < RECORDS; i++) {
      final byte[] id = records.dewey[i];
      if (id == null) {
        continue;
      }
      final byte[] parent = parentId(records, i);
      final int mismatch = parent == null
          ? 0
          : Arrays.mismatch(id, parent);
      final int shared = Math.min(255, mismatch < 0
          ? id.length
          : mismatch);
      suffixes[i] = new byte[1 + id.length - shared];
      suffixes[i][0] = (byte) shared;
      System.arraycopy(id, shared, suffixes[i], 1, id.length - shared);
    }
    return suffixes;
  }

  private static int[] kinds(final long[] kind) {
    return Arrays.stream(kind).filter(one -> one != 0).mapToInt(one -> (int) one).distinct().sorted().toArray();
  }

  private static int ofKind(final long[] kinds, final int kind, final int[] target) {
    int count = 0;
    for (int i = 0; i < RECORDS; i++) {
      if (kinds[i] == kind) {
        target[count++] = i;
      }
    }
    return count;
  }

  private static long zigzag(final long number) {
    return number << 1 ^ number >> 63;
  }

  private static long unzigzag(final long number) {
    return number >>> 1 ^ -(number & 1);
  }

  // ---- a lane: numbers from the smallest on, codes of a dictionary, or few bits and a list of outliers

  private static long lane(final GapColumn.Bits out, final long[] numbers, final int count) {
    final long start = out.at;
    final long[] sorted = Arrays.copyOf(numbers, count);
    Arrays.sort(sorted);
    int different = count == 0 ? 0 : 1;
    for (int i = 1; i < count; i++) {
      if (sorted[i] != sorted[i - 1]) {
        sorted[different++] = sorted[i];
      }
    }
    final long smallest = count == 0 ? 0 : sorted[0];
    final int width = count == 0 ? 0 : GapColumn.width(sorted[different - 1] - smallest);
    final int codes = GapColumn.width(Math.max(0, different - 1));
    long least = (long) count * width;
    int narrow = width;
    final int entry = 10 + width;
    for (int w = 0; w < width; w++) {
      int outside = 0;
      for (int i = 0; i < count; i++) {
        // The largest number of the lane says that the number is among the outliers.
        outside += w == 0
            ? numbers[i] != smallest ? 1 : 0
            : numbers[i] - smallest < 0 || numbers[i] - smallest >= (1L << w) - 1 ? 1 : 0;
      }
      if ((long) count * w + 10 + (long) outside * entry < least) {
        least = (long) count * w + 10 + (long) outside * entry;
        narrow = w;
      }
    }
    final boolean dictionary = 10 + (long) different * width + (long) count * codes < least;
    out.put(dictionary ? 1 : narrow < width ? 2 : 0, 2);
    out.put(width, 7);
    out.put(narrow, 7);
    out.put(smallest < 0 ? 0 : 1 + GapColumn.width(smallest) / 8, 4);
    out.put(smallest, smallest < 0 ? 64 : 8 * (1 + GapColumn.width(smallest) / 8));
    if (dictionary) {
      out.put(different, 11);
      for (int i = 0; i < different; i++) {
        out.put(sorted[i] - smallest, width);
      }
      for (int i = 0; i < count; i++) {
        out.put(Arrays.binarySearch(sorted, 0, different, numbers[i]), codes);
      }
    } else {
      int outside = 0;
      final int[] outliers = new int[count];
      for (int i = 0; i < count; i++) {
        final long number = numbers[i] - smallest;
        final boolean isOutside = narrow < width && (narrow == 0 ? number != 0 : number < 0 || number >= (1L << narrow) - 1);
        out.put(isOutside ? (1L << narrow) - 1 : number, narrow);
        if (isOutside) {
          outliers[outside++] = i;
        }
      }
      if (narrow < width) {
        out.put(outside, 11);
        for (int i = 0; i < outside; i++) {
          out.put(outliers[i], 10);
          out.put(numbers[outliers[i]] - smallest, width);
        }
      }
    }
    return out.at - start;
  }

  private static long[] lane(final GapColumn.Bits in, final int count) {
    final int form = (int) in.get(2);
    final int width = (int) in.get(7);
    final int narrow = (int) in.get(7);
    final int size = (int) in.get(4);
    final long smallest = in.get(size == 0 ? 64 : 8 * size);
    final long[] numbers = new long[count];
    if (form == 1) {
      final long[] different = new long[(int) in.get(11)];
      for (int i = 0; i < different.length; i++) {
        different[i] = in.get(width);
      }
      final int codes = GapColumn.width(different.length - 1L);
      for (int i = 0; i < count; i++) {
        numbers[i] = smallest + different[(int) in.get(codes)];
      }
      return numbers;
    }
    for (int i = 0; i < count; i++) {
      numbers[i] = smallest + in.get(narrow);
    }
    if (form == 2) {
      for (int left = (int) in.get(11); left > 0; left--) {
        final int i = (int) in.get(10);
        numbers[i] = smallest + in.get(width);
      }
    }
    return numbers;
  }

  /** The different texts of a page once, a code for each record, and 0 for a record without one. */
  private void texts(final GapColumn.Bits out, final byte[][] texts, final String what) {
    final long start = out.at;
    final Map<String, Integer> codes = new LinkedHashMap<>();
    final long[] code = new long[RECORDS];
    for (int i = 0; i < RECORDS; i++) {
      if (texts[i] != null) {
        final String text = new String(texts[i], ISO_8859_1);
        final Integer known = codes.putIfAbsent(text, codes.size() + 1);
        code[i] = known == null
            ? codes.size()
            : known;
      }
    }
    // Texts that are all different need no code, only whether there is one, and most kinds say that already.
    lane(out, code, RECORDS);
    final long[] ends = new long[codes.size()];
    long end = 0;
    int at = 0;
    for (final String text : codes.keySet()) {
      end += text.length();
      ends[at++] = end;
    }
    out.put(codes.size(), 11);
    lane(out, ends, ends.length);
    add(what + ": codes and ends", out.at - start);
    out.align();
    for (final String text : codes.keySet()) {
      for (int i = 0; i < text.length(); i++) {
        out.put(text.charAt(i), 8);
      }
    }
    add(what + ": texts", end << 3);
  }

  private static byte[][] texts(final GapColumn.Bits in) {
    final long[] code = lane(in, RECORDS);
    final int different = (int) in.get(11);
    final long[] ends = lane(in, different);
    in.align();
    final byte[][] dictionary = new byte[different][];
    for (int i = 0; i < different; i++) {
      dictionary[i] = new byte[(int) (ends[i] - (i == 0 ? 0 : ends[i - 1]))];
      for (int b = 0; b < dictionary[i].length; b++) {
        dictionary[i][b] = (byte) in.get(8);
      }
    }
    final byte[][] texts = new byte[RECORDS][];
    for (int i = 0; i < RECORDS; i++) {
      texts[i] = code[i] == 0
          ? null
          : dictionary[(int) code[i] - 1];
    }
    return texts;
  }

}
