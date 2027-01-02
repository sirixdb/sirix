/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.SirixDeweyID;
import io.sirix.page.row.ShapeFixture.Entry;
import io.sirix.page.row.ShapeFixture.Shape;

import org.jspecify.annotations.Nullable;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A slow reader of the body of a row page, written from FMT-261 to FMT-264 and sharing no code with the
 * product. It also requires what the writer has to choose, as far as it can be seen in one page.
 */
public final class RowPageModel {

  /** The records by slot, each as the image that the slotted form has. */
  public final Map<Integer, byte[]> records = new TreeMap<>();
  /** The first slot and the number of records of each row. */
  public final List<List<Integer>> rows = new ArrayList<>();
  /** The sections that the page has, by name; for tests that want to reach all of them. */
  public final TreeSet<String> sections = new TreeSet<>();

  /** The divisions of the label of each record, without the one that is implied; only of records with a label. */
  public final Map<Integer, List<Integer>> labels = new TreeMap<>();

  /** The divisions of the labels of records that have no row, by slot. */
  public final Map<Integer, List<Integer>> labelsBeside = new TreeMap<>();

  private record Labels(int step, Form last, long[] words, List<List<Integer>> prefixes) {
  }

  private record Column(int valueClass, List<Integer> values) {
  }

  private record Place(int shape, int column, int first) {
  }

  private static final int[] LINK_OF_LISTED = {0, 1, 2, 3, 4};

  private final byte[] body;
  private int at;

  private RowPageModel(final byte[] body) {
    this.body = body;
  }

  /** Read a body. */
  public static RowPageModel read(final byte[] body, final long pageKey, final List<Shape> table) {
    final RowPageModel model = new RowPageModel(body);
    model.read(pageKey, table);
    return model;
  }

  private long bits(final long bit, final int width) {
    BigInteger value = BigInteger.ZERO;
    for (int i = width - 1; i >= 0; i--) {
      final long position = bit + i;
      value = value.shiftLeft(1);
      if (((body[(int) (position >>> 3)] >>> (position & 7)) & 1) != 0) {
        value = value.or(BigInteger.ONE);
      }
    }
    return value.longValue();
  }

  private long[] lane(final int count, final int width) {
    final long[] values = new long[count];
    for (int i = 0; i < count; i++) {
      values[i] = bits((at * 8L) + ((long) i * width), width);
    }
    at += (count * width + 7) / 8;
    return values;
  }

  private int unsigned(final int bytes) {
    final int value = (int) bits(at * 8L, bytes * 8);
    at += bytes;
    return value;
  }

  private long signed(final int bytes) {
    final long value = bits(at * 8L, bytes * 8) << (64 - 8 * bytes) >> (64 - 8 * bytes);
    at += bytes;
    return value;
  }

  private static int width(final long largest) {
    return largest == 0
        ? 0
        : BigInteger.valueOf(largest).bitLength();
  }

  private static int log(final long value) {
    int log = 0;
    while (log < 3 && !(value >= -(1L << ((8 << log) - 1)) && value < 1L << ((8 << log) - 1))) {
      log++;
    }
    return log;
  }

  private void read(final long pageKey, final List<Shape> table) {
    final long header = bits(0, 64);
    at = 8;
    final int flags = (int) (header & 0xFF);
    final int rowCount = (int) (header >>> 16 & 1023) + 1;
    final int shapeCount = (int) (header >>> 26 & 1023) + 1;
    final List<Shape> shapes = new ArrayList<>();
    for (int i = 0; i < shapeCount; i++) {
      shapes.add(table.get(unsigned(3)));
    }
    final long[] codes = lane(rowCount, width((long) shapeCount - 1));
    final int[] first = firstSlots(flags, (int) (header >>> 36 & 1023), rowCount, codes, shapes);
    final long key = pageKey << 10;
    final long[][] lanes = new long[5][];
    final Lane[] forms = new Lane[5];
    for (int i = 0; i < 5; i++) {
      forms[i] = i < 3
          ? linkLane(rowCount)
          : revisionLane();
    }
    final Map<Integer, Deque<Long>> listed = new HashMap<>();
    if ((flags & 4) != 0) {
      sections.add("listed");
      readListed(listed);
    }
    final Labels stored = (flags & 16) == 0
        ? null
        : readLabels(rowCount);
    final Map<Integer, Long> hashes = new HashMap<>();
    if ((flags & 32) != 0) {
      sections.add("hashes");
      for (int shape = 0; shape < shapeCount; shape++) {
        for (int row = 0; row < rowCount; row++) {
          for (int i = 0; codes[row] == shape && i < shapes.get(shape).entries().size(); i++) {
            if (RowRecordFixture.WITH_HASH.contains(shapes.get(shape).entries().get(i).kind())) {
              hashes.put(first[row] + i, signed(Long.BYTES));
            }
          }
        }
      }
      assertTrue(hashes.values().stream().anyMatch(hash -> hash != 0), "every hash is 0");
    }
    final int startWidth = (flags & 8) == 0
        ? 0
        : unsigned(1);

    final Map<List<Integer>, Integer> columnOf = new LinkedHashMap<>();
    final List<Column> columns = new ArrayList<>();
    final List<Place> places = new ArrayList<>();
    final int[] rowsOf = new int[shapeCount];
    for (final long code : codes) {
      rowsOf[(int) code]++;
    }
    for (int shape = 0; shape < shapeCount; shape++) {
      for (final Entry entry : shapes.get(shape).entries()) {
        if (entry.valueClass() == 0) {
          continue;
        }
        if (entry.valueClass() == 10 || entry.valueClass() == 13) {
          places.add(new Place(shape, -1, 0));
          continue;
        }
        final int column = columnOf.computeIfAbsent(List.of(entry.path(), entry.valueClass()), _ -> {
          columns.add(new Column(entry.valueClass(), new ArrayList<>()));
          return columns.size() - 1;
        });
        final List<Integer> values = columns.get(column).values();
        places.add(new Place(shape, column, values.size()));
        for (int i = 0; i < rowsOf[shape]; i++) {
          values.add(0);
        }
      }
    }
    final Form[] columnForms = new Form[columns.size()];
    for (int i = 0; i < columnForms.length; i++) {
      columnForms[i] = columnForm(columns.get(i));
    }

    final int[] laneWidths = new int[5];
    for (int i = 0; i < 5; i++) {
      laneWidths[i] = forms[i].width;
    }
    for (int from = 0; from < 5;) {
      int to = from + 1;
      int width = laneWidths[from];
      while (to < 5 && width + laneWidths[to] <= 56) {
        width += laneWidths[to++];
      }
      final int group = at;
      int shift = 0;
      for (int i = from; i < to; i++) {
        lanes[i] = field(group, width, shift, laneWidths[i], rowCount);
        shift += laneWidths[i];
      }
      skipLane(rowCount, width);
      from = to;
    }

    // For each place the codes of its rows; for a text of a row its start and end in the own texts.
    final long[][] placeCodes = new long[places.size()][];
    final long[][] starts = new long[places.size()][];
    for (int from = 0; from < places.size();) {
      from = valueGroup(places, from, columnForms, rowsOf, startWidth, placeCodes, starts);
    }
    for (int i = 0; i < columnForms.length; i++) {
      columnForms[i].readLane(columns.get(i));
    }
    final int ownAt = at;
    if ((flags & 8) != 0) {
      sections.add("own texts");
      assertEquals(Math.max(1, width((long) body.length - ownAt)), startWidth);
    } else {
      assertEquals(body.length, ownAt, "bytes behind the last field");
    }

    final int[] rank = new int[shapeCount];
    final List<List<byte[]>> valuesOfColumn = new ArrayList<>();
    for (int i = 0; i < columnForms.length; i++) {
      valuesOfColumn.add(new ArrayList<>());
    }
    for (int row = 0; row < rowCount; row++) {
      final int shape = (int) codes[row];
      final int number = rank[shape]++;
      final List<Entry> entries = shapes.get(shape).entries();
      rows.add(List.of(first[row], entries.size()));
      final long root = key + first[row];
      final boolean removed = entries.getFirst().kind() == 5;
      final long[] rootLinks = new long[3];
      for (int i = 0; i < 3; i++) {
        rootLinks[i] = forms[i].link(lanes[i][row], row, root);
        if (rootLinks[i] >= 0) {
          forms[i].targets.add(new long[] {rootLinks[i] - root, rootLinks[i]});
        }
        if (i < 2 && !removed) {
          forms[3 + i].targets.add(new long[] {forms[3 + i].revision(lanes[3 + i][row])});
        }
      }
      if (stored != null && !removed) {
        giveLabels(stored, row, first[row], entries);
      }
      int place = 0;
      while (place < places.size() && places.get(place).shape() < shape) {
        place++;
      }
      for (int i = 0; i < entries.size(); i++) {
        final Entry entry = entries.get(i);
        final int slot = first[row] + i;
        byte[] value = null;
        if (entry.valueClass() != 0) {
          final Place where = places.get(place);
          value = where.column() < 0
              ? new byte[0]
              : columnForms[where.column()].value(placeCodes[place][number], starts[place] == null
                  ? 0
                  : ownAt + starts[place][number], where.first() + number);
          if (where.column() >= 0) {
            valuesOfColumn.get(where.column()).add(value);
          }
          place++;
        }
        records.put(slot, removed
            ? new byte[] {5}
            : image(entry, slot, key, rootLinks, i == 0, forms[3].revision(lanes[3][row]),
                forms[4].revision(lanes[4][row]), listed, value, hashes.getOrDefault(slot, 0L)));
      }
    }
    assertTrue(listed.isEmpty(), "listed without being asked for: " + listed);
    for (int i = 0; i < 5; i++) {
      if (i < 3) {
        requireChoiceOfLinks(forms[i], rowCount);
      } else {
        requireChoiceOfRevisions(forms[i], rowCount);
      }
    }
    for (final Form form : columnForms) {
      form.requireChoiceOfDivisor();
    }
    if (stored != null) {
      assertTrue(labels.values().stream().anyMatch(label -> !label.isEmpty()), "labels without any division");
      stored.last().requireChoiceOfDivisor();
      assertEquals(stored.prefixes().size(), usedPrefixes, "a prefix that no row has");
    }
    long meanOfRow = 0;
    for (int i = 0; i < columnForms.length; i++) {
      if (columns.get(i).valueClass() == 3 || columns.get(i).valueClass() == 9) {
        meanOfRow += valuesOfColumn.get(i).stream().mapToLong(value -> value.length).sum();
      }
    }
    meanOfRow /= rowCount;
    for (int i = 0; i < columnForms.length; i++) {
      if (columns.get(i).valueClass() == 3 || columns.get(i).valueClass() == 9) {
        final PackedColumnModel.Choice choice =
            PackedColumnModel.choose(columns.get(i).valueClass() == 9, valuesOfColumn.get(i), meanOfRow);
        assertEquals(choice.form() + ' ' + choice.fields(), columnForms[i].form + ' ' + columnForms[i].statedFields(),
            "the form of a text column");
        sections.add(choice.form() + (columns.get(i).valueClass() == 9
            ? " of decimals"
            : ""));
      }
    }
  }

  private int usedPrefixes;

  /** The section <em>labels</em> of FMT-262. */
  private Labels readLabels(final int rowCount) {
    sections.add("labels");
    final int step = unsigned(4);
    final int count = unsigned(2);
    final int offsetWidth = unsigned(1);
    final Form last = columnForm(new Column(ValueClass.INTEGER, new ArrayList<>()));
    final long[] words = lane(rowCount, width(count - 1L) + last.width);
    final long[] offsets = lane(count + 1, offsetWidth);
    assertEquals(0, offsets[0]);
    assertEquals(Math.max(1, width(offsets[count])), offsetWidth);
    final List<List<Integer>> prefixes = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      final int[] divisions = new SirixDeweyID(Arrays.copyOfRange(body, at + (int) offsets[i], at + (int) offsets[i + 1])).getDivisionValues();
      final List<Integer> prefix = Arrays.stream(divisions).skip(1).boxed().toList();
      assertTrue(!prefixes.contains(prefix), "a prefix twice");
      prefixes.add(prefix);
    }
    at += (int) offsets[count];
    final int besides = unsigned(2);
    for (int i = 0, before = -1; i < besides; i++) {
      sections.add("labels beside the rows");
      final int slot = unsigned(2);
      assertTrue(slot > before && slot < 1_024, "slots that do not ascend");
      before = slot;
      final int length = unsigned(2);
      assertTrue(length > 0, "a label without bytes");
      labelsBeside.put(slot, Arrays.stream(new SirixDeweyID(Arrays.copyOfRange(body, at, at + length)).getDivisionValues())
                                   .skip(1)
                                   .boxed()
                                   .toList());
      at += length;
    }
    return new Labels(step, last, words, prefixes);
  }

  /** The label of the root of a row, and those that follow from it. */
  private void giveLabels(final Labels stored, final int row, final int slot, final List<Entry> entries) {
    final List<Integer> root = new ArrayList<>();
    final int kind = entries.getFirst().kind();
    if (kind == 31 || kind == 9) {
      assertEquals(0, stored.words()[row], "the word of a row without a label");
    } else {
      final int bits = width(stored.prefixes().size() - 1L);
      final int prefix = (int) (stored.words()[row] & (1L << bits) - 1);
      assertTrue(prefix <= usedPrefixes, "a prefix before the one in front of it");
      usedPrefixes = Math.max(usedPrefixes, prefix + 1);
      root.addAll(stored.prefixes().get(prefix));
      final long last = stored.last().base + (stored.words()[row] >>> bits) * stored.last().divisor;
      stored.last().numbers.add(BigInteger.valueOf(last));
      root.add((int) last);
    }
    labels.put(slot, root);
    for (int i = 1; i < entries.size(); i++) {
      final int parent = i + entries.get(i).parent();
      final boolean inRow = entries.get(i).parent() > -1_024 && parent >= 0 && parent < i;
      final int sort = sort(entries.get(i).kind());
      int front = 0;
      for (int k = inRow
          ? parent + 1
          : 0; k < i; k++) {
        final int other = k + entries.get(k).parent();
        final boolean otherInRow = k > 0 && entries.get(k).parent() > -1_024 && other >= 0 && other < k;
        front += otherInRow == inRow && (!inRow || other == parent && sort(entries.get(k).kind()) == sort)
            ? 1
            : 0;
      }
      final List<Integer> label = new ArrayList<>(inRow
          ? labels.get(slot + parent)
          : root.subList(0, root.size() - 1));
      if (inRow) {
        if (sort != 0) {
          label.add(sort == 2
              ? 1
              : 0);
        }
        label.add(front * stored.step() + stored.step() + 1);
      } else {
        assertEquals(sort(kind), sort);
        label.add(root.getLast() + front * stored.step());
      }
      labels.put(slot + i, label);
    }
  }

  /** 2 for an attribute, 13 for a namespace, 0 for a child. */
  private static int sort(final int kind) {
    return kind == 2 || kind == 13
        ? kind
        : 0;
  }

  private static long laneBytes(final int rows, final int width) {
    return ((long) rows * width + 7) / 8;
  }

  /** Try every form that the rules allow, one by one; for a few rows, as this takes its time. */
  private static void requireChoiceOfLinks(final Lane lane, final int rows) {
    final int marks = lane.targets.size() < rows
        ? 1
        : 0;
    if (lane.targets.isEmpty()) {
      return;
    }
    assertEquals(marks == 1, lane.withNull, "the mark of a lane with rows without a link");
    if (lane.targets.size() > 48) {
      return;
    }
    final int outlierBytes = 2 + (1 << lane.targets.stream().mapToInt(target -> log(target[0])).max().orElseThrow());
    long fewest = Long.MAX_VALUE;
    String best = "";
    for (int way = 0; way < 2; way++) { // relative first
      final int which = way;
      final long[] targets = lane.targets.stream().mapToLong(target -> target[which]).sorted().toArray();
      for (int width = 0; width <= 56; width++) {
        for (final long base : targets) {
          for (int without = 0; without < 2; without++) {
            final long largest = (1L << width) - 1 - marks - without;
            if (largest < 0) {
              continue;
            }
            int outside = 0;
            for (final long target : targets) {
              if (target < base || Long.compareUnsigned(target - base, largest) > 0) {
                outside++;
              }
            }
            final long bytes = laneBytes(rows, width) + (1L << log(base)) + (outside == 0
                ? 0
                : 2 + (long) outside * outlierBytes);
            if (outside > 0 == (without == 1) && bytes < fewest) {
              fewest = bytes;
              best = form(way == 0, width, base, outside);
            }
          }
        }
      }
    }
    assertEquals(best, form(lane.relative, lane.width, lane.base, lane.outliers.size()), "the form of a link lane");
  }

  private static String form(final boolean relative, final int width, final long base, final int outliers) {
    return (relative
        ? "relative"
        : "absolute") + ", width " + width + ", base " + base + ", outliers " + outliers;
  }

  private static void requireChoiceOfRevisions(final Lane lane, final int rows) {
    final List<Long> used = new ArrayList<>();
    for (final long[] revision : lane.targets) {
      if (!used.contains(revision[0])) {
        used.add(revision[0]);
      }
    }
    if (used.isEmpty()) {
      assertEquals(0, lane.width + lane.base + lane.dictionary.length);
      return;
    }
    final long least = used.stream().mapToLong(revision -> revision).min().orElseThrow();
    final long most = used.stream().mapToLong(revision -> revision).max().orElseThrow();
    final long plain = laneBytes(rows, width(most - least)) + (1L << log(least));
    final long dictionary =
        laneBytes(rows, width((long) used.size() - 1)) + 1 + ((long) used.size() << Math.max(log(least), log(most)));
    if (used.size() <= 64 && dictionary < plain) {
      assertEquals(used, Arrays.stream(lane.dictionary).boxed().toList(), "the dictionary of a revision lane");
    } else {
      assertEquals(0, lane.dictionary.length, "a dictionary of revisions that is not shorter");
      assertEquals(least, lane.base);
      assertEquals(width(most - least), lane.width);
    }
  }

  private int[] firstSlots(final int flags, final int firstSlot, final int rowCount, final long[] codes,
      final List<Shape> shapes) {
    final int[] first = new int[rowCount];
    final Map<Integer, Integer> gaps = new HashMap<>();
    if ((flags & 1) != 0) {
      sections.add("gap lane");
      final long[] all = lane(rowCount, 10);
      for (int row = 0; row < rowCount; row++) {
        gaps.put(row, (int) all[row]);
      }
    } else if ((flags & 2) != 0) {
      sections.add("gap list");
      for (final long gap : lane(unsigned(2), 20)) {
        gaps.put((int) (gap & 1023), (int) (gap >>> 10));
      }
    }
    int next = firstSlot;
    int real = 0;
    for (int row = 0; row < rowCount; row++) {
      first[row] = gaps.getOrDefault(row, next);
      real += first[row] == next
          ? 0
          : 1;
      next = first[row] + shapes.get((int) codes[row]).entries().size();
    }
    assertEquals(firstSlot, first[0]);
    if (real > 0) {
      assertEquals(2 + (real * 20 + 7) / 8 < (rowCount * 10 + 7) / 8, (flags & 2) != 0, "the shorter form of gaps");
    } else {
      assertEquals(0, flags & 3, "gaps without one");
    }
    return first;
  }

  private void readListed(final Map<Integer, Deque<Long>> listed) {
    final int head = unsigned(2);
    final int count = head & 0x3FFF;
    final int[] keys = new int[count];
    for (int i = 0; i < count; i++) {
      keys[i] = unsigned(2);
      assertTrue(i == 0 || keys[i] > keys[i - 1] || keys[i] == keys[i - 1] && (keys[i] & 7) == 7, "listed keys do not ascend");
    }
    int needed = 0;
    for (final int listedKey : keys) {
      final long value = signed(1 << (head >>> 14));
      needed = Math.max(needed, log(value));
      listed.computeIfAbsent(listedKey, _ -> new ArrayDeque<>()).add(value);
    }
    assertEquals(needed, head >>> 14, "the size of listed values");
  }

  /** The codes of one field of a group. */
  private long[] field(final int group, final int groupWidth, final int shift, final int width, final int count) {
    final long[] values = new long[count];
    for (int i = 0; i < count; i++) {
      values[i] = bits((group * 8L) + ((long) i * groupWidth) + shift, width);
    }
    return values;
  }

  private void skipLane(final int count, final int width) {
    final int used = count * width & 7;
    at += (count * width + 7) / 8;
    if (used != 0) {
      assertEquals(0, (body[at - 1] & 0xFF) >>> used, "a bit behind a lane");
    }
  }

  private int valueGroup(final List<Place> places, final int from, final Form[] forms, final int[] rowsOf,
      final int startWidth, final long[][] codes, final long[][] starts) {
    final int shape = places.get(from).shape();
    int width = 0;
    int fields = 0;
    int to = from;
    boolean own = false;
    final List<int[]> parts = new ArrayList<>(); // place, shift
    int startShift = 0;
    for (; to < places.size() && places.get(to).shape() == shape; to++) {
      if (places.get(to).column() < 0) {
        continue;
      }
      final Form form = forms[places.get(to).column()];
      final boolean first = form.own && !own;
      final int needed = form.width + (first
          ? startWidth
          : 0);
      if (fields > 0 && width + needed > 56) {
        break;
      }
      if (first) {
        startShift = width;
        width += startWidth;
        own = true;
      }
      parts.add(new int[] {to, width});
      width += form.width;
      fields++;
    }
    final int rowsOfShape = rowsOf[shape];
    final int group = at;
    final long[] start = field(group, width, startShift, own
        ? startWidth
        : 0, rowsOfShape);
    long[] end = new long[rowsOfShape];
    for (final int[] part : parts) {
      final Form form = forms[places.get(part[0]).column()];
      final long[] values = field(group, width, part[1], form.width, rowsOfShape);
      if (form.own) {
        starts[part[0]] = new long[rowsOfShape];
        codes[part[0]] = new long[rowsOfShape];
        for (int i = 0; i < rowsOfShape; i++) {
          starts[part[0]][i] = start[i] + end[i];
          codes[part[0]][i] = values[i] - end[i];
        }
        end = values;
      } else {
        codes[part[0]] = values;
      }
    }
    skipLane(rowsOfShape, width);
    if (width == 64) {
      sections.add("64 bits");
    }
    return to;
  }

  /** A form of a link or a revision lane. */
  private static final class Lane {
    /** What the rows have: for a link the distance from the root and the node key. */
    private final List<long[]> targets = new ArrayList<>();
    private int width;
    private boolean withNull;
    private boolean relative;
    private long base;
    private Map<Integer, Long> outliers = Map.of();
    private long[] dictionary = new long[0];

    long link(final long code, final int row, final long root) {
      int left = withNull
          ? 1
          : 0;
      if (withNull && code == 0) {
        return -1;
      }
      if (!outliers.isEmpty()) {
        if (code == left) {
          return root + Objects.requireNonNull(outliers.get(row));
        }
        left++;
      }
      return base + code - left + (relative
          ? root
          : 0);
    }

    int revision(final long code) {
      return (int) (dictionary.length > 0
          ? dictionary[(int) code]
          : base + code);
    }
  }

  private Lane linkLane(final int rowCount) {
    final Lane lane = new Lane();
    final int form = unsigned(2);
    lane.width = form & 127;
    lane.withNull = (form & 1 << 8) != 0;
    lane.relative = (form & 1 << 10) != 0;
    if (form == 1 << 8) {
      sections.add("no link");
      return lane;
    }
    sections.add(lane.relative
        ? "relative links"
        : "absolute links");
    lane.base = signed(1 << (form >>> 11 & 3));
    assertEquals(log(lane.base), form >>> 11 & 3, "the size of a base");
    if ((form & 1 << 9) != 0) {
      sections.add("outliers");
      final int count = unsigned(2);
      assertTrue(count >= 1 && count <= rowCount);
      final int[] outlierRows = new int[count];
      for (int i = 0; i < count; i++) {
        outlierRows[i] = unsigned(2);
      }
      lane.outliers = new HashMap<>();
      int needed = 0;
      for (final int row : outlierRows) {
        final long target = signed(1 << (form >>> 13 & 3));
        needed = Math.max(needed, log(target));
        lane.outliers.put(row, target);
      }
      assertEquals(needed, form >>> 13 & 3, "the size of outliers");
    }
    return lane;
  }

  private Lane revisionLane() {
    final Lane lane = new Lane();
    final int form = unsigned(2);
    lane.width = form & 127;
    final int size = 1 << (form >>> 12 & 3);
    if ((form & 1 << 11) == 0) {
      lane.base = signed(size);
      return lane;
    }
    sections.add("revision dictionary");
    lane.dictionary = new long[unsigned(1)];
    for (int i = 0; i < lane.dictionary.length; i++) {
      lane.dictionary[i] = signed(size);
    }
    assertEquals(width((long) lane.dictionary.length - 1), lane.width);
    return lane;
  }

  /** The form of a column. */
  private final class Form {
    private int valueClass;
    private int width;
    private long base;
    private long divisor = 1;
    private boolean own;
    private int offsetWidth;
    private int different;
    private final List<byte[]> dictionary = new ArrayList<>();
    /** The form of a text column by its name in {@link PackedColumnModel}, and the fields of its head. */
    private String form = "";
    private String fields = "";
    /** For a packed column the bits of a code. */
    private int packedWidth;
    private int baseBytes;
    private int largestScale;
    private int scaleBits;
    private List<byte[]> packedTexts = List.of();
    private final List<BigInteger> numbers = new ArrayList<>();

    /** The width of a column: the smallest that holds a range, but none from 57 to 63. */
    private static int numberWidth(final BigInteger range) {
      return range.bitLength() > 56
          ? 64
          : range.bitLength();
    }

    void requireChoiceOfDivisor() {
      if (numbers.isEmpty() || !form.isEmpty()) {
        return;
      }
      final BigInteger least = numbers.stream().reduce(BigInteger::min).orElseThrow();
      BigInteger common = BigInteger.ZERO;
      BigInteger range = BigInteger.ZERO;
      for (final BigInteger number : numbers) {
        common = common.gcd(number.subtract(least));
        range = range.max(number.subtract(least));
      }
      assertEquals(least.longValueExact(), base, "the base of a column");
      final int without = numberWidth(range);
      final boolean allowed = valueClass != 12 && range.bitLength() < 64 && common.compareTo(BigInteger.TWO) >= 0
          && common.bitLength() <= 27;
      final int with = allowed
          ? numberWidth(range.divide(common))
          : without;
      final boolean saves = (without - with) * numbers.size() > 40;
      assertEquals(saves
          ? common.longValueExact()
          : 1, divisor, "the divisor of a column");
      assertEquals(saves
          ? with
          : without, width, "the width of a column");
    }

    void readLane(final Column column) {
      if (form.equals("dictionary")) {
        readDictionary(column);
      } else if (form.startsWith("letters")) {
        readLetters(different > 0
            ? different
            : column.values().size());
      } else if (form.equals("numbers in a dictionary")) {
        readNumberHead();
        packedTexts = new ArrayList<>();
        final int lane = at;
        for (int i = 0; i < different; i++) {
          packedTexts.add(packedNumber(bits(lane * 8L + (long) i * packedWidth, packedWidth)));
        }
        skipLane(different, packedWidth);
      }
    }

    String statedFields() {
      return form.startsWith("numbers")
          ? fields + divisor
          : fields;
    }

    private void readNumberHead() {
      if (valueClass == 9) {
        largestScale = unsigned(1);
        scaleBits = unsigned(1);
      }
      base = signed(baseBytes);
      fields = "width " + packedWidth + " base " + base + " scale " + largestScale + "/" + scaleBits + " divisor ";
    }

    private byte[] packedNumber(final long code) {
      final long above = scaleBits == 0
          ? code
          : code >>> scaleBits;
      final BigInteger number = new BigInteger(Long.toUnsignedString(above)).multiply(BigInteger.valueOf(divisor))
                                                                           .add(BigInteger.valueOf(base));
      if (valueClass != 9) {
        return number.toString().getBytes(StandardCharsets.US_ASCII);
      }
      final byte[] digits = number.toByteArray();
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      out.write(5);
      out.write(digits.length);
      out.writeBytes(digits);
      out.write((int) (2 * (largestScale - (code & (1L << scaleBits) - 1))));
      return out.toByteArray();
    }

    private void readLetters(final int texts) {
      final int length = unsigned(1);
      final int front = unsigned(1);
      final int between = unsigned(1);
      final int middle = unsigned(1);
      final int first = unsigned(1);
      final StringBuilder steps = new StringBuilder();
      final char[] letterOf = new char[1 << packedWidth];
      for (int code = 0; code < letterOf.length; code++) {
        letterOf[code] = (char) (first + code);
      }
      for (int left = unsigned(1); left > 0; left--) {
        final int from = unsigned(1);
        final int size = unsigned(1);
        steps.append(' ').append(from).append('+').append(size);
        for (int code = from; code < letterOf.length; code++) {
          letterOf[code] += (char) size;
        }
      }
      fields = "width " + packedWidth + " length " + length + " front " + front + " between " + between + " middle "
          + middle + " first " + first + " steps" + steps;
      final byte[] constants = Arrays.copyOfRange(body, at, at + front + middle);
      at += front + middle;
      final int letters = length - front - middle;
      final int lane = at;
      packedTexts = new ArrayList<>();
      for (int text = 0; text < texts; text++) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(constants, 0, front);
        for (int i = 0; i < letters; i++) {
          if (i == between) {
            out.write(constants, front, middle);
          }
          out.write(letterOf[(int) bits(lane * 8L + ((long) text * letters + i) * packedWidth, packedWidth)]);
        }
        if (between == letters) {
          out.write(constants, front, middle);
        }
        packedTexts.add(out.toByteArray());
      }
      skipLane(texts, letters * packedWidth);
    }

    void readDictionary(final Column column) {
      sections.add("dictionary");
      final long[] offsets = lane(different + 1, offsetWidth);
      for (int i = 0; i < different; i++) {
        dictionary.add(Arrays.copyOfRange(body, at + (int) offsets[i], at + (int) offsets[i + 1]));
      }
      at += (int) offsets[different];
      assertEquals(Math.max(1, width(offsets[different])), offsetWidth);
      assertTrue(different < column.values().size());
    }

    /** The value behind its tag, as a record image has it. */
    byte[] value(final long code, final long textAt, final int number) {
      if (form.equals("numbers")) {
        return packedNumber(code);
      }
      if (!packedTexts.isEmpty()) {
        return packedTexts.get(different > 0
            ? (int) code
            : number);
      }
      if (own) {
        return Arrays.copyOfRange(body, (int) textAt, (int) (textAt + code));
      }
      if (different > 0) {
        return dictionary.get((int) code);
      }
      final long value = base + code * divisor;
      numbers.add(BigInteger.valueOf(value));
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      switch (valueClass) {
        case 1 -> {
          out.write(2);
          ShapeFixture.varint(out, (value << 1) ^ (value >> 63));
        }
        case 8 -> {
          out.write(3);
          ShapeFixture.varint(out, (value << 1) ^ (value >> 63));
        }
        case 2 -> out.write((int) value);
        case 11 -> {
          out.write(0);
          for (int i = 0; i < 8; i++) {
            out.write((int) (value >>> (8 * i)));
          }
        }
        default -> out.writeBytes(time(value).getBytes(StandardCharsets.US_ASCII));
      }
      return out.toByteArray();
    }

    private String time(final long number) {
      if (valueClass == 4) {
        return LocalDate.ofEpochDay(number).toString();
      }
      if (valueClass == 12) {
        final LocalDate day = LocalDate.of(0, 3, 1).plusDays(number >> 27);
        return day.atStartOfDay()
                  .plusNanos((number & (1 << 27) - 1) * 1_000_000)
                  .format(DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'"));
      }
      return LocalDateTime.ofEpochSecond(number, 0, ZoneOffset.UTC)
                          .format(DateTimeFormatter.ofPattern(valueClass == 5
                              ? "uuuu-MM-dd'T'HH:mm:ss"
                              : valueClass == 6
                                  ? "uuuu-MM-dd HH:mm:ss"
                                  : "uuuu-MM-dd'T'HH:mm:ss'Z'"));
    }
  }

  private Form columnForm(final Column column) {
    final Form form = new Form();
    form.valueClass = column.valueClass();
    final int descriptor = unsigned(2);
    form.width = descriptor >>> 8 & 127;
    if (column.valueClass() == 3 || column.valueClass() == 9) {
      form.own = (descriptor & 4) != 0;
      final boolean asNumbers = (descriptor & 2) != 0;
      final boolean asLetters = (descriptor & 1 << 6) != 0;
      final boolean inDictionary = (descriptor & 1 << 7) != 0;
      if (form.own) {
        form.form = "own";
        assertEquals(4, descriptor & 0x80FF);
      } else if (asNumbers || asLetters) {
        form.packedWidth = form.width;
        form.width = asNumbers
            ? form.width
            : 0;
        form.form = (asNumbers
            ? "numbers"
            : "letters") + (inDictionary
                ? " in a dictionary"
                : "");
        form.baseBytes = 1 << (descriptor >>> 4 & 3);
        if (inDictionary) {
          form.different = unsigned(2);
          form.width = width((long) form.different - 1);
        } else if (asNumbers) {
          form.readNumberHead();
        }
        if ((descriptor & 8) != 0) {
          form.divisor = unsigned(4);
        }
      } else {
        form.form = "dictionary";
        form.offsetWidth = unsigned(1);
        form.different = unsigned(2);
        assertEquals(width((long) form.different - 1), form.width);
      }
      return form;
    }
    sections.add("class " + column.valueClass());
    form.base = signed(1 << (descriptor & 3));
    assertEquals(log(form.base), descriptor & 3, "the size of a base");
    if ((descriptor & 4) != 0) {
      sections.add("divisor");
      form.divisor = unsigned(4);
    }
    return form;
  }

  private static long take(final Map<Integer, Deque<Long>> listed, final int slot, final int what) {
    final Deque<Long> values = Objects.requireNonNull(listed.get(slot * 8 + what), "not listed");
    final long value = values.remove();
    if (values.isEmpty()) {
      listed.remove(slot * 8 + what);
    }
    return value;
  }

  private static long[] keys(final List<Integer> stored, final int slot, final long own, final Map<Integer, Deque<Long>> listed) {
    return stored.stream().mapToLong(key -> own + (key == ShapeFixture.LISTED
        ? take(listed, slot, 7)
        : key)).toArray();
  }

  /** The record image, in the field order of the slotted form. */
  private static byte[] image(final Entry entry, final int slot, final long key, final long[] rootLinks,
      final boolean root, final int previous, final int last, final Map<Integer, Deque<Long>> listed, final byte @Nullable [] value,
      final long hash) {
    final long own = key + slot;
    final long[] links = new long[5];
    final int[] stored = {entry.parent(), entry.right(), entry.left(), entry.first(), entry.last()};
    for (final int which : LINK_OF_LISTED) {
      if (root && which < 3) {
        links[which] = rootLinks[which];
      } else if (stored[which] == ShapeFixture.NONE) {
        links[which] = -1;
      } else if (stored[which] == ShapeFixture.LISTED) {
        links[which] = own + take(listed, slot, which);
      } else if (stored[which] == ShapeFixture.AS_ROOT) {
        links[which] = rootLinks[0];
      } else {
        links[which] = own + stored[which];
      }
    }
    final long children = entry.children() == ShapeEntry.COUNT_LISTED
        ? take(listed, slot, 5)
        : entry.children();
    final long descendants = entry.descendants() == ShapeEntry.COUNT_LISTED
        ? take(listed, slot, 6)
        : entry.descendants() == ShapeEntry.COUNT_ABSENT
            ? -1
            : entry.descendants();
    final byte[] stated = switch (entry.valueClass()) {
      case 3, 4, 5, 6, 7, 12 -> RowRecordFixture.text(Objects.requireNonNull(value));
      case 10 -> new byte[] {2, 0};
      case 13 -> new byte[] {0x7F};
      default -> value;
    };
    return new RowRecordFixture(slot, entry.kind(), links, children, descendants, entry.name(), entry.path(), previous,
        last, stated, new RowRecordFixture.Xml(entry.qualified().prefix(), entry.qualified().uri(),
            keys(entry.qualified().namespaces(), slot, own, listed),
            keys(entry.qualified().attributes(), slot, own, listed)), hash, null).image(key);
  }
}
