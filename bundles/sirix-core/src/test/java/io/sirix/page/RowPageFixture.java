/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.page.pax.RegionTable;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.settings.RegionCompressionType;

import org.jspecify.annotations.Nullable;

import java.io.ByteArrayOutputStream;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

/** Pages of records that a test knows, and random ones. */
final class RowPageFixture {

  static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("rows").build();
  /** A resource with labels. */
  static final ResourceConfiguration LABELLED = ResourceConfiguration.newBuilder("rows").useDeweyIDs(true).build();
  /** The distance that new siblings get. */
  private static final int STEP = SirixDeweyID.getDistanceToSibling();
  /** Divisions around the limits of each length, the largest one that a row page has included. */
  private static final int[] LIMITS = {0, 1, 2, 126, 127, 128, 16_510, 16_511, 2_113_662, 2_113_663, 270_549_118};

  private static final int[] KINDS = {24, 25, 27, 28, 29, 30, 48, 49, 50, 51, 52, 53};
  private static final int[] KINDS_OF_XML = {1, 1, 1, 2, 3, 3, 7, 8, 13};
  private static final String[] NEAR_TIMES = {"2024-02-30", "2024-1-01", "0000-01-01", "2023-02-29T00:00:00",
      "2024-01-01T24:00:00Z", "2024-01-01T00:00:60Z", "2024-01-01T00:00:00+", "2024-01-01T00:00:00.0000Z",
      "2024-01-01t00:00:00Z", "2024-01-01T00:00:00z", "2024-01-01 00:00:00Z", "+024-01-01", "1", "-0", "1e5", ""};

  private RowPageFixture() {}

  /** The bytes of a page in the slotted form without its body, after the page was written so. */
  static long bytesWithoutBody(final KeyValueLeafPage page) {
    final RegionTable regions = page.getRegionTable();
    if (regions == null) {
      return RowFormChoice.bytesWithoutBody(page, Integer.BYTES);
    }
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    regions.write(sink, CONFIG.regionCompressionType == RegionCompressionType.LZ77);
    return RowFormChoice.bytesWithoutBody(page, sink.writePosition());
  }

  /** What the slotted form of a page counts for (FMT-265), after the page was written so with {@code image} bytes. */
  static long slottedCount(final KeyValueLeafPage page, final long image) {
    return Math.max(image, bytesWithoutBody(page) + page.getCachedPopulatedCount() / 4);
  }

  /** A page of the document index with these records and an overflow reference where one needs it. */
  static KeyValueLeafPage page(final long pageKey, final int revision, final List<RowRecordFixture> records) {
    return page(config(records), pageKey, revision, records);
  }

  /** The configuration of a resource that can have these records: one with labels if one of them has a label. */
  static ResourceConfiguration config(final List<RowRecordFixture> records) {
    return records.stream().anyMatch(fixture -> fixture.label() != null)
        ? LABELLED
        : CONFIG;
  }

  static KeyValueLeafPage page(final ResourceConfiguration config, final long pageKey, final int revision,
      final List<RowRecordFixture> records) {
    final KeyValueLeafPage page = new KeyValueLeafPage(pageKey, IndexType.DOCUMENT, config, revision, null, null);
    for (final RowRecordFixture fixture : records) {
      final long nodeKey = (pageKey << 10) + fixture.slot();
      if (isOverflow(fixture)) {
        // A place of its own in the page that a file can have, whatever the page key is.
        page.setPageReference(nodeKey, new PageReference().setKey(8L * (nodeKey & (1L << 40) - 1) + 512));
      }
      final byte[] image = fixture.image(pageKey << 10);
      final int kind = fixture.kind() == 5
          ? 0
          : fixture.kind();
      if (config.areDeweyIDsStored) {
        final byte[] label = fixture.labelBytes();
        final long at = page.prepareHeapForDirectWrite(image.length, label.length);
        MemorySegment.copy(image, 0, page.getSlottedPage(), ValueLayout.JAVA_BYTE, at, image.length);
        page.completeDirectWrite(kind, nodeKey, fixture.slot(), image.length, label);
      } else {
        page.setSlotWithNodeKind(MemorySegment.ofArray(image), fixture.slot(), kind);
      }
    }
    return page;
  }

  /**
   * Let a page say of a slot without a record that the record is in an overflow page as a whole, and give it its label where
   * the slotted form has that.
   */
  static void addRecordInOverflowPage(final KeyValueLeafPage page, final int slot, final long place,
      final int @Nullable [] label) {
    page.setPageReference((page.getPageKey() << 10) + slot, new PageReference().setKey(place));
    if (label != null) {
      final byte[] bytes = RowRecordFixture.removed(slot).withLabel(label).labelBytes();
      final byte[] image = Arrays.copyOf(bytes, bytes.length + 2);
      image[bytes.length] = (byte) bytes.length;
      image[bytes.length + 1] = (byte) (bytes.length >>> 8);
      page.publishSideSlot(slot, page.prepareSideSlot(0, image, image.length));
    }
  }

  /**
   * Put some records of a page with labels into overflow pages as a whole, in slots that are free, most of them with a
   * label. A page that has no row with a label gets none.
   *
   * @return their labels by slot
   */
  static Map<Integer, List<Integer>> addRecordsInOverflowPages(final Random random, final KeyValueLeafPage page,
      final List<RowRecordFixture> records) {
    final Map<Integer, List<Integer>> labels = new TreeMap<>();
    if (records.stream().noneMatch(fixture -> fixture.label() != null)) {
      return labels;
    }
    final Set<Integer> used = new HashSet<>();
    records.forEach(fixture -> used.add(fixture.slot()));
    for (int i = random.nextBoolean()
        ? 0
        : random.nextInt(1 + random.nextInt(40)); i > 0; i--) {
      final int slot = random.nextInt(1_024);
      if (used.add(slot)) {
        final int[] label = random.nextInt(8) == 0
            ? null
            : any(random);
        addRecordInOverflowPage(page, slot, 8L * random.nextInt(1 << 20) + 8, label);
        if (label != null) {
          labels.put(slot, Arrays.stream(label).boxed().toList());
        }
      }
    }
    return labels;
  }

  static boolean isOverflow(final RowRecordFixture fixture) {
    final byte[] value = fixture.value();
    return value != null && ((fixture.kind() == 50 && value[0] == 2) || (fixture.kind() == 49 && value[0] == 0x7F));
  }

  /** The division into rows by the rules of FMT-261, applied record by record: first slot and length. */
  static List<List<Integer>> rows(final long pageKey, final List<RowRecordFixture> records) {
    final Set<Integer> starts = new HashSet<>();
    int start = 0;
    for (int i = 0; i < records.size(); i++) {
      if (starts.contains(i)) {
        start = i;
      } else if (i == 0 || starts(pageKey, records, start, i)) {
        starts.add(i);
        start = i;
      }
      if (start == i && records.get(i).kind() == 5) {
        int left = 1;
        while (i + left < records.size() && follows(records, i + left) && records.get(i + left).kind() == 5) {
          left++;
        }
        int length = 64;
        while (length > left) {
          length /= 2;
        }
        if (left > length) {
          starts.add(i + length);
        }
      }
    }
    final List<Integer> ascending = starts.stream().sorted().toList();
    final List<List<Integer>> rows = new ArrayList<>();
    for (int i = 0; i < ascending.size(); i++) {
      final int end = i + 1 < ascending.size()
          ? ascending.get(i + 1)
          : records.size();
      rows.add(List.of(records.get(ascending.get(i)).slot(), end - ascending.get(i)));
    }
    return rows;
  }

  private static boolean follows(final List<RowRecordFixture> records, final int i) {
    return records.get(i).slot() == records.get(i - 1).slot() + 1;
  }

  private static boolean isPlain(final RowRecordFixture fixture) {
    return fixture.kind() >= 27 && fixture.kind() <= 30;
  }

  private static boolean starts(final long pageKey, final List<RowRecordFixture> records, final int start,
      final int i) {
    final RowRecordFixture fixture = records.get(i);
    final RowRecordFixture front = records.get(i - 1);
    if (!follows(records, i) || fixture.kind() == 24 || fixture.kind() == 31 || fixture.kind() == 9) {
      return true;
    }
    if (fixture.kind() == 5 || front.kind() == 5) {
      return fixture.kind() != front.kind();
    }
    if (fixture.previous() != front.previous() || fixture.last() != front.last()) {
      return true;
    }
    if (!labelFollows(pageKey << 10, records, start, i)) {
      return true;
    }
    final long parent = fixture.links()[0];
    final long key = pageKey << 10;
    final boolean inRow = parent >= key + records.get(start).slot() && parent < key + fixture.slot();
    if (!inRow && parent != records.get(start).links()[0]) {
      return true;
    }
    if (fixture.kind() == 1) {
      return fixture.children() > 1 || records.subList(start, i).stream().filter(
          other -> other.kind() == 1 && other.path() == fixture.path()).count() >= 4;
    }
    if (!isPlain(fixture)) {
      return false;
    }
    for (int k = 1; k <= 8; k++) {
      if (i - k < 0 || !isPlain(records.get(i - k)) || !follows(records, i - k + 1)) {
        return false;
      }
    }
    return true;
  }

  /** Rule 9 of FMT-261 for a record that is in the row in front of it by every other rule; of no meaning otherwise. */
  private static boolean labelFollows(final long firstKey, final List<RowRecordFixture> records, final int start,
      final int i) {
    final RowRecordFixture fixture = records.get(i);
    if (fixture.label() == null) {
      return true;
    }
    final RowRecordFixture root = records.get(start);
    final long parent = fixture.links()[0];
    final int sort = sort(fixture);
    int front = 0;
    if (parent == root.links()[0]) {
      for (int k = start; k < i; k++) {
        front += records.get(k).links()[0] == parent
            ? 1
            : 0;
      }
      if (sort(root) != sort || root.label() == null) {
        return false;
      }
      final int[] expected = root.label().clone();
      expected[expected.length - 1] += front * STEP;
      return Arrays.equals(expected, fixture.label());
    }
    final int parentAt = start + (int) (parent - firstKey - root.slot());
    if (parentAt < start || parentAt >= i) {
      return false; // starts a row anyway
    }
    for (int k = parentAt + 1; k < i; k++) {
      front += records.get(k).links()[0] == parent && sort(records.get(k)) == sort
          ? 1
          : 0;
    }
    return Arrays.equals(label(records.get(parentAt), sort, front), fixture.label());
  }

  private static int sort(final RowRecordFixture fixture) {
    return fixture.kind() == 2 || fixture.kind() == 13
        ? fixture.kind()
        : 0;
  }

  /** The label of a record with so many others of its sort in front below the same parent. */
  private static int[] label(final RowRecordFixture parent, final int sort, final int front) {
    final int[] above = parent.label() == null
        ? new int[0]
        : parent.label();
    final int[] label = Arrays.copyOf(above, above.length + (sort == 0
        ? 1
        : 2));
    if (sort != 0) {
      label[above.length] = sort == 2
          ? 1
          : 0;
    }
    label[label.length - 1] = front * STEP + STEP + 1;
    return label;
  }

  /** Give labels to records: most as a document that is loaded has them, some as after changes, some any. */
  static List<RowRecordFixture> withLabels(final Random random, final long pageKey, final List<RowRecordFixture> records) {
    final int strange = 1 + random.nextInt(60);
    final List<RowRecordFixture> labelled = new ArrayList<>();
    final Map<Long, RowRecordFixture> byKey = new HashMap<>();
    final Map<List<Long>, Integer> front = new HashMap<>();
    final Map<Long, int[]> lastOf = new HashMap<>();
    for (final RowRecordFixture fixture : records) {
      final long key = (pageKey << 10) + fixture.slot();
      if (fixture.kind() == 5 || fixture.kind() == 31 || fixture.kind() == 9) {
        labelled.add(fixture);
        byKey.put(key, fixture);
        continue;
      }
      final long parent = fixture.links()[0];
      final RowRecordFixture above = byKey.get(parent);
      final int[] before = lastOf.get(parent);
      final int sort = sort(fixture);
      int[] label;
      if (above != null && above.kind() != 5) {
        label = label(above, sort, front.merge(List.of(parent, (long) sort), 1, Integer::sum) - 1);
      } else if (before != null) {
        label = before.clone();
        label[label.length - 1] = Math.min(270_549_118, label[label.length - 1] + STEP);
      } else {
        label = any(random);
      }
      if (random.nextInt(strange) == 0) {
        if (random.nextBoolean()) {
          label = any(random);
        } else {
          label = label.clone();
          label[random.nextInt(label.length)] = LIMITS[random.nextInt(LIMITS.length)];
        }
      }
      if (Arrays.stream(label).anyMatch(division -> division > 270_549_118)) {
        label = any(random);
      }
      final RowRecordFixture with = fixture.withLabel(label);
      labelled.add(with);
      byKey.put(key, with);
      lastOf.put(parent, label);
    }
    return labelled;
  }

  /** A label of any divisions. */
  static int[] any(final Random random) {
    return random.ints(1 + random.nextInt(random.nextInt(9) == 0
        ? 40
        : 6), 0, 2 * LIMITS.length).map(choice -> choice < LIMITS.length
            ? LIMITS[choice]
            : 1 + STEP * (choice - LIMITS.length)).toArray();
  }

  /** As {@link #random}, a third of them of a resource with labels. */
  static List<RowRecordFixture> randomWithLabels(final Random random, final long pageKey) {
    return randomWithLabels(random, pageKey, false);
  }

  /** As {@link #randomWithLabels(Random, long)}, of a document of XML or of JSON. */
  static List<RowRecordFixture> randomWithLabels(final Random random, final long pageKey, final boolean xml) {
    final List<RowRecordFixture> records = random(random, pageKey, xml);
    return random.nextInt(3) == 0
        ? withLabels(random, pageKey, records)
        : records;
  }

  /** Records of any page that the rules allow, from orderly to wild. */
  static List<RowRecordFixture> random(final Random random, final long pageKey) {
    return random(random, pageKey, false);
  }

  private static List<RowRecordFixture> random(final Random random, final long pageKey, final boolean xml) {
    final int wildness = random.nextInt(4); // 0: like a document, 3: anything anywhere
    final int most = random.nextInt(5) == 0
        ? 1_024
        : 1 + random.nextInt(200);
    final boolean withoutDescendants = random.nextInt(8) == 0;
    final List<RowRecordFixture> records = new ArrayList<>();
    final long firstKey = pageKey << 10;
    int slot = random.nextInt(3) == 0
        ? 0
        : random.nextInt(1_024);
    if (pageKey == 0 && slot == 0) {
      records.add(new RowRecordFixture(0, xml
          ? 9
          : 31, new long[] {-1, -1, -1, 1, 1 + random.nextInt(2_000)}, random.nextInt(9),
          descendants(random, withoutDescendants), 0, 0, -1, revision(random, wildness), null));
      slot = 1;
    }
    int previous = -1;
    int last = revision(random, wildness);
    long parent = firstKey + Math.max(0, slot - 1);
    int run = 0;
    int runKind = 24;
    while (slot < 1_024 && records.size() < most) {
      if (run == 0) {
        run = 1 + random.nextInt(random.nextInt(4) == 0
            ? 90
            : 12);
        runKind = random.nextInt(4) == 0
            ? 5
            : !xml && wildness > 1 && random.nextBoolean()
                ? 27 + random.nextInt(4)
                : 0;
        if (random.nextInt(4) == 0) {
          slot += random.nextInt(20);
          if (slot >= 1_024) {
            break;
          }
        }
        if (random.nextInt(3) == 0) {
          previous = random.nextInt(3) == 0
              ? -1
              : revision(random, wildness);
          last = revision(random, wildness);
        }
        parent = random.nextBoolean()
            ? firstKey + slot
            : target(random, firstKey + slot, wildness);
      }
      run--;
      if (runKind == 5) {
        records.add(RowRecordFixture.removed(slot++));
        continue;
      }
      if (xml) {
        records.add(recordOfXml(random, slot, KINDS_OF_XML[random.nextInt(KINDS_OF_XML.length)], firstKey, parent, previous, last,
            wildness, withoutDescendants));
        slot++;
        continue;
      }
      final int kind = runKind != 0
          ? runKind
          : run % 7 == 6
              ? 24
              : KINDS[random.nextInt(KINDS.length)];
      records.add(record(random, slot, kind, firstKey, parent, previous, last, wildness, withoutDescendants));
      slot++;
    }
    if (records.isEmpty()) {
      records.add(RowRecordFixture.removed(1_023));
    }
    if (random.nextInt(3) == 0) {
      // A resource with hashes, in which one of 0 is possible too.
      records.replaceAll(fixture -> fixture.withHash(random.nextInt(8) == 0
          ? 0
          : random.nextLong()));
    }
    return records;
  }

  private static RowRecordFixture record(final Random random, final int slot, final int kind, final long firstKey,
      final long parent, final int previous, final int last, final int wildness, final boolean withoutDescendants) {
    final long key = firstKey + slot;
    final boolean container = kind == 24 || kind == 25 || kind >= 52;
    final long[] links = {parent == key || random.nextInt(9) == 0
        ? target(random, key, wildness)
        : parent, sibling(random, key, 1, wildness), sibling(random, key, -1, wildness), -1, -1};
    if (container && random.nextInt(4) != 0) {
      links[3] = sibling(random, key, 1, wildness);
      links[4] = sibling(random, key, 5, wildness);
    }
    return new RowRecordFixture(slot, kind, links, container
        ? count(random)
        : 0, container
            ? descendants(random, withoutDescendants)
            : 0, kind >= 48
                ? integer(random, wildness)
                : 0, kind == 25 || kind >= 48
                    ? Math.max(-1, integer(random, wildness))
                    : 0, previous, last, value(random, kind));
  }

  private static RowRecordFixture recordOfXml(final Random random, final int slot, final int kind, final long firstKey,
      final long parent, final int previous, final int last, final int wildness, final boolean withoutDescendants) {
    final long key = firstKey + slot;
    final boolean element = kind == 1;
    final boolean named = element || kind == 2 || kind == 7 || kind == 13;
    final boolean alone = kind == 2 || kind == 13;
    final long[] links = {parent == key || random.nextInt(9) == 0
        ? target(random, key, wildness)
        : parent, alone
            ? -1
            : sibling(random, key, 1, wildness), alone
                ? -1
                : sibling(random, key, -1, wildness), -1, -1};
    final long children = element && random.nextInt(3) == 0
        ? count(random)
        : element
            ? random.nextInt(2)
            : 0;
    if (element && random.nextInt(4) != 0) {
      links[3] = sibling(random, key, 1, wildness);
      links[4] = sibling(random, key, 5, wildness);
    }
    return new RowRecordFixture(slot, kind, links, children, element
        ? descendants(random, withoutDescendants)
        : 0, named
            ? integer(random, wildness)
            : 0, named
                ? Math.max(-1, integer(random, wildness))
                : 0, previous, last, element || kind == 13
                    ? null
                    : RowRecordFixture.text(text(random)), new RowRecordFixture.Xml(named && random.nextInt(3) == 0
                        ? integer(random, wildness)
                        : -1, named && random.nextInt(3) == 0
                            ? integer(random, wildness)
                            : -1, keys(random, key, element, wildness), keys(random, key, element, wildness)), 0, null);
  }

  /** The keys of the namespaces or attributes of an element: mostly the nodes behind it, which is where a document has them. */
  private static long[] keys(final Random random, final long key, final boolean element, final int wildness) {
    final int count = !element || random.nextInt(3) != 0
        ? 0
        : random.nextInt(15) == 0
            ? random.nextInt(20)
            : 1 + random.nextInt(3);
    final long[] keys = new long[count];
    for (int i = 0; i < count; i++) {
      keys[i] = random.nextInt(5) == 0
          ? Math.max(0, target(random, key, wildness))
          : key + 1 + i;
      if (keys[i] == key || keys[i] < 0) { // itself, or behind the last node key there is
        keys[i] = key == 0
            ? 1
            : key - 1;
      }
    }
    return keys;
  }

  private static long descendants(final Random random, final boolean without) {
    return without
        ? -1
        : count(random);
  }

  private static long count(final Random random) {
    return switch (random.nextInt(12)) {
      case 0 -> 63 + random.nextInt(4);
      case 1 -> 1_020 + random.nextInt(9);
      case 2 -> random.nextLong() >>> (1 + random.nextInt(60));
      default -> random.nextInt(9);
    };
  }

  private static int revision(final Random random, final int wildness) {
    return wildness == 3 && random.nextInt(4) == 0
        ? random.nextInt()
        : random.nextInt(wildness == 2
            ? 5_000
            : 6);
  }

  private static int integer(final Random random, final int wildness) {
    return wildness == 3 && random.nextInt(9) == 0
        ? random.nextInt()
        : random.nextInt(6);
  }

  private static long sibling(final Random random, final long key, final int distance, final int wildness) {
    return random.nextInt(6) == 0
        ? target(random, key, wildness)
        : Math.max(-1, key + distance);
  }

  private static long target(final Random random, final long key, final int wildness) {
    return switch (random.nextInt(6)) {
      case 0 -> -1;
      case 1 -> wildness == 3
          ? random.nextLong() >>> (1 + random.nextInt(62))
          : Math.max(-1, key + 100_000 * (long) wildness);
      case 2 -> Math.max(-1, key + 60 + random.nextInt(9));
      case 3 -> Math.max(-1, key - 60 - random.nextInt(9));
      default -> Math.max(-1, key - 30 + random.nextInt(61));
    };
  }

  private static byte[] value(final Random random, final int kind) {
    return switch (kind) {
      case 27, 48 -> new byte[] {(byte) random.nextInt(2)};
      case 28, 49 -> number(random, kind);
      case 30, 50 -> kind == 50 && random.nextInt(25) == 0
          ? new byte[] {2, 0}
          : RowRecordFixture.text(text(random));
      default -> null;
    };
  }

  /** A number of any type as a record stores it. */
  static byte[] stored(final Number number) {
    final BytesOut<?> out = Bytes.elasticOffHeapByteBuffer();
    NodeKind.serializeNumber(number, out);
    return out.toByteArray();
  }

  private static byte[] number(final Random random, final int kind) {
    final int choice = random.nextInt(12);
    if (choice == 0 && kind == 49) {
      return new byte[] {0x7F};
    }
    if (choice == 1) {
      final byte[] raw = new byte[9];
      random.nextBytes(raw);
      raw[0] = 0;
      return raw;
    }
    if (choice == 2) {
      final BigInteger digits = new BigInteger(random.nextInt(12) == 0
          ? 1_200
          : 1 + random.nextInt(90), random).subtract(BigInteger.valueOf(random.nextInt(9)));
      return stored(switch (random.nextInt(3)) {
        case 0 -> random.nextFloat();
        case 1 -> digits;
        default -> new BigDecimal(digits, random.nextInt(3) * 70 - 20);
      });
    }
    if (choice < 6) {
      return RowRecordFixture.number(3, switch (random.nextInt(4)) {
        case 0 -> random.nextLong();
        case 1 -> Long.MIN_VALUE + random.nextInt(3);
        case 2 -> Long.MAX_VALUE - random.nextInt(3);
        default -> 86_400_000L * random.nextInt(900);
      });
    }
    return RowRecordFixture.number(2, choice == 6
        ? random.nextInt()
        : 100 * random.nextInt(50));
  }

  private static byte[] text(final Random random) {
    final int choice = random.nextInt(10);
    if (choice == 0) {
      return NEAR_TIMES[random.nextInt(NEAR_TIMES.length)].getBytes(StandardCharsets.UTF_8);
    }
    if (choice < 5) {
      final LocalDateTime time = LocalDateTime.of(1 + random.nextInt(random.nextInt(9) == 0
          ? 9_999
          : 2_030), 1 + random.nextInt(12), 1 + random.nextInt(28), random.nextInt(24), random.nextInt(60), random.nextInt(60));
      final String date = String.format("%04d-%02d-%02d", time.getYear(), time.getMonthValue(), time.getDayOfMonth());
      final String clock = String.format("%02d:%02d:%02d", time.getHour(), time.getMinute(), time.getSecond());
      return (switch (choice) {
        case 1 -> date;
        case 2 -> date + "T" + clock + "Z";
        case 3 -> date + (random.nextBoolean()
            ? " "
            : "T") + clock;
        default -> date + "T" + clock + String.format(".%03dZ", random.nextInt(1_000));
      }).getBytes(StandardCharsets.UTF_8);
    }
    if (choice < 8) {
      return ("word " + random.nextInt(4)).getBytes(StandardCharsets.UTF_8);
    }
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    final int length = random.nextInt(9) == 0
        ? random.nextInt(900)
        : random.nextInt(20);
    for (int i = 0; i < length; i++) {
      out.write(random.nextInt(256)); // stored bytes come back whether they are UTF-8 or not
    }
    return out.toByteArray();
  }
}
