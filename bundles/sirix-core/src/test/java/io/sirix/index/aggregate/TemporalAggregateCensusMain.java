package io.sirix.index.aggregate;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.aggregate.TemporalAggregateStorage.GroupHead;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.io.InterruptedFirstCommitRecovery;
import io.sirix.io.Reader;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.TemporalAggregateIndexPage;
import io.sirix.page.interfaces.Page;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.settings.Constants;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;

import java.nio.file.Path;
import java.util.Locale;
import java.util.TreeMap;

/**
 * Counts the bytes of every stored temporal-aggregate page of one derived resource, by lane. Each
 * stored page image counts once, however many revisions reach it. Nothing is timed.
 *
 * <p>
 * Usage: {@code TemporalAggregateCensusMain <derived resource directory> <tree=lanes> ...}, where
 * {@code lanes} names the declared lanes of the tree in order, {@code S} for a lane with a sum,
 * {@code E} for one with extrema, {@code B} for both and {@code C} for neither, for example
 * {@code 0=SS 1=E}.
 */
public final class TemporalAggregateCensusMain {
  private final TreeMap<String, long[]> lanes = new TreeMap<>();
  /** Bits and rows of every packed column. */
  private final TreeMap<String, long[]> columnBits = new TreeMap<>();
  private final TreeMap<Integer, String> declared = new TreeMap<>();
  private final LongArrayList published = new LongArrayList();
  private final LongOpenHashSet seen = new LongOpenHashSet();
  private final Reader reader;
  private final ResourceConfiguration configuration;

  private TemporalAggregateCensusMain(final Reader reader, final ResourceConfiguration configuration) {
    this.reader = reader;
    this.configuration = configuration;
  }

  public static void main(final String[] args) {
    final ResourceConfiguration configuration = ResourceConfiguration.deserializeForTool(Path.of(args[0]));
    final InterruptedFirstCommitRecovery.ReaderAndUberPage opened =
        InterruptedFirstCommitRecovery.openReaderForTool(configuration);
    try (Reader disk = opened.reader()) {
      final TemporalAggregateCensusMain census = new TemporalAggregateCensusMain(disk, configuration);
      for (int at = 1; at < args.length; at++) {
        final int split = args[at].indexOf('=');
        census.declared.put(Integer.valueOf(args[at].substring(0, split)), args[at].substring(split + 1));
      }
      final int last = opened.uberPage().getRevisionNumber();
      for (int revision = 1; revision <= last; revision++) {
        final long before = census.total();
        census.revision(revision);
        final long added = census.total() - before;
        if (added != 0) {
          census.published.add(added);
        }
      }
      census.print(last);
    }
  }

  private void add(final String lane, final long bytes) {
    final long[] total = lanes.computeIfAbsent(lane, ignored -> new long[2]);
    total[0] += bytes;
    total[1]++;
  }

  private void revision(final int revision) {
    final RevisionRootPage root = reader.readRevisionRootPage(revision, configuration);
    final PageReference container = root.getTemporalAggregateIndexPageReference();
    if (container.getKey() < 0 || !seen.add(container.getKey())) {
      return;
    }
    final TemporalAggregateIndexPage page = (TemporalAggregateIndexPage) reader.read(container, configuration);
    for (int tree = 0; tree < Constants.INP_REFERENCE_COUNT; tree++) {
      final PageReference reference = page.getIndexReference(tree);
      if (reference != null && reference.getKey() >= 0) {
        node(reference, tree);
      }
    }
  }

  private void node(final PageReference reference, final int tree) {
    for (final PageFragmentKey fragment : reference.getPageFragments()) {
      stored(new PageReference().setKey(fragment.key()), tree);
    }
    stored(reference, tree);
  }

  private void stored(final PageReference reference, final int tree) {
    if (!seen.add(reference.getKey())) {
      return;
    }
    final Page page = reader.read(new PageReference().setKey(reference.getKey()), configuration);
    if (page instanceof HOTIndirectPage indirect) {
      add("0 indirect pages (count only)", 0);
      for (int child = 0; child < indirect.getNumChildren(); child++) {
        node(indirect.getChildReference(child), tree);
      }
    } else if (page instanceof HOTLeafPage leaf) {
      leaf(leaf, tree);
      leaf.close();
    }
  }

  private void leaf(final HOTLeafPage leaf, final int tree) {
    final int prefix = leaf.getCommonPrefixLen();
    int pageKey = 1;
    for (long key = leaf.getPageKey() >>> 7; key != 0; key >>>= 7) {
      pageKey++;
    }
    add("1 leaf framing (frame, envelope, header, prefix)", 4 + 3 + pageKey + 4 + 1 + 2 + prefix + 4 + 4);
    for (int slot = 0; slot < leaf.getEntryCount(); slot++) {
      final byte[] key = leaf.getKey(slot);
      final byte[] value = leaf.copyStoredValue(slot);
      final String kind = switch (key[0]) {
        case 0 -> "header";
        case 1 -> "head";
        case 3 -> "part";
        case 4 -> "mapping";
        default -> "other";
      };
      add("2 key suffixes " + kind, key.length - prefix);
      add("3 directory " + kind, 2);
      add("4 length fields " + kind, 4);
      add("5 values " + kind + " tree " + tree, value.length);
      if (key[0] == 1 && value.length > 0) {
        head(value);
      } else if (key[0] == 3 && value.length > 0 && key[key.length - 1] == 0 && key[2 + key[1]] == 0) {
        part(value, declared.getOrDefault(tree, ""));
      }
    }
  }

  private void head(final byte[] value) {
    final GroupHead head = GroupHead.decode(value);
    final int parts = head.parts().length;
    final long packed = value.length - headerBytes(head);
    add("6 head fixed fields", value.length - packed);
    add("6 head part ids and tiers", packed);
    add("7 heads by part count " + bucket(parts), value.length);
  }

  private static int headerBytes(final GroupHead head) {
    long base = Long.MAX_VALUE;
    for (final long part : head.parts()) {
      base = Math.min(base, part);
    }
    return 2 + TemporalAggregatePacking.unsignedSize(head.rows())
        + TemporalAggregatePacking.unsignedSize(head.checkpointWeight())
        + TemporalAggregatePacking.unsignedSize(head.deltaWeight()) + TemporalAggregatePacking.unsignedSize(base);
  }

  /** The octets and the numbers of one part (FMT-601), each list read from its start. */
  private static final class Header {
    private final byte[] bytes;
    private final int lengths;
    private final int numbers;
    private int octet = 3;
    private int number;
    /** The first byte of the next number. */
    private int at;

    private Header(final byte[] bytes, final int octets, final int numbers) {
      this.bytes = bytes;
      this.numbers = numbers;
      lengths = 3 + octets;
      at = lengths + (numbers + 1) / 2;
    }

    private int octet() {
      return bytes[octet++] & 0xFF;
    }

    private long number() {
      final int size = bytes[lengths + number / 2] >> 4 * (number % 2) & 15;
      number++;
      long value = 0;
      for (int index = size - 1; index >= 0; index--) {
        value = value << 8 | bytes[at + index] & 0xFF;
      }
      at += size;
      return value;
    }

    /** The first byte behind the last number, where the packed region starts. */
    private int end() {
      while (number < numbers) {
        number();
      }
      return at;
    }
  }

  private long bits;
  /** Bits of the same content if every column were a whole number of bytes wide. */
  private long rounded;

  private void column(final String lane, final long rows, final int width) {
    final long size = rows * width;
    bits += size;
    rounded += rows * ((width + 7) / 8 * 8L);
    final long[] total = columnBits.computeIfAbsent(lane, ignored -> new long[2]);
    total[0] += size;
    total[1] += rows;
  }

  /** Splits a part by its octets and numbers (FMT-601), which always lie in its first chunk. */
  private void part(final byte[] first, final String shape) {
    final boolean raw = first[0] == 2;
    final char[] lane = shape.toCharArray();
    int sums = 0;
    int withExtrema = 0;
    for (final char each : lane) {
      if (each == 'S' || each == 'B') {
        sums++;
      }
      if (extrema(each)) {
        withExtrema++;
      }
    }
    final boolean tree = !raw && withExtrema != 0;
    final Header header = new Header(first, 3 + lane.length + sums + (raw
        ? 2 * withExtrema
        : tree
            ? 1 + 3 * withExtrema
            : 0),
        3 + lane.length + 2 * sums + (raw
            ? withExtrema
            : tree
                ? 3 + 2 * withExtrema
                : 0));
    final String kind = raw
        ? "delta "
        : "tree ";
    bits = 0;
    rounded = 0;
    final long endpoints = header.number();
    final long nodes = tree
        ? header.number()
        : 0;
    final long vectors = tree
        ? header.number()
        : 0;
    header.octet();
    column(kind + "endpoints", endpoints, header.octet());
    column(kind + "count", endpoints, header.octet());
    for (final char each : lane) {
      column(kind + "missing values", endpoints, header.octet());
      if (each == 'S' || each == 'B') {
        column(kind + "sums", endpoints, header.octet());
      }
    }
    if (tree) {
      column("tree node ids", nodes, header.octet());
      column("tree node links", 2 * nodes, TemporalAggregatePacking.bits(nodes));
      int entry = 0;
      int roundedEntry = 0;
      for (final char each : lane) {
        if (extrema(each)) {
          column("tree node vector sizes", nodes, header.octet());
          column("tree node vector positions", nodes, TemporalAggregatePacking.bits(vectors));
          final int value = header.octet();
          final int excess = header.octet();
          entry += value + excess;
          roundedEntry += (value + 7) / 8 * 8 + (excess + 7) / 8 * 8;
        }
      }
      bits += vectors;
      // Exact for trees with one lane with extrema, which is every tree of the counted stores.
      rounded += entry == 0
          ? 0
          : vectors / entry * roundedEntry;
      columnBits.computeIfAbsent("tree frequency vectors", ignored -> new long[2])[0] += vectors;
    }
    if (raw) {
      for (final char each : lane) {
        if (extrema(each)) {
          final int count = header.octet();
          final int width = header.octet();
          column("delta candidates: ranks", 2L * count, TemporalAggregatePacking.bits(endpoints - 1));
          column("delta candidates: values", count, width);
          column("delta candidates: signs", count, 1);
        }
      }
    }
    final int start = header.end();
    final long length = start + (bits + 7) / 8;
    add("8 " + kind + "header and descriptors", start);
    add("8 " + kind + "packed columns", length - start);
    add("8 whole-byte widths instead of bits, all parts", start + rounded / 8);
    add("9 " + kind + "parts by bytes " + bucket((int) length), length);
    add("9 " + kind + "parts by endpoints " + bucket((int) endpoints), length);
  }

  private static boolean extrema(final char lane) {
    return lane == 'E' || lane == 'B';
  }

  private static String bucket(final int value) {
    final int top = value <= 1
        ? value
        : 1 << (32 - Integer.numberOfLeadingZeros(value - 1));
    return String.format(Locale.ROOT, "<= %8d", top);
  }

  private long total() {
    long total = 0;
    for (final var entry : lanes.entrySet()) {
      if (entry.getKey().charAt(0) >= '1' && entry.getKey().charAt(0) <= '5') {
        total += entry.getValue()[0];
      }
    }
    return total;
  }

  private void print(final int revisions) {
    System.out.printf(Locale.ROOT, "revisions %d, stored aggregate leaf bytes %,d%n", revisions, total());
    System.out.printf(Locale.ROOT, "leaf bytes added by each publication: %s%n", published);
    for (final var entry : lanes.entrySet()) {
      System.out.printf(Locale.ROOT, "%-52s %,15d bytes %,12d items%n", entry.getKey(), entry.getValue()[0],
          entry.getValue()[1]);
    }
    for (final var entry : columnBits.entrySet()) {
      System.out.printf(Locale.ROOT, "column %-45s %,15d bytes %,12d rows%n", entry.getKey(), entry.getValue()[0] / 8,
          entry.getValue()[1]);
    }
  }
}
