package io.sirix.index.changelog;

import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.io.Writer;
import io.sirix.page.PageKind;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Counts the stored bytes of every change-log leaf below a database directory, lane by lane and,
 * for each resource, by revision. It walks the framed prefix of each data file (FMT-202) and reads
 * the mode-zero leaf layout of FMT-211 by hand, so its totals do not depend on the readers it is
 * used to judge. Resources whose byte pipeline is not empty are refused: their frames are not leaf
 * images.
 *
 * <pre>
 * java ... io.sirix.index.changelog.ChangeLogCensusMain database-directory...
 * </pre>
 */
public final class ChangeLogCensusMain {
  private static final int LEAF = PageKind.HOT_LEAF_PAGE.getID();
  private static final int CHANGE_LOG = IndexType.CHANGE_LOG.getID();

  private final TreeMap<String, long[]> lanes = new TreeMap<>();
  private final TreeMap<Integer, Long> revisions = new TreeMap<>();
  private final TreeMap<Integer, List<String>> keysByRevision = new TreeMap<>();
  private long worstExcess = Long.MIN_VALUE;
  private int largestLeaf;
  private long fileBytes;
  private long framedBytes;

  private ChangeLogCensusMain() {}

  public static void main(final String[] args) throws IOException {
    if (args.length == 0) {
      throw new IllegalArgumentException("Usage: ChangeLogCensusMain <database-directory>...");
    }
    for (final String root : args) {
      final List<Path> files;
      try (Stream<Path> paths = Files.walk(Path.of(root))) {
        files = paths.filter(path -> path.getFileName().toString().equals("sirix.data")).sorted().toList();
      }
      final ChangeLogCensusMain total = new ChangeLogCensusMain();
      for (final Path file : files) {
        final ChangeLogCensusMain census = new ChangeLogCensusMain();
        census.scan(file);
        census.print(Path.of(root).relativize(file).toString());
        total.fileBytes += census.fileBytes;
        total.framedBytes += census.framedBytes;
        for (final Map.Entry<String, long[]> lane : census.lanes.entrySet()) {
          total.add(lane.getKey(), lane.getValue()[0], lane.getValue()[1]);
        }
      }
      total.print("TOTAL " + root);
    }
  }

  /**
   * By how many bytes the change-log leaf of {@code file} that misses the bound of FMT-239 most
   * exceeds it; zero or less if every leaf meets it.
   */
  static long worstExcess(final Path file) throws IOException {
    final ChangeLogCensusMain census = new ChangeLogCensusMain();
    census.scan(file);
    if (census.worstExcess == Long.MIN_VALUE) {
      throw new IOException("No change-log leaf in " + file);
    }
    return census.worstExcess;
  }

  /** The most bytes that the slots of one stored change-log leaf of {@code file} take. */
  static int largestLeaf(final Path file) throws IOException {
    final ChangeLogCensusMain census = new ChangeLogCensusMain();
    census.scan(file);
    return census.largestLeaf;
  }

  /** The keys, in hexadecimal, of the change-log slots each revision stored in {@code file}. */
  static TreeMap<Integer, List<String>> keysByRevision(final Path file) throws IOException {
    final ChangeLogCensusMain census = new ChangeLogCensusMain();
    census.scan(file);
    return census.keysByRevision;
  }

  private void add(final String lane, final long bytes, final long count) {
    final long[] sums = lanes.computeIfAbsent(lane, ignored -> new long[2]);
    sums[0] += bytes;
    sums[1] += count;
  }

  private void scan(final Path file) throws IOException {
    try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
      fileBytes = channel.size();
      final ByteBuffer length = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
      for (long offset = IOStorage.DATA_REGION_START; offset + Integer.BYTES < fileBytes;) {
        length.clear();
        readFully(channel, length, offset);
        final int size = length.getInt(0);
        if (size == 0) {
          break;
        }
        final ByteBuffer page = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
        readFully(channel, page, offset + Integer.BYTES);
        page.flip();
        framedBytes += Integer.BYTES + (long) size;
        if (page.get(0) == LEAF) {
          leaf(page);
        } else if (page.get(1) != 0 || page.get(0) < 0 || page.get(0) > 32) {
          throw new IOException("Not a plain page image at " + offset + " of " + file);
        }
        final long end = offset + Integer.BYTES + size;
        offset = end + Writer.PAGE_FRAGMENT_BYTE_ALIGN - 1 & -(long) Writer.PAGE_FRAGMENT_BYTE_ALIGN;
      }
    }
  }

  private void leaf(final ByteBuffer page) {
    final int flags = page.get(2) & 0xff;
    if ((flags & 0x88) != 0) {
      throw new IllegalStateException("Census reads mode-zero leaves without extensions, flags " + flags);
    }
    page.position(3);
    stopBit(page);
    final int revision = page.getInt();
    if (page.get() != CHANGE_LOG) {
      return;
    }
    revisions.merge(revision, Integer.BYTES + (long) page.limit(), Long::sum);
    final byte[] prefix = new byte[Short.toUnsignedInt(page.getShort())];
    page.get(prefix);
    final int slots = page.getInt() & Integer.MAX_VALUE;
    final List<String> stored = keysByRevision.computeIfAbsent(revision, ignored -> new ArrayList<>());
    final int region = page.getInt();
    largestLeaf = Math.max(largestLeaf, region);
    final int directory = page.position();
    final int start = directory + slots * Short.BYTES;
    add("0 leaf headers, common prefixes, frame length", Integer.BYTES + (long) directory, 1);
    long used = 0;
    long values = 0;
    final long[] offsets = new long[slots];
    final long[] suffixLengths = new long[slots];
    final long[] valueLengths = new long[slots];
    final byte[][] suffixes = new byte[slots][];
    for (int slot = 0; slot < slots; slot++) {
      int at = start + Short.toUnsignedInt(page.getShort(directory + slot * Short.BYTES));
      final int suffix = Short.toUnsignedInt(page.getShort(at));
      final byte[] key = new byte[prefix.length + suffix];
      System.arraycopy(prefix, 0, key, 0, prefix.length);
      page.get(at + 2, key, prefix.length, suffix);
      at += 2 + suffix;
      final int value = Short.toUnsignedInt(page.getShort(at));
      stored.add(HexFormat.of().formatHex(key));
      final String kind = kind(key);
      add(kind + " directory", Short.BYTES, 1);
      add(kind + " lengths", 2L * Short.BYTES, 1);
      add(kind + " keys", suffix, 1);
      add(kind + " values", value, 1);
      used += 4L + suffix + value;
      values += value;
      offsets[slot] = Short.toUnsignedInt(page.getShort(directory + slot * Short.BYTES));
      suffixLengths[slot] = suffix;
      valueLengths[slot] = value;
      suffixes[slot] = Arrays.copyOfRange(key, prefix.length, key.length);
    }
    final long bound = 64 + lane(offsets) + lane(suffixLengths) + lane(valueLengths) + suffixLanes(suffixes);
    worstExcess = Math.max(worstExcess, start + region - directory - values - bound);
    add("0 slot gaps", region - used, 1);
    add("0 side references", page.limit() - (start + (long) region), 1);
  }

  /** {@code ceil(n * w / 8)} for the largest unsigned distance to the smallest value. */
  private static long lane(final long[] values) {
    long smallest = -1L;
    for (final long value : values) {
      smallest = Long.compareUnsigned(value, smallest) < 0
          ? value
          : smallest;
    }
    long distances = 0;
    for (final long value : values) {
      distances |= value - smallest;
    }
    return ((long) values.length * (Long.SIZE - Long.numberOfLeadingZeros(distances)) + 7) / 8;
  }

  private static long suffixLanes(final byte[][] suffixes) {
    int longest = 0;
    for (final byte[] suffix : suffixes) {
      longest = Math.max(longest, suffix.length);
    }
    long bytes = 0;
    for (int from = 0; from < longest; from += Long.BYTES) {
      final long[] words = new long[suffixes.length];
      for (int slot = 0; slot < words.length; slot++) {
        for (int at = from; at < Math.min(longest, from + Long.BYTES); at++) {
          words[slot] = words[slot] << 8 | (at < suffixes[slot].length
              ? suffixes[slot][at] & 0xff
              : 0);
        }
      }
      bytes += lane(words);
    }
    return bytes;
  }

  private static String kind(final byte[] key) {
    final ByteBuffer in = ByteBuffer.wrap(key);
    return switch (key[0]) {
      case 1 -> key.length == 13
          ? in.getInt(9) == -1
              ? "1 provenance extent"
              : "1 provenance flags"
          : "1 provenance blocks";
      case 2 -> in.getInt(5) == -1
          ? "2 slab extent"
          : "2 slab chunks";
      case 6 -> "6 operand blocks";
      case 7 -> "7 operand header";
      case 8 -> "8 folds";
      default -> "9 other";
    };
  }

  private static long stopBit(final ByteBuffer in) {
    long value = 0;
    for (int shift = 0;; shift += 7) {
      final byte next = in.get();
      value |= (long) (next & 127) << shift;
      if (next >= 0) {
        return value;
      }
    }
  }

  private static void readFully(final FileChannel channel, final ByteBuffer buffer, final long offset)
      throws IOException {
    while (buffer.hasRemaining()) {
      if (channel.read(buffer, offset + buffer.position()) <= 0) {
        throw new IOException("Truncated file");
      }
    }
  }

  private void print(final String title) {
    long sum = 0;
    for (final long[] lane : lanes.values()) {
      sum += lane[0];
    }
    if (sum == 0 && !title.startsWith("TOTAL")) {
      return;
    }
    System.out.printf("%n%s: file %,d, framed %,d, change-log leaves %,d%n", title, fileBytes, framedBytes, sum);
    for (final Map.Entry<String, long[]> lane : lanes.entrySet()) {
      System.out.printf("  %-48s %,14d %,12d%n", lane.getKey(), lane.getValue()[0], lane.getValue()[1]);
    }
    if (!revisions.isEmpty()) {
      System.out.println("  leaf bytes by revision " + revisions);
    }
  }
}
