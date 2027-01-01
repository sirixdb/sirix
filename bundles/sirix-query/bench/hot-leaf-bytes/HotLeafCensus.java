import java.io.IOException;
import java.nio.ByteOrder;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileChannel.MapMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Counts the stored bytes of every HOT leaf page (kind 12) of a store, lane by lane and per index
 * kind. It parses the page frames itself and shares no code with the engine, so it also checks that
 * the written pages have the specified layout: a leaf whose lanes do not add up to its frame length
 * stops the run.
 *
 * <p>
 * Usage: {@code java HotLeafCensus.java <database-directory-or-sirix.data>...}. The store must be
 * written with the default page pipeline (no outer codec) and must be closed.
 */
public final class HotLeafCensus {

  private static final int DATA_REGION_START = 12_288;
  private static final int WINDOW = 1 << 30;
  private static final int MAX_FRAME = 1 << 26;
  private static final int HOT_LEAF = 12;

  private static final String[] LANES = {"header", "prefix", "key section start", "key lengths", "keys",
      "value section start", "value lengths", "posting ordinals", "other values", "side references"};
  private static final int HEADER = 0;
  private static final int PREFIX = 1;
  private static final int KEY_START = 2;
  private static final int KEY_LENGTHS = 3;
  private static final int KEYS = 4;
  private static final int VALUE_START = 5;
  private static final int VALUE_LENGTHS = 6;
  private static final int POSTINGS = 7;
  private static final int OTHER_VALUES = 8;
  private static final int SIDE_REFERENCES = 9;

  private static final class Totals {
    private final long[] lanes = new long[LANES.length];
    private long pages;
    private long complete;
    private long bitColumns;
    private long entries;
    private long ordinals;
    private long bytes;
  }

  private HotLeafCensus() {}

  public static void main(final String[] args) throws IOException {
    if (args.length == 0) {
      System.err.println("Usage: java HotLeafCensus.java <database-directory-or-sirix.data>...");
      System.exit(2);
      return;
    }
    final Map<String, Totals> totals = new TreeMap<>();
    long fileBytes = 0;
    for (final String arg : args) {
      for (final Path file : dataFiles(Path.of(arg))) {
        fileBytes += Files.size(file);
        scan(file, totals);
      }
    }
    print(totals, fileBytes);
  }

  private static List<Path> dataFiles(final Path root) throws IOException {
    if (Files.isRegularFile(root)) {
      return List.of(root);
    }
    try (Stream<Path> files = Files.walk(root)) {
      return new ArrayList<>(files.filter(file -> file.getFileName().toString().equals("sirix.data")).sorted().toList());
    }
  }

  private static void scan(final Path file, final Map<String, Totals> totals) throws IOException {
    try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
      final long size = channel.size();
      long position = DATA_REGION_START;
      long base = position;
      MappedByteBuffer window = null;
      while (position + Integer.BYTES <= size) {
        if (window == null || position - base > WINDOW - MAX_FRAME && base + window.capacity() < size) {
          base = position;
          window = channel.map(MapMode.READ_ONLY, base, Math.min(WINDOW, size - base));
          window.order(ByteOrder.LITTLE_ENDIAN);
        }
        final int at = (int) (position - base);
        final int length = window.getInt(at);
        if (length == 0) {
          position += Long.BYTES; // the zeroed, preallocated tail or an alignment gap
          continue;
        }
        if (length < 0 || length > window.capacity() - at - Integer.BYTES) {
          throw new IOException("no page frame at " + position + " of " + file);
        }
        if (window.get(at + Integer.BYTES) == HOT_LEAF) {
          leaf(window, at + Integer.BYTES, length, totals);
        }
        position = (position + Integer.BYTES + length + 7) & ~7L;
      }
    }
  }

  private static String kind(final int id) {
    return switch (id) {
      case 5 -> "PATH";
      case 6 -> "CAS";
      case 7 -> "NAME";
      case 10 -> "PROJECTION";
      case 11 -> "VALIDTIME";
      case 12 -> "TEMPORAL_AGGREGATE";
      case 13 -> "CHANGE_LOG";
      default -> throw new IllegalStateException("unknown index type " + id);
    };
  }

  private static void leaf(final MappedByteBuffer page, final int start, final int length,
      final Map<String, Totals> totals) {
    int at = start + 2;
    final int flags = page.get(at++);
    if ((flags & ~1) != 0) {
      throw new IllegalStateException("leaf flags " + flags);
    }
    while (page.get(at++) < 0) {
      // skip the page key, a base-128 varint
    }
    at += Integer.BYTES;
    final int index = page.get(at++);
    final int prefixLength = Short.toUnsignedInt(page.getShort(at));
    at += Short.BYTES + prefixLength;
    final int countWord = page.getInt(at);
    final int count = countWord & Integer.MAX_VALUE;
    at += Integer.BYTES;
    final Totals total = totals.computeIfAbsent(kind(index), ignored -> new Totals());
    total.pages++;
    total.complete += countWord < 0 ? 1 : 0;
    total.entries += count;
    total.bytes += length;
    final long[] lanes = total.lanes;
    lanes[PREFIX] += prefixLength;
    lanes[HEADER] += at - start - prefixLength;
    if (count > 0) {
      final int forms = Byte.toUnsignedInt(page.get(at++));
      lanes[HEADER]++;
      final boolean postings = index <= 7 || index == 11;
      if ((forms & 15) > 1 || forms >>> 4 != (postings ? 1 : 0)) {
        throw new IllegalStateException("forms " + forms + " of " + kind(index));
      }
      if ((forms & 15) == 1) {
        total.bitColumns++;
        at = bitColumns(page, at, count, lanes);
      } else {
        at = bytes(page, at, count, lanes, KEY_START, KEY_LENGTHS, KEYS);
      }
      at = postings
          ? postings(page, at, count, total)
          : bytes(page, at, count, lanes, VALUE_START, VALUE_LENGTHS, OTHER_VALUES);
    }
    final int rest = start + length - at;
    if (rest < 0 || rest > 0 && flags == 0) {
      throw new IllegalStateException("sections end " + rest + " bytes before the frame");
    }
    lanes[SIDE_REFERENCES] += rest;
  }

  /** The bytes of a packed column. */
  private static int column(final int count, final int width) {
    return (count * width + 7) >>> 3;
  }

  /** The bytes of a span column: what the lengths have above {@code least} each. */
  private static int span(final int count, final int least, final int sum) {
    if (sum < count * least) {
      throw new IllegalStateException("lengths add up to " + sum);
    }
    return column(count, Integer.SIZE - Integer.numberOfLeadingZeros(sum - count * least));
  }

  private static int bytes(final MappedByteBuffer page, final int at, final int count, final long[] lanes,
      final int startLane, final int lengthLane, final int byteLane) {
    final int sum = Short.toUnsignedInt(page.getShort(at + 2));
    final int lengths = span(count, Short.toUnsignedInt(page.getShort(at)), sum);
    lanes[startLane] += 4;
    lanes[lengthLane] += lengths;
    lanes[byteLane] += sum;
    return at + 4 + lengths + sum;
  }

  private static int bitColumns(final MappedByteBuffer page, final int at, final int count, final long[] lanes) {
    final int least = Byte.toUnsignedInt(page.get(at));
    final int longest = Byte.toUnsignedInt(page.get(at + 1));
    final int lengths = column(count, Integer.SIZE - Integer.numberOfLeadingZeros(longest - least));
    int keys = 0;
    int group = 0;
    for (int word = 0; word < longest; word += Long.BYTES) {
      int bits = 0;
      for (int i = word; i < Math.min(longest, word + Long.BYTES); i++) {
        bits += Integer.bitCount(Byte.toUnsignedInt(page.get(at + 2 + i)));
      }
      if (group + bits > Long.SIZE) {
        keys += column(count, group);
        group = 0;
      }
      group += bits;
    }
    keys += column(count, group);
    lanes[KEY_START] += 2 + 2 * longest;
    lanes[KEY_LENGTHS] += lengths;
    lanes[KEYS] += keys;
    return at + 2 + 2 * longest + lengths + keys;
  }

  private static int postings(final MappedByteBuffer page, final int at, final int count, final Totals total) {
    final int ordinals = Short.toUnsignedInt(page.getShort(at + 1));
    final int width = page.get(at + 5);
    final int carried = Short.toUnsignedInt(page.getShort(at + 6));
    final int counts = span(count, Byte.toUnsignedInt(page.get(at)), ordinals);
    final int packed = column(ordinals, width);
    int end = at + 8 + counts + packed + 2 * Short.BYTES * carried;
    final int carriedBytes = carried == 0 ? 0 : Short.toUnsignedInt(page.getShort(end - Short.BYTES));
    end += carriedBytes;
    total.ordinals += ordinals;
    total.lanes[VALUE_START] += 8;
    total.lanes[VALUE_LENGTHS] += counts + 2L * Short.BYTES * carried;
    total.lanes[POSTINGS] += packed;
    total.lanes[OTHER_VALUES] += carriedBytes;
    return end;
  }

  private static void print(final Map<String, Totals> totals, final long fileBytes) {
    System.out.println("data files: " + fileBytes + " bytes");
    for (final Map.Entry<String, Totals> entry : totals.entrySet()) {
      final Totals total = entry.getValue();
      System.out.printf("%s: %d bytes in %d leaves (%d complete, %d with bit columns), %d entries, %d posting ordinals%n", entry.getKey(),
          total.bytes, total.pages, total.complete, total.bitColumns, total.entries, total.ordinals);
      long sum = 0;
      for (int lane = 0; lane < LANES.length; lane++) {
        sum += total.lanes[lane];
        System.out.printf("  %-18s %12d%n", LANES[lane], total.lanes[lane]);
      }
      if (sum != total.bytes) {
        throw new IllegalStateException("lanes hold " + sum + " of " + total.bytes + " bytes");
      }
    }
  }
}
