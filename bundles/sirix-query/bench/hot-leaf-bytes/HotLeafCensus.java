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

  private static final String[] LANES = {"header", "prefix", "directory", "key lengths", "keys", "value lengths",
      "posting tag+count", "posting ordinals", "other values", "side references"};
  private static final int HEADER = 0;
  private static final int PREFIX = 1;
  private static final int DIRECTORY = 2;
  private static final int KEY_LENGTHS = 3;
  private static final int KEYS = 4;
  private static final int VALUE_LENGTHS = 5;
  private static final int POSTING_COUNTS = 6;
  private static final int POSTINGS = 7;
  private static final int OTHER_VALUES = 8;
  private static final int SIDE_REFERENCES = 9;

  private static final class Totals {
    private final long[] lanes = new long[LANES.length];
    private long pages;
    private long complete;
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
    if ((flags & ~5) != 0) {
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
    final int used = page.getInt(at + Integer.BYTES);
    final int directory = at + 2 * Integer.BYTES;
    final int slots = directory + Short.BYTES * count;
    final Totals total = totals.computeIfAbsent(kind(index), ignored -> new Totals());
    total.pages++;
    total.complete += countWord < 0 ? 1 : 0;
    total.entries += count;
    total.bytes += length;
    final long[] lanes = total.lanes;
    lanes[HEADER] += directory - start - prefixLength;
    lanes[PREFIX] += prefixLength;
    lanes[DIRECTORY] += slots - directory;
    lanes[SIDE_REFERENCES] += start + length - slots - used;
    final boolean postings = index <= 7 || index == 11;
    int slotBytes = 0;
    for (int i = 0; i < count; i++) {
      final int slot = slots + Short.toUnsignedInt(page.getShort(directory + Short.BYTES * i));
      final int keyLength = Short.toUnsignedInt(page.getShort(slot));
      final int value = slot + 2 * Short.BYTES + keyLength;
      final int valueLength = Short.toUnsignedInt(page.getShort(value - Short.BYTES));
      lanes[KEY_LENGTHS] += Short.BYTES;
      lanes[KEYS] += keyLength;
      lanes[VALUE_LENGTHS] += Short.BYTES;
      if (postings && valueLength > 1 && page.get(value) == 0) {
        lanes[POSTING_COUNTS] += 2;
        lanes[POSTINGS] += valueLength - 2;
        total.ordinals += (valueLength - 2) / Long.BYTES;
      } else {
        lanes[OTHER_VALUES] += valueLength;
      }
      slotBytes += 2 * Short.BYTES + keyLength + valueLength;
    }
    if (slotBytes != used) {
      throw new IllegalStateException("slots hold " + slotBytes + " of " + used + " bytes");
    }
  }

  private static void print(final Map<String, Totals> totals, final long fileBytes) {
    System.out.println("data files: " + fileBytes + " bytes");
    for (final Map.Entry<String, Totals> entry : totals.entrySet()) {
      final Totals total = entry.getValue();
      System.out.printf("%s: %d bytes in %d leaves (%d complete), %d entries, %d posting ordinals%n", entry.getKey(),
          total.bytes, total.pages, total.complete, total.entries, total.ordinals);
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
