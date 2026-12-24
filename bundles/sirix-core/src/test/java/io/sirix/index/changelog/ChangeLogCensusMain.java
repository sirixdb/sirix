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
    final int region = page.getInt();
    final int directory = page.position();
    final int start = directory + slots * Short.BYTES;
    add("0 leaf headers, common prefixes, frame length", Integer.BYTES + (long) directory, 1);
    long used = 0;
    for (int slot = 0; slot < slots; slot++) {
      int at = start + Short.toUnsignedInt(page.getShort(directory + slot * Short.BYTES));
      final int suffix = Short.toUnsignedInt(page.getShort(at));
      final byte[] key = new byte[prefix.length + suffix];
      System.arraycopy(prefix, 0, key, 0, prefix.length);
      page.get(at + 2, key, prefix.length, suffix);
      at += 2 + suffix;
      final int value = Short.toUnsignedInt(page.getShort(at));
      final String kind = kind(key);
      add(kind + " directory", Short.BYTES, 1);
      add(kind + " lengths", 2L * Short.BYTES, 1);
      add(kind + " keys", suffix, 1);
      add(kind + " values", value, 1);
      used += 4L + suffix + value;
    }
    add("0 slot gaps", region - used, 1);
    add("0 side references", page.limit() - (start + (long) region), 1);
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
