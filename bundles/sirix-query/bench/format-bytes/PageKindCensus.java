import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.channels.FileChannel.MapMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Counts the pages of a closed store and their framed bytes by page kind; record pages and HOT leaves
 * by the index they belong to. It reads the length of a frame and the first bytes of its page only,
 * which are the same before and after the format work of 1.0, so that one program counts the stores
 * of both builds. A directory stands for all the {@code sirix.data} files below it.
 *
 * <pre>
 * java PageKindCensus.java &lt;directory or file&gt;...                       one table per file
 * java PageKindCensus.java --compare &lt;old&gt; &lt;new&gt;                        both side by side
 * java PageKindCensus.java --compare --last &lt;commits&gt; &lt;old&gt; &lt;new&gt;       the mean of the last commits
 * </pre>
 *
 * <p>
 * A commit is the pages up to its revision root, the last page that it writes.
 */
public final class PageKindCensus {

  private static final int DATA_REGION_START = 12_288;
  private static final int WINDOW = 1 << 30;
  private static final int MAX_FRAME = 1 << 26;
  private static final int RECORDS = 1;
  private static final int REVISION_ROOT = 5;
  private static final int HOT_LEAF = 12;
  private static final int EXTENSIONS = 0x80;
  /** Flag of FMT-249. The builds before it had no such flag, so both can be counted. */
  private static final int OLDER_FRAGMENTS = 0x40;
  private static final long[] NONE = {0, 0};

  /** The commits of a file that are counted: this many from its end, or 0 for all of them. */
  private final int last;
  private int commits;
  private final Deque<Map<String, long[]>> kept = new ArrayDeque<>();
  /** Pages and bytes by the name of the kind. */
  private Map<String, long[]> kinds = new TreeMap<>();

  private PageKindCensus(final int last) {
    this.last = last;
  }

  public static void main(final String[] args) throws IOException {
    if (args.length == 3 && args[0].equals("--compare")) {
      compare(count(Path.of(args[1]), 0), count(Path.of(args[2]), 0), 1);
    } else if (args.length == 5 && args[0].equals("--compare") && args[1].equals("--last")) {
      final int last = Integer.parseInt(args[2]);
      if (last < 1) {
        throw new IllegalArgumentException("--last needs a positive number of commits, not " + last);
      }
      compare(count(Path.of(args[3]), last), count(Path.of(args[4]), last), last);
    } else if (args.length > 0 && !args[0].startsWith("-")) {
      for (final String root : args) {
        for (final Path file : dataFiles(Path.of(root))) {
          final PageKindCensus census = new PageKindCensus(0);
          census.scan(file);
          System.out.println(file);
          census.print(Files.size(file));
        }
      }
    } else {
      System.err.println("Usage: java PageKindCensus.java [--compare [--last <commits>]] <directory or file>...");
      System.exit(2);
    }
  }

  private static List<Path> dataFiles(final Path root) throws IOException {
    if (Files.isRegularFile(root)) {
      return List.of(root);
    }
    try (Stream<Path> files = Files.walk(root)) {
      final List<Path> found =
          files.filter(file -> file.getFileName().toString().equals("sirix.data")).sorted().toList();
      if (found.isEmpty()) {
        throw new IOException("no sirix.data below " + root);
      }
      return found;
    }
  }

  /** The kinds of all the files below {@code root}, and the size of the files as a kind of its own. */
  private static Map<String, long[]> count(final Path root, final int last) throws IOException {
    final Map<String, long[]> sum = new TreeMap<>();
    long size = 0;
    for (final Path file : dataFiles(root)) {
      final PageKindCensus census = new PageKindCensus(last);
      census.scan(file);
      census.kinds.forEach((kind, counts) -> add(sum, kind, counts[0], counts[1]));
      size += Files.size(file);
    }
    long pages = 0;
    long bytes = 0;
    for (final long[] counts : sum.values()) {
      pages += counts[0];
      bytes += counts[1];
    }
    sum.put("~ all pages", new long[] {pages, bytes});
    if (last == 0) {
      sum.put("~ size of the files", new long[] {0, size});
    }
    return sum;
  }

  private static void add(final Map<String, long[]> kinds, final String kind, final long pages, final long bytes) {
    final long[] total = kinds.computeIfAbsent(kind, ignored -> new long[2]);
    total[0] += pages;
    total[1] += bytes;
  }

  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  private void scan(final Path file) throws IOException {
    try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
      final long size = channel.size();
      long position = DATA_REGION_START;
      long base = position;
      ByteBuffer window = null;
      while (position + Integer.BYTES <= size) {
        if (window == null || position - base > WINDOW - MAX_FRAME && base + window.capacity() < size) {
          base = position;
          window = channel.map(MapMode.READ_ONLY, base, Math.min(WINDOW, size - base)).order(ByteOrder.LITTLE_ENDIAN);
        }
        final int at = (int) (position - base);
        final int length = window.getInt(at);
        if (length == 0) {
          position += Long.BYTES; // the zeroed, preallocated end of the file
          continue;
        }
        if (length < 0 || length > window.capacity() - at - Integer.BYTES) {
          throw new IOException("no page frame at " + position + " of " + file);
        }
        final int kind = window.get(at + Integer.BYTES);
        add(kinds, name(window, at + Integer.BYTES, kind), 1, Integer.BYTES + length);
        if (kind == REVISION_ROOT && last > 0) {
          endCommit();
        }
        position = (position + Integer.BYTES + length + 7) & ~7L;
      }
    }
    if (last > 0) {
      if (commits < last) {
        throw new IOException(file + " has " + commits + " commits, fewer than " + last);
      }
      kinds = new TreeMap<>();
      for (final Map<String, long[]> commit : kept) {
        commit.forEach((kind, counts) -> add(kinds, kind, counts[0], counts[1]));
      }
    }
  }

  private void endCommit() {
    commits++;
    kept.addLast(kinds);
    if (kept.size() > last) {
      kept.removeFirst();
    }
    kinds = new TreeMap<>();
  }

  private static String name(final ByteBuffer page, final int start, final int kind) {
    return switch (kind) {
      case RECORDS -> "records: " + index(page, body(page, start));
      case HOT_LEAF -> "HOT leaves: " + index(page, body(page, start));
      case 2 -> "roots: names";
      case 4 -> "parents: record pages";
      case REVISION_ROOT -> "revision roots";
      case 6 -> "roots: path summary";
      case 8 -> "roots: CAS";
      case 9 -> "overflow pages";
      case 10 -> "roots: PATH";
      case 11 -> "roots: Dewey IDs";
      case 13 -> "parents: HOT";
      case 15 -> "roots: VECTOR";
      case 16 -> "roots: PROJECTION";
      case 17 -> "roots: VALIDTIME";
      case 18 -> "roots: TEMPORAL_AGGREGATE";
      case 19 -> "roots: CHANGE_LOG";
      case 21 -> "records: node history"; // a page kind of its own since FMT-241
      default -> throw new IllegalStateException("unknown page kind " + kind);
    };
  }

  /** Where the body of a page starts: behind the flags and the checksums of its older fragments (FMT-249). */
  private static int body(final ByteBuffer page, final int start) {
    final int flags = page.get(start + 2);
    if ((flags & EXTENSIONS) != 0) {
      throw new IllegalStateException("a page has an extension block, which this census does not know");
    }
    return (flags & OLDER_FRAGMENTS) == 0
        ? start + 3
        : start + 4 + (page.get(start + 3) & 0xFF) * Long.BYTES;
  }

  /** The index of a page whose key, a base-128 varint, starts at {@code at}; the revision follows it. */
  private static String index(final ByteBuffer page, final int at) {
    int end = at;
    while (page.get(end++) < 0) {
      // skip the page key
    }
    final int id = page.get(end + Integer.BYTES);
    return switch (id) {
      case 1 -> "document";
      case 2 -> "changed nodes";
      case 3 -> "node history";
      case 4 -> "path summary";
      case 5 -> "PATH";
      case 6 -> "CAS";
      case 7 -> "names";
      case 8 -> "Dewey IDs";
      case 9 -> "VECTOR";
      case 10 -> "PROJECTION";
      case 11 -> "VALIDTIME";
      case 12 -> "TEMPORAL_AGGREGATE";
      case 13 -> "CHANGE_LOG";
      default -> throw new IllegalStateException("unknown index type " + id);
    };
  }

  private void print(final long size) {
    long pages = 0;
    long bytes = 0;
    for (final Map.Entry<String, long[]> kind : kinds.entrySet()) {
      System.out.printf("  %-31s %,11d pages %,15d bytes%n", kind.getKey(), kind.getValue()[0], kind.getValue()[1]);
      pages += kind.getValue()[0];
      bytes += kind.getValue()[1];
    }
    System.out.printf("  %-31s %,11d pages %,15d bytes, file %,d bytes%n", "~ all pages", pages, bytes, size);
  }

  /** Prints both sides, each divided by {@code commits}. */
  private static void compare(final Map<String, long[]> old, final Map<String, long[]> now, final int commits) {
    final TreeSet<String> names = new TreeSet<>(old.keySet());
    names.addAll(now.keySet());
    System.out.printf("%-31s %22s %33s%n", commits == 1 ? "" : "mean of " + commits + " commits", "pages", "bytes");
    for (final String name : names) {
      final long[] before = old.getOrDefault(name, NONE);
      final long[] after = now.getOrDefault(name, NONE);
      System.out.printf("%-31s %,10d %,11d %,16d %,16d  %s%n", name, before[0] / commits, after[0] / commits,
          before[1] / commits, after[1] / commits,
          before[1] == 0 ? "new" : "%.1f %%".formatted(100.0 * after[1] / before[1]));
    }
  }
}
