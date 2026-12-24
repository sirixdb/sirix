package io.sirix.index.aggregate;

import io.sirix.access.ResourceConfiguration;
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

import java.nio.ByteBuffer;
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
      } else if (key[0] == 3 && value.length > 0 && ByteBuffer.wrap(key).getInt(9) == 0) {
        part(value, declared.getOrDefault(tree, ""));
      }
    }
  }

  private void head(final byte[] value) {
    add("6 head fixed fields", 32);
    add("6 head part ids", (value.length - 32L) / 9 * 8);
    add("6 head tiers", (value.length - 32L) / 9);
    add("7 heads by part count " + bucket((value.length - 32) / 9), value.length);
  }

  /** Splits a part by its header. A part's later chunks are exactly the rest of its length. */
  private void part(final byte[] first, final String shape) {
    final ByteBuffer header = ByteBuffer.wrap(first);
    final boolean raw = header.getInt() == 0x54414431;
    header.getInt();
    final long length = header.getLong();
    final int endpoints = header.getInt();
    final int nodes = header.getInt();
    final String kind = raw
        ? "delta "
        : "tree ";
    long rest = length - 32 - 8L * endpoints;
    add("8 " + kind + "header", 32);
    add("8 " + kind + "endpoints", 8L * endpoints);
    add("8 " + kind + "count", 8L * endpoints);
    rest -= 8L * endpoints;
    int extrema = 0;
    for (final char lane : shape.toCharArray()) {
      add("8 " + kind + "present", 8L * endpoints);
      rest -= 8L * endpoints;
      if (lane == 'S' || lane == 'B') {
        add("8 " + kind + "sum low", 8L * endpoints);
        add("8 " + kind + "sum high", 8L * endpoints);
        rest -= 16L * endpoints;
      }
      if (lane == 'E' || lane == 'B') {
        extrema++;
      }
    }
    if (raw) {
      add("8 delta candidate directory", 16L * extrema);
      add("8 delta candidates", rest - 16L * extrema);
    } else {
      add("8 tree node ids", 8L * nodes);
      add("8 tree node links", 8L * nodes);
      add("8 tree node vector directory", 16L * extrema * nodes);
      add("8 tree frequency vectors", rest - (16L + 16L * extrema) * nodes);
    }
    add("9 " + kind + "parts by bytes " + bucket((int) length), length);
    add("9 " + kind + "parts by endpoints " + bucket(endpoints), length);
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
  }
}
