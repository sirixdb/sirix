package io.sirix.format;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;

/**
 * Counts the bytes of the node-history index of one closed resource, per lane. Reads every page
 * frame of {@code sirix.data} in file order, so superseded page versions count as well: they are
 * the history of the resource and stay in the file.
 *
 * <p>
 * Usage: {@code NodeHistoryCensus <resource directory>...}. A tool, not a test; its figures are
 * recorded in {@code docs/NODE_HISTORY_LAYOUT_STUDY.md}.
 */
public final class NodeHistoryCensus {

  private static final int FRAME_ALIGNMENT = 8;

  private final Map<String, Long> lanes = new TreeMap<>();
  private final Map<Integer, long[]> kinds = new TreeMap<>();
  private final Map<Integer, Long> listLengths = new TreeMap<>();
  private long pages;
  private long bytes;
  private long entries;
  private long runs;
  private long lists;
  private long documentRoots;

  private NodeHistoryCensus() {}

  /** Prints one table per resource directory. */
  public static void main(final String[] args) throws IOException {
    for (final String resource : args) {
      final NodeHistoryCensus census = new NodeHistoryCensus();
      census.count(Path.of(resource));
      census.print(resource);
    }
  }

  private void count(final Path resource) throws IOException {
    final ResourceConfiguration config = ResourceConfiguration.deserialize(resource);
    try (FileChannel file = FileChannel.open(resource.resolve("data").resolve("sirix.data"))) {
      final ByteBuffer prefix = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
      long previousEnd = IOStorage.DATA_REGION_START;
      long position = previousEnd;
      while (position + Integer.BYTES <= file.size()) {
        file.read(prefix.clear(), position);
        final int length = prefix.getInt(0);
        if (length == 0) {
          position += FRAME_ALIGNMENT; // preallocated tail
          continue;
        }
        if (length < 0 || position + Integer.BYTES + length > file.size()) {
          throw new IllegalStateException("no page frame at " + position);
        }
        final ByteBuffer image = ByteBuffer.allocate(length).order(ByteOrder.LITTLE_ENDIAN);
        file.read(image, position + Integer.BYTES);
        final long end = position + Integer.BYTES + length;
        final long framed = end - previousEnd;
        final long[] kind = kinds.computeIfAbsent(image.get(0) & 0xFF, _ -> new long[2]);
        kind[0]++;
        kind[1] += framed;
        if (image.get(0) == 1) {
          countRecordPage(config, image, framed);
        }
        previousEnd = end;
        position = (end + FRAME_ALIGNMENT - 1) & -FRAME_ALIGNMENT;
      }
    }
  }

  private void countRecordPage(final ResourceConfiguration config, final ByteBuffer image, final long framed)
      throws IOException {
    int at = 3;
    while (image.get(at++) < 0) {
      // the page key is a variable-length integer
    }
    at += Integer.BYTES;
    if (image.get(at++) != IndexType.RECORD_TO_REVISIONS.getID()) {
      return;
    }
    pages++;
    bytes += framed;
    lane("frame length and alignment", framed - image.capacity());
    lane("kind, version, flags", 3);
    lane("page key, revision, index type", at - 3L);
    lane("header (with 8-byte salt)", 32);
    lane("slot bitmap", 128);
    at += 160;
    final int bodyPrefix = image.get(at + 8) == 0
        ? 13
        : 9;
    if (bodyPrefix == 9) {
      // The bootstrap page of the trie holds a document root, whose body has another form.
      documentRoots++;
      lane("body of a page that holds a document root", image.capacity() - at);
    } else {
      lane("body counts and sizes", bodyPrefix + 5L);
      final int body = image.getInt(at + bodyPrefix);
      lane("records and their directory (compressed)", body);
      lane("region table, overflow and FSST trailers", image.capacity() - at - bodyPrefix - 5L - body);
    }

    final KeyValueLeafPage page = (KeyValueLeafPage) new PagePersister().deserializePage(config,
        new ByteArrayBytesIn(image.array()), SerializationType.DATA);
    try {
      countRuns(config, page);
    } finally {
      page.close();
    }
  }

  private void countRuns(final ResourceConfiguration config, final KeyValueLeafPage page) {
    final Set<String> distinct = new HashSet<>();
    int previousSlot = -2;
    int[] previous = null;
    for (final int slot : page.populatedSlots()) {
      final var node = config.recordPersister.deserialize(new ByteArrayBytesIn(page.getSlotAsByteArray(slot)),
          (page.getPageKey() << 10) + slot, null, config);
      if (!(node instanceof RevisionReferencesNode history)) {
        continue;
      }
      final int[] revisions = history.getRevisions();
      entries++;
      listLengths.merge(revisions.length, 1L, Long::sum);
      if (slot != previousSlot + 1 || !Arrays.equals(previous, revisions)) {
        runs++;
        if (distinct.add(Arrays.toString(revisions))) {
          lists++;
        }
      }
      previousSlot = slot;
      previous = revisions;
    }
  }

  private void lane(final String name, final long size) {
    lanes.merge(name, size, Long::sum);
  }

  private void print(final String resource) {
    System.out.printf("%s%n", resource);
    kinds.forEach((kind, of) -> System.out.printf("  page kind %-3d %,12d pages %,15d bytes%n", kind, of[0], of[1]));
    System.out.printf("  node history  %,12d pages %,15d bytes; entries %,d, runs %,d, distinct lists %,d, "
        + "pages with a document root %,d%n", pages, bytes, entries, runs, lists, documentRoots);
    lanes.forEach((lane, size) -> System.out.printf("    %-44s %,15d%n", lane, size));
    System.out.printf("  list lengths  %s%n", listLengths);
  }
}
