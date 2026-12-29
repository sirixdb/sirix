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
import io.sirix.io.IOStorage;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.OlderFragmentChecksums;
import io.sirix.page.PageKind;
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
  private long bodyBytes;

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
        if (image.get(0) == PageKind.NODE_HISTORY_PAGE.getID()) {
          countHistoryPage(config, image, framed);
        }
        previousEnd = end;
        position = (end + FRAME_ALIGNMENT - 1) & -FRAME_ALIGNMENT;
      }
    }
  }

  /** Lanes in the order of FMT-241; {@code image} is read with its own position. */
  private void countHistoryPage(final ResourceConfiguration config, final ByteBuffer image, final long framed)
      throws IOException {
    pages++;
    bytes += framed;
    final long before = bodyBytes;
    final int flags = image.get(2);
    image.position(3);
    lane("kind, version, flags", 3);
    if ((flags & OlderFragmentChecksums.FLAG) != 0) {
      final int list = 1 + Byte.toUnsignedInt(image.get(3)) * Long.BYTES;
      lane("checksums of older fragments", list);
      image.position(3 + list);
    }
    final long fields = image.position();
    varint(image);
    varint(image);
    lane("page key, revision", image.position() - fields);
    lane("salt", Long.BYTES);
    image.position(image.position() + Long.BYTES);

    final int shapeAt = image.position();
    int storedRuns = 0;
    for (int quarter = 0; quarter < 4; quarter++) {
      storedRuns += varint(image);
    }
    final int shortLists = varint(image);
    int firstWidth = 0;
    int deltas = 0;
    int deltaWidth = 0;
    if (shortLists > 0) {
      varint(image);
      firstWidth = image.get();
      deltas = varint(image);
      deltaWidth = deltas > 0
          ? image.get()
          : 0;
    }
    final int longLists = (flags & 2) != 0
        ? varint(image)
        : 0;
    final int longListBytes = longLists > 0
        ? varint(image)
        : 0;
    lane("counts, base and widths", image.position() - shapeAt);

    final int at = image.position();
    final int codes = shortLists + longLists + (flags & 1);
    final int startBytes = Math.min(storedRuns, 128);
    lane("starts", startBytes);
    lane("codes", packed(storedRuns, bits(codes)));
    lane("first revisions", packed(shortLists, firstWidth));
    lane("list ends", packed(shortLists + 1, bits(deltas)));
    lane("gaps", packed(deltas, deltaWidth));
    final int lanesEnd = at + startBytes + packed(storedRuns, bits(codes)) + packed(shortLists, firstWidth)
        + packed(shortLists + 1, bits(deltas)) + packed(deltas, deltaWidth);
    final int longBytes = longLists == 0
        ? 0
        : packed(longLists + 1, bits(longListBytes)) + longListBytes;
    lane("long lists", longBytes);
    lane("overflow references", image.capacity() - lanesEnd - longBytes);
    lane("frame length and alignment", framed - image.capacity());
    if (bodyBytes - before != framed) {
      throw new IllegalStateException("the lanes of a page have " + (bodyBytes - before) + " of " + framed + " bytes");
    }

    final KeyValueLeafPage page = (KeyValueLeafPage) new PagePersister().deserializePage(config,
        new ByteArrayBytesIn(image.array()), SerializationType.DATA);
    try {
      countRuns(page);
    } finally {
      page.close();
    }
  }

  private static int varint(final ByteBuffer image) {
    int value = 0;
    int shift = 0;
    byte next;
    do {
      next = image.get();
      value |= (next & 0x7F) << shift;
      shift += 7;
    } while (next < 0);
    return value;
  }

  private static int bits(final int value) {
    return Integer.SIZE - Integer.numberOfLeadingZeros(value);
  }

  private static int packed(final int values, final int width) {
    return (values * width + 7) / 8;
  }

  private void countRuns(final KeyValueLeafPage page) {
    final Set<String> distinct = new HashSet<>();
    int previousSlot = -2;
    int[] previous = null;
    for (final int slot : page.populatedSlots()) {
      if (!(page.readNodeHistory((page.getPageKey() << 10) + slot) instanceof RevisionReferencesNode history)) {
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
    bodyBytes += size;
  }

  private void print(final String resource) {
    System.out.printf("%s%n", resource);
    kinds.forEach((kind, of) -> System.out.printf("  page kind %-3d %,12d pages %,15d bytes%n", kind, of[0], of[1]));
    System.out.printf("  node history  %,12d pages %,15d bytes; entries %,d, runs %,d, distinct lists %,d%n", pages,
        bytes, entries, runs, lists);
    lanes.forEach((lane, size) -> System.out.printf("    %-44s %,15d%n", lane, size));
    System.out.printf("  list lengths  %s%n", listLengths);
  }
}
