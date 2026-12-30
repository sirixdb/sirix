/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import com.sun.management.ThreadMXBean;
import io.sirix.index.projection.ProjectionOrderHistory.Layout;
import io.sirix.index.projection.ProjectionOrderHistory.Setup;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.spec.Verifies;
import net.openhft.hashing.LongHashFunction;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import jdk.jfr.consumer.RecordedMethod;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.management.ManagementFactory;
import java.lang.reflect.InvocationTargetException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@Isolated("Other codec tests toggle the process-wide compact label writer")
@Verifies("FMT-310")
final class ProjectionStructuralOrderAllocationTest {

  static ThreadMXBean allocationBean() {
    final var platform = ManagementFactory.getThreadMXBean();
    assumeTrue(platform instanceof ThreadMXBean);
    final ThreadMXBean bean = (ThreadMXBean) platform;
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    bean.setThreadAllocatedMemoryEnabled(true);
    return bean;
  }

  /** FMT-310.6 counts actual scans, including those during mode selection and emission. */
  @Test
  void onePrefixMeasurementPerAdjacentPair(@TempDir final Path path) throws IOException {
    final String codec = ProjectionIndexRowGroupCodec.class.getName();
    for (final int rows : new int[] {8, 64, ProjectionIndexRowGroupPage.MAX_ROWS}) {
      final var run = labelPage(true, rows);
      final var front = labelPage(false, rows);
      final Path file = path.resolve(rows + ".jfr");
      try (var recording = new Recording()) {
        recording.enable("jdk.MethodTrace")
                 .with("filter", codec + "::sharedPrefixLength")
                 .withoutStackTrace()
                 .withoutThreshold();
        recording.start();
        ProjectionIndexRowGroupCodec.encodeOrderLabels(new ByteArrayOutputStream(), run);
        ProjectionIndexRowGroupCodec.encodeOrderLabels(new ByteArrayOutputStream(), front);
        recording.stop();
        recording.dump(file);
      }
      int scans = 0;
      for (final var event : RecordingFile.readAllEvents(file)) {
        if (event.getEventType().getName().equals("jdk.MethodTrace")
            && event.getThread().getJavaThreadId() == Thread.currentThread().threadId()) {
          final RecordedMethod method = event.getValue("method");
          if (method.getType().getName().equals(codec) && method.getName().equals("sharedPrefixLength")) {
            scans++;
          }
        }
      }
      assertEquals(2 * (rows - 1), scans, "prefix scans for two " + rows + "-row leaves");
    }
  }

  private static ProjectionIndexRowGroupPage labelPage(final boolean run) {
    return labelPage(run, run
        ? ProjectionIndexRowGroupPage.MAX_ROWS
        : 8);
  }

  private static ProjectionIndexRowGroupPage labelPage(final boolean run, final int rows) {
    final var page = new ProjectionIndexRowGroupPage(new byte[] {ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG});
    for (int row = 0; row < rows; row++) {
      final ByteBuffer label = ByteBuffer.allocate(run
          ? 8
          : 8 + row % 2)
                                         .putLong(run
                                             ? row + 255
                                             : row + 1);
      if (label.hasRemaining()) {
        label.put((byte) 0xaa);
      }
      assertTrue(page.appendExtractedUtf8Row(row + 1L, new long[] {row}, new boolean[1], new byte[1][], new int[1],
          new String[1][], new boolean[] {true}, new boolean[1], new boolean[1], new boolean[1], false, label.array()));
    }
    return page;
  }

  @Test
  void rewritingKnownLabelsNeedsOneBoundedLane() throws Throwable {
    final byte[] kinds = {ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG};
    final var source = labelPage(true);
    final int rows = source.getRowCount();
    final byte[][] labels = new byte[rows + 2][];
    labels[0] = new byte[97];
    for (int row = 1; row < rows; row++) {
      labels[row] = ByteBuffer.allocate(16).putLong(row).array();
    }
    labels[rows] = new byte[] {1};
    labels[rows + 1] = new byte[43];

    final var page = rewritePage(kinds, labels, 1, rows);
    final var copy = page.copierFrom(source);
    final byte[] lane = page.orderLabelBytes();
    for (int row = 0; row < rows; row++) {
      assertTrue(copy.append(row, false, labels[row + 1]));
    }
    assertSame(lane, page.orderLabelBytes(), "rewriting a known group replaced its label lane");
    assertEquals((rows - 1) * 16 + Integer.BYTES, lane.length);
    assertEquals((rows - 1) * 16 + 1, page.orderLabelLength());
    assertArrayEquals(labels[rows], page.copyOrderLabelAt(rows - 1));
  }

  @Test
  void rewritingStopsAtTheFirstLabelThatCannotFit() throws Throwable {
    final byte[] kinds = {ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG};
    final int limit = ProjectionIndexRowGroupPage.MAX_ORDER_LABEL_BYTES;
    final byte[][] labels = {new byte[limit - 4], {1}, {2}, {3}};
    final var page = rewritePage(kinds, labels, 0, labels.length);
    final var copy = page.copierFrom(labelPage(false));
    assertEquals(limit, page.orderLabelBytes().length);
    assertTrue(copy.append(0, false, labels[0]));
    assertTrue(copy.append(1, false, labels[1]));
    assertFalse(copy.append(2, false, labels[2]));
    assertEquals(limit - 3, page.orderLabelLength());
    final var empty = rewritePage(kinds, labels, 2, 0);
    assertNull(empty.orderLabelBytes(), "empty slice must not reserve a lane");
    final var next = rewritePage(kinds, labels, 2, 1);
    assertEquals(Integer.BYTES, next.orderLabelBytes().length);
  }

  private static ProjectionIndexRowGroupPage rewritePage(final byte[] kinds, final byte[][] labels, final int from,
      final int count) throws Throwable {
    // Resolve the new factory at run time so the same test sources compile on the fail-before base.
    final MethodHandle factory =
        MethodHandles.lookup()
                     .findStatic(ProjectionIndexRowGroupPage.class, "forRewrite", MethodType.methodType(
                         ProjectionIndexRowGroupPage.class, byte[].class, List.class, int.class, int.class));
    return (ProjectionIndexRowGroupPage) factory.invokeExact(kinds, Arrays.asList(labels), from, count);
  }

  @Test
  void nestedEncodingKeepsFrontCodedAndRunBytes() {
    // Alternating lengths 8,9. Prefixes 0,7,...,7. Suffixes 8,2,1,2,1,2,1,2.
    final byte[] front =
        HexFormat.of().parseHex("feffffff44000000030301000000f8ffff0f8220000000000000000102aa0304aa0506aa0708aa");
    // Uniform stride one across a byte carry. One eight-byte anchor, two-byte tail, no delta bits.
    final byte[] run = HexFormat.of().parseHex("ffffffff020001000000000000000100000000040800000000000000ff");
    final var nested = new ByteArrayOutputStream();
    final var inner = labelPage(true);
    final var outer = new ByteArrayOutputStream() {
      @Override
      public void write(final int value) {
        if (size() == 0) {
          ProjectionIndexRowGroupCodec.encodeOrderLabels(nested, inner);
        }
        super.write(value);
      }
    };
    ProjectionIndexRowGroupCodec.encodeOrderLabels(outer, labelPage(false));
    assertArrayEquals(front, outer.toByteArray());
    assertArrayEquals(run, nested.toByteArray());
  }

  @Test
  void planningAndWritingAFullLaneReusesScratch() {
    final ThreadMXBean bean = allocationBean();
    final var page = labelPage(true);
    final var out = new ByteArrayOutputStream(16384);
    long bytes = 0;
    for (int pass = 0; pass < 6; pass++) {
      final long start = bean.getCurrentThreadAllocatedBytes();
      for (int index = 0; index < 256; index++) {
        out.reset();
        ProjectionIndexRowGroupCodec.encodeOrderLabels(out, page);
      }
      bytes = bean.getCurrentThreadAllocatedBytes() - start;
    }
    // Three small bit writers may survive escape analysis. No run bitmap or prefix array per leaf.
    assertTrue(bytes <= 128L * 256, "run encoding allocated " + bytes + " bytes");
    assertEquals(29, out.size());
  }

  @Test
  void frontCodedHydrationAllocatesOnlyTheOwnedLane() {
    final ThreadMXBean bean = allocationBean();
    final int rows = ProjectionIndexRowGroupPage.MAX_ROWS;
    final int length = Long.BYTES * rows;
    // One byte in common after row zero. Both packed lanes use one bit per row.
    final ByteBuffer wire = ByteBuffer.allocate(14 + rows / 4 + length - rows + 1).order(ByteOrder.LITTLE_ENDIAN);
    wire.putInt(-2).putInt(length).put((byte) 1).put((byte) 1).putInt(7);
    Arrays.fill(wire.array(), 14, 14 + rows / 8, (byte) 0xff);
    wire.put(14, (byte) 0xfe).put(14 + rows / 8, (byte) 1);
    wire.position(14 + rows / 4);
    final ByteBuffer expected = ByteBuffer.allocate(length);
    for (int row = 0; row < rows; row++) {
      expected.putLong(row);
      final int skip = row == 0
          ? 0
          : 1;
      wire.put(expected.array(), row * Long.BYTES + skip, Long.BYTES - skip);
    }
    final byte[] original = wire.array().clone();
    final var results = new ProjectionIndexRowGroupCodec.OrderLabels[64];
    long bytes = 0;
    for (int pass = 0; pass < 6; pass++) {
      final long start = bean.getCurrentThreadAllocatedBytes();
      for (int index = 0; index < results.length; index++) {
        results[index] = ProjectionIndexRowGroupCodec.decodeOrderLabels(
            new ProjectionIndexRowGroupCodec.Cursor(wire.array(), 0), rows);
      }
      bytes = bean.getCurrentThreadAllocatedBytes() - start;
    }
    final long owned = length + (rows + 1L) * Integer.BYTES;
    assertTrue(bytes <= (owned + 512L) * results.length, "front-coded hydration allocated " + bytes + " bytes");
    results[0].bytes()[0] = 42;
    results[0].offsets()[1] = 42;
    assertArrayEquals(original, wire.array());
    final byte[] truncated = Arrays.copyOf(original, original.length - 1);
    assertThrows(IllegalStateException.class,
        () -> ProjectionIndexRowGroupCodec.decodeOrderLabels(new ProjectionIndexRowGroupCodec.Cursor(truncated, 0),
            rows));
    // Zero-width lengths must overwrite both arrays even after a failure.
    final byte[] small = ByteBuffer.allocate(16)
                                   .order(ByteOrder.LITTLE_ENDIAN)
                                   .putInt(-2)
                                   .putInt(2)
                                   .putShort((short) 0)
                                   .putInt(1)
                                   .put((byte) 7)
                                   .put((byte) 8)
                                   .array();
    assertArrayEquals(new byte[] {7, 8},
        ProjectionIndexRowGroupCodec.decodeOrderLabels(new ProjectionIndexRowGroupCodec.Cursor(small, 0), 2).bytes());
    for (int index = 1; index < results.length; index++) {
      assertArrayEquals(expected.array(), results[index].bytes());
      assertEquals(Long.BYTES, results[index].offsets()[1]);
    }
  }

  @Test
  void cachedPredecessorsNeedNoSplicePositions(@TempDir final Path directory) throws Throwable {
    final ThreadMXBean bean = allocationBean();
    try (ProjectionOrderHistory history =
        ProjectionOrderHistory.create(directory.resolve("db"), Setup.of(Layout.RECORDS, 2500))) {
      final ProjectionIndexHOTStorage storage = history.firstProjectionStorage();
      final int groups = Objects.requireNonNull(ProjectionIndexMetadata.parse(storage.getBlob(0))).rowGroupCount();
      final var fences = ProjectionIndexFences.open(storage, groups);
      final var lookup = new ProjectionPersistedRecordLookup(storage, fences, ProjectionRecordLocator.open(storage));
      final int first = fences.documentHead();
      final int second = fences.next(first);
      final byte[][] bounds =
          {lookup.keys(first).view().copyOrderLabelAt(0), lookup.keys(first).view().copyOrderLabelAt(1),
              lookup.keys(second).view().copyOrderLabelAt(0), lookup.keys(second).view().copyOrderLabelAt(1)};
      final int[] expected = {0, first, first, second};
      // Resolve once to allow the same test sources to compile against the fail-before base.
      final MethodHandle predecessor =
          MethodHandles.lookup()
                       .findVirtual(ProjectionIndexFences.Accessor.class, "documentPredecessor",
                           MethodType.methodType(int.class, byte[].class, ProjectionPersistedRecordLookup.class));
      final int[] slots = new int[8192];
      long bytes = 0;
      for (int pass = 0; pass < 6; pass++) {
        final long start = bean.getCurrentThreadAllocatedBytes();
        for (int probe = 0; probe < slots.length; probe++) {
          slots[probe] = (int) predecessor.invokeExact(fences, bounds[probe & 3], lookup);
        }
        bytes = bean.getCurrentThreadAllocatedBytes() - start;
      }
      for (int probe = 0; probe < slots.length; probe++) {
        assertEquals(expected[probe & 3], slots[probe]);
      }
      assertTrue(bytes <= 8192L, "cached predecessor searches allocated " + bytes + " bytes");
      assertTrue(lookup.keySegmentsRead() <= groups);
    }
  }

  /** Ordinary insertions each retain one label. A moved row already has one in the same map. */
  @Test
  void sortingInsertionsRetainsOnlyTheirLabels() throws ReflectiveOperationException {
    final ThreadMXBean bean = allocationBean();
    final int count = 4096;
    final ImmutableNode[] nodes = new ImmutableNode[count + 2];
    nodes[0] = node(0, -1, -1, -1);
    nodes[1] = node(1, 0, -1, -1);
    for (int key = 2; key < nodes.length; key++) {
      nodes[key] = node(key, 1, key == 2
          ? -1
          : key - 1,
          key == nodes.length - 1
              ? -1
              : key + 1);
    }
    final LongFunction<ImmutableNode> lookup = key -> nodes[(int) key];
    final var directory = ProjectionStructuralOrderDirectory.inMemory();
    final var sealed = ProjectionStructuralOrderDirectory.RelabelSink.SEALED;
    final byte[] moved = directory.fullLabel(2, lookup, sealed).toBytes();
    final long[] keys = new long[count];
    final var labels = new Long2ObjectOpenHashMap<byte[]>(count);
    final var sort = ProjectionIndexChangeListener.class.getDeclaredMethod("orderInsertions", long[].class,
        Long2ObjectOpenHashMap.class, ProjectionStructuralOrderDirectory.Accessor.class, LongFunction.class,
        ProjectionStructuralOrderDirectory.RelabelSink.class);
    sort.setAccessible(true);
    long bytes = 0;
    for (int pass = 0; pass < 6; pass++) {
      labels.clear();
      labels.put(2L, moved);
      for (int index = 0; index < count; index++) {
        keys[index] = count + 1L - index;
      }
      final long start = bean.getCurrentThreadAllocatedBytes();
      sort.invoke(null, keys, labels, directory, lookup, sealed);
      bytes = bean.getCurrentThreadAllocatedBytes() - start;
    }
    assertTrue(bytes <= 32L * count + 8192L, "sorting allocated " + bytes + " bytes");
    assertSame(moved, labels.get(2L));
    for (int index = 0; index < count; index++) {
      assertEquals(index + 2L, keys[index]);
    }
  }

  /** The build carries a local ID to the next record, without a second copy of its divisions. */
  @Test
  void appendSequenceAllocatesOnlyItsReturnedIds() {
    final ThreadMXBean bean = allocationBean();
    final SirixDeweyID first = new SirixDeweyID(new int[] {1, 17});
    final SirixDeweyID[] labels = new SirixDeweyID[4096];
    long bytes = 0;
    for (int pass = 0; pass < 6; pass++) {
      SirixDeweyID previous = first;
      final long start = bean.getCurrentThreadAllocatedBytes();
      for (int index = 0; index < labels.length; index++) {
        previous = ProjectionStructuralOrderDirectory.Accessor.nextAppendLabel(previous);
        labels[index] = previous;
      }
      bytes = bean.getCurrentThreadAllocatedBytes() - start;
    }
    assertTrue(bytes <= 64L * labels.length + 8192L, "append sequence allocated " + bytes + " bytes");
    assertArrayEquals(new int[] {1, 17}, first.getDivisionValues());
    for (int index = 1; index < labels.length; index++) {
      assertTrue(labels[index - 1].compareTo(labels[index]) < 0);
    }
  }


  @Test
  void shorteningFallbackUsesOneMaskForEveryDirtyRecord() throws ReflectiveOperationException {
    final ThreadMXBean bean = allocationBean();
    final long[] columns = {-1L, 3L};
    final LongOpenHashSet records = new LongOpenHashSet(4096);
    for (long key = 0; key < 4096; key++) {
      records.add(key);
    }
    final var masks = ProjectionIndexChangeListener.class.getDeclaredMethod("relabelColumnMasks", long[].class);
    masks.setAccessible(true);
    for (int pass = 0; pass < 6; pass++) {
      final long start = bean.getCurrentThreadAllocatedBytes();
      final var byKey = (Long2ObjectOpenHashMap<?>) masks.invoke(null, columns);
      for (final var it = records.iterator(); it.hasNext();) {
        assertSame(columns, byKey.get(it.nextLong()));
      }
      final long bytes = bean.getCurrentThreadAllocatedBytes() - start;
      if (pass == 5) {
        assertTrue(bytes <= 2048L, "fallback masks allocated " + bytes + " bytes");
      }
    }
  }

  @Test
  void shorteningRefusesCrossedSeamsAndOversizedLeavesBeforeWriting(@TempDir final Path path)
      throws ReflectiveOperationException {
    try (ProjectionOrderHistory history =
        ProjectionOrderHistory.create(path.resolve("db"), Setup.of(Layout.RECORDS, 2500))) {
      final ProjectionIndexHOTStorage storage = history.firstProjectionStorage();
      final var meta = Objects.requireNonNull(ProjectionIndexMetadata.parse(storage.getBlob(0)));
      final var fences = ProjectionIndexFences.open(storage, meta.rowGroupCount());
      final var lookup = new ProjectionPersistedRecordLookup(storage, fences, ProjectionRecordLocator.open(storage));
      final int first = fences.documentHead();
      final int second = fences.next(first);
      final var prior = lookup.keys(first);
      final long[] keys = prior.view().recordKeys();
      final var directory = ProjectionStructuralOrderDirectory.inMemory();
      final var put = directory.getClass().getDeclaredMethod("putLocalLabel", long.class, SirixDeweyID.class);
      put.setAccessible(true);
      final LongFunction<ImmutableNode> nodes = key -> node(Math.toIntExact(key), -1, -1, -1);
      final Class<?> patchType = Class.forName(getClass().getPackageName() + ".ProjectionOrderLabelPatch");
      final Object patch = patchType.getDeclaredConstructor().newInstance();
      final var apply = patchType.getDeclaredMethod("apply", ProjectionIndexHOTStorage.class,
          ProjectionIndexFences.Accessor.class, ProjectionPersistedRecordLookup.class, LongSet.class, byte[].class,
          ProjectionStructuralOrderDirectory.Accessor.class, LongFunction.class);
      final LongOpenHashSet changed = new LongOpenHashSet();
      final long last = keys[keys.length - 1];
      changed.add(last);
      final var high = new SirixDeweyID(new int[] {1, Integer.MAX_VALUE});
      assertTrue(lookup.keys(second).view().compareOrderLabelAt(0, high.toBytes()) < 0);
      put.invoke(directory, last, high);
      assertEquals(0, apply.invoke(patch, storage, fences, lookup, changed, meta.columnKinds(), directory, nodes));
      // Seventeen increasing labels, each just under 16 KiB, cannot share the same 256 KiB lane.
      final int[] divisions = new int[3745];
      Arrays.fill(divisions, Integer.MAX_VALUE - 1);
      divisions[0] = 1;
      for (int row = keys.length - 17; row < keys.length; row++) {
        changed.add(keys[row]);
        divisions[divisions.length - 1] = 1 + 2 * row;
        put.invoke(directory, keys[row], new SirixDeweyID(divisions));
      }
      assertEquals(0, apply.invoke(patch, storage, fences, lookup, changed, meta.columnKinds(), directory, nodes));
      lookup.invalidate(first);
      assertArrayEquals(prior.descriptor(), lookup.keys(first).descriptor());
      assertArrayEquals(prior.keySegment(), lookup.keys(first).keySegment());
    }
  }

  @Test
  void shorteningWritesIntoReusableStorageWithoutAllocatingLabels() throws Throwable {
    final ThreadMXBean bean = allocationBean();
    final var directory = ProjectionStructuralOrderDirectory.inMemory();
    final var sealed = ProjectionStructuralOrderDirectory.RelabelSink.SEALED;
    final ImmutableNode[] nodes = {node(0, -1, -1, -1), node(1, 0, -1, -1), node(2, 1, -1, 3), node(3, 1, 2, -1)};
    final LongFunction<ImmutableNode> lookup = key -> nodes[(int) key];
    // A tier-four division leaves the next division unaligned in the reused destination.
    final var put = directory.getClass().getDeclaredMethod("putLocalLabel", long.class, SirixDeweyID.class);
    put.setAccessible(true);
    put.invoke(directory, 2L, new SirixDeweyID(new int[] {1, 270549120, 3}));
    final byte[][] expected =
        {directory.fullLabel(2, lookup, sealed).toBytes(), directory.fullLabel(3, lookup, sealed).toBytes()};
    final MethodHandle write =
        MethodHandles.lookup()
                     .findVirtual(ProjectionStructuralOrderDirectory.Accessor.class, "writeFullLabel",
                         MethodType.methodType(int.class, long.class, LongFunction.class, byte[].class, int.class));
    final byte[] target = new byte[8192 * 16];
    final int[] ends = new int[8193];
    long bytes = 0;
    for (int pass = 0; pass < 6; pass++) {
      Arrays.fill(target, (byte) 0xff);
      final long start = bean.getCurrentThreadAllocatedBytes();
      for (int row = 0; row < 8192; row++) {
        ends[row + 1] = ends[row] + (int) write.invokeExact(directory, 2L + (row & 1), lookup, target, ends[row]);
      }
      bytes = bean.getCurrentThreadAllocatedBytes() - start;
    }
    assertTrue(bytes <= 8192L, "replacing labels allocated " + bytes + " bytes");
    for (int row = 0; row < 8192; row++) {
      assertArrayEquals(expected[row & 1], Arrays.copyOfRange(target, ends[row], ends[row + 1]));
    }
    final byte[] shortLane = new byte[expected[0].length];
    assertEquals(-expected[0].length, (int) write.invokeExact(directory, 2L, lookup, shortLane, 1));
    assertArrayEquals(new byte[shortLane.length], shortLane);
    assertEquals(expected[0].length, (int) write.invokeExact(directory, 2L, lookup, shortLane, 0));
    assertArrayEquals(expected[0], shortLane);
  }

  /** Move the same record back and forth. Its two neighbours never need new labels. */
  @Test
  void movingAndEncodingAllocatesOnlyTheStoredSlotAndReturnedBytes() throws Throwable {
    final ThreadMXBean bean = allocationBean();
    final var directory = ProjectionStructuralOrderDirectory.inMemory();
    final var sealed = ProjectionStructuralOrderDirectory.RelabelSink.SEALED;
    final ImmutableNode root = node(0, -1, -1, -1);
    final ImmutableNode array = node(1, 0, -1, -1);
    final ImmutableNode[] end = {root, array, node(2, 1, -1, 3), node(3, 1, 2, 4), node(4, 1, 3, -1)};
    final ImmutableNode[] middle = {root, array, node(2, 1, -1, 4), node(3, 1, 4, -1), node(4, 1, 2, 3)};
    final LongFunction<ImmutableNode> atEnd = key -> end[(int) key];
    final LongFunction<ImmutableNode> between = key -> middle[(int) key];
    final SirixDeweyID left = directory.fullLabel(2, atEnd, sealed);
    final SirixDeweyID right = directory.fullLabel(3, atEnd, sealed);
    // Resolve once to keep the fail-before overlay compilable against the original API.
    final MethodHandle encode =
        MethodHandles.lookup()
                     .findVirtual(ProjectionStructuralOrderDirectory.Accessor.class, "fullLabelBytes",
                         MethodType.methodType(byte[].class, long.class, LongFunction.class,
                             ProjectionStructuralOrderDirectory.RelabelSink.class));
    final byte[][] labels = new byte[4096][];
    long bytes = 0;
    for (int pass = 0; pass < 6; pass++) {
      final long start = bean.getCurrentThreadAllocatedBytes();
      for (int index = 0; index < labels.length; index++) {
        final LongFunction<ImmutableNode> lookup = (index & 1) == 0
            ? between
            : atEnd;
        directory.relabelDisplaced(4, lookup, sealed);
        labels[index] = (byte[]) encode.invokeExact(directory, 4L, lookup, sealed);
      }
      bytes = bean.getCurrentThreadAllocatedBytes() - start;
    }
    // Two short byte arrays per placement. Include space for uncompressed references.
    assertTrue(bytes <= 64L * labels.length + 8192L, "moving and encoding allocated " + bytes + " bytes");
    for (int index = 0; index < labels.length; index++) {
      final SirixDeweyID label = new SirixDeweyID(labels[index]);
      assertTrue(left.compareTo(label) < 0);
      assertTrue((index & 1) == 0
          ? label.compareTo(right) < 0
          : label.compareTo(right) > 0);
    }
  }

  /** The in-order loader may carry an eight-division label, but cannot shorten a ninth. */
  @Test
  void sealedAppendKeepsTheLastUsableLength() {
    final var directory = ProjectionStructuralOrderDirectory.inMemory();
    directory.seedRoot(0);
    final var previous = new SirixDeweyID(new int[] {1, 2, 2, 2, 2, 2, 2, Integer.MAX_VALUE - 18});
    final var full = directory.fullLabelForInOrderAppend(2, 1, 0, previous);
    final var last = directory.lastInOrderAppendedLocal();
    assertEquals(8, last.getNumberOfDivisions());
    assertEquals(last, directory.localLabel(2));
    assertThrows(IllegalStateException.class, () -> directory.fullLabelForInOrderAppend(3, 1, 0, last));
    assertEquals(full, new SirixDeweyID(full.toBytes()));
  }

  /** The same 16 KiB slot and 256 KiB assembled-row limits apply to the byte and ID paths. */
  @Test
  void canonicalSlotsAndRowsFitExactlyUpToTheirByteLimits() throws ReflectiveOperationException {
    final var directory = ProjectionStructuralOrderDirectory.inMemory();
    final var put = directory.getClass().getDeclaredMethod("putLocalLabel", long.class, SirixDeweyID.class);
    put.setAccessible(true);
    // 3,744 35-bit divisions and one 32-bit division have exactly 16 KiB of payload.
    final int[] divisions = new int[3746];
    Arrays.fill(divisions, Integer.MAX_VALUE - 1);
    divisions[0] = 1;
    divisions[divisions.length - 1] = 2113663;
    final var local = new SirixDeweyID(divisions);
    assertEquals(1 << 14, local.toBytes().length);
    final ImmutableNode[] nodes = new ImmutableNode[17];
    for (int key = 0; key < nodes.length; key++) {
      nodes[key] = node(key, key - 1, -1, -1);
      put.invoke(directory, (long) key, local);
    }
    final LongFunction<ImmutableNode> lookup = key -> nodes[(int) key];
    final var sealed = ProjectionStructuralOrderDirectory.RelabelSink.SEALED;
    final var bytes = directory.getClass()
                               .getDeclaredMethod("fullLabelBytes", long.class, LongFunction.class,
                                   ProjectionStructuralOrderDirectory.RelabelSink.class);
    bytes.setAccessible(true);
    final var full = directory.fullLabel(15, lookup, sealed);
    assertEquals(1 << 18, full.toBytes().length);
    assertArrayEquals(full.toBytes(), (byte[]) bytes.invoke(directory, 15L, lookup, sealed));
    assertThrows(IllegalStateException.class, () -> directory.fullLabel(16, lookup, sealed));
    assertInstanceOf(IllegalStateException.class,
        assertThrows(InvocationTargetException.class, () -> bytes.invoke(directory, 16L, lookup, sealed)).getCause());
    divisions[divisions.length - 1] = Integer.MAX_VALUE;
    assertInstanceOf(IllegalStateException.class, assertThrows(InvocationTargetException.class,
        () -> put.invoke(directory, 0L, new SirixDeweyID(divisions))).getCause());
    assertEquals(local, directory.localLabel(0));
  }

  /** Repeated reads of a long stored label must not rebuild decoding scratch on every lookup. */
  @Test
  void longLocalLabelsReuseScratchOnceItHasCapacity() throws ReflectiveOperationException {
    final ThreadMXBean bean = allocationBean();
    final TestStore store = new TestStore();
    final var directory = open(store);
    final int[] divisions = new int[17];
    divisions[0] = 1;
    for (final int value : new int[] {128, 2113664}) {
      Arrays.fill(divisions, 1, divisions.length, value);
      divisions[16] = value == 128
          ? 3
          : value + 1;
      store.set(divisions);
      final SirixDeweyID[] labels = new SirixDeweyID[2048];
      long bytes = 0;
      for (int pass = 0; pass < 4; pass++) {
        final long start = bean.getCurrentThreadAllocatedBytes();
        for (int index = 0; index < labels.length; index++) {
          labels[index] = directory.localLabel(0);
        }
        bytes = bean.getCurrentThreadAllocatedBytes() - start;
      }
      assertTrue(bytes <= 136L * labels.length + 8192L, "reading local IDs allocated " + bytes + " bytes");
      assertArrayEquals(divisions, labels[0].getDivisionValues());
    }
  }

  private static ProjectionStructuralOrderDirectory.Accessor open(final TestStore store)
      throws ReflectiveOperationException {
    final var constructor = ProjectionStructuralOrderDirectory.Accessor.class.getDeclaredConstructor(
        ProjectionStructuralOrderDirectory.SlotStore.class);
    constructor.setAccessible(true);
    return constructor.newInstance(store);
  }

  /** FMT-404. Reusing the decoder cannot make stale bits part of the next slot's label. */
  @Test
  void decodingAlternatingSlotLengthsRequiresTheCanonicalOddLastForm() throws ReflectiveOperationException {
    final TestStore store = new TestStore();
    final var directory = open(store);
    final int[] longLabel = new int[24];
    Arrays.fill(longLabel, Integer.MAX_VALUE - 1);
    longLabel[0] = 1;
    longLabel[23] = Integer.MAX_VALUE - 2;
    final int[] shortLabel = {1, 270549120, 3};
    for (final int[] expected : new int[][] {longLabel, shortLabel, longLabel, shortLabel}) {
      store.set(expected);
      assertArrayEquals(expected, directory.localLabel(0).getDivisionValues());
    }
    store.slot[store.slot.length - 1] |= 1;
    assertThrows(IllegalStateException.class, () -> directory.localLabel(0), "nonzero padding");
    for (final int[] invalid : new int[][] {{1, 1}, {1, 2}, {1, 3, 2}, {1, 3, 5}}) {
      store.set(invalid);
      assertThrows(IllegalStateException.class, () -> directory.localLabel(0));
    }
    final int[] oversized = new int[16386];
    Arrays.fill(oversized, 2);
    oversized[0] = 1;
    oversized[16385] = 3;
    store.set(oversized);
    assertThrows(IllegalStateException.class, () -> directory.localLabel(0));
    for (final byte[] invalid : new byte[][] {{}, {1}, {2, 4}, {1, 4, 0}, {1, 0}}) {
      store.slot = invalid;
      assertThrows(IllegalStateException.class, () -> directory.localLabel(0));
    }
  }

  private static final class TestStore implements ProjectionStructuralOrderDirectory.SlotStore {
    private byte[] slot;

    void set(final int[] divisions) {
      final byte[] payload = new SirixDeweyID(divisions).toBytes();
      slot = new byte[1 + payload.length];
      slot[0] = 1;
      System.arraycopy(payload, 0, slot, 1, payload.length);
    }

    @Override
    public byte[] get(final long key) {
      return slot;
    }

    @Override
    public void put(final long key, final byte[] value) {
      throw new AssertionError("read rewrote a slot");
    }

    @Override
    public void tombstone(final long key) {
      throw new AssertionError("read deleted a slot");
    }
  }

  private static ImmutableNode node(final int key, final int parent, final int left, final int right) {
    return new ObjectNode(key, parent, 0, 0, right, left, -1, -1, 0L, 0L, 0L, LongHashFunction.xx3(), (byte[]) null);
  }
}
