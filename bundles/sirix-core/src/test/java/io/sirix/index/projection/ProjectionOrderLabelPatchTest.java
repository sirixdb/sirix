/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.exception.SirixIOException;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec.EncodedRowGroup;
import io.sirix.index.projection.ProjectionOrderHistory.Layout;
import io.sirix.index.projection.ProjectionOrderHistory.Setup;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-310.7. Exercise publication against genuine descriptors, segments, locators and fences. */
@Verifies("FMT-310")
@Isolated("Checks the process-wide maintenance telemetry")
final class ProjectionOrderLabelPatchTest {
  private static final byte[] KINDS = {ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG};

  private static EncodedRowGroup group(final int first, final SirixDeweyID... labels) {
    final var page = new ProjectionIndexRowGroupPage(KINDS);
    for (int i = 0; i < labels.length; i++) {
      final long key = first + i;
      assertTrue(page.appendExtractedUtf8Row(key, new long[] {key * 3}, new boolean[1], new byte[1][], new int[1],
          new String[1][], new boolean[] {true}, new boolean[1], new boolean[1], new boolean[1], false,
          labels[i].toBytes()));
    }
    return ProjectionIndexColumnSegmentCodec.encode(page, new ProjectionIndexColumnSegmentCodec.EncodeWorkspace());
  }

  private static SirixDeweyID label(final int value) {
    return new SirixDeweyID(new int[] {1, value});
  }

  private static final class Leaves {
    final ProjectionIndexHOTStorage storage;
    final ProjectionStructuralOrderDirectory.Accessor directory = ProjectionStructuralOrderDirectory.inMemory();
    final LongOpenHashSet changed = new LongOpenHashSet();
    final int groups;
    final MethodHandle apply;
    final MethodHandle put;
    final LongFunction<ImmutableNode> nodes =
        key -> new ObjectNode(key, -1, 0, 0, -1, -1, -1, -1, 0L, 0L, 0L, LongHashFunction.xx3(), (byte[]) null);

    Leaves(final ProjectionOrderHistory history, final EncodedRowGroup... leaves) throws ReflectiveOperationException {
      storage = new ProjectionIndexHOTStorage(history.writer().getStorageEngineWriter(), 1);
      groups = leaves.length;
      final long[] first = new long[groups];
      final long[] last = new long[groups];
      for (int i = 0; i < groups; i++) {
        first[i] = RowGroupDescriptor.firstRecordKey(leaves[i].descriptor());
        last[i] = RowGroupDescriptor.lastRecordKey(leaves[i].descriptor());
        storage.putRowGroupAsColumnSegmentSlots(i + 1, leaves[i]);
      }
      ProjectionIndexFences.write(storage, groups, first, last);
      // The fail-before overlay must compile on the previous reader as well.
      final Class<?> type = Class.forName(getClass().getPackageName() + ".ProjectionOrderLabelPatch");
      apply =
          MethodHandles.lookup()
                       .findVirtual(type, "apply", MethodType.methodType(int.class, ProjectionIndexHOTStorage.class,
                           ProjectionIndexFences.Accessor.class, ProjectionPersistedRecordLookup.class, LongSet.class,
                           byte[].class, ProjectionStructuralOrderDirectory.Accessor.class, LongFunction.class))
                       .bindTo(type.getDeclaredConstructor().newInstance());
      put = MethodHandles.privateLookupIn(directory.getClass(), MethodHandles.lookup())
                         .findVirtual(directory.getClass(), "putLocalLabel",
                             MethodType.methodType(void.class, long.class, SirixDeweyID.class))
                         .bindTo(directory);
    }

    void change(final long key, final SirixDeweyID label) throws Throwable {
      put.invokeExact(key, label);
      changed.add(key);
    }

    int patch(final byte... kinds) throws Throwable {
      final var fences = ProjectionIndexFences.open(storage, groups);
      final var lookup = new ProjectionPersistedRecordLookup(storage, fences, ProjectionRecordLocator.open(storage));
      return patch(fences, lookup, kinds);
    }

    int patch(final ProjectionIndexFences.Accessor fences, final ProjectionPersistedRecordLookup lookup,
        final byte[] kinds) throws Throwable {
      return (int) apply.invokeExact(storage, fences, lookup, (LongSet) changed, kinds, directory, nodes);
    }

    void assertLeaf(final int slot, final EncodedRowGroup expected) {
      final byte[] descriptor = storage.getVerifiedRowGroupDescriptor(slot);
      assertArrayEquals(expected.descriptor(), descriptor);
      for (int i = 0; i < expected.segments().length; i++) {
        assertArrayEquals(expected.segments()[i],
            storage.getVerifiedColumnSegment(slot, descriptor, expected.columnSegmentIds()[i],
                ProjectionIndexColumnSegmentCodec.expectedSegmentKind(expected.columnSegmentIds()[i])));
      }
    }
  }

  @Test
  void bothFinalSeamsMustBeStrictBeforeAnyLeafIsPublished(@TempDir final Path path) throws Throwable {
    try (var history = ProjectionOrderHistory.create(path.resolve("db"), Setup.of(Layout.RECORDS, 1))) {
      final var left = group(1, label(3), label(5));
      final var middle = group(3, label(7));
      final var right = group(4, label(9), label(11));
      final var leaves = new Leaves(history, left, middle, right);
      for (final int value : new int[] {3, 5, 9, 11}) {
        leaves.change(3, label(value));
        assertEquals(0, leaves.patch(KINDS));
      }
      leaves.change(2, label(7));
      leaves.change(3, label(7));
      assertEquals(0, leaves.patch(KINDS));
      leaves.change(2, label(3));
      assertEquals(0, leaves.patch(KINDS));
      leaves.assertLeaf(1, left);
      leaves.assertLeaf(2, middle);
      leaves.assertLeaf(3, right);
      // Every new boundary equals or crosses an old one. Only the final neighbours matter.
      leaves.change(2, label(7));
      leaves.change(3, label(9));
      leaves.change(4, label(11));
      leaves.change(5, label(13));
      assertEquals(3, leaves.patch(KINDS));
      leaves.assertLeaf(1, group(1, label(3), label(7)));
      leaves.assertLeaf(2, group(3, label(9)));
      leaves.assertLeaf(3, group(4, label(11), label(13)));
      history.writer().rollback();
    }
  }

  /** Each internal division occupies four bytes. Only the last division varies in width. */
  private static SirixDeweyID wide(final int count, final int end) {
    final int[] divisions = new int[count + 1];
    Arrays.fill(divisions, 3_000_000);
    divisions[0] = 1;
    divisions[count] = end;
    return new SirixDeweyID(divisions);
  }

  @Test
  void capacityIncludesTheLastByteAndRejectsAnExtraByte(@TempDir final Path path) throws Throwable {
    try (var history = ProjectionOrderHistory.create(path.resolve("db"), Setup.of(Layout.RECORDS, 1))) {
      // The original lane has one byte free. Growing the first label forces the last,
      // unchanged label to be copied again after growth.
      final SirixDeweyID[] labels = new SirixDeweyID[64];
      labels[0] = wide(1024, 17_001);
      for (int i = 1; i < labels.length; i++) {
        labels[i] = wide(1024, 3_000_001 + 2 * i);
      }
      final var original = group(1, labels);
      final var leaves = new Leaves(history, original);
      final int[] longer = wide(1025, 3).getDivisionValues();
      longer[1024] = 2_500_000;
      leaves.change(1, new SirixDeweyID(longer));
      assertEquals(0, leaves.patch(KINDS));
      leaves.assertLeaf(1, original);
      labels[0] = wide(1024, 2_500_001);
      leaves.change(1, labels[0]);
      assertEquals(1, leaves.patch(KINDS));
      leaves.assertLeaf(1, group(1, labels));
      history.writer().rollback();
    }
  }

  @Test
  void oneReplacementCanOutgrowTheWholeOldLeaf(@TempDir final Path path) throws Throwable {
    try (var history = ProjectionOrderHistory.create(path.resolve("db"), Setup.of(Layout.RECORDS, 1))) {
      final var leaves = new Leaves(history, group(1, label(3)));
      final var expanded = wide(4096, 3_000_001);
      leaves.change(1, expanded);
      assertEquals(1, leaves.patch(KINDS));
      leaves.assertLeaf(1, group(1, expanded));
      history.writer().rollback();
    }
  }

  @Test
  void cachedStagingReusesScratchAndGrowthCopiesLinearBytes(@TempDir final Path path) throws Throwable {
    final var bean = ProjectionStructuralOrderAllocationTest.allocationBean();
    try (var history = ProjectionOrderHistory.create(path.resolve("db"), Setup.of(Layout.RECORDS, 1))) {
      final int rows = ProjectionIndexRowGroupPage.MAX_ROWS;
      final SirixDeweyID[] labels = new SirixDeweyID[rows];
      for (int i = 0; i < rows; i++) {
        labels[i] = label(4_000_001 + 2 * i);
      }
      final var leaves = new Leaves(history, group(1, labels));
      final var fences = ProjectionIndexFences.open(leaves.storage, 1);
      final var lookup =
          new ProjectionPersistedRecordLookup(leaves.storage, fences, ProjectionRecordLocator.open(leaves.storage));
      // A conflict at the very last row isolates staging from encoding and publication.
      leaves.change(rows, labels[rows - 2]);
      for (int pass = 0; pass < 8; pass++) {
        final long before = bean.getCurrentThreadAllocatedBytes();
        final int written = leaves.patch(fences, lookup, KINDS);
        final long bytes = bean.getCurrentThreadAllocatedBytes() - before;
        assertEquals(0, written);
        if (pass == 7) {
          assertTrue(bytes < 4096, "reallocated a lane for an exact fit: " + bytes);
        }
      }
      // A 4096-byte first label followed by 1023 four-byte rows must not trigger a resize per row.
      leaves.change(1, wide(1024, 3_000_001));
      final long before = bean.getCurrentThreadAllocatedBytes();
      assertEquals(0, leaves.patch(fences, lookup, KINDS));
      final long bytes = bean.getCurrentThreadAllocatedBytes() - before;
      // Includes decoding and canonicalizing the new 1024 divisions.
      assertTrue(bytes < 128 * 1024, "superlinear staging growth: " + bytes);
      history.writer().rollback();
    }
  }

  @Test
  void corruptDescriptorShapeAndBrokenDocumentLinksFailClosed(@TempDir final Path path) throws Throwable {
    try (var history = ProjectionOrderHistory.create(path.resolve("db"), Setup.of(Layout.RECORDS, 1))) {
      final var first = group(1, label(3));
      final var leaves = new Leaves(history, first, group(2, label(7)));
      leaves.change(1, label(5));
      assertThrows(IllegalStateException.class, () -> leaves.patch());
      assertThrows(IllegalStateException.class, () -> leaves.patch(ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN));
      final byte[] corrupt = first.descriptor().clone();
      corrupt[0] ^= 1;
      final var replace = MethodHandles.lookup()
                                       .findStatic(RowGroupDescriptor.class, "withKeysSegment",
                                           MethodType.methodType(byte[].class, byte[].class, byte[].class));
      assertThrows(IllegalStateException.class, () -> replace.invoke(corrupt, first.segments()[0]));
      final byte[] chunk =
          Objects.requireNonNull(leaves.storage.getBlob(ProjectionIndexFences.CHUNK_SLOT_BASE)).clone();
      // The first leaf claims to be the tail despite the document header naming the second.
      ProjectionIndexRowGroupCodec.putIntLEAt(chunk, 16, 0);
      leaves.storage.putBlob(ProjectionIndexFences.CHUNK_SLOT_BASE, chunk);
      assertThrows(IllegalStateException.class, () -> leaves.patch(KINDS));
      leaves.assertLeaf(1, first);
      history.writer().rollback();
    }
  }

  @Test
  void rejectedDescriptorAfterKeysPublicationPoisonsTheWriter(@TempDir final Path path) throws Throwable {
    try (var history = ProjectionOrderHistory.create(path.resolve("db"), Setup.of(Layout.RECORDS, 1))) {
      final var storage = history.firstProjectionStorage();
      final var publish = MethodHandles.lookup()
                                       .findVirtual(ProjectionIndexHOTStorage.class, "putOrderLabels",
                                           MethodType.methodType(void.class, int.class, byte[].class, byte[].class));
      final byte[] keys = group(1, label(3)).segments()[0];
      final var cause = assertThrows(IllegalArgumentException.class, () -> {
        publish.invokeExact(storage, 1, keys, (byte[]) null);
      });
      assertSame(cause, assertThrows(SirixIOException.class, history.writer()::commit).getCause());
      history.writer().rollback();
    }
  }

  private static long prepareSecondPass(final ProjectionOrderHistory history, final boolean foreign) {
    final var storage = history.firstProjectionStorage();
    final var meta = Objects.requireNonNull(ProjectionIndexMetadata.parse(storage.getBlob(0)));
    final String[] fields = foreign
        ? new String[] {"/[]/other"}
        : meta.fieldPaths();
    final String[] names = foreign
        ? new String[] {"other"}
        : meta.fieldNames();
    storage.putBlob(0, new ProjectionIndexMetadata(meta.rootPath(), fields, names, meta.columnKinds(),
        meta.rowGroupCount(), history.writer().getRevisionNumber()).serialize());
    return RowGroupDescriptor.firstRecordKey(storage.getVerifiedRowGroupDescriptor(1));
  }

  /** Inject only the batch at the pass boundary, retaining all real reads and writes. */
  private static void shorten(final ProjectionIndexChangeListener listener, final long key) throws Throwable {
    final var access = MethodHandles.privateLookupIn(ProjectionIndexChangeListener.class, MethodHandles.lookup());
    access.findSetter(ProjectionIndexChangeListener.class, "orderRelabels", LongOpenHashSet.class)
          .invokeExact(listener, new LongOpenHashSet(new long[] {key}));
    access.findVirtual(ProjectionIndexChangeListener.class, "applyPendingChanges",
        MethodType.methodType(void.class, LongArrayList.class)).invokeExact(listener, new LongArrayList());
  }

  @Test
  void shorteningAdvancesOneEpochAndHonoursTelemetry(@TempDir final Path path) throws Throwable {
    try (var history = ProjectionOrderHistory.create(path.resolve("db"), Setup.of(Layout.RECORDS, 2))) {
      final long key = prepareSecondPass(history, false);
      final var listener = history.firstProjectionListener();
      final long epoch = listener.maintenanceEpoch();
      final long commits = ProjectionIndexChangeListener.maintenanceTelemetry().commits();
      shorten(listener, key);
      assertEquals(epoch + 1, listener.maintenanceEpoch());
      assertEquals(commits + (Boolean.getBoolean("sirix.hft.telemetry")
          ? 1
          : 0), ProjectionIndexChangeListener.maintenanceTelemetry().commits());
      history.writer().rollback();
    }
  }

  @Test
  void brokenFenceDuringShorteningRequiresRollback(@TempDir final Path path) throws Throwable {
    try (var history = ProjectionOrderHistory.create(path.resolve("db"), Setup.of(Layout.RECORDS, 2))) {
      final long key = prepareSecondPass(history, false);
      final var listener = history.firstProjectionListener();
      final var storage = history.firstProjectionStorage();
      final byte[] chunk = Objects.requireNonNull(storage.getBlob(ProjectionIndexFences.CHUNK_SLOT_BASE)).clone();
      ProjectionIndexRowGroupCodec.putIntLEAt(chunk, 16, 2);
      storage.putBlob(ProjectionIndexFences.CHUNK_SLOT_BASE, chunk);
      assertThrows(IllegalStateException.class, () -> shorten(listener, key));
      final var retry = assertThrows(IllegalStateException.class, listener::beforeCommit);
      assertTrue(retry.getMessage().contains("maintenance previously failed"), retry.getMessage());
      history.writer().rollback();
    }
  }

  @Test
  void absentRowAndForeignDefinitionRequireGeneralMaintenance(@TempDir final Path path) throws Throwable {
    try (var history = ProjectionOrderHistory.create(path.resolve("db"), Setup.of(Layout.RECORDS, 2))) {
      final var listener = history.firstProjectionListener();
      final var patch = MethodHandles.privateLookupIn(listener.getClass(), MethodHandles.lookup())
                                     .findVirtual(listener.getClass(), "patchOrderLabels",
                                         MethodType.methodType(boolean.class, LongOpenHashSet.class));
      final long key = prepareSecondPass(history, false);
      assertFalse((boolean) patch.invokeExact(listener, new LongOpenHashSet(new long[] {1000L})));
      prepareSecondPass(history, true);
      assertFalse((boolean) patch.invokeExact(listener, new LongOpenHashSet(new long[] {key})));
      history.writer().rollback();
    }
  }
}
