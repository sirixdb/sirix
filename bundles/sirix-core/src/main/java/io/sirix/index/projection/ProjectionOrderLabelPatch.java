/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec.KeysView;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongIterator;
import it.unimi.dsi.fastutil.longs.LongSet;
import org.jspecify.annotations.Nullable;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.function.LongFunction;

/**
 * FMT-310 shortening after membership was installed. The skip links name slots, not label bytes. If
 * the replacement preserves every seam, those links, all routing keys, columns, summaries and
 * aggregates are still current. Stage the complete set before the first write so a split or a
 * conflict can restart on the general path with the original leaves intact.
 */
final class ProjectionOrderLabelPatch {
  private static final class Replacement {
    final byte[] keys;
    final byte[] descriptor;
    final byte[] first;
    final byte[] last;

    Replacement(final byte[] keys, final byte[] descriptor, final byte[] first, final byte[] last) {
      this.keys = keys;
      this.descriptor = descriptor;
      this.first = first;
      this.last = last;
    }
  }

  // Writer-confined scratch, bounded by one leaf. Only encoded segments and edges outlive stage().
  private final int[] offsets = new int[ProjectionIndexRowGroupPage.MAX_ROWS + 1];
  private byte[] labels = new byte[4096];
  private final ByteArrayOutputStream segment = new ByteArrayOutputStream(4096);

  /** Returns the number of rewritten groups, or zero to fall back before publication. */
  int apply(final ProjectionIndexHOTStorage storage, final ProjectionIndexFences.Accessor fences,
      final ProjectionPersistedRecordLookup lookup, final LongSet relabels, final byte[] kinds,
      final ProjectionStructuralOrderDirectory.Accessor directory, final LongFunction<ImmutableNode> nodes) {
    final Int2ObjectOpenHashMap<long[]> masks = new Int2ObjectOpenHashMap<>(2);
    for (final LongIterator it = relabels.iterator(); it.hasNext();) {
      // Exact lookup checks uniqueness, locator and exception bit, and the fence's key mirrors.
      final long location = lookup.find(it.nextLong());
      if (location == ProjectionPersistedRecordLookup.ABSENT) {
        return 0;
      }
      final int slot = ProjectionPersistedRecordLookup.slot(location);
      final int row = ProjectionPersistedRecordLookup.row(location);
      long[] mask = masks.get(slot);
      if (mask == null) {
        final byte[] descriptor = lookup.keys(slot).descriptor();
        if (RowGroupDescriptor.isTailed(descriptor)) {
          return 0;
        }
        checkShape(descriptor, lookup.keys(slot).view(), kinds);
        mask = new long[(RowGroupDescriptor.rowCount(descriptor) + 63) >>> 6];
        masks.put(slot, mask);
      }
      mask[row >>> 6] |= 1L << (row & 63);
    }

    final Int2ObjectOpenHashMap<Replacement> staged = new Int2ObjectOpenHashMap<>(masks.size());
    for (final var entry : masks.int2ObjectEntrySet()) {
      final int slot = entry.getIntKey();
      final Replacement replacement = stage(lookup.keys(slot), entry.getValue(), directory, nodes);
      if (replacement == null) {
        return 0;
      }
      staged.put(slot, replacement);
    }
    for (final var entry : staged.int2ObjectEntrySet()) {
      if (!orderedEdges(entry.getIntKey(), entry.getValue(), staged, fences, lookup)) {
        return 0;
      }
    }
    for (final var entry : staged.int2ObjectEntrySet()) {
      final Replacement replacement = entry.getValue();
      storage.putOrderLabels(entry.getIntKey(), replacement.keys, replacement.descriptor);
    }
    return staged.size();
  }

  private static void checkShape(final byte[] descriptor, final KeysView view, final byte[] kinds) {
    if (RowGroupDescriptor.firstRecordKey(descriptor) != view.firstRecordKey()
        || RowGroupDescriptor.lastRecordKey(descriptor) != view.lastRecordKey()
        || RowGroupDescriptor.columnCount(descriptor) != kinds.length) {
      throw new IllegalStateException("projection label patch descriptor mismatch");
    }
    for (int column = 0; column < kinds.length; column++) {
      if (RowGroupDescriptor.kind(descriptor, column) != kinds[column]) {
        throw new IllegalStateException("projection label patch column mismatch at " + column);
      }
    }
  }

  private @Nullable Replacement stage(final ProjectionPersistedRecordLookup.Keys prior, final long[] mask,
      final ProjectionStructuralOrderDirectory.Accessor directory, final LongFunction<ImmutableNode> nodes) {
    final KeysView view = prior.view();
    final int rows = view.recordKeys().length;
    if (labels.length < view.orderLabels().totalBytes()) {
      labels = new byte[view.orderLabels().totalBytes()];
    }
    for (int row = 0; row < rows; row++) {
      final int start = offsets[row];
      final boolean changed = (mask[row >>> 6] & (1L << (row & 63))) != 0;
      int length = changed
          ? directory.writeFullLabel(view.recordKeys()[row], nodes, labels, start)
          : view.orderLabels().copyInto(row, labels, start);
      if (length < 0) {
        final int required = start - length;
        if (required > ProjectionIndexRowGroupPage.MAX_ORDER_LABEL_BYTES) {
          return null;
        }
        labels = Arrays.copyOf(labels,
            Math.min(ProjectionIndexRowGroupPage.MAX_ORDER_LABEL_BYTES, Math.max(required, labels.length * 2)));
        length = changed
            ? directory.writeFullLabel(view.recordKeys()[row], nodes, labels, start)
            : view.orderLabels().copyInto(row, labels, start);
      }
      final int end = start + length;
      // Stored and installed local labels are nonempty. The retry has room for the entire label.
      if (row > 0
          && ProjectionIndexRowGroupPage.compareOrderLabels(labels, offsets[row - 1], start, labels, start, end) >= 0) {
        return null;
      }
      offsets[row + 1] = end;
    }
    // Preserve the verified header, record-key encoding and exception bits byte for byte.
    final int labelStart = view.orderBitsOffset() + (view.dense()
        ? ((rows + 63) >>> 6) * Long.BYTES
        : 0);
    segment.reset();
    segment.write(view.segment(), 0, labelStart);
    ProjectionIndexRowGroupCodec.encodeOrderLabels(segment, rows, labels, offsets, offsets[rows]);
    // Even the legacy lane (256 KiB plus 1025 offsets) and unpacked keys fit under the
    // segment limit. withKeysSegment validates the complete descriptor before publication.
    final byte[] keys = segment.toByteArray();
    return new Replacement(keys, RowGroupDescriptor.withKeysSegment(prior.descriptor(), keys),
        Arrays.copyOf(labels, offsets[1]), Arrays.copyOfRange(labels, offsets[rows - 1], offsets[rows]));
  }

  private static boolean orderedEdges(final int slot, final Replacement replacement,
      final Int2ObjectOpenHashMap<Replacement> staged, final ProjectionIndexFences.Accessor fences,
      final ProjectionPersistedRecordLookup lookup) {
    fences.validateTouchedNormalBounds(slot);
    final int left = fences.previous(slot);
    final int right = fences.next(slot);
    // Check an internal seam once, at its left end, using BOTH final labels.
    if (left != 0 && !staged.containsKey(left)) {
      final KeysView prior = lookup.keys(left).view();
      if (prior.compareOrderLabelAt(prior.recordKeys().length - 1, replacement.first) >= 0) {
        return false;
      }
    }
    if (right == 0) {
      return true;
    }
    final Replacement next = staged.get(right);
    return next == null
        ? lookup.keys(right).view().compareOrderLabelAt(0, replacement.last) > 0
        : Arrays.compareUnsigned(replacement.last, next.first) < 0;
  }
}
