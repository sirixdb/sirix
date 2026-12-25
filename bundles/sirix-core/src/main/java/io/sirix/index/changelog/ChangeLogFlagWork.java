package io.sirix.index.changelog;

import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;

import java.util.concurrent.atomic.AtomicReference;

/**
 * What a maintenance needs to look up and change flags. One of these is kept between maintenances,
 * so that a commit which changes the flags of one record does not allocate the arrays of a whole
 * block. Maintenances that run at the same time allocate their own.
 */
final class ChangeLogFlagWork {
  /** A map that grew beyond this many changes is not kept: clearing it costs its capacity. */
  private static final int KEPT_CHANGES = 256;
  private static final AtomicReference<ChangeLogFlagWork> SPARE = new AtomicReference<>();

  final ChangeLogFlagBlock.Index index = new ChangeLogFlagBlock.Index();
  final ChangeLogFlagBlock block = new ChangeLogFlagBlock(1);
  /** The changed records in key order. */
  long[] records = {};
  /** One packed flag row. */
  byte[] row = {};
  final long[] lane = new long[ChangeLogFlagBlock.LANE];
  /** The key of a part of a flag block. */
  final byte[] key = new byte[ChangeLogStorage.FLAG_KEY_BYTES];
  /** One slot. */
  final byte[] slot = new byte[ChangeLogStorage.CHUNK_BYTES];
  /** The part outside part 0 that was read last. */
  final byte[] part = new byte[ChangeLogStorage.CHUNK_BYTES];
  /** The packed flags of a changed record, or an empty array if it is no longer exceptional. */
  Long2ObjectOpenHashMap<byte[]> changes = new Long2ObjectOpenHashMap<>();
  private int largest;

  private ChangeLogFlagWork() {}

  /** An empty work area for a log with {@code columns} columns, which the caller owns. */
  static ChangeLogFlagWork take(final int columns) {
    final ChangeLogFlagWork spare = SPARE.getAndSet(null);
    final ChangeLogFlagWork work = spare == null
        ? new ChangeLogFlagWork()
        : spare;
    work.index.reset(columns);
    work.block.reset(columns);
    final int rowBytes = ChangeLogFlagBlock.rowBytes(columns);
    if (work.row.length != rowBytes) {
      work.row = new byte[rowBytes];
    }
    return work;
  }

  /** Note how many changes the map holds before it is cleared. */
  void clearChanges() {
    largest = Math.max(largest, changes.size());
    changes.clear();
  }

  /** Hand the area on. The caller must not use it afterwards. */
  void release() {
    block.clear();
    clearChanges();
    if (largest > KEPT_CHANGES) {
      changes = new Long2ObjectOpenHashMap<>();
      records = new long[0];
    }
    largest = 0;
    SPARE.set(this);
  }
}
