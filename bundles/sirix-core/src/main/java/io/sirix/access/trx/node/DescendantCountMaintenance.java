/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.sirix.api.NodeTrx;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.settings.Fixed;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.StructNode;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.jspecify.annotations.Nullable;

/**
 * Per-operation descendant-count maintenance of a write transaction (TXN-901, TXN-902): one
 * instance for the document records of a resource that stores counts without node hashes, one for
 * its path-summary nodes.
 *
 * <p>
 * A mutation reports what it changed as a delta at the lowest container whose count changes (the
 * parent of an inserted or removed subtree root). The delta is then applied to that container and
 * to each of its ancestors, with one modification per container and none where the net delta is
 * zero. No sibling or descendant is read: the delta comes from the stored count of the subtree root
 * concerned and from the record additions and removals the mutation already knows.
 *
 * <p>
 * A simple operation applies its delta at once, in one pass up the parent chain. A compound
 * operation (a move, a replacement, a copy, or a removal that merges text) brackets its steps with
 * {@link #begin()} and {@link #end(StorageEngineWriter)}; its deltas are collected and applied
 * together when the outermost bracket closes, so a container on several chains is modified once
 * with the net delta, or not at all when the deltas cancel.
 *
 * <p>
 * With node hashing on, the hash maintenance carries the document counts on its own walk and the
 * document instance does nothing. Without counts neither instance does anything. Scratch storage is
 * reused between operations; a warmed transaction allocates nothing here (TXN-907).
 */
public final class DescendantCountMaintenance {

  /** Told about every record whose count was just stored, so a record cache can follow. */
  @FunctionalInterface
  public interface Listener {
    /**
     * @param container the modified record, as prepared for modification
     */
    void countStored(StructNode container);
  }

  /**
   * Hands out the object the owner of the maintained tree already holds for a record, so the chain
   * modifies that object instead of having a second one decoded.
   */
  @FunctionalInterface
  public interface KnownRecords {
    /**
     * @param key a record key on a chain
     * @return an object equal to the stored record that only the owning transaction modifies, or
     *         {@code null} if none is held (the record is then decoded)
     */
    @Nullable
    StructNode known(long key);
  }

  private static final int NO_ENTRY = -1;

  /** {@code true} if counts are stored and no hash walk maintains them. */
  private final boolean enabled;

  /** The maintained tree: document records, or path-summary nodes. */
  private final IndexType indexType;

  /** The index number of the maintained tree. */
  private final int index;

  /**
   * The key of the topmost record that stores a count: the document root, or a top-level path node.
   */
  private final long topKey;

  private @Nullable Listener listener;

  private @Nullable KnownRecords knownRecords;

  /** The transaction to mark rollback-only when a count would become negative. */
  private final NodeTrx trx;

  /** Open {@link #begin()} brackets. */
  private int depth;

  /** Collected deltas of the open bracket: start container key, delta, alternating. */
  private final LongArrayList pending = new LongArrayList(8);

  // Scratch of the general (several chains) application: one entry per distinct chain record.
  private final Long2IntOpenHashMap entryOf = new Long2IntOpenHashMap(16);
  private final LongArrayList entryKeys = new LongArrayList(16);
  private final LongArrayList entryDeltas = new LongArrayList(16);
  private final IntArrayList entryParents = new IntArrayList(16);
  private final IntArrayList entryChildren = new IntArrayList(16);
  private final IntArrayList ready = new IntArrayList(16);

  private DescendantCountMaintenance(final NodeTrx trx, final boolean enabled, final IndexType indexType,
      final int index, final long topKey) {
    this.trx = trx;
    this.enabled = enabled;
    this.indexType = indexType;
    this.index = index;
    this.topKey = topKey;
    entryOf.defaultReturnValue(NO_ENTRY);
  }

  /**
   * Maintenance of document records; works only where no hash walk carries the counts.
   *
   * @param trx the write transaction that owns the maintained records
   * @param storesCounts {@code true} if the resource stores descendant counts
   * @param hashType the resource's hash kind
   * @return the document instance
   */
  public static DescendantCountMaintenance forDocument(final NodeTrx trx, final boolean storesCounts,
      final HashType hashType) {
    return new DescendantCountMaintenance(trx, storesCounts && hashType == HashType.NONE, IndexType.DOCUMENT, -1,
        Fixed.DOCUMENT_NODE_KEY.getStandardProperty());
  }

  /**
   * Maintenance of path-summary nodes. The path summary's root is not a path node and stores none.
   *
   * @param trx the write transaction that owns the maintained records
   * @param storesCounts {@code true} if the resource stores descendant counts
   * @return the path-summary instance
   */
  public static DescendantCountMaintenance forPathSummary(final NodeTrx trx, final boolean storesCounts) {
    return new DescendantCountMaintenance(trx, storesCounts, IndexType.PATH_SUMMARY, 0,
        Fixed.DOCUMENT_NODE_KEY.getStandardProperty() + 1);
  }

  /**
   * @param listener told about every stored count, or {@code null}
   */
  public void setListener(final @Nullable Listener listener) {
    this.listener = listener;
  }

  /**
   * @param knownRecords the source of record objects already in memory, or {@code null}
   */
  public void setKnownRecords(final @Nullable KnownRecords knownRecords) {
    this.knownRecords = knownRecords;
  }

  /** The record at {@code key}, prepared for modification; the owner's object where it holds one. */
  private DataRecord prepare(final StorageEngineWriter writer, final long key) {
    final KnownRecords source = knownRecords;
    if (source != null) {
      final StructNode known = source.known(key);
      if (known != null) {
        return writer.prepareKnownRecordForModification(key, indexType, index, known);
      }
    }
    return writer.prepareRecordForModification(key, indexType, index);
  }

  /** The record at {@code key} for reading its parent; the owner's object where it holds one. */
  private @Nullable DataRecord read(final StorageEngineWriter writer, final long key) {
    final KnownRecords source = knownRecords;
    if (source != null) {
      final StructNode known = source.known(key);
      if (known != null) {
        return known;
      }
    }
    return writer.getRecord(key, indexType, index);
  }

  /** @return {@code true} if this transaction maintains counts here, without a hash walk */
  public boolean isEnabled() {
    return enabled;
  }

  /** Opens a bracket: deltas reported until the matching {@link #end} are applied together. */
  public void begin() {
    if (enabled) {
      depth++;
    }
  }

  /**
   * Closes a bracket and, if it is the outermost one, applies the collected deltas.
   *
   * @param writer the transaction's current storage engine writer
   */
  public void end(final StorageEngineWriter writer) {
    if (enabled && depth > 0 && --depth == 0) {
      flush(writer);
    }
  }

  /**
   * Applies what an open bracket collected so far and keeps the bracket open: a commit inside it
   * publishes exact counts (TXN-901).
   *
   * @param writer the transaction's current storage engine writer
   */
  public void applyCollected(final StorageEngineWriter writer) {
    if (enabled) {
      flush(writer);
    }
  }

  /** Forgets everything collected; the transaction's records were discarded (TXN-906). */
  public void discard() {
    depth = 0;
    pending.clear();
  }

  /**
   * Reports that the counted records below {@code containerKey} changed by {@code delta}.
   *
   * @param writer the transaction's current storage engine writer
   * @param containerKey the lowest container whose count changes
   * @param delta counted records added below it minus counted records removed
   */
  public void add(final StorageEngineWriter writer, final long containerKey, final long delta) {
    if (!enabled || delta == 0 || containerKey < topKey) {
      return;
    }
    if (depth == 0) {
      applyChain(writer, containerKey, delta);
      return;
    }
    final int size = pending.size();
    if (size != 0 && pending.getLong(size - 2) == containerKey) {
      // Consecutive reports at one container (children of one parent) need one entry.
      pending.set(size - 1, pending.getLong(size - 1) + delta);
    } else {
      pending.add(containerKey);
      pending.add(delta);
    }
  }

  /**
   * The refusal of a count below zero (TXN-902). The stored counts are inconsistent, so the
   * transaction is marked rollback-only: nothing it changed may be committed. The hash maintenance
   * uses this too, where it carries the counts.
   *
   * @param key the container whose count would become negative
   * @param count its stored count
   * @param delta the change asked for
   * @return the failure to throw; the negative value is not stored
   */
  public IllegalStateException refuseNegative(final long key, final long count, final long delta) {
    final IllegalStateException failure = new IllegalStateException(
        "Descendant count of node " + key + " would become negative: " + count + " changed by " + delta);
    trx.markRollbackOnly(failure);
    return failure;
  }

  private void flush(final StorageEngineWriter writer) {
    final int size = pending.size();
    if (size == 0) {
      return;
    }
    try {
      final long first = pending.getLong(0);
      long sum = 0;
      boolean oneChain = true;
      for (int i = 0; i < size; i += 2) {
        if (pending.getLong(i) != first) {
          oneChain = false;
          break;
        }
        sum += pending.getLong(i + 1);
      }
      if (oneChain) {
        if (sum != 0) {
          applyChain(writer, first, sum);
        }
      } else {
        applyChains(writer);
      }
    } finally {
      pending.clear();
    }
  }

  /** One pass from {@code start} to the document root: one preparation per container. */
  private void applyChain(final StorageEngineWriter writer, final long start, final long delta) {
    long key = start;
    while (key >= topKey) {
      final DataRecord record = prepare(writer, key);
      if (!(record instanceof StructNode container)) {
        // Only the start can be gone: the operation removed it after reporting, and the removal
        // already subtracted its subtree as stored. Nothing flows to its former ancestors.
        return;
      }
      final long parent = container.getParentKey();
      store(container, key, delta);
      key = parent;
    }
  }

  /**
   * Several chains: read each chain record once, sum the deltas bottom-up along the parent links and
   * modify exactly the records whose net delta is not zero.
   */
  private void applyChains(final StorageEngineWriter writer) {
    try {
      for (int i = 0, size = pending.size(); i < size; i += 2) {
        final int entry = discover(writer, pending.getLong(i));
        entryDeltas.set(entry, entryDeltas.getLong(entry) + pending.getLong(i + 1));
      }
      final int entries = entryKeys.size();
      for (int entry = 0; entry < entries; entry++) {
        if (entryChildren.getInt(entry) == 0) {
          ready.add(entry);
        }
      }
      while (!ready.isEmpty()) {
        final int entry = ready.removeInt(ready.size() - 1);
        final long delta = entryDeltas.getLong(entry);
        final int parent = entryParents.getInt(entry);
        if (parent != NO_ENTRY) {
          entryDeltas.set(parent, entryDeltas.getLong(parent) + delta);
          final int waiting = entryChildren.getInt(parent) - 1;
          entryChildren.set(parent, waiting);
          if (waiting == 0) {
            ready.add(parent);
          }
        }
        if (delta != 0) {
          final long key = entryKeys.getLong(entry);
          final StructNode container = (StructNode) prepare(writer, key);
          store(container, key, delta);
        }
      }
    } finally {
      // Remove key by key: clearing would walk a table an earlier large operation may have grown.
      for (int entry = 0, entries = entryKeys.size(); entry < entries; entry++) {
        entryOf.remove(entryKeys.getLong(entry));
      }
      entryKeys.clear();
      entryDeltas.clear();
      entryParents.clear();
      entryChildren.clear();
      ready.clear();
    }
  }

  /**
   * Registers the chain from {@code start} up to the first record already registered.
   *
   * @return the entry of {@code start}, or of a detached stand-in when the operation removed it
   */
  private int discover(final StorageEngineWriter writer, final long start) {
    int first = NO_ENTRY;
    int child = NO_ENTRY;
    long key = start;
    while (key >= topKey) {
      int entry = entryOf.get(key);
      final boolean known = entry != NO_ENTRY;
      long parent = -1;
      if (!known) {
        final DataRecord record = read(writer, key);
        entry = entryKeys.size();
        entryOf.put(key, entry);
        entryKeys.add(key);
        entryDeltas.add(0L);
        entryParents.add(NO_ENTRY);
        // A record the operation removed afterwards takes its delta with it: the removal already
        // subtracted the subtree as it was stored, so nothing flows to its former ancestors.
        entryChildren.add(record instanceof StructNode
            ? 0
            : NO_ENTRY);
        if (record instanceof StructNode container) {
          parent = container.getParentKey();
        }
      }
      if (child != NO_ENTRY && entryChildren.getInt(entry) != NO_ENTRY) {
        entryParents.set(child, entry);
        entryChildren.set(entry, entryChildren.getInt(entry) + 1);
      }
      if (first == NO_ENTRY) {
        first = entry;
      }
      if (known || entryChildren.getInt(entry) == NO_ENTRY) {
        break;
      }
      child = entry;
      key = parent;
    }
    return first;
  }

  /**
   * Stores the changed count in {@code container}, a record prepared for modification: such a record
   * is changed in place and serialized with its page at commit, so nothing is written back here.
   */
  private void store(final StructNode container, final long key, final long delta) {
    final long count = container.getDescendantCount();
    final long updated = count + delta;
    if (updated < 0) {
      throw refuseNegative(key, count, delta);
    }
    container.setDescendantCount(updated);
    if (indexType == IndexType.DOCUMENT) {
      DescendantCountDiagnostics.containerCountModified(key);
    } else {
      DescendantCountDiagnostics.pathCountModified(key);
    }
    if (listener != null) {
      listener.countStored(container);
    }
  }
}
