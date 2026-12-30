package io.sirix.axis.temporal;

import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.StorageEngineReader;
import io.sirix.index.IndexType;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import org.jspecify.annotations.Nullable;

/**
 * Reads the {@link IndexType#RECORD_TO_REVISIONS} index to discover the set of revisions in which a
 * record was created or modified.
 *
 * <p>
 * Used by {@link AllTimeAxis} (and similar temporal axes) to skip past the prefix of revisions that
 * pre-date the node's creation. Returns {@code null} when the resource keeps no stored node history
 * (the index is absent), so callers can fall back to the linear scan that pre-dates this
 * optimization.
 *
 * <h2>Why this matters</h2>
 *
 * The naive {@code AllTimeAxis} opens a fresh {@link NodeReadOnlyTrx} for every revision in
 * {@code [1, mostRecentRevision]} and tries {@code moveTo(nodeKey)}. For a node created late in a
 * long-lived resource (say revision 990 of 1000), 989 of those transactions yield no useful work —
 * every one pays full {@code beginNodeReadOnlyTrx} startup cost (UberPage navigation,
 * RevisionRootPage load, indirect-page traversal) only to have {@code moveTo} return false. Reading
 * the {@code RECORD_TO_REVISIONS} index once tells us the create revision so we can jump directly
 * to it.
 */
public final class RecordRevisionsLookup {

  private RecordRevisionsLookup() {}

  /**
   * The history of {@code nodeKey} at the revision the cursor reads (VER-207): the ascending list,
   * without repeats, of the revisions up to that one in which the node was created, written, removed,
   * or brought back or taken away by a revert. Returns {@code null} when the resource stores no node
   * history or the node changed in no revision.
   *
   * <p>
   * When no revert was published at or before that revision, this is one lookup and the returned
   * array is the live array stored on the {@link RevisionReferencesNode}: callers must treat it as
   * read-only, mutating it would corrupt the index. After a revert the stored entry is completed
   * through a {@link RevertLineage} and the array is a new one.
   */
  public static int @Nullable [] revisionsFor(final NodeReadOnlyTrx rtx, final long nodeKey) {
    return revisionsFor(rtx.getStorageEngineReader(), nodeKey);
  }

  /**
   * The first revision that holds {@code nodeKey}, for a node the cursor's revision holds; it is
   * {@code unknown} when the resource stores no history of the node. A node is created once (VER-104)
   * and a revert republishes the entry of its target, so the first revision stands first in the
   * stored entry of every revision that holds the node: this is one lookup, also after a revert
   * (VER-207).
   */
  public static int firstRevisionOf(final NodeReadOnlyTrx rtx, final long nodeKey, final int unknown) {
    final StorageEngineReader reader = rtx.getStorageEngineReader();
    if (!storesNodeHistory(reader)) {
      return unknown;
    }
    final int[] stored = storedRevisions(reader, nodeKey);
    return stored == null
        ? unknown
        : stored[0];
  }

  /** As {@link #revisionsFor(NodeReadOnlyTrx, long)}, for the revision {@code reader} reads. */
  public static int @Nullable [] revisionsFor(final StorageEngineReader reader, final long nodeKey) {
    // A resource that keeps no node history has no RECORD_TO_REVISIONS index. The
    // underlying trie infrastructure is shared across index types, so a lookup
    // there can still return a stale / unrelated record — guard up-front.
    if (!storesNodeHistory(reader)) {
      return null;
    }
    return complete(reader, nodeKey);
  }

  /** Whether the resource {@code reader} reads keeps a stored node history (VER-207). */
  private static boolean storesNodeHistory(final StorageEngineReader reader) {
    return ((InternalResourceSession<?, ?>) reader.getResourceSession()).storesNodeHistory();
  }

  /**
   * As {@link #revisionsFor(StorageEngineReader, long)}, for a caller that reads many keys of one
   * reader and shares one lineage among them.
   *
   * @param lineage {@link RevertLineage#of} of {@code reader}; {@code null} when it has none
   */
  public static int @Nullable [] revisionsFor(final StorageEngineReader reader, final @Nullable RevertLineage lineage,
      final long nodeKey) {
    if (!storesNodeHistory(reader)) {
      return null;
    }
    final int[] stored = storedRevisions(reader, nodeKey);
    return lineage == null
        ? stored
        : lineage.complete(nodeKey, stored);
  }

  private static int @Nullable [] complete(final StorageEngineReader reader, final long nodeKey) {
    final int[] stored = storedRevisions(reader, nodeKey);
    // Without a revert this is a field read of the root the reader holds: no page, no allocation.
    final RevertLineage lineage = RevertLineage.forOneKey(reader);
    if (lineage == null) {
      return stored;
    }
    try {
      return lineage.complete(nodeKey, stored);
    } finally {
      lineage.close();
    }
  }

  /**
   * The record-to-revisions entry stored for {@code nodeKey} in the reader's revision: the writes on
   * the line of commits that revision descends from. It is the history only when no revert was
   * published at or before that revision.
   */
  static int @Nullable [] storedRevisions(final StorageEngineReader reader, final long nodeKey) {
    final DataRecord record = reader.getRecord(nodeKey, IndexType.RECORD_TO_REVISIONS, 0);
    if (!(record instanceof RevisionReferencesNode rrn)) {
      // Defensive — RECORD_TO_REVISIONS may return a placeholder of a different
      // kind on an empty slot. Treat as "no entry" rather than misinterpreting
      // unrelated bytes as a revisions array.
      return null;
    }
    final int[] revs = rrn.getRevisions();
    return (revs == null || revs.length == 0)
        ? null
        : revs;
  }
}
