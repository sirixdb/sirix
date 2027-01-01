package io.sirix.service.json.replay;

import io.sirix.access.trx.node.ImportedCommit;
import io.sirix.index.IndexDef;
import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * One revision of a history that comes from outside the store, read once from front to back
 * (FMT-703).
 *
 * <p>
 * The importer reads all path changes, then all node changes, then all history changes, then the
 * changes of the kept names. Each {@code next} method moves to the next change of its kind by
 * ascending key and returns {@code false} after the last one; the accessors describe the change it
 * moved to.
 */
public interface JsonRevisionStream {

  /** The number of the revision, which is the one the importing transaction is about to commit. */
  int revision();

  /** How the source committed the revision. */
  ImportedCommit commit();

  /** The highest node key allocated up to this revision. */
  long maxNodeKey();

  /** The highest key allocated for a class of the path summary, or -1 without a path summary. */
  long maxPathKey();

  /** Every index definition of the revision, or {@code null} when none changed. */
  @Nullable
  List<IndexDef> definitions();

  boolean nextPath();

  /** The key of the current change. */
  long key();

  /** The current class, or {@code null} when it was removed. */
  @Nullable
  JsonReplayPathRecord path();

  boolean nextNode();

  /** The current node, or {@code null} when it was removed. */
  @Nullable
  JsonReplayRecord node();

  boolean nextHistory();

  /** How many of the revisions stored for the node before stay, or -1 when its entry was removed. */
  int keptRevisions();

  /** The revisions that follow the kept ones. */
  int[] addedRevisions();

  /** The next name key whose entry stays without a node that carries the name (FMT-503), or did. */
  boolean nextKeptName();

  /** The name whose entry stays, or {@code null} when it stays no longer. */
  @Nullable
  String keptName();
}
