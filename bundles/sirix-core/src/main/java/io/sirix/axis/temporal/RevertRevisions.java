package io.sirix.axis.temporal;

import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.StorageEngineReader;
import io.sirix.page.StoreFeatures;

/**
 * What a temporal axis needs to know about reverts (VER-208). Within one resource incarnation a
 * node key is allocated once (VER-104), so a node that is absent in one revision can be present in
 * a later one only if a revert brought it back: the revisions that published a revert are the only
 * places where a gap in a node's presence can open or close.
 */
final class RevertRevisions {

  /** The answer of {@link #nextAfter} when no revert follows. */
  static final int NONE = -1;

  private RevertRevisions() {}

  /**
   * Whether the revision {@code rtx} reads published a revert. Reads one field of the revision root
   * the transaction already holds.
   */
  static boolean publishedBy(final NodeReadOnlyTrx rtx) {
    final int lastRevert = rtx.getStorageEngineReader().getActualRevisionRootPage().getLastRevertRevision();
    return lastRevert != 0 && lastRevert == rtx.getRevisionNumber();
  }

  /**
   * The first revision after {@code after} and at most {@code maxRevision} that published a revert,
   * or {@link #NONE} when there is none.
   *
   * <p>
   * A resource that never published a revert answers from the store features in memory, without
   * reading a page. Otherwise this loads one revision root for each revert between {@code after} and
   * {@code maxRevision}: every root names the last revert at or before its revision.
   *
   * @param rtx a transaction opened after the caller fixed {@code maxRevision}; its store features
   *        are then at least as new as that revision
   */
  static int nextAfter(final NodeReadOnlyTrx rtx, final int after, final int maxRevision) {
    final StorageEngineReader reader = rtx.getStorageEngineReader();
    if ((reader.getUberPage().getFeatures().readOnlyCompat() & StoreFeatures.CONDITIONAL_WRITE_METADATA) == 0) {
      return NONE;
    }
    int next = NONE;
    int revert = reader.loadRevRoot(maxRevision).getLastRevertRevision();
    while (revert > after) {
      next = revert;
      revert = reader.loadRevRoot(revert - 1).getLastRevertRevision();
    }
    return next;
  }
}
