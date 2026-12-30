package io.sirix.index.path.summary;

import io.brackit.query.atomic.Str;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeCursor;
import io.sirix.index.ChangeListener;
import io.sirix.index.XmlPathDependentIndexListener;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import org.jspecify.annotations.Nullable;

/** Moves XML PATH and CAS postings as their path classes are reassigned. */
final class XmlPathIndexRemap {
  private final long rootKey;
  private final ChangeListener[] listeners;
  private final @Nullable Long2LongOpenHashMap oldElementPaths;

  XmlPathIndexRemap(final long rootKey, final IndexController<?, ?> controller) {
    this.rootKey = rootKey;
    listeners = controller.getChangeListenerSnapshot();
    // A value inherits its parent's path. The mapping is per distinct class, not per record.
    oldElementPaths = controller.hasCASIndex()
        ? new Long2LongOpenHashMap()
        : null;
    if (oldElementPaths != null) {
      oldElementPaths.defaultReturnValue(-1);
    }
  }

  void remapNamedNode(final NodeReadOnlyTrx trx, final long nodeKey, final NodeKind kind, final long oldPath,
      final long newPath) {
    if (oldElementPaths != null && kind == NodeKind.ELEMENT) {
      oldElementPaths.put(newPath, oldPath);
    }
    // The transaction's original rename notification already maintains the root's postings.
    if (nodeKey != rootKey && oldPath != newPath) {
      final Str value =
          oldElementPaths != null && (kind == NodeKind.ATTRIBUTE || kind == NodeKind.PROCESSING_INSTRUCTION)
              ? new Str(trx.getValue())
              : null;
      remap(nodeKey, kind, oldPath, newPath, value);
    }
  }

  <R extends NodeReadOnlyTrx & NodeCursor> void remapInheritedValue(final R trx, final long nodeKey,
      final NodeKind kind) {
    if (oldElementPaths == null || (kind != NodeKind.TEXT && kind != NodeKind.COMMENT)) {
      return;
    }
    trx.moveToParent();
    final long newPath = trx.getPathNodeKey();
    trx.moveTo(nodeKey);
    final long oldPath = oldElementPaths.get(newPath);
    if (oldPath >= 0 && oldPath != newPath) {
      remap(nodeKey, kind, oldPath, newPath, new Str(trx.getValue()));
    }
  }

  private void remap(final long nodeKey, final NodeKind kind, final long oldPath, final long newPath,
      final @Nullable Str value) {
    for (final ChangeListener listener : listeners) {
      if (listener instanceof XmlPathDependentIndexListener pathListener) {
        pathListener.listen(IndexController.ChangeType.DELETE, nodeKey, kind, oldPath, null, value);
        pathListener.listen(IndexController.ChangeType.INSERT, nodeKey, kind, newPath, null, value);
      }
    }
  }
}
