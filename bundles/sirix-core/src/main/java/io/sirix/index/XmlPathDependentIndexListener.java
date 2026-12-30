package io.sirix.index;

import io.brackit.query.atomic.Str;
import io.sirix.access.trx.node.IndexController;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.LongSet;
import org.jspecify.annotations.Nullable;

/** XML primitive index whose postings depend on a record's path class. */
public interface XmlPathDependentIndexListener extends PathNodeKeyChangeListener {
  /** Independent snapshot of matching classes, or null for an unrestricted index. */
  @Nullable
  LongSet matchedPathClasses();

  boolean indexesValues();

  boolean acceptsKind(NodeKind kind);

  /** Apply a membership change already determined against the old and new path summary. */
  void changeMembership(IndexController.ChangeType type, long nodeKey, long pathNodeKey, @Nullable Str value);
}
