package io.sirix.index.path.summary;

import io.brackit.query.atomic.Str;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.ChangeListener;
import io.sirix.index.XmlPathDependentIndexListener;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

import static java.util.Objects.requireNonNull;

/** Updates restricted postings when an exclusively referenced class retains its key on rename. */
final class XmlPathIndexMembershipChange {
  private record Match(XmlPathDependentIndexListener listener, LongSet classes) {
  }

  private record Delta(XmlPathDependentIndexListener listener, LongSet removed, LongSet added) {
  }

  private final List<Match> before = new ArrayList<>();

  private XmlPathIndexMembershipChange() {}

  static @Nullable XmlPathIndexMembershipChange capture(final IndexController<?, ?> controller) {
    XmlPathIndexMembershipChange membership = null;
    for (final ChangeListener listener : controller.getChangeListenerSnapshot()) {
      if (listener instanceof XmlPathDependentIndexListener pathListener) {
        final LongSet classes = pathListener.matchedPathClasses();
        if (classes != null) {
          if (membership == null) {
            membership = new XmlPathIndexMembershipChange();
          }
          membership.before.add(new Match(pathListener, classes));
        }
      }
    }
    return membership;
  }

  void update(final XmlNodeReadOnlyTrx trx) {
    final long rootKey = trx.getNodeKey();
    final long rootPath = trx.getPathNodeKey();
    final List<Delta> deltas = new ArrayList<>();
    boolean valuesChanged = false;
    for (final Match match : before) {
      final LongSet oldClasses = match.classes();
      final LongSet newClasses = requireNonNull(match.listener().matchedPathClasses());
      if (oldClasses.equals(newClasses)) {
        continue;
      }
      final LongSet added = new LongOpenHashSet(newClasses);
      added.removeAll(oldClasses);
      oldClasses.removeAll(newClasses);
      final boolean indexesValues = match.listener().acceptsKind(NodeKind.TEXT);
      if (!indexesValues) {
        // The root's own PATH posting is maintained by setName's original notifications.
        added.remove(rootPath);
        oldClasses.remove(rootPath);
      }
      if (!added.isEmpty() || !oldClasses.isEmpty()) {
        deltas.add(new Delta(match.listener(), oldClasses, added));
        valuesChanged |= indexesValues;
      }
    }
    if (deltas.isEmpty()) {
      return;
    }

    final DescendantAxis descendants = new DescendantAxis(trx, IncludeSelf.YES);
    while (descendants.hasNext()) {
      final long nodeKey = descendants.nextLong();
      final NodeKind kind = trx.getKind();
      if (nodeKey != rootKey) {
        switch (kind) {
          case ELEMENT, PROCESSING_INSTRUCTION -> updateNode(trx, deltas, trx.getPathNodeKey(), kind);
          case TEXT, COMMENT -> {
            if (valuesChanged) {
              trx.moveToParent();
              final long path = trx.getPathNodeKey();
              trx.moveTo(nodeKey);
              updateNode(trx, deltas, path, kind);
            }
          }
          default -> {
          }
        }
      }
      if (kind == NodeKind.ELEMENT) {
        for (int i = 0, count = trx.getNamespaceCount(); i != count; i++) {
          trx.moveToNamespace(i);
          updateNode(trx, deltas, trx.getPathNodeKey(), NodeKind.NAMESPACE);
          trx.moveTo(nodeKey);
        }
        for (int i = 0, count = trx.getAttributeCount(); i != count; i++) {
          trx.moveToAttribute(i);
          updateNode(trx, deltas, trx.getPathNodeKey(), NodeKind.ATTRIBUTE);
          trx.moveTo(nodeKey);
        }
      }
    }
    trx.moveTo(rootKey);
  }

  private static void updateNode(final XmlNodeReadOnlyTrx trx, final List<Delta> deltas, final long path,
      final NodeKind kind) {
    @Nullable
    Str value = null;
    for (int i = 0, count = deltas.size(); i < count; i++) {
      final Delta delta = deltas.get(i);
      if (!delta.listener().acceptsKind(kind)) {
        continue;
      }
      final IndexController.ChangeType type;
      if (delta.removed().contains(path)) {
        type = IndexController.ChangeType.DELETE;
      } else if (delta.added().contains(path)) {
        type = IndexController.ChangeType.INSERT;
      } else {
        continue;
      }
      if (delta.listener().acceptsKind(NodeKind.TEXT) && value == null) {
        value = new Str(trx.getValue());
      }
      delta.listener().changeMembership(type, trx.getNodeKey(), path, value);
    }
  }
}
