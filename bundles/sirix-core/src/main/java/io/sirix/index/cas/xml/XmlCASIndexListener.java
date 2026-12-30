package io.sirix.index.cas.xml;

import io.sirix.access.trx.node.IndexController;
import io.sirix.index.XmlPathDependentIndexListener;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.interfaces.immutable.ImmutableValueNode;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.sirix.index.cas.CASIndexListener;
import org.jspecify.annotations.Nullable;
import it.unimi.dsi.fastutil.longs.LongSet;

import static java.util.Objects.requireNonNull;

public final class XmlCASIndexListener implements XmlPathDependentIndexListener {

  private final CASIndexListener indexListenerDelegate;

  public XmlCASIndexListener(final CASIndexListener indexListenerDelegate) {
    this.indexListenerDelegate = indexListenerDelegate;
  }

  @Override
  public @Nullable LongSet matchedPathClasses() {
    return indexListenerDelegate.matchedPathClasses();
  }

  @Override
  public boolean indexesValues() {
    return true;
  }

  @Override
  public boolean acceptsKind(final NodeKind kind) {
    return switch (kind) {
      case ATTRIBUTE, COMMENT, PROCESSING_INSTRUCTION, TEXT -> true;
      default -> false;
    };
  }

  @Override
  public void changeMembership(final IndexController.ChangeType type, final long nodeKey, final long pathNodeKey,
      final @Nullable Str value) {
    indexListenerDelegate.changeMembership(type, nodeKey, pathNodeKey, requireNonNull(value));
  }

  @Override
  public void listen(final IndexController.ChangeType type, final ImmutableNode node, final long pathNodeKey) {
    final String value;
    if (node instanceof ValueNode) {
      final ValueNode valueNode = ((ValueNode) node);
      value = valueNode.getValue();
    } else if (node instanceof ImmutableValueNode) {
      final ImmutableValueNode valueNode = ((ImmutableValueNode) node);
      value = valueNode.getValue();
    } else {
      value = null;
    }
    listen(type, node.getNodeKey(), node.getKind(), pathNodeKey, null, value == null
        ? null
        : new Str(value));
  }

  @Override
  public void listen(IndexController.ChangeType type, long nodeKey, NodeKind nodeKind, long pathNodeKey,
      @Nullable QNm name, @Nullable Str value) {
    if (value == null) {
      return;
    }
    switch (nodeKind) {
      case ATTRIBUTE, COMMENT, PROCESSING_INSTRUCTION, TEXT ->
        indexListenerDelegate.listen(type, nodeKey, pathNodeKey, value);
      default -> {
      }
    }
  }
}
