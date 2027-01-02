package io.sirix.index;

import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.NonStructuralWrapperAxis;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.visitor.JsonNodeVisitor;
import io.sirix.api.visitor.XmlNodeVisitor;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;

import java.util.Set;

/**
 * Build an index by traversing the current revision.
 *
 * @author Johannes Lichtenberger
 *
 */
public final class IndexBuilder {

  private static final Runnable NO_FLUSH = () -> {
  };

  /**
   * Build the index.
   *
   * @param rtx the current {@link XmlNodeReadOnlyTrx}
   * @param builders the index builders
   */
  public static void build(final XmlNodeReadOnlyTrx rtx, final Set<XmlNodeVisitor> builders) {
    if (builders.isEmpty()) {
      // Nothing to feed — skip the full-document traversal (e.g. when only
      // externally-built index types such as VECTOR/PROJECTION were passed).
      return;
    }
    final long nodeKey = rtx.getNodeKey();
    rtx.moveToDocumentRoot();

    var axis = new NonStructuralWrapperAxis(new DescendantAxis(rtx));
    while (axis.hasNext()) {
      axis.nextLong();

      for (final XmlNodeVisitor builder : builders) {
        rtx.acceptVisitor(builder);
      }
    }
    finish(builders, flushOf(rtx));
    rtx.moveTo(nodeKey);
  }

  /**
   * Build the index.
   *
   * @param rtx the current {@link JsonNodeReadOnlyTrx}
   * @param builders the index builders
   */
  public static void build(final JsonNodeReadOnlyTrx rtx, final Set<JsonNodeVisitor> builders) {
    if (builders.isEmpty()) {
      // Nothing to feed — skip the full-document traversal (e.g. when only
      // externally-built index types such as VECTOR/PROJECTION were passed).
      return;
    }
    final long nodeKey = rtx.getNodeKey();
    rtx.moveToDocumentRoot();

    final Runnable flushIfDue = flushOf(rtx);
    final boolean writesDuringTheWalk = writesDuringTheWalk(builders);
    final var axis = new DescendantAxis(rtx);
    while (axis.hasNext()) {
      axis.nextLong();
      for (final JsonNodeVisitor builder : builders) {
        rtx.acceptVisitor(builder);
      }
      if (writesDuringTheWalk) {
        flushIfDue.run();
      }
    }
    finish(builders, flushIfDue);
    rtx.moveTo(nodeKey);
  }

  /**
   * What the build asks so that its pages stay within the bound of the transaction (TXN-711).
   */
  private static Runnable flushOf(final NodeReadOnlyTrx rtx) {
    return rtx instanceof final InternalNodeTrx<?> wtx
        ? wtx::flushChangedPagesInOperationIfDue
        : NO_FLUSH;
  }

  /**
   * Whether a builder writes at each visit, as the one of a valid-time index does, and not at its
   * end. Then the traversal asks for a flush after each node too. Every builder of an XML index
   * writes at its end.
   */
  private static boolean writesDuringTheWalk(final Set<JsonNodeVisitor> builders) {
    for (final JsonNodeVisitor builder : builders) {
      if (!(builder instanceof IndexBuildFinalizer)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Let every bulk-loading builder materialise what the traversal collected. Runs after the last
   * visit and before the cursor is restored, so a finalizer still sees the revision it indexed.
   *
   * @param builders the index builders that took part in the traversal
   */
  private static void finish(final Set<?> builders, final Runnable flushIfDue) {
    for (final Object builder : builders) {
      if (builder instanceof IndexBuildFinalizer finalizer) {
        finalizer.finishIndexBuild(flushIfDue);
      }
    }
  }
}
