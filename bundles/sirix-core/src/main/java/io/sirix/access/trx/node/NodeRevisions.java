package io.sirix.access.trx.node;

import io.sirix.node.interfaces.Node;

/** VER-206. Only semantic writes advance a document record's revision chain. */
public final class NodeRevisions {
  private NodeRevisions() {}

  /** Stamp once per writing revision, including when a node is linked and edited before commit. */
  public static void stamp(final Node node, final int revision) {
    if (node.getNodeKey() == 0) {
      return;
    }
    final int last = node.getLastModifiedRevisionNumber();
    if (last != revision) {
      node.setPreviousRevision(last);
      node.setLastModifiedRevision(revision);
    }
  }
}
