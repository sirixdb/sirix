package io.sirix.node;

import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.RecordSerializer;

import java.util.Arrays;
import java.util.Objects;

public final class RevisionReferencesNode implements DataRecord {
  /**
   * The form byte behind the kind of a record that has the own part and the common list of a joined
   * list (FMT-244): in a slot of a page under modification only, never on disk.
   */
  public static final byte JOINED_FORM = 2;

  private final long nodeKey;

  private int[] revisions;

  public RevisionReferencesNode(final long nodeKey, final int[] revisions) {
    this.nodeKey = nodeKey;
    this.revisions = revisions;
  }

  @Override
  public long getNodeKey() {
    return nodeKey;
  }

  @Override
  public SirixDeweyID getDeweyID() {
    return null;
  }

  @Override
  public byte[] getDeweyIDAsBytes() {
    return null;
  }

  @Override
  public RecordSerializer getKind() {
    return NodeKind.REVISION_REFERENCES_NODE;
  }

  @Override
  public int getPreviousRevisionNumber() {
    throw new UnsupportedOperationException();
  }

  @Override
  public int getLastModifiedRevisionNumber() {
    throw new UnsupportedOperationException();
  }

  /**
   * Record that {@code revision} wrote the record. A revision is listed once however often its commit
   * writes the record (VER-207).
   */
  public RevisionReferencesNode addRevision(final int revision) {
    if (revisions.length > 0 && revisions[revisions.length - 1] == revision) {
      return this;
    }
    final int[] copy = new int[revisions.length + 1];
    System.arraycopy(revisions, 0, copy, 0, revisions.length);
    copy[copy.length - 1] = revision;
    revisions = copy;
    return this;
  }

  @Override
  public int hashCode() {
    int result = Objects.hash(nodeKey);
    result = 31 * result + Arrays.hashCode(revisions);
    return result;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o)
      return true;
    if (o == null || getClass() != o.getClass())
      return false;
    RevisionReferencesNode that = (RevisionReferencesNode) o;
    return nodeKey == that.nodeKey && Arrays.equals(revisions, that.revisions);
  }

  public int[] getRevisions() {
    return revisions;
  }
}
