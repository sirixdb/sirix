package io.sirix.node;

import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.RecordSerializer;

import java.util.Arrays;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

public final class RevisionReferencesNode implements DataRecord {
  private final long nodeKey;

  private int[] revisions;
  private static final int MAX_COVERED = 256;
  private static final int SHORT_REVISIONS = 16, DELETED = 32;
  private long @Nullable [] values;
  private boolean deleted;

  private RevisionReferencesNode(final long key, final int[] changes, final long[] integers, final boolean deleted) {
    this(key, changes);
    this.values = integers;
    this.deleted = deleted;
  }

  public static RevisionReferencesNode integer(final long key, final int revision, final long value) {
    if (key < 0 || revision < 1)
      throw new IllegalArgumentException("Expected a nonnegative key and a positive revision");
    return new RevisionReferencesNode(key, new int[] {revision}, new long[] {value}, false);
  }

  public boolean hasIntegerHistory() {
    return values != null;
  }

  public boolean endsWithDeletion() {
    return deleted;
  }

  public long integerAt(final int position) {
    return Objects.requireNonNull(values)[position];
  }

  /** Copy the record so a read pin on an earlier revision keeps its original arrays. */
  public RevisionReferencesNode withChange(final int revision, final @Nullable Number number, final boolean remove) {
    final int count = revisions.length;
    final int[] changes = Arrays.copyOf(revisions, count + 1);
    changes[count] = revision;
    if (values == null || deleted || count >= MAX_COVERED || revision < revisions[count - 1]
        || (!remove && !(number instanceof Integer || number instanceof Long))) {
      return new RevisionReferencesNode(nodeKey, changes);
    }
    final long[] updated = Arrays.copyOf(values, count + 1);
    updated[count] = remove
        ? 0
        : Objects.requireNonNull(number).longValue();
    return new RevisionReferencesNode(nodeKey, changes, updated, remove);
  }

  void writeIntegers(final BytesOut<?> sink) {
    final long[] integers = Objects.requireNonNull(values);
    int width = Short.BYTES;
    for (final long value : integers) {
      if (value != (int) value) {
        width = Long.BYTES;
        break;
      }
      if (value != (short) value)
        width = Integer.BYTES;
    }
    final boolean narrow = revisions[revisions.length - 1] <= 0xffff;
    sink.writeBoolean(false);
    sink.writeInt(-revisions.length);
    sink.writeByte((byte) (width | (narrow
        ? SHORT_REVISIONS
        : 0)
        | (deleted
            ? DELETED
            : 0)));
    for (int i = 0; i < revisions.length; i++) {
      if (narrow)
        sink.writeShort((short) revisions[i]);
      else
        sink.writeInt(revisions[i]);
      switch (width) {
        case Short.BYTES -> sink.writeShort((short) integers[i]);
        case Integer.BYTES -> sink.writeInt((int) integers[i]);
        default -> sink.writeLong(integers[i]);
      }
    }
  }

  static RevisionReferencesNode readIntegers(final BytesIn<?> source, final long key, final int count) {
    if (count < 1 || count > MAX_COVERED)
      throw new IllegalStateException("Invalid integer history size");
    final int flags = source.readByte() & 0xff;
    final int width = flags & 15;
    if ((flags & 0xc0) != 0 || (width != Short.BYTES && width != Integer.BYTES && width != Long.BYTES)) {
      throw new IllegalStateException("Invalid integer history flags");
    }
    final int[] revisions = new int[count];
    final long[] values = new long[count];
    for (int i = 0; i < count; i++) {
      final int revision = (flags & SHORT_REVISIONS) != 0
          ? Short.toUnsignedInt(source.readShort())
          : source.readInt();
      if (revision < 1 || (i > 0 && revision < revisions[i - 1])) {
        throw new IllegalStateException("Unordered integer history");
      }
      revisions[i] = revision;
      values[i] = switch (width) {
        case Short.BYTES -> source.readShort();
        case Integer.BYTES -> source.readInt();
        default -> source.readLong();
      };
    }
    final boolean deleted = (flags & DELETED) != 0;
    if (deleted && values[count - 1] != 0)
      throw new IllegalStateException("Invalid deletion payload");
    return new RevisionReferencesNode(key, revisions, values, deleted);
  }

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

  public RevisionReferencesNode addRevision(final int revision) {
    final int[] copy = new int[revisions.length + 1];
    System.arraycopy(revisions, 0, copy, 0, revisions.length);
    copy[copy.length - 1] = revision;
    values = null;
    deleted = false;
    revisions = copy;
    return this;
  }

  @Override
  public int hashCode() {
    if (values != null)
      return Objects.hash(nodeKey, Arrays.hashCode(revisions), Arrays.hashCode(values), deleted);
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
    return nodeKey == that.nodeKey && Arrays.equals(revisions, that.revisions) && deleted == that.deleted
        && Arrays.equals(values, that.values);
  }

  public int[] getRevisions() {
    return revisions;
  }
}
