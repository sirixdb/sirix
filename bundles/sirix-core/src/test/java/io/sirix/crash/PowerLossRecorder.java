package io.sirix.crash;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Test-only global write/force log shared by every {@link RecordingFileChannel} of one recording
 * session. A single monotonically increasing sequence number spans BOTH resource files
 * ({@code sirix.data} and {@code sirix.revisions}) so the cross-file ordering of the commit
 * protocol (data tail force → revisions force → secondary beacon → force → primary beacon →
 * commit-end forceAll) is captured faithfully.
 *
 * <p>
 * Milestones mark "the API call acknowledged this revision to the client at sequence S" — the
 * verifier derives from them which revision MUST survive any crash at instant ≥ S.
 */
final class PowerLossRecorder {

  enum TargetFile {
    DATA, REVISIONS
  }

  enum OpKind {
    WRITE, FORCE, TRUNCATE
  }

  /**
   * Per-write durability from the channel's open options. {@code DSYNC} = content (and
   * retrieve-metadata per POSIX) durable at write-return; {@code SYNC} = content AND all metadata
   * (including size extension) durable at write-return; {@code NONE} = buffered, durable only via a
   * later force barrier.
   */
  enum WriteDurability {
    NONE, DSYNC, SYNC
  }

  /**
   * One recorded channel operation. {@code bytes} is only set for WRITE, {@code metaData} only
   * meaningful for FORCE, {@code newSize} only for TRUNCATE.
   */
  static final class Op {
    final long seq;
    final TargetFile file;
    final OpKind kind;
    final long offset;
    final byte[] bytes;
    final boolean metaData;
    final long newSize;
    final WriteDurability durability;

    private Op(final long seq, final TargetFile file, final OpKind kind, final long offset, final byte[] bytes,
        final boolean metaData, final long newSize, final WriteDurability durability) {
      this.seq = seq;
      this.file = file;
      this.kind = kind;
      this.offset = offset;
      this.bytes = bytes;
      this.metaData = metaData;
      this.newSize = newSize;
      this.durability = durability;
    }

    long end() {
      return offset + (bytes == null
          ? 0
          : bytes.length);
    }

    @Override
    public String toString() {
      return switch (kind) {
        case WRITE -> "#" + seq + " WRITE " + file + " [" + offset + ", " + end() + ") len=" + bytes.length
            + (durability == WriteDurability.NONE
                ? ""
                : " " + durability);
        case FORCE -> "#" + seq + " FORCE " + file + " metaData=" + metaData;
        case TRUNCATE -> "#" + seq + " TRUNCATE " + file + " to " + newSize;
      };
    }
  }

  /** A point in the op stream at which an API call returned (revision acknowledged). */
  record Milestone(String name, long lastSeqInclusive, int acknowledgedRevision) {
  }

  private final List<Op> ops = new ArrayList<>();
  private final Map<String, Milestone> milestones = new LinkedHashMap<>();
  private final AtomicLong nextSeq;

  PowerLossRecorder() {
    this(new AtomicLong());
  }

  /** A recorder whose operations are numbered in one order with those of others, one per resource. */
  PowerLossRecorder(final AtomicLong sequence) {
    nextSeq = sequence;
  }

  /**
   * Optional observer invoked synchronously, on the recording thread, right after each op is recorded
   * (that is, right after the underlying channel call returned). It lets a test observe state outside
   * the two recorded channels, such as the resource settings file, at exact points of the op stream.
   * It must not call back into the recorder.
   */
  private volatile Consumer<Op> opListener;

  void setOpListener(final Consumer<Op> listener) {
    this.opListener = listener;
  }

  private void notifyListener(final Op op) {
    final Consumer<Op> listener = opListener;
    if (listener != null) {
      listener.accept(op);
    }
  }

  synchronized void recordWrite(final TargetFile file, final long offset, final byte[] bytes,
      final WriteDurability durability) {
    final Op op = new Op(nextSeq.getAndIncrement(), file, OpKind.WRITE, offset, bytes, false, -1, durability);
    ops.add(op);
    notifyListener(op);
  }

  synchronized void recordForce(final TargetFile file, final boolean metaData) {
    final Op op = new Op(nextSeq.getAndIncrement(), file, OpKind.FORCE, -1, null, metaData, -1, WriteDurability.NONE);
    ops.add(op);
    notifyListener(op);
  }

  synchronized void recordTruncate(final TargetFile file, final long newSize) {
    final Op op =
        new Op(nextSeq.getAndIncrement(), file, OpKind.TRUNCATE, -1, null, false, newSize, WriteDurability.NONE);
    ops.add(op);
    notifyListener(op);
  }

  /** Marks "the API call that produced {@code acknowledgedRevision} has returned". */
  synchronized void mark(final String name, final int acknowledgedRevision) {
    milestones.put(name, new Milestone(name, nextSeq.get() - 1, acknowledgedRevision));
  }

  synchronized List<Op> snapshotOps() {
    return List.copyOf(ops);
  }

  synchronized List<Milestone> snapshotMilestones() {
    return List.copyOf(milestones.values());
  }
}
