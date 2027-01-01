package io.sirix.exception;

import java.io.Serializable;
import java.util.List;
import java.util.Objects;

/**
 * A truncation was refused, with nothing changed, because open readers hold revisions it would
 * remove (TXN-404). Close the readers listed by {@link #getReaders()} and repeat the call.
 */
public final class SirixRevisionInUseException extends SirixRuntimeException {
  private static final long serialVersionUID = 1L;

  /** The most readers the message spells out; {@link #getReaders()} always holds all of them. */
  private static final int LISTED_READERS = 16;

  /** What a blocking reader is. */
  public enum ReaderKind {
    /** A read-only node transaction, a per-thread shared one included. */
    NODE_READ_TRANSACTION("node read transaction"),
    /**
     * A storage engine reader that no node transaction of a session owns: opened directly, by a path
     * summary or by an index, or behind the view of a running post-commit hook or revision listener.
     */
    STORAGE_ENGINE_READER("storage engine reader");

    private final String description;

    ReaderKind(final String description) {
      this.description = description;
    }
  }

  /**
   * One open reader of a revision above the truncation target.
   *
   * @param kind what the reader is
   * @param id the ID of the node transaction or of the storage engine reader, unique among the open
   *        readers of the resource; the session that opened a node transaction returns it by this ID
   *        ({@code getNodeReadTrxByTrxId})
   * @param revision the revision the reader holds
   */
  public record OpenReader(ReaderKind kind, int id, int revision) implements Serializable {
    public OpenReader {
      Objects.requireNonNull(kind, "kind");
    }
  }

  private final int targetRevision;
  private final List<OpenReader> readers;

  /**
   * @param targetRevision the revision the resource was to be truncated to
   * @param readers the open readers above it, in the order in which they are to be reported
   * @throws IllegalArgumentException if {@code readers} is empty or names a revision that the
   *         truncation would have kept
   */
  public SirixRevisionInUseException(final int targetRevision, final List<OpenReader> readers) {
    super(describe(targetRevision, readers));
    this.targetRevision = targetRevision;
    this.readers = List.copyOf(readers);
  }

  private static String describe(final int targetRevision, final List<OpenReader> readers) {
    if (Objects.requireNonNull(readers, "readers").isEmpty()) {
      throw new IllegalArgumentException("A refusal must name at least one reader");
    }
    final int listed = Math.min(LISTED_READERS, readers.size());
    final StringBuilder message = new StringBuilder(256);
    message.append("Cannot truncate to revision ")
           .append(targetRevision)
           .append(": open readers hold revisions it would remove: ");
    for (int i = 0; i < readers.size(); i++) {
      final OpenReader reader = readers.get(i);
      if (reader.revision() <= targetRevision) {
        throw new IllegalArgumentException("Revision " + reader.revision() + " would be kept");
      }
      if (i < listed) {
        if (i > 0) {
          message.append(", ");
        }
        message.append(reader.kind().description)
               .append(' ')
               .append(reader.id())
               .append(" at revision ")
               .append(reader.revision());
      }
    }
    if (listed < readers.size()) {
      message.append(" and ").append(readers.size() - listed).append(" more");
    }
    return message.append(
        ". Nothing was changed. Close them, or the sessions and query compile chains that opened them, ")
                  .append("or let a running backup end, and repeat the call.")
                  .toString();
  }

  /** The revision the resource was to be truncated to. */
  public int getTargetRevision() {
    return targetRevision;
  }

  /** Every blocking reader, ordered by revision and then by ID. */
  public List<OpenReader> getReaders() {
    return readers;
  }
}
