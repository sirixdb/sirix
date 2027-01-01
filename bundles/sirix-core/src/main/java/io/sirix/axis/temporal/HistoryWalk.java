package io.sirix.axis.temporal;

import io.sirix.api.NodeReadOnlyTrx;

/**
 * What a walk through the history of a resource asks for ({@code spec: QRY-814}).
 *
 * <p>
 * A revision below the newest one the walk can see was asked for. The newest one was not: the walk
 * ends there because nothing is newer. The revision the walk starts from keeps the origin its
 * reader has.
 * </p>
 */
public final class HistoryWalk {

  private final int sourceRevision;
  private final boolean sourceRequested;
  private final int newestRevision;

  /**
   * @param source the reader the walk starts from
   * @param newestRevision the newest revision the walk can see, determined before it opens a reader
   */
  public HistoryWalk(final NodeReadOnlyTrx source, final int newestRevision) {
    sourceRevision = source.getRevisionNumber();
    sourceRequested = source.isRevisionRequested();
    this.newestRevision = newestRevision;
  }

  /**
   * Notes the origin of a reader the walk has just opened.
   *
   * @param reader the reader, not yet handed out
   * @param <T> the type of the reader
   * @return {@code reader}
   */
  public <T extends NodeReadOnlyTrx> T reached(final T reader) {
    final int revision = reader.getRevisionNumber();
    if (revision == sourceRevision
        ? sourceRequested
        : revision < newestRevision) {
      reader.markRevisionRequested();
    }
    return reader;
  }
}
