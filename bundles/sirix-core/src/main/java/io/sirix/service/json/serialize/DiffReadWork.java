package io.sirix.service.json.serialize;

import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;

import java.util.Objects;
import java.util.function.BooleanSupplier;

/**
 * Request-local cancellation and optional work observer (REST-309/310). Nothing is installed on a
 * general read cursor or in the ordinary serializer. A request checks its cancellation flag every
 * {@value #CHECK_INTERVAL} cursor positionings, including during sibling and ancestor walks.
 */
public final class DiffReadWork {
  /**
   * A power of two. A positioning counts as 16 page loads, so 256 of them are the 4,096 page loads a
   * request may still perform after its connection closed (REST-310).
   */
  static final int CHECK_INTERVAL = 256;

  public enum Purpose {
    CLASSIFICATION, CHILD_COUNT_RECOVERY, SIBLING_ORDER, SIZING, SERIALIZATION
  }

  public interface Observer {
    default void workerStarted() {}

    default void workerFinished() {}

    default void recordRead(long key) {}

    default void recordRead(long key, Purpose purpose) {
      recordRead(key);
    }

    /** The committed revision identifies the side, even when a key occurs at both endpoints. */
    default void recordRead(long key, Purpose purpose, int revision) {
      recordRead(key, purpose);
    }

    default void plainSerializationStarted() {}

    default void comparisonStarted() {}

    /** The page evidence of the computed source loaded this many pages of the two revisions. */
    default void pageLoads(int count) {}

    /** Matching one parent's child lists took this many steps (REST-309 clause 8). */
    default void matchingSteps(long parent, long count) {}

    default void fileRead(String name) {}

    default void readerOpened() {}

    default void readerClosed() {}

    default void fileWritten() {}

    default void httpClosed() {}

    default void requestFinished() {}
  }

  private final BooleanSupplier cancelled;
  private final Observer observer;
  private int positions;

  public DiffReadWork(final BooleanSupplier cancelled, final Observer observer) {
    this.cancelled = Objects.requireNonNull(cancelled);
    this.observer = observer;
  }

  public void check() {
    if (cancelled.getAsBoolean()) {
      throw new DiffReadCancelledException();
    }
  }

  public void position(final long key, final NodeReadOnlyTrx reader) {
    position(key, Purpose.CLASSIFICATION, reader);
  }

  public void position(final long key, final Purpose purpose, final NodeReadOnlyTrx reader) {
    if ((positions++ & (CHECK_INTERVAL - 1)) == 0) {
      check();
    }
    if (observer != null) {
      observer.recordRead(key, purpose, reader.getRevisionNumber());
    }
  }

  public void comparison() {
    check();
    if (observer != null) {
      observer.comparisonStarted();
    }
    check();
  }

  void pageLoads(final int count) {
    if (observer != null) {
      observer.pageLoads(count);
    }
  }

  void matchingSteps(final long parent, final long count) {
    if (observer != null) {
      observer.matchingSteps(parent, count);
    }
  }

  public void fileRead(final String name) {
    if (observer != null) {
      observer.fileRead(name);
    }
    check();
  }

  public void fileWritten() {
    if (observer != null) {
      observer.fileWritten();
    }
  }

  public void readerOpened() {
    if (observer != null) {
      observer.readerOpened();
    }
  }

  public void readerClosed() {
    if (observer != null) {
      observer.readerClosed();
    }
  }

  /** Own an existing reader and observe the positionings made by a flat diff serializer. */
  public JsonNodeReadOnlyTrx track(final JsonNodeReadOnlyTrx reader) {
    return track(reader, Purpose.CLASSIFICATION);
  }

  /** Observe actual cursor motion for one explicitly requested read purpose. */
  public JsonNodeReadOnlyTrx track(final JsonNodeReadOnlyTrx reader, final Purpose purpose) {
    return new DiffReadCursor(Objects.requireNonNull(reader), this, Objects.requireNonNull(purpose));
  }

  public boolean isCancelled() {
    return cancelled.getAsBoolean();
  }
}
