package io.sirix.access.trx.node;

import io.sirix.access.trx.node.InternalResourceSession.RevisionRemoval;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.StorageEngineReader;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.exception.SirixRevisionInUseException.OpenReader;
import io.sirix.exception.SirixRevisionInUseException.ReaderKind;
import org.jspecify.annotations.Nullable;

import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Keeps an explicit truncation and the readers of the revisions it removes apart (TXN-404). One
 * instance belongs to the database-owned session of a resource and is shared by all its user
 * sessions, those of other database handles included.
 *
 * <p>
 * <b>Protocol.</b> A reader takes the {@linkplain #admit(int) admission}, opens, registers itself
 * in its session's reader map and then asks whether the admission {@linkplain #isCurrent(Admission)
 * still stands}; if not, it closes itself and starts over. A truncation replaces the admission
 * first and walks the reader maps second. Both sides write before they read, so of a racing pair at
 * least one sees the other: the truncation refuses because of the reader, or the reader starts over
 * and meets the truncation. Every truncation attempt installs a new admission object, and
 * admissions are compared by identity, so a reader that slept through a whole truncation notices as
 * well.
 *
 * <p>
 * <b>Cost.</b> Without a truncation, opening a reader pays two volatile reads and allocates
 * nothing.
 */
final class TruncationFence {

  /** Receives the stages of both sides, for deterministic races in tests. */
  // Volatile publishes the callback; test callbacks synchronize their own captured state.
  @SuppressWarnings("java:S3077")
  static volatile @Nullable Consumer<String> testHook;

  static void notifyTestHook(final String stage) {
    final Consumer<String> hook = testHook;
    if (hook != null) {
      hook.accept(stage);
    }
  }

  /** The condition under which readers may open; immutable, compared by identity. */
  static final class Admission {
    /** The greatest revision a reader may open. */
    private final int limit;
    /** Whether the revisions above the limit are being removed, rather than checked for readers. */
    private final boolean removing;

    private Admission(final int limit, final boolean removing) {
      this.limit = limit;
      this.removing = removing;
    }

    private static Admission unrestricted() {
      return new Admission(Integer.MAX_VALUE, false);
    }
  }

  private static final Comparator<OpenReader> REPORT_ORDER =
      Comparator.comparingInt(OpenReader::revision).thenComparingInt(OpenReader::id);

  /** The database-owned session, whose readers serve the engine's own maintenance. */
  private final AbstractResourceSession<?, ?> owner;

  private final Set<AbstractResourceSession<?, ?>> userSessions = ConcurrentHashMap.newKeySet();

  /**
   * Held while the reader maps are walked or state is published: never across a wait, an I/O or a
   * callback.
   */
  private final ReentrantLock checking = new ReentrantLock();

  // An admission has only final fields, so the volatile reference publishes all of it.
  @SuppressWarnings("java:S3077")
  private volatile Admission admission = Admission.unrestricted();

  TruncationFence(final AbstractResourceSession<?, ?> owner) {
    this.owner = owner;
  }

  void register(final AbstractResourceSession<?, ?> userSession) {
    userSessions.add(userSession);
  }

  void unregister(final AbstractResourceSession<?, ?> userSession) {
    userSessions.remove(userSession);
  }

  /**
   * The admission under which a reader of {@code revision} opens. Waits only for a check that is
   * walking the reader maps, never for a removal.
   *
   * @throws IllegalArgumentException if the revision is being removed
   */
  Admission admit(final int revision) {
    for (;;) {
      final Admission current = admission;
      if (revision <= current.limit) {
        return current;
      }
      if (current.removing) {
        throw new IllegalArgumentException(
            "Revision " + revision + " is being removed by a truncation to revision " + current.limit + "!");
      }
      checking.lock();
      checking.unlock();
    }
  }

  /** Whether no truncation has started or ended since {@code admitted} was taken. */
  boolean isCurrent(final Admission admitted) {
    return admission == admitted;
  }

  /**
   * Publish state computed for a revision under {@code admitted}, unless a truncation has started or
   * ended since. A truncation takes the same lock before it changes the admission, so whatever it
   * drops afterwards includes everything published before it.
   *
   * @return whether {@code publication} ran
   */
  boolean publishIfCurrent(final Admission admitted, final Runnable publication) {
    checking.lock();
    try {
      final boolean current = isCurrent(admitted);
      if (current) {
        publication.run();
      }
      return current;
    } finally {
      checking.unlock();
    }
  }

  /**
   * Refuse a truncation that user-visible readers block already. This spares a doomed truncation its
   * waits and is not the decision: readers may still open, and {@link #beginRemoval(int)} follows.
   *
   * @throws SirixRevisionInUseException if a user session holds a reader above {@code target}
   */
  void requireNoUserReadersAbove(final int target) {
    List<OpenReader> blocking = null;
    for (final AbstractResourceSession<?, ?> session : userSessions) {
      blocking = collectReadersAbove(target, session, blocking);
    }
    refuseIfHeld(target, blocking);
  }

  /**
   * Decide the truncation: refuse because of an open reader of any session, or close the range above
   * {@code target} to readers until the returned scope ends. The caller excludes other truncations.
   *
   * @throws SirixRevisionInUseException if a reader above {@code target} is open; the fence is then
   *         open again
   */
  RevisionRemoval beginRemoval(final int target) {
    checking.lock();
    boolean decided = false;
    try {
      admission = new Admission(target, false);
      // A reader map is read with acquire semantics only, which could otherwise overtake the write.
      VarHandle.fullFence();
      notifyTestHook("truncation.checking");
      List<OpenReader> blocking = collectReadersAbove(target, owner, null);
      for (final AbstractResourceSession<?, ?> session : userSessions) {
        blocking = collectReadersAbove(target, session, blocking);
      }
      refuseIfHeld(target, blocking);
      admission = new Admission(target, true);
      notifyTestHook("truncation.removing");
      decided = true;
    } finally {
      if (!decided) {
        admission = Admission.unrestricted();
      }
      checking.unlock();
    }
    return this::endRemoval;
  }

  private void endRemoval() {
    admission = Admission.unrestricted();
  }

  private static void refuseIfHeld(final int target, final @Nullable List<OpenReader> blocking) {
    if (blocking != null) {
      blocking.sort(REPORT_ORDER);
      throw new SirixRevisionInUseException(target, Collections.unmodifiableList(blocking));
    }
  }

  private static @Nullable List<OpenReader> collectReadersAbove(final int target,
      final AbstractResourceSession<?, ?> session, final @Nullable List<OpenReader> found) {
    List<OpenReader> blocking = found;
    for (final Map.Entry<Integer, StorageEngineReader> entry : session.storageEngineReaderMap.entrySet()) {
      // An unbound writer is registered here as well. It holds the write lock, so it is the caller.
      if (entry.getValue() instanceof NodeStorageEngineReader reader && reader.getOpenedRevision() > target) {
        if (blocking == null) {
          blocking = new ArrayList<>();
        }
        blocking.add(describe(session, entry.getKey(), reader));
      }
    }
    return blocking;
  }

  /** Name the node transaction the user holds, if there is one, rather than the reader inside it. */
  private static OpenReader describe(final AbstractResourceSession<?, ?> session, final int readerId,
      final NodeStorageEngineReader reader) {
    for (final Map.Entry<Integer, ?> entry : session.nodeTrxMap.entrySet()) {
      if (entry.getValue() instanceof AbstractNodeReadOnlyTrx<?, ?, ?> transaction
          && transaction.storageEngineReader == reader) {
        return new OpenReader(ReaderKind.NODE_READ_TRANSACTION, entry.getKey(), reader.getOpenedRevision());
      }
    }
    return new OpenReader(ReaderKind.STORAGE_ENGINE_READER, readerId, reader.getOpenedRevision());
  }
}
