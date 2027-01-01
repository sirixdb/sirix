package io.sirix.query;

import io.brackit.query.QueryExecution;
import io.sirix.api.ResourceSession;
import org.jspecify.annotations.Nullable;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * What one evaluation has read and changed, as far as it decides on a further change ({@code spec:
 * QRY-814}): the oldest revision it has read of each resource without naming it, because a value a
 * change writes is as old as the revision it was read from, and the resources whose writer holds
 * uncommitted changes of this evaluation.
 *
 * <p>
 * A context can serve one query after the other, so what is known belongs to an execution. A query
 * can read on several threads. Nothing here is shared between two contexts, so no query waits for
 * another.
 * </p>
 */
final class EvaluationRecord {

  private static final int NOTHING_READ = Integer.MAX_VALUE;
  private static final Entry UNKNOWN = new Entry(NOTHING_READ, false);

  private final AtomicReference<State> state = new AtomicReference<>(new State(null));

  /** Forgets what an earlier execution has read and changed. */
  void enter(final @Nullable QueryExecution current) {
    final State known = state.get();
    if (known.execution != current) {
      // Several threads of one execution can come here together; the first one enters for all of them.
      state.compareAndSet(known, new State(current));
    }
  }

  void read(final ResourceSession<?, ?> session, final int revision) {
    final State known = state.get();
    final LastRead last = known.last;
    // A query that opens one resource for each row looks it up once.
    if (last != null && last.session == session && last.revision == revision) {
      return;
    }
    known.entries.merge(ResourceId.of(session), new Entry(revision, false),
        (entry, read) -> new Entry(Math.min(entry.oldest, read.oldest), entry.changed));
    known.last = new LastRead(session, revision);
  }

  /** What was read before belongs to the revision the query itself has just committed. */
  void committed(final ResourceSession<?, ?> session) {
    final State known = state.get();
    known.last = null;
    known.entries.computeIfPresent(ResourceId.of(session), (_, entry) -> entry.oldest == NOTHING_READ
        ? null
        : new Entry(session.getMostRecentRevisionNumber(), false));
  }

  /** The writer of {@code session} holds uncommitted changes of this evaluation. */
  void changed(final ResourceSession<?, ?> session) {
    state.get().entries.compute(ResourceId.of(session), (_, entry) -> new Entry(entry == null
        ? NOTHING_READ
        : entry.oldest, true));
  }

  boolean hasChanged(final ResourceSession<?, ?> session) {
    return find(session).changed;
  }

  /** The oldest revision read, or {@link Integer#MAX_VALUE}. */
  int oldest(final ResourceSession<?, ?> session) {
    return find(session).oldest;
  }

  private Entry find(final ResourceSession<?, ?> session) {
    final Map<ResourceId, Entry> entries = state.get().entries;
    return entries.isEmpty()
        ? UNKNOWN
        : entries.getOrDefault(ResourceId.of(session), UNKNOWN);
  }

  private static final class State {
    private final @Nullable QueryExecution execution;
    private final Map<ResourceId, Entry> entries = new ConcurrentHashMap<>();
    private volatile @Nullable LastRead last;

    private State(final @Nullable QueryExecution execution) {
      this.execution = execution;
    }
  }

  private record LastRead(ResourceSession<?, ?> session, int revision) {
  }

  private record Entry(int oldest, boolean changed) {
  }
}
