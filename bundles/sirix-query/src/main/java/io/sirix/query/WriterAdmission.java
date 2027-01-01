package io.sirix.query;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.update.op.UpdateOp;
import io.sirix.access.ResourceAccessScope;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.ChangeBasis;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.query.function.sdb.SDBFun;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.node.XmlDBNode;
import org.jspecify.annotations.Nullable;

import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * The one way in which a query takes the writer of a resource ({@code spec: QRY-811}).
 *
 * <p>
 * A change for which the query named no revision is applied only if the revision it was evaluated on is
 * still the newest one; a change of a named revision starts from that revision. Every updating
 * expression and every function that changes a resource has to come through here: a writer that is
 * returned to an older revision anywhere else drops the changes committed since.
 * </p>
 */
public final class WriterAdmission {

  /** In the place of a revision: the change continues what the writer holds. */
  private static final int WRITER_CONTENT = -1;

  /** The writers taken before the updates are applied that none of them has asked for yet. */
  private static final ScopedValue<Set<NodeTrx>> UNUSED = ScopedValue.newInstance();

  private WriterAdmission() {
    throw new AssertionError();
  }

  /**
   * Takes the writers of pending updates that change several resources nobody holds a writer of, in the
   * order of their ids ({@code spec: QRY-815}). Two queries that change the same resources then never
   * wait for each other in a circle. For one resource there is no order to keep, and nothing is done.
   *
   * @param operations the pending updates
   * @param withoutWriter the sessions of their targets that hold no writer
   * @return the writers by resource; they belong to their sessions
   */
  static Map<ResourceId, NodeTrx> takeInOrder(final List<UpdateOp> operations,
      final Set<ResourceSession<?, ?>> withoutWriter) {
    if (withoutWriter.size() < 2) {
      return Map.of();
    }
    final NavigableMap<ResourceId, ResourceSession<?, ?>> sessions = new TreeMap<>();
    final Set<ResourceId> held = new HashSet<>();
    for (final UpdateOp operation : operations) {
      final NodeReadOnlyTrx source = readerOf(operation);
      if (source != null) {
        final ResourceSession<?, ?> session = source.getResourceSession();
        if (withoutWriter.contains(session)) {
          sessions.putIfAbsent(ResourceId.of(session), session);
        } else {
          held.add(ResourceId.of(session));
        }
      }
    }
    // Another session of the caller has that writer: it cannot be taken a second time.
    sessions.keySet().removeAll(held);
    final Map<ResourceId, NodeTrx> taken = LinkedHashMap.newLinkedHashMap(sessions.size());
    for (final Map.Entry<ResourceId, ResourceSession<?, ?>> entry : sessions.entrySet()) {
      taken.put(entry.getKey(), entry.getValue().beginNodeTrx());
    }
    return taken;
  }

  /**
   * Applies updates whose writers are taken already. A JSON update that finds nothing to change does not
   * ask for its writer; a writer that none has asked for is given back, so that its resource gets no
   * revision, as if it had not been taken.
   *
   * @param taken what {@link #takeInOrder} has returned
   * @param updates applies the updates
   * @param <V> the type of the result
   * @return the result of {@code updates}
   */
  static <V> V applyWith(final Map<ResourceId, NodeTrx> taken, final Supplier<V> updates) {
    final Set<NodeTrx> unused = Collections.newSetFromMap(new IdentityHashMap<>(taken.size()));
    for (final NodeTrx writer : taken.values()) {
      if (writer instanceof JsonNodeTrx) {
        unused.add(writer);
      }
    }
    final V result = ScopedValue.where(UNUSED, unused).call(updates::get);
    for (final NodeTrx writer : unused) {
      writer.close();
    }
    return result;
  }

  /**
   * The writer of the session for a change of an item, holding the content the change starts from.
   *
   * @param session the session of the resource
   * @param source the reader of the item
   * @param <W> the type of the writer
   * @return the writer the session holds, or a new one
   * @throws RevisionConflictException if another writer has committed since {@code source} was opened
   *         and the query named no revision; a writer opened here is released
   * @throws QueryException if the writer holds uncommitted changes that start from another revision
   */
  public static <W extends NodeTrx & NodeCursor> W admit(final ResourceSession<?, W> session,
      final NodeReadOnlyTrx source) {
    return admit(session, source, true);
  }

  /**
   * As {@link #admit(ResourceSession, NodeReadOnlyTrx)}, for a function that changes a resource while the
   * query is evaluated. If the query names a revision, uncommitted changes that the writer held before
   * the query are discarded; those the query made itself are not.
   *
   * @param context the context of the query
   * @param session the session of the resource
   * @param source the reader of the item
   * @param <W> the type of the writer
   * @return the writer the session holds, or a new one
   * @throws QueryException as {@link #admit(ResourceSession, NodeReadOnlyTrx)} does
   */
  public static <W extends NodeTrx & NodeCursor> W admit(final QueryContext context,
      final ResourceSession<?, W> session, final NodeReadOnlyTrx source) {
    final EvaluationRecord record = RevisionOrigin.recordOf(context);
    final W writer = admit(session, source, record != null && record.hasChanged(session));
    if (record != null) {
      record.changed(session);
    }
    return writer;
  }

  private static <W extends NodeTrx & NodeCursor> W admit(final ResourceSession<?, W> session,
      final NodeReadOnlyTrx source, final boolean changedByQuery) {
    final Optional<W> held = session.getNodeTrx();
    if (held.isPresent()) {
      if (UNUSED.isBound()) {
        UNUSED.get().remove(held.get());
      }
      align(held.get(), source, changedByQuery);
      return held.get();
    }
    final W opened = session.beginNodeTrx();
    try {
      align(opened, source, true);
    } catch (final RuntimeException | Error failure) {
      WriterRelease.rollbackAndClose(opened, failure);
      throw failure;
    }
    return opened;
  }

  /**
   * Whether a writer holds the content the source of a change reads, perhaps with changes of its own.
   *
   * @param writer the writer the session holds, if any
   * @param source the reader of the item
   * @return {@code false} without a writer
   */
  public static boolean continues(final @Nullable NodeTrx writer, final NodeReadOnlyTrx source) {
    return writer != null && basis(writer, source) == ChangeBasis.CONTINUES;
  }

  /** Whether a writer holds uncommitted changes that start from another revision than a change would. */
  static boolean holdsOtherChanges(final NodeTrx writer, final NodeReadOnlyTrx source) {
    return basis(writer, source) == ChangeBasis.MIXED;
  }

  /** Brings a writer the query has opened to the revision a change starts from, or refuses the change. */
  static void align(final NodeTrx writer, final NodeReadOnlyTrx source) {
    align(writer, source, true);
  }

  private static void align(final NodeTrx writer, final NodeReadOnlyTrx source, final boolean changedByQuery) {
    final ChangeBasis basis = basis(writer, source);
    if (basis == ChangeBasis.CONTINUES) {
      return;
    }
    refuse(basis, source, changedByQuery);
    writer.revertTo(source.getRevisionNumber());
  }

  /**
   * Refuses a further change for a writer that an earlier one was admitted to, unless both start from
   * the same revision.
   */
  static void requireSameStart(final NodeTrx writer, final NodeReadOnlyTrx source) {
    if (basis(writer, source) != ChangeBasis.CONTINUES) {
      throw mixed(source);
    }
  }

  /**
   * Refuses pending updates before the first one is applied, and brings the JSON writers the sessions
   * hold to the revision their updates start from. Takes no writer.
   *
   * <p>
   * An XML writer its caller holds with uncommitted changes of its own keeps them: the updates are
   * applied to what it holds.
   * </p>
   *
   * @param operations the pending updates
   * @param withoutWriter the sessions of their targets that hold no writer
   * @param record what the evaluation has read and changed
   * @throws QueryException as {@link #admit} does
   */
  static void prepare(final List<UpdateOp> operations, final Set<ResourceSession<?, ?>> withoutWriter,
      final EvaluationRecord record) {
    Map<NodeTrx, NodeReadOnlyTrx> starts = null;
    for (final UpdateOp operation : operations) {
      final NodeReadOnlyTrx source = readerOf(operation);
      if (source == null) {
        continue;
      }
      final ResourceSession<?, ?> session = source.getResourceSession();
      final NodeTrx writer = withoutWriter.contains(session)
          ? null
          : session.getNodeTrx().orElse(null);
      requireCurrentReads(source, writer, record);
      if (writer != null) {
        if (starts == null) {
          starts = new IdentityHashMap<>(2);
        }
        requireOneStart(writer, source, starts, record.hasChanged(session));
      }
    }
    if (starts != null) {
      requireNewest(operations, withoutWriter);
      for (final Map.Entry<NodeTrx, NodeReadOnlyTrx> start : starts.entrySet()) {
        if (start.getValue() instanceof JsonNodeReadOnlyTrx source) {
          align(start.getKey(), source, false);
        }
      }
    }
  }

  /** All updates of one held writer start from the same revision. */
  private static void requireOneStart(final NodeTrx writer, final NodeReadOnlyTrx source,
      final Map<NodeTrx, NodeReadOnlyTrx> starts, final boolean changedByQuery) {
    final ChangeBasis basis = basis(writer, source);
    refuse(basis, source, changedByQuery);
    final NodeReadOnlyTrx first = starts.putIfAbsent(writer, source);
    if (first != null && startOf(basis, source) != startOf(basis(writer, first), first)) {
      throw mixed(source);
    }
  }

  private static int startOf(final ChangeBasis basis, final NodeReadOnlyTrx source) {
    return basis == ChangeBasis.CONTINUES
        ? WRITER_CONTENT
        : source.getRevisionNumber();
  }

  /**
   * Refuses a change of a resource the evaluation has read at a revision that another writer has
   * overtaken: what the change writes can be computed from it. Without a writer this only brings the
   * updated item and everything read to one revision; whether that still is the newest one is decided
   * when the writer is taken.
   */
  private static void requireCurrentReads(final NodeReadOnlyTrx source, final @Nullable NodeTrx writer,
      final EvaluationRecord record) {
    if (source.isRevisionRequested()) {
      return;
    }
    final ResourceSession<?, ?> session = source.getResourceSession();
    final int oldest = record.oldest(session);
    if (oldest != Integer.MAX_VALUE && (writer == null
        ? oldest < source.getRevisionNumber()
        : writer.basisFor(oldest, false) == ChangeBasis.OVERTAKEN)) {
      throw conflict(source, oldest);
    }
  }

  /**
   * A held writer stays open on a failure and would keep what was applied to it, so a change of another
   * resource must not be refused after it. Without a held writer a failure releases all that the updates
   * open, and nothing needs to be known before.
   */
  private static void requireNewest(final List<UpdateOp> operations, final Set<ResourceSession<?, ?>> withoutWriter) {
    for (final UpdateOp operation : operations) {
      final NodeReadOnlyTrx source = readerOf(operation);
      if (source == null || source.isRevisionRequested()) {
        continue;
      }
      final ResourceSession<?, ?> session = source.getResourceSession();
      if (withoutWriter.contains(session) && source.getRevisionNumber() < session.getMostRecentRevisionNumber()) {
        throw conflict(source, source.getRevisionNumber());
      }
    }
  }

  /**
   * Asks for the right to change every resource the updates name. A conflict is raised at the first one,
   * and whoever evaluates the query again has to know all of them (REST-228). Who lacks the right is told
   * that, and not which revisions there are.
   */
  static void checkRights(final List<UpdateOp> operations) {
    for (final UpdateOp operation : operations) {
      final NodeReadOnlyTrx source = readerOf(operation);
      if (source != null) {
        ResourceAccessScope.checkWrite(source.getResourceSession());
      }
    }
  }

  private static @Nullable NodeReadOnlyTrx readerOf(final UpdateOp operation) {
    return switch (operation.getTarget()) {
      case JsonDBItem item -> item.getTrx();
      case XmlDBNode node -> node.getTrx();
      case null, default -> null;
    };
  }

  private static ChangeBasis basis(final NodeTrx writer, final NodeReadOnlyTrx source) {
    // An item read through the writer itself is part of what the writer holds.
    return source instanceof NodeTrx
        ? ChangeBasis.CONTINUES
        : writer.basisFor(source.getRevisionNumber(), source.isRevisionRequested());
  }

  private static void refuse(final ChangeBasis basis, final NodeReadOnlyTrx source, final boolean changedByQuery) {
    if (basis == ChangeBasis.OVERTAKEN) {
      throw conflict(source, source.getRevisionNumber());
    }
    if (basis == ChangeBasis.MIXED && (changedByQuery || !source.isRevisionRequested())) {
      throw mixed(source);
    }
  }

  private static RevisionConflictException conflict(final NodeReadOnlyTrx source, final int evaluated) {
    final ResourceConfiguration resource = source.getResourceSession().getResourceConfig();
    return new RevisionConflictException(databaseOf(resource), resource.getName(), evaluated,
        source.getResourceSession().getMostRecentRevisionNumber());
  }

  private static QueryException mixed(final NodeReadOnlyTrx source) {
    final ResourceConfiguration resource = source.getResourceSession().getResourceConfig();
    return new QueryException(SDBFun.ERR_MIXED_REVISIONS,
        "The change of resource '%s' in database '%s' starts from revision %s, but its writer already holds uncommitted changes that start from another revision. Commit or discard those first.",
        resource.getName(), databaseOf(resource), source.getRevisionNumber());
  }

  /** The layout is {@code <database>/<directory of the resources>/<resource>}. */
  static String databaseOf(final ResourceConfiguration resource) {
    return resource.getResource().getParent().getParent().getFileName().toString();
  }
}
