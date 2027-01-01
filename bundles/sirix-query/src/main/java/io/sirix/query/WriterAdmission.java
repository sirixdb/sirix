package io.sirix.query;

import io.brackit.query.QueryException;
import io.brackit.query.update.op.UpdateOp;
import io.sirix.access.ResourceAccessScope;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.ChangeBasis;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.query.function.sdb.SDBFun;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.node.XmlDBNode;
import org.jspecify.annotations.Nullable;

import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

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

  private WriterAdmission() {
    throw new AssertionError();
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
    final Optional<W> held = session.getNodeTrx();
    if (held.isPresent()) {
      align(held.get(), source);
      return held.get();
    }
    final W opened = session.beginNodeTrx();
    try {
      align(opened, source);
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

  /** Brings a writer to the revision a change starts from, or refuses the change. */
  static void align(final NodeTrx writer, final NodeReadOnlyTrx source) {
    final ChangeBasis basis = basis(writer, source);
    if (basis == ChangeBasis.CONTINUES) {
      return;
    }
    refuse(basis, source);
    writer.revertTo(source.getRevisionNumber());
  }

  /**
   * Refuses a further change for a writer that an earlier one was admitted to, unless both start from
   * the same revision.
   */
  static void requireSameStart(final NodeTrx writer, final NodeReadOnlyTrx source) {
    final ChangeBasis basis = basis(writer, source);
    refuse(basis, source);
    if (basis != ChangeBasis.CONTINUES) {
      throw mixed(source);
    }
  }

  /**
   * Refuses pending updates before the first one is applied, if a session holds a writer: it stays
   * open on a failure and would keep what was applied to it. Without such a writer nothing is checked,
   * because a failure releases every writer the updates open. Takes no writer and changes none.
   *
   * @param operations the pending updates
   * @throws QueryException as {@link #admit} does
   */
  static void checkHeldWriters(final List<UpdateOp> operations) {
    Map<NodeTrx, Integer> starts = null;
    for (final UpdateOp operation : operations) {
      final NodeReadOnlyTrx source = readerOf(operation);
      final NodeTrx writer = source == null
          ? null
          : source.getResourceSession().getNodeTrx().orElse(null);
      if (writer == null) {
        continue;
      }
      final ChangeBasis basis = basis(writer, source);
      refuse(basis, source);
      final int start = basis == ChangeBasis.REVERTS
          ? source.getRevisionNumber()
          : WRITER_CONTENT;
      if (starts == null) {
        starts = new IdentityHashMap<>(2);
      }
      final Integer earlier = starts.putIfAbsent(writer, start);
      if (earlier != null && earlier != start) {
        throw mixed(source);
      }
    }
    if (starts != null) {
      checkSourcesWithoutWriter(operations);
    }
  }

  private static void checkSourcesWithoutWriter(final List<UpdateOp> operations) {
    for (final UpdateOp operation : operations) {
      final NodeReadOnlyTrx source = readerOf(operation);
      if (source == null || source.isRevisionRequested()) {
        continue;
      }
      final ResourceSession<?, ?> session = source.getResourceSession();
      if (session.getNodeTrx().isEmpty() && source.getRevisionNumber() < session.getMostRecentRevisionNumber()) {
        // The right to write comes first, as it does when the writer is taken.
        ResourceAccessScope.checkWrite(session);
        throw conflict(source);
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

  private static void refuse(final ChangeBasis basis, final NodeReadOnlyTrx source) {
    if (basis == ChangeBasis.OVERTAKEN) {
      throw conflict(source);
    }
    if (basis == ChangeBasis.MIXED) {
      throw mixed(source);
    }
  }

  private static RevisionConflictException conflict(final NodeReadOnlyTrx source) {
    final ResourceConfiguration resource = source.getResourceSession().getResourceConfig();
    return new RevisionConflictException(databaseOf(resource), resource.getName(), source.getRevisionNumber(),
        source.getResourceSession().getMostRecentRevisionNumber());
  }

  private static QueryException mixed(final NodeReadOnlyTrx source) {
    final ResourceConfiguration resource = source.getResourceSession().getResourceConfig();
    return new QueryException(SDBFun.ERR_MIXED_REVISIONS,
        "The change of resource '%s' in database '%s' starts from revision %s, but its writer already holds uncommitted changes that start from another revision. Commit or discard those first.",
        resource.getName(), databaseOf(resource), source.getRevisionNumber());
  }

  /** The layout is {@code <database>/<directory of the resources>/<resource>}. */
  private static String databaseOf(final ResourceConfiguration resource) {
    return resource.getResource().getParent().getParent().getFileName().toString();
  }
}
