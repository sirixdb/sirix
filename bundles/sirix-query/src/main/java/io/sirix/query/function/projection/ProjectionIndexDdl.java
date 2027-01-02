package io.sirix.query.function.projection;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Type;
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.path.Path;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.Indexes;
import io.sirix.index.ProjectionSortedSpec;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.query.MutationAuthorization;
import io.sirix.query.function.jn.index.IndexDdl;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Creating, finding and dropping projection indexes, for JSON and XML alike. The functions
 * {@code jn:create-projection-index} and {@code xn:create-projection-index}, and their
 * {@code find-} and {@code drop-} siblings, differ only in their {@link ProjectionDialect}.
 */
public final class ProjectionIndexDdl {

  private ProjectionIndexDdl() {}

  /**
   * Create a projection index, or return the definition of one with the same shape.
   *
   * @param args the document, the record path, the field paths and, optionally, types and sort
   *        columns
   */
  public static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> Sequence create(
      final ProjectionDialect<R, W> dialect, final StaticContext context, final QueryContext ctx,
      final Sequence[] args) {
    if (args.length < 3 || args.length > 5) {
      throw new QueryException(new QNm("No valid arguments specified!"));
    }
    final Item document = (Item) args[0];
    final ResourceSession<R, W> session = dialect.session(document);
    MutationAuthorization.requireWritable(ctx, document);
    if (!session.getResourceConfig().withPathSummary) {
      throw new QueryException(
          new QNm(dialect.functionPrefix() + ":create-projection-index requires a resource created with a path summary "
              + "(buildPathSummary=true) — the projection builder resolves its paths through it."));
    }

    final Path<QNm> rootPath = dialect.path(context, ((Str) args[1]).stringValue());
    final List<String> declaredFields = new ArrayList<>();
    final List<Path<QNm>> fieldPaths = new ArrayList<>();
    forEachString(args[2], value -> {
      declaredFields.add(value);
      fieldPaths.add(dialect.path(context, value));
    });
    dialect.requireFields(declaredFields, fieldPaths);
    if (fieldPaths.isEmpty()) {
      throw new QueryException(new QNm("At least one projected field path is required."));
    }
    final int revision = dialect.trx(document).getRevisionNumber();
    final List<Type> fieldTypes;
    if (args.length >= 4 && args[3] != null) {
      fieldTypes = new ArrayList<>(fieldPaths.size());
      forEachString(args[3], value -> fieldTypes.add(mapType(value)));
      if (fieldTypes.size() != fieldPaths.size()) {
        throw new QueryException(
            new QNm("Field/type count mismatch: " + fieldPaths.size() + " fields vs " + fieldTypes.size() + " types."));
      }
    } else {
      fieldTypes = dialect.defaultTypes(session, revision, fieldPaths);
    }

    final ProjectionSortedSpec sortedSpec = args.length == 5 && args[4] != null
        ? sortedSpec(dialect, context, args[4], fieldPaths, fieldTypes)
        : null;

    // The resource's index catalogue is the durable source of truth for
    // which projections exist — same lifecycle as PATH/CAS/NAME indexes.
    // When the session holds an open write transaction, its controller's
    // catalogue is the current one (it sees defs catalogued earlier in the
    // same uncommitted transaction); otherwise the read-side controller of
    // the document's revision is.
    final Optional<W> openWtx = session.getNodeTrx();
    final IndexController<R, W> controller = openWtx.isPresent()
        ? session.getWtxIndexController(openWtx.get().getRevisionNumber())
        : session.getRtxIndexController(revision);
    final IndexDef existingDef = (sortedSpec == null
        ? controller.getIndexes().findProjectionIndex(rootPath, fieldPaths, fieldTypes)
        : controller.getIndexes().findProjectionIndex(rootPath, fieldPaths, fieldTypes, sortedSpec)).orElse(null);
    if (existingDef != null) {
      // Probe through an open transaction's own writer so an index created earlier in this
      // transaction is visible. Otherwise use the committed, revision-scoped catalogue path. Both
      // are read-only: an unusable populated tree must never become an initializer target.
      final boolean usable = openWtx.isPresent()
          ? ProjectionIndexCatalog.loadUncommitted(openWtx.get().getStorageEngineWriter(), existingDef) != null
          : ProjectionIndexCatalog.load(session, revision, existingDef) != null;
      if (usable) {
        return existingDef.materialize();
      }
      throw new QueryException(new QNm("Projection index " + existingDef.getID()
          + " is catalogued but its store is missing, stale, or unreadable. It cannot be rebuilt in place. "
          + "Drop the definition, commit that change, and create the projection again; the replacement uses "
          + "a new, empty projection tree."));
    }

    // New projection — catalogued, built and persisted through the index
    // controller, like the other index families.
    return build(dialect, session, revision, rootPath, fieldPaths, fieldTypes, sortedSpec).materialize();
  }

  /**
   * The number of the first projection index with the given record and field paths, or -1. Declared
   * types and sort columns are not part of the question.
   */
  public static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> Sequence find(
      final ProjectionDialect<R, W> dialect, final StaticContext context, final Sequence[] args) {
    if (args.length != 3) {
      throw new QueryException(new QNm("No valid arguments specified!"));
    }
    final Item document = (Item) args[0];
    final IndexController<R, W> controller =
        dialect.session(document).getRtxIndexController(dialect.trx(document).getRevisionNumber());
    final Path<QNm> rootPath = dialect.path(context, ((Str) args[1]).stringValue());
    final List<Path<QNm>> fieldPaths = new ArrayList<>();
    forEachString(args[2], value -> fieldPaths.add(dialect.path(context, value)));
    return controller.getIndexes()
                     .findProjectionIndex(rootPath, fieldPaths, null)
                     .map(IndexDef::getID)
                     .map(Int32::new)
                     .orElse(new Int32(-1));
  }

  /** Drop all projection indexes, or the one with the given number, and return the document. */
  public static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> Sequence drop(
      final ProjectionDialect<R, W> dialect, final QueryContext ctx, final Sequence[] args) {
    if (args.length != 1 && args.length != 2) {
      throw new QueryException(new QNm("No valid arguments specified!"));
    }

    final Item document = (Item) args[0];
    final R rtx = dialect.trx(document);
    final ResourceSession<R, W> resourceSession = dialect.session(document);
    MutationAuthorization.requireWritable(ctx, document);

    final Optional<W> optionalWriteTrx = resourceSession.getNodeTrx();
    if (optionalWriteTrx.isPresent()) {
      optionalWriteTrx.get().awaitPendingAsyncCommit();
    }
    final int revision = rtx.getRevisionNumber();
    final IndexController<R, W> catalogue = IndexDdl.usesWriter(rtx, optionalWriteTrx.orElse(null))
        ? resourceSession.getWtxIndexController(optionalWriteTrx.get().getRevisionNumber())
        : resourceSession.getRtxIndexController(revision);
    final Indexes indexes = catalogue.getIndexes();
    final Integer requestedId = args.length == 2 && args[1] != null
        ? ((Int32) args[1]).intValue()
        : null;
    final Set<IndexDef> toDrop = new LinkedHashSet<>();
    for (final IndexDef indexDef : indexes.getIndexDefs()) {
      if (indexDef.getType() == IndexType.PROJECTION && (requestedId == null || indexDef.getID() == requestedId)) {
        toDrop.add(indexDef);
      }
    }
    if (requestedId != null && toDrop.isEmpty()) {
      throw new QueryException(new QNm("No PROJECTION index with id " + requestedId + " found on the resource."));
    }
    if (toDrop.isEmpty()) {
      return document;
    }
    // A wtx we OPEN here is ours to close on failure; success leaves it open for the caller's
    // commit. One the session already holds belongs to the caller and must survive this function.
    // Everything below therefore runs inside a try/finally — a throw that stranded a freshly-begun
    // wtx would hold the resource's single writer permit for the rest of the session, so the next
    // write of any kind blocks or fails.
    final boolean wtxIsOurs = optionalWriteTrx.isEmpty();
    final W wtx = optionalWriteTrx.orElseGet(resourceSession::beginNodeTrx);
    boolean succeeded = false;
    try {
      wtx.awaitPendingAsyncCommit();
      if (!IndexDdl.usesWriter(rtx, wtx)) {
        wtx.revertTo(revision);
      }
      final IndexController<R, W> controller = resourceSession.getWtxIndexController(wtx.getRevisionNumber());
      controller.dropIndexes(toDrop, wtx);
      succeeded = true;
    } finally {
      if (wtxIsOurs && !succeeded) {
        wtx.close();
      }
    }
    return document;
  }

  /**
   * The sort-column declaration: each entry must name a distinct declared field path of a sortable
   * type. Validated before any write transaction is begun, reused or reverted.
   */
  private static @Nullable ProjectionSortedSpec sortedSpec(final ProjectionDialect<?, ?> dialect,
      final StaticContext context, final Sequence sortColumns, final List<Path<QNm>> fieldPaths,
      final List<Type> fieldTypes) {
    final List<Integer> keyColumns = new ArrayList<>(fieldPaths.size());
    forEachString(sortColumns, value -> {
      final Path<QNm> sortPath = dialect.path(context, value);
      int column = -1;
      for (int i = 0; i < fieldPaths.size(); i++) {
        if (dialect.samePath(fieldPaths.get(i), sortPath)) {
          column = i;
          break;
        }
      }
      if (column < 0) {
        throw new QueryException(new QNm("Sort column '" + value + "' is not one of the projected field paths."));
      }
      if (keyColumns.contains(column)) {
        throw new QueryException(new QNm("Sort column '" + value + "' is declared twice."));
      }
      keyColumns.add(column);
    });
    if (keyColumns.isEmpty()) {
      return null;
    }
    final ProjectionSortedSpec spec = new ProjectionSortedSpec(keyColumns);
    try {
      spec.validate(fieldPaths, fieldTypes);
    } catch (final IllegalArgumentException unsupported) {
      throw new QueryException(new QNm("Unsupported sort column: " + unsupported.getMessage()));
    }
    return spec;
  }

  /**
   * Build, catalogue and persist the projection through the {@code IndexController} — the same
   * lifecycle entry point the sibling index-creation functions use. Mirrors
   * {@code jn:create-path-index} exactly: the session's write transaction is reused when open
   * (beginning a second would throw), begun otherwise; a document bound to an OLDER revision reverts
   * the transaction to that revision first; and nothing is committed here — the caller's
   * {@code sdb:commit($doc)} persists catalogue and payloads atomically. Query-side visibility comes
   * from the revision-scoped catalog after commit, so uncommitted or rolled-back builds are never
   * observable elsewhere.
   *
   * @return the definition that was built
   */
  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> IndexDef build(
      final ProjectionDialect<R, W> dialect, final ResourceSession<R, W> session, final int revision,
      final Path<QNm> rootPath, final List<Path<QNm>> fieldPaths, final List<Type> fieldTypes,
      final @Nullable ProjectionSortedSpec sortedSpec) {
    // Validate BEFORE touching any write transaction: a rejected creation
    // must neither leak a freshly-begun wtx (single-writer permit!) nor
    // have already discarded a reused transaction's uncommitted changes via
    // revertTo. The document's revision is exactly the state the build will
    // run over after the revert, so the committed path summary of that
    // revision is the right validation view.
    dialect.requireBuildable(session, revision, rootPath, fieldPaths, fieldTypes);
    final Optional<W> existingWtx = session.getNodeTrx();
    // Validation above cannot cover the BUILD itself: createIndexes walks the resource and writes
    // the columns, so it can still fail on I/O, a codec error or allocator pressure. A wtx WE began
    // must not survive that — it holds the resource's single writer permit, and a stranded one
    // blocks or fails every later write for the session's life. One the session already held stays
    // open: it is the caller's, and its uncommitted work is not ours to discard.
    final boolean wtxIsOurs = existingWtx.isEmpty();
    final W wtx = existingWtx.orElseGet(session::beginNodeTrx);
    boolean handedToCaller = false;
    try {
      if (revision < session.getMostRecentRevisionNumber()) {
        wtx.revertTo(revision);
      }
      final IndexController<R, W> wtxController = session.getWtxIndexController(wtx.getRevisionNumber());
      final var storageEngineWriter = wtx.getStorageEngineWriter();
      final int indexNumber =
          storageEngineWriter.getProjectionIndexPage(storageEngineWriter.getActualRevisionRootPage())
                             .nextUnallocatedIndex();
      if (wtxController.getIndexes().getIndexDef(indexNumber, IndexType.PROJECTION) != null) {
        throw new IllegalStateException("Projection catalogue contains definition " + indexNumber
            + " without an initialized physical tree; refusing to reuse its id");
      }
      final IndexDef def = sortedSpec == null
          ? IndexDefs.createProjectionIdxDef(rootPath, fieldPaths, fieldTypes, indexNumber, dialect.dbType())
          : IndexDefs.createProjectionIdxDef(rootPath, fieldPaths, fieldTypes, indexNumber, dialect.dbType(),
              sortedSpec);
      wtxController.createIndexes(Set.of(def), wtx);
      // The built columns are uncommitted and the caller commits them, so from here a wtx we opened
      // is deliberately left open — closing it would throw the build away.
      handedToCaller = true;
      return def;
    } finally {
      if (wtxIsOurs && !handedToCaller) {
        wtx.close();
      }
    }
  }

  private static void forEachString(final Sequence sequence, final Consumer<String> consumer) {
    if (sequence == null) {
      return; // the empty sequence
    }
    final Iter it = sequence.iterate();
    Item next = it.next();
    while (next != null) {
      consumer.accept(((Str) next.atomize()).stringValue());
      next = it.next();
    }
  }

  private static Type mapType(final String type) {
    return switch (type.toLowerCase(Locale.ROOT)) {
      case "long", "integer", "int" -> Type.LON;
      case "double", "float" -> Type.DBL;
      case "decimal", "dec" -> Type.DEC;
      case "boolean", "bool" -> Type.BOOL;
      case "string", "str" -> Type.STR;
      // Temporal input validation and text reconstruction are owned by ProjectionTemporalCodec.
      case "timestamp", "datetime" -> Type.DATI;
      case "date" -> Type.DATE;
      default -> throw new QueryException(new QNm("Unsupported projection column type '" + type
          + "' — use long (integer/int), double "
          + "(float), decimal (dec), boolean (bool), string (str), timestamp (datetime) or date. "
          + "Double/decimal columns " + "store exact doubles in an order-preserving encoding; decimals that are not "
          + "exactly representable as doubles mark the column not-value-exact and value-exact "
          + "consumers decline it (fail-closed)."));
    };
  }
}
