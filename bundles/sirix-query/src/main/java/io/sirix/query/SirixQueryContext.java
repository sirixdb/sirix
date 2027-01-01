package io.sirix.query;

import io.brackit.query.BrackitQueryContext;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.AbstractTimeInstant;
import io.brackit.query.atomic.AnyURI;
import io.brackit.query.atomic.DTD;
import io.brackit.query.atomic.Date;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Time;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.JsonCollection;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.jdm.node.NodeCollection;
import io.brackit.query.jdm.node.NodeFactory;
import io.brackit.query.jdm.type.ItemType;
import io.brackit.query.update.UpdateList;
import io.brackit.query.update.op.InsertAttributesOp;
import io.brackit.query.update.op.RenameOp;
import io.brackit.query.update.op.ReplaceNodeOp;
import io.brackit.query.update.op.UpdateOp;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap;
import java.util.IdentityHashMap;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.query.PartialCommitException.CommittedResource;
import io.sirix.query.compiler.optimizer.PlanCache;
import io.sirix.query.compiler.optimizer.stats.StatisticsCatalog;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonDBObject;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.json.JsonItemPaths;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBNode;
import io.sirix.query.node.XmlDBStore;
import io.sirix.query.node.XmlNodeFactory;
import io.sirix.utils.CommitTimestamps;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * Query context for Sirix.
 *
 * @author Johannes
 */
public final class SirixQueryContext implements QueryContext, AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(SirixQueryContext.class);

  /**
   * Commit strategies.
   */
  public enum CommitStrategy {
    /**
     * Automatically commit.
     */
    AUTO,

    /**
     * Explicitly commit (not within the applyUpdates-method).
     */
    EXPLICIT
  }

  /**
   * The commit strategy.
   */
  private final CommitStrategy commitStrategy;
  private boolean evaluationUpdatesDeferred;

  /**
   * The query context delegate.
   */
  /** It has no state. */
  static final XmlNodeFactory NODE_FACTORY = new XmlNodeFactory();

  private final QueryContext queryContextDelegate;

  /**
   * The node store (XML store).
   */
  private final XmlDBStore xmlStore;

  /**
   * The json item store.
   */
  private final JsonDBStore jsonStore;

  /**
   * The commit message if any.
   */
  private final String commitMessage;

  /**
   * The commit timestamp if any.
   */
  private final Instant commitTimestamp;

  private @Nullable DateTime dateTime;

  private @Nullable Date date;

  private @Nullable Time time;

  private final IdentityHashMap<JsonResourceSession, RevisionMemo> revisionMemos = new IdentityHashMap<>();
  private final DerivedAggregateReaders aggregateReaders = new DerivedAggregateReaders();
  private final JsonItemPaths jsonItemPaths = new JsonItemPaths();

  /** The paths of stored JSON items as this query asks for them. */
  public JsonItemPaths jsonItemPaths() {
    return jsonItemPaths;
  }

  private final EvaluationRecord evaluationRecord = new EvaluationRecord();

  /** What the current evaluation has read without naming a revision (QRY-814). */
  EvaluationRecord evaluationRecord() {
    return evaluationRecord;
  }

  /** Borrow an exact snapshot for one aggregate evaluation; the context owns its lifetime. */
  public @Nullable StorageEngineReader borrowDerivedAggregateReader(final StorageEngineReader source) {
    return aggregateReaders.borrow(requireNonNull(source));
  }

  /** Borrow a bounded tail view; only the context's coordinating thread owns these readers. */
  public @Nullable DerivedAggregateCatchUp borrowDerivedAggregateCatchUp(final StorageEngineReader source) {
    return aggregateReaders.borrowCatchUp(requireNonNull(source));
  }

  private static final class RevisionMemo {
    private final Object2IntOpenHashMap<Instant> revisions = new Object2IntOpenHashMap<>();
    private int head = -1;
  }

  /** Query-context-local timestamp lookup; a new commit invalidates prior floor resolutions. */
  public synchronized int resolveRevision(final JsonResourceSession session, final Instant instant) {
    requireNonNull(session);
    requireNonNull(instant);
    RevisionMemo memo = revisionMemos.get(session);
    if (memo == null) {
      if (revisionMemos.size() == 256) {
        revisionMemos.clear();
      }
      memo = new RevisionMemo();
      revisionMemos.put(session, memo);
    }
    final int head = session.getMostRecentRevisionNumber();
    if (memo.head != head) {
      memo.revisions.clear();
      memo.head = head;
    }
    final int cached = memo.revisions.getOrDefault(instant, -1);
    if (cached >= 0) {
      return cached;
    }
    final int revision = session.getRevisionNumber(instant);
    // Bound contexts reused by a long-lived client, without retaining compiled-plan state.
    if (memo.revisions.size() == 256) {
      memo.revisions.clear();
    }
    memo.revisions.put(instant, revision);
    return revision;
  }

  public static SirixQueryContext createWithNodeStore(final XmlDBStore nodeStore) {
    return new SirixQueryContext(nodeStore, null, CommitStrategy.AUTO, null, null);
  }

  public static SirixQueryContext createWithNodeStoreAndCommitStrategy(final XmlDBStore nodeStore,
      final CommitStrategy commitStrategy) {
    return new SirixQueryContext(nodeStore, null, commitStrategy, null, null);
  }

  public static SirixQueryContext createWithJsonStore(final JsonDBStore jsonItemStore) {
    return new SirixQueryContext(null, jsonItemStore, CommitStrategy.AUTO, null, null);
  }

  public static SirixQueryContext createWithJsonStoreAndCommitStrategy(final JsonDBStore jsonItemStore,
      final CommitStrategy commitStrategy) {
    return new SirixQueryContext(null, jsonItemStore, commitStrategy, null, null);
  }

  public static SirixQueryContext createWithJsonStoreAndNodeStoreAndCommitStrategy(final XmlDBStore nodeStore,
      final JsonDBStore jsonItemStore, final CommitStrategy commitStrategy) {
    return new SirixQueryContext(nodeStore, jsonItemStore, commitStrategy, null, null);
  }

  public static SirixQueryContext createWithJsonStoreAndNodeStoreAndCommitStrategy(final XmlDBStore nodeStore,
      final JsonDBStore jsonItemStore, final CommitStrategy commitStrategy, final String commitMessage,
      final Instant commitTimestamp) {
    return new SirixQueryContext(nodeStore, jsonItemStore, commitStrategy, commitMessage, commitTimestamp);
  }


  public static SirixQueryContext create() {
    return new SirixQueryContext(null, null, CommitStrategy.AUTO, null, null);
  }

  /**
   * Private constructor.
   *
   * @param nodeStore the database node storage to use
   * @param jsonItemStore the database json item storage to use
   * @param commitStrategy the commit strategy to use
   */
  private SirixQueryContext(final XmlDBStore nodeStore, final JsonDBStore jsonItemStore,
      final CommitStrategy commitStrategy, @Nullable final String commitMessage,
      @Nullable final Instant commitTimestamp) {
    xmlStore = nodeStore == null
        ? BasicXmlDBStore.newBuilder().build()
        : nodeStore;
    jsonStore = jsonItemStore == null
        ? BasicJsonDBStore.newBuilder().build()
        : jsonItemStore;
    queryContextDelegate = new BrackitQueryContext(nodeStore);
    this.commitStrategy = requireNonNull(commitStrategy);
    this.commitMessage = commitMessage;
    this.commitTimestamp = commitTimestamp;
  }

  public void deferEvaluationUpdates() {
    evaluationUpdatesDeferred = true;
  }

  public boolean areEvaluationUpdatesDeferred() {
    return evaluationUpdatesDeferred;
  }

  @Override
  public void setDefaultJsonCollection(JsonCollection<?> defaultJsonCollection) {
    queryContextDelegate.setDefaultJsonCollection(defaultJsonCollection);
  }

  @Override
  public void setDefaultNodeCollection(NodeCollection<?> defaultNodeCollection) {
    queryContextDelegate.setDefaultNodeCollection(defaultNodeCollection);
  }

  /**
   * Applies pending updates using this context's commit strategy. If operation application fails,
   * writers opened by the apply are rolled back and closed; caller-held writers remain open under
   * caller ownership. JSON object targets of rolled-back sessions discard memoized values so retained
   * items read their original committed snapshot. Caller-held XML writers remain rollback-only and
   * must be rolled back before reuse. A runtime release failure is suppressed on the original apply
   * failure. A commit timestamp that the automatic commit could not record is refused before a writer
   * opens. This cleanup does not clear the pending update list; a caller reusing the context must
   * discard the failed query's pending updates.
   *
   * <p>
   * If the automatic commit that follows fails, every writer that holds updates is rolled back and
   * closed, those the caller held included, and the pending updates are discarded (QRY-816).
   * </p>
   *
   * @throws PartialCommitException if the automatic commit failed after it had saved a resource
   */
  @Override
  @SuppressWarnings("java:S3776") // The order of apply, release and commit stays in one place.
  public void applyUpdates() {
    final UpdateList pending = queryContextDelegate.getUpdateList();
    if (pending == null || pending.list().isEmpty()) {
      queryContextDelegate.applyUpdates();
      return;
    }
    if (commitTimestamp != null && commitStrategy == CommitStrategy.AUTO) {
      requireRecordableCommitTimestamp(pending.list());
    }
    boolean hasXmlTargets = false;
    for (final UpdateOp operation : pending.list()) {
      if (operation.getTarget() instanceof XmlDBNode) {
        hasXmlTargets = true;
        break;
      }
    }
    final Set<ResourceSession<?, ?>> withoutWriter = sessionsWithoutWriter(pending.list());
    // A failed apply must not leave behind a writer it opened: a later query would reuse that
    // writer and commit this query's partial changes. Writers held before the apply stay open.
    final List<XmlNodeTrx> xmlWriters;
    try {
      WriterAdmission.prepare(pending.list(), withoutWriter, evaluationRecord);
      final Map<ResourceId, NodeTrx> taken = WriterAdmission.takeInOrder(pending.list(), withoutWriter);
      if (hasXmlTargets) {
        xmlWriters = applyXmlUpdates(pending.list(), taken);
      } else {
        queryContextDelegate.applyUpdates();
        xmlWriters = Collections.emptyList();
      }
      WriterAdmission.giveBackUnused(taken);
    } catch (final RuntimeException | Error failure) {
      for (final ResourceSession<?, ?> session : withoutWriter) {
        final Optional<? extends NodeTrx> opened = session.getNodeTrx();
        if (opened.isPresent()) {
          WriterRelease.rollbackAndClose(opened.get(), failure);
        }
      }
      clearRolledBackJsonTargets(pending.list(), withoutWriter);
      if (failure instanceof RevisionConflictException) {
        WriterAdmission.checkRights(pending.list());
      }
      throw failure;
    }

    if (commitStrategy == CommitStrategy.AUTO) {
      final List<UpdateOp> updateList = queryContextDelegate.getUpdateList() == null
          ? Collections.emptyList()
          : queryContextDelegate.getUpdateList().list();

      if (!updateList.isEmpty()) {
        commitChanges(updateList, xmlWriters);
        updateList.clear();
      }
    } else {
      for (final UpdateOp operation : pending.list()) {
        if (operation.getTarget() instanceof JsonDBItem item) {
          evaluationRecord.changed(item.getTrxUnpositioned().getResourceSession());
        } else if (operation.getTarget() instanceof XmlDBNode node) {
          evaluationRecord.changed(node.getTrxUnpositioned().getResourceSession());
        }
      }
      // The writers hold them now: a nested evaluation or a later query of this context must not apply
      // them once more (QRY-813). The list itself stays as it is for a caller that supplied it.
      queryContextDelegate.setUpdateList(new UpdateList());
    }
  }

  /**
   * Refuse a commit timestamp that the automatic commit could not record, before any writer opens.
   * The commit would refuse it too, but only after the updates are staged, and closing the JSON store
   * then publishes them without the message and at the server's clock although the query failed
   * (REST-223).
   *
   * @throws IllegalArgumentException if the timestamp is in the future or not representable, or if a
   *         resource to update is not configured for custom commit timestamps
   */
  private void requireRecordableCommitTimestamp(final List<UpdateOp> operations) {
    CommitTimestamps.toEpochMicros(commitTimestamp);
    if (commitTimestamp.isAfter(Instant.now())) {
      throw new IllegalArgumentException("commitTimestamp must not be in the future: '" + commitTimestamp + "'");
    }
    for (final UpdateOp operation : operations) {
      final ResourceConfiguration config;
      if (operation.getTarget() instanceof final JsonDBItem item) {
        config = item.getTrxUnpositioned().getResourceSession().getResourceConfig();
      } else if (operation.getTarget() instanceof final XmlDBNode node) {
        config = node.getTrxUnpositioned().getResourceSession().getResourceConfig();
      } else {
        continue;
      }
      if (!config.customCommitTimestamps()) {
        throw new IllegalArgumentException(
            "commitTimestamp: resource '" + config.getName() + "' is not configured for custom commit timestamps.");
      }
    }
  }

  /** Hold every XML writer through operation application and final text normalization. */
  private List<XmlNodeTrx> applyXmlUpdates(final List<UpdateOp> operations, final Map<ResourceId, NodeTrx> taken) {
    final List<XmlNodeTrx> writers = new ArrayList<>(1);
    final List<XmlNodeTrx> createdWriters = new ArrayList<>(1);
    Throwable failed = null;
    final Map<ResourceId, XmlNodeTrx> suppliedWriters = HashMap.newHashMap(1);
    // In the order of the updates, which is the order of the commits.
    final Map<ResourceId, XmlNodeTrx> writersByResource = LinkedHashMap.newLinkedHashMap(1);
    final List<UpdateOp> originals = new ArrayList<>(operations);
    try {
      collectSuppliedXmlWriters(originals, taken, suppliedWriters);
      beginXmlWriters(originals, taken, suppliedWriters, writersByResource, writers, createdWriters);
      bindXmlUpdateTargets(originals, operations, writersByResource);
      applyUpdatesOn(changesNames(operations)
          ? writers
          : List.of());
    } catch (final RuntimeException | Error failure) {
      for (final XmlNodeTrx writer : writers) {
        writer.markRollbackOnly(failure);
      }
      failed = failure;
      throw failure;
    } finally {
      finishXmlUpdates(operations, originals, writers, createdWriters, failed);
    }
    return writers;
  }

  /** Whether two updates can meet in the name of an attribute or in a prefix of one element. */
  private static boolean changesNames(final List<UpdateOp> operations) {
    if (operations.size() > 1) {
      for (final UpdateOp operation : operations) {
        if (operation instanceof RenameOp || operation instanceof InsertAttributesOp
            || operation instanceof ReplaceNodeOp) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Applies the updates. The given writers check the names of an element when all updates are
   * applied: two attributes may exchange their names.
   */
  private void applyUpdatesOn(final List<XmlNodeTrx> checkedAtTheEnd) {
    if (checkedAtTheEnd.isEmpty()) {
      queryContextDelegate.applyUpdates();
    } else {
      final List<XmlNodeTrx> others = checkedAtTheEnd.subList(1, checkedAtTheEnd.size());
      ((InternalXmlNodeTrx) checkedAtTheEnd.getFirst()).applyEditScript(() -> applyUpdatesOn(others));
    }
  }

  private static void collectSuppliedXmlWriters(final List<UpdateOp> originals, final Map<ResourceId, NodeTrx> taken,
      final Map<ResourceId, XmlNodeTrx> suppliedWriters) {
    for (final UpdateOp operation : originals) {
      if (operation.getTarget() instanceof XmlDBNode source) {
        final XmlNodeReadOnlyTrx reader = source.getTrxUnpositioned();
        final XmlNodeTrx writer = reader.getResourceSession().getNodeTrx().orElse(null);
        if (writer != null) {
          final ResourceId resource = ResourceId.of(reader.getResourceSession());
          if (taken.get(resource) != writer) {
            suppliedWriters.putIfAbsent(resource, writer);
          }
        }
      }
    }
  }

  private static void beginXmlWriters(final List<UpdateOp> originals, final Map<ResourceId, NodeTrx> taken,
      final Map<ResourceId, XmlNodeTrx> suppliedWriters, final Map<ResourceId, XmlNodeTrx> writersByResource,
      final List<XmlNodeTrx> writers, final List<XmlNodeTrx> createdWriters) {
    // Every update is admitted before the first one is applied, and before a writer is marked
    // (QRY-814).
    for (final UpdateOp operation : originals) {
      if (operation.getTarget() instanceof XmlDBNode source) {
        final XmlNodeReadOnlyTrx reader = source.getTrxUnpositioned();
        final ResourceId resource = ResourceId.of(reader.getResourceSession());
        XmlNodeTrx writer = writersByResource.get(resource);
        if (writer == null) {
          writer = suppliedWriters.get(resource);
          final boolean supplied = writer != null;
          if (!supplied) {
            writer = taken.get(resource) instanceof XmlNodeTrx open
                ? open
                : reader.getResourceSession().beginNodeTrx();
            createdWriters.add(writer);
          }
          writersByResource.put(resource, writer);
          if (!supplied || !WriterAdmission.holdsOtherChanges(writer, reader)) {
            WriterAdmission.align(writer, reader);
          }
        } else if (!suppliedWriters.containsKey(resource)) {
          // Nothing is applied yet, so the writer does not know that it is bound to a revision.
          WriterAdmission.requireSameStart(writer, reader);
        }
      }
    }
    for (final XmlNodeTrx writer : writersByResource.values()) {
      writer.beginAtomicOperation();
      writers.add(writer);
    }
  }

  private static void bindXmlUpdateTargets(final List<UpdateOp> originals, final List<UpdateOp> operations,
      final Map<ResourceId, XmlNodeTrx> writersByResource) {
    for (int i = 0; i < originals.size(); i++) {
      final UpdateOp operation = originals.get(i);
      if (operation.getTarget() instanceof XmlDBNode source) {
        final ResourceId resource = ResourceId.of(source.getTrxUnpositioned().getResourceSession());
        final XmlNodeTrx writer = requireNonNull(writersByResource.get(resource));
        operations.set(i, StoredXmlUpdate.on(operation, writer));
      }
    }
  }

  private static void finishXmlUpdates(final List<UpdateOp> operations, final List<UpdateOp> originals,
      final List<XmlNodeTrx> writers, final List<XmlNodeTrx> createdWriters, final @Nullable Throwable failed) {
    // Keep original snapshot identities and targets available to the caller after application.
    operations.clear();
    operations.addAll(originals);
    for (int i = writers.size() - 1; i >= 0; i--) {
      writers.get(i).endAtomicOperation();
    }
    // A rollback-only writer left on the session would refuse every later update of the
    // resource. Release the writers this apply opened; supplied writers stay with their owner.
    if (failed != null) {
      for (final XmlNodeTrx writer : createdWriters) {
        WriterRelease.rollbackAndClose(writer, failed);
      }
    }
  }

  /** The distinct sessions of update targets that hold no writer before the updates apply. */
  private static Set<ResourceSession<?, ?>> sessionsWithoutWriter(final List<UpdateOp> operations) {
    // Identity set: one entry per session however many operations target it.
    final Set<ResourceSession<?, ?>> sessions = Collections.newSetFromMap(new IdentityHashMap<>(2));
    ResourceSession<?, ?> previous = null;
    for (final UpdateOp operation : operations) {
      final ResourceSession<?, ?> session = switch (operation.getTarget()) {
        case JsonDBItem item -> item.getTrxUnpositioned().getResourceSession();
        case XmlDBNode node -> node.getTrxUnpositioned().getResourceSession();
        case null, default -> null;
      };
      if (session != null && session != previous && session.getNodeTrx().isEmpty()) {
        sessions.add(session);
      }
      previous = session;
    }
    return sessions;
  }

  private static void clearRolledBackJsonTargets(final List<UpdateOp> operations,
      final Set<ResourceSession<?, ?>> sessions) {
    for (final UpdateOp operation : operations) {
      if (operation.getTarget() instanceof JsonDBObject target && sessions.contains(target.getResourceSession())) {
        target.clearMemo();
      }
    }
  }

  /** Saves every resource the updates changed, one after the other (QRY-812). */
  private void commitChanges(final List<UpdateOp> updateList, final List<XmlNodeTrx> xmlWriters) {
    final List<SavedResource> committed = new ArrayList<>(1);
    try {
      for (final UpdateOp operation : updateList) {
        // The session has none once it is committed, so a further update of the resource finds none.
        final JsonNodeTrx writer = jsonWriterOf(operation);
        if (writer != null) {
          commit(writer, committed);
        }
      }
      for (final XmlNodeTrx writer : xmlWriters) {
        commit(writer, committed);
      }
    } catch (final RuntimeException | Error failure) {
      final List<String> givenUp = giveUpChanges(updateList, xmlWriters, committed, failure);
      // Applied once more, they would change twice what is saved.
      queryContextDelegate.setUpdateList(new UpdateList());
      if (committed.isEmpty()) {
        throw failure;
      }
      final List<CommittedResource> saved = new ArrayList<>(committed.size());
      for (final SavedResource resource : committed) {
        final ResourceConfiguration settings = resource.session().getResourceConfig();
        saved.add(new CommittedResource(WriterAdmission.databaseOf(settings), settings.getName(), resource.revision()));
      }
      final PartialCommitException report = new PartialCommitException(saved, givenUp, failure);
      if (failure instanceof Error error) {
        error.addSuppressed(report);
        throw error;
      }
      throw report;
    }
  }

  /** What a commit has saved. The names are only needed if a later commit fails. */
  private record SavedResource(ResourceSession<?, ?> session, int revision) {
  }

  private void commit(final NodeTrx writer, final List<SavedResource> committed) {
    writer.commit(commitMessage, commitTimestamp);
    final ResourceSession<?, ?> session = writer.getResourceSession();
    committed.add(new SavedResource(session, session.getMostRecentRevisionNumber()));
    evaluationRecord.committed(session);
    invalidateStatisticsForResource(writer);
    writer.close();
  }

  private static @Nullable JsonNodeTrx jsonWriterOf(final UpdateOp operation) {
    return operation.getTarget() instanceof JsonDBItem item
        ? item.getTrxUnpositioned().getResourceSession().getNodeTrx().orElse(null)
        : null;
  }

  /**
   * Rolls back and closes the writers a failed commit has left open (QRY-816).
   *
   * @return the resources whose changes are given up, as the report of the failure names them
   */
  private static List<String> giveUpChanges(final List<UpdateOp> updateList, final List<XmlNodeTrx> xmlWriters,
      final List<SavedResource> committed, final Throwable failure) {
    final Set<ResourceSession<?, ?>> givenUp = Collections.newSetFromMap(new IdentityHashMap<>());
    final List<String> names = new ArrayList<>();
    for (final UpdateOp operation : updateList) {
      final JsonNodeTrx writer = jsonWriterOf(operation);
      if (writer != null) {
        giveUp(writer, committed, givenUp, names, failure);
      }
    }
    for (final XmlNodeTrx writer : xmlWriters) {
      if (!writer.isClosed()) {
        giveUp(writer, committed, givenUp, names, failure);
      }
    }
    clearRolledBackJsonTargets(updateList, givenUp);
    return names;
  }

  private static void giveUp(final NodeTrx writer, final List<SavedResource> committed,
      final Set<ResourceSession<?, ?>> givenUp, final List<String> names, final Throwable failure) {
    final ResourceSession<?, ?> session = writer.getResourceSession();
    if (!givenUp.add(session)) {
      return;
    }
    WriterRelease.rollbackAndClose(writer, failure);
    for (final SavedResource saved : committed) {
      // Saved, and only its writer could not be closed.
      if (saved.session() == session) {
        return;
      }
    }
    final ResourceConfiguration resource = session.getResourceConfig();
    names.add("resource '" + resource.getName() + "' in database '" + WriterAdmission.databaseOf(resource) + "'");
  }

  /**
   * Invalidate stale statistics and cached plans after a commit. Must never throw — statistics
   * cleanup must not fail the commit.
   */
  private static void invalidateStatisticsForResource(NodeTrx trx) {
    try {
      final var resourceConfig = trx.getResourceSession().getResourceConfig();
      final String resourceName = resourceConfig.getName();
      // Database name is the parent of the 'resources' directory in the resource path
      final var resourcePath = resourceConfig.getResource();
      final String databaseName = resourcePath.getParent().getParent().getFileName().toString();
      StatisticsCatalog.getInstance().invalidate(databaseName, resourceName);
      PlanCache.signalIndexSchemaChange();
    } catch (Exception e) {
      LOG.debug("Statistics invalidation after commit failed: {}", e.getMessage());
    }
  }

  @Override
  public void addPendingUpdate(UpdateOp op) {
    queryContextDelegate.addPendingUpdate(op);
  }

  @Override
  public UpdateList getUpdateList() {
    return queryContextDelegate.getUpdateList();
  }

  @Override
  public void setUpdateList(UpdateList updates) {
    queryContextDelegate.setUpdateList(updates);
  }

  @Override
  public void bind(QNm name, Sequence sequence) {
    queryContextDelegate.bind(name, sequence);
    // A document bound here is the only place a query using `declare variable $doc external` ever
    // names its resource — the query text does not, and no compile-time walk can find it. Recorded
    // so a store-only compile chain can still wire the analytical fast paths; see BoundDocumentHint
    // for why a hint that turns out to name the wrong document costs nothing but the fast path.
    BoundDocumentHint.remember(sequence);
  }

  @Override
  public Sequence resolve(QNm name) throws QueryException {
    return RevisionOrigin.read(this, queryContextDelegate.resolve(name));
  }

  @Override
  public boolean isBound(QNm name) {
    return queryContextDelegate.isBound(name);
  }

  @Override
  public void setContextItem(Item item) {
    queryContextDelegate.setContextItem(item);
  }

  @Override
  public Item getContextItem() {
    return RevisionOrigin.read(this, queryContextDelegate.getContextItem());
  }

  @Override
  public ItemType getItemType() {
    return queryContextDelegate.getItemType();
  }

  @Override
  public Node<?> getDefaultDocument() {
    return queryContextDelegate.getDefaultDocument();
  }

  @Override
  public void setDefaultDocument(Node<?> defaultDocument) {
    queryContextDelegate.setDefaultDocument(defaultDocument);
  }

  @Override
  public NodeCollection<?> getDefaultNodeCollection() {
    return queryContextDelegate.getDefaultNodeCollection();
  }

  @Override
  public JsonCollection<?> getDefaultJsonCollection() {
    return queryContextDelegate.getDefaultJsonCollection();
  }

  /**
   * Drops the instant that {@link #getDateTime()} captured. For a session that runs one query after
   * the other in this context, between two of them; within a query the instant must not change.
   */
  public void forgetDateTime() {
    dateTime = null;
    date = null;
    time = null;
  }

  /** The instant of the query in the implicit timezone, which is UTC on every machine (QRY-943). */
  @Override
  public DateTime getDateTime() {
    if (dateTime == null) {
      final OffsetDateTime now = OffsetDateTime.ofInstant(Instant.now(), ZoneOffset.UTC);
      dateTime = new DateTime((short) now.getYear(), (byte) now.getMonthValue(), (byte) now.getDayOfMonth(),
          (byte) now.getHour(), (byte) now.getMinute(), now.getSecond() * 1_000_000 + now.getNano() / 1_000,
          AbstractTimeInstant.UTC_TIMEZONE);
    }
    return dateTime;
  }

  @Override
  public Date getDate() {
    if (date == null) {
      date = new Date(getDateTime());
    }
    return date;
  }

  @Override
  public Time getTime() {
    if (time == null) {
      time = new Time(getDateTime());
    }
    return time;
  }

  @Override
  public DTD getImplicitTimezone() {
    return AbstractTimeInstant.UTC_TIMEZONE;
  }

  @Override
  public AnyURI getBaseUri() {
    return queryContextDelegate.getBaseUri();
  }

  @Override
  public NodeFactory<?> getNodeFactory() {
    return NODE_FACTORY;
  }

  @Override
  public XmlDBStore getNodeStore() {
    return xmlStore;
  }

  @Override
  public JsonDBStore getJsonItemStore() {
    return jsonStore;
  }

  public String getCommitMessage() {
    return commitMessage;
  }

  @Override
  public void close() {
    synchronized (this) {
      revisionMemos.clear();
    }
    try {
      aggregateReaders.close();
    } finally {
      try {
        xmlStore.close();
      } finally {
        jsonStore.close();
      }
    }
  }
}
