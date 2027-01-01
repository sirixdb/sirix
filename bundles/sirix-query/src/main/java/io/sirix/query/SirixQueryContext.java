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
import io.sirix.api.StorageEngineReader;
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
import it.unimi.dsi.fastutil.ints.IntArraySet;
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
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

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
   * opens. This cleanup does not cover failures during the subsequent automatic commit or clear the
   * pending update list; a caller reusing the context must discard the failed query's pending
   * updates.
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
    // A failed apply must not leave behind a JSON writer it opened: a later query would reuse that
    // writer and commit this query's partial changes. Writers held before the apply stay open.
    final Set<JsonResourceSession> jsonSessionsWithoutWriter = jsonSessionsWithoutWriter(pending.list());
    final List<XmlNodeTrx> xmlWriters;
    try {
      if (hasXmlTargets) {
        xmlWriters = applyXmlUpdates(pending.list());
      } else {
        queryContextDelegate.applyUpdates();
        xmlWriters = Collections.emptyList();
      }
    } catch (final RuntimeException | Error failure) {
      for (final JsonResourceSession session : jsonSessionsWithoutWriter) {
        final Optional<JsonNodeTrx> opened = session.getNodeTrx();
        if (opened.isPresent()) {
          release(opened.get(), failure);
        }
      }
      clearRolledBackJsonTargets(pending.list(), jsonSessionsWithoutWriter);
      throw failure;
    }

    if (commitStrategy == CommitStrategy.AUTO) {
      final List<UpdateOp> updateList = queryContextDelegate.getUpdateList() == null
          ? Collections.emptyList()
          : queryContextDelegate.getUpdateList().list();

      if (!updateList.isEmpty()) {
        commitJsonTrx(updateList);
        commitXmlTrx(xmlWriters);
        updateList.clear();
      }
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
        config = item.getTrx().getResourceSession().getResourceConfig();
      } else if (operation.getTarget() instanceof final XmlDBNode node) {
        config = node.getTrx().getResourceSession().getResourceConfig();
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
  private List<XmlNodeTrx> applyXmlUpdates(final List<UpdateOp> operations) {
    final List<XmlNodeTrx> writers = new ArrayList<>(1);
    final List<XmlNodeTrx> createdWriters = new ArrayList<>(1);
    Throwable failed = null;
    final Map<XmlResourceId, XmlNodeTrx> suppliedWriters = HashMap.newHashMap(1);
    final Map<XmlResourceId, XmlNodeTrx> writersByResource = HashMap.newHashMap(1);
    final List<UpdateOp> originals = new ArrayList<>(operations);
    try {
      collectSuppliedXmlWriters(originals, suppliedWriters);
      beginXmlWriters(originals, suppliedWriters, writersByResource, writers, createdWriters);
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

  private static void collectSuppliedXmlWriters(final List<UpdateOp> originals,
      final Map<XmlResourceId, XmlNodeTrx> suppliedWriters) {
    for (final UpdateOp operation : originals) {
      if (operation.getTarget() instanceof XmlDBNode source) {
        final XmlNodeReadOnlyTrx reader = source.getTrx();
        final XmlNodeTrx writer = reader.getResourceSession().getNodeTrx().orElse(null);
        if (writer != null) {
          suppliedWriters.putIfAbsent(XmlResourceId.of(reader), writer);
        }
      }
    }
  }

  private static void beginXmlWriters(final List<UpdateOp> originals,
      final Map<XmlResourceId, XmlNodeTrx> suppliedWriters, final Map<XmlResourceId, XmlNodeTrx> writersByResource,
      final List<XmlNodeTrx> writers, final List<XmlNodeTrx> createdWriters) {
    for (final UpdateOp operation : originals) {
      if (operation.getTarget() instanceof XmlDBNode source) {
        final XmlNodeReadOnlyTrx reader = source.getTrx();
        final XmlResourceSession session = reader.getResourceSession();
        final XmlResourceId resource = XmlResourceId.of(reader);
        if (!writersByResource.containsKey(resource)) {
          final XmlNodeTrx supplied = suppliedWriters.get(resource);
          final boolean created = supplied == null;
          final XmlNodeTrx writer = supplied == null
              ? session.beginNodeTrx()
              : supplied;
          if (created) {
            createdWriters.add(writer);
          }
          writer.beginAtomicOperation();
          writers.add(writer);
          writersByResource.put(resource, writer);
          if (created && reader.getRevisionNumber() < session.getMostRecentRevisionNumber()) {
            writer.revertTo(reader.getRevisionNumber());
          }
        }
      }
    }
  }

  private static void bindXmlUpdateTargets(final List<UpdateOp> originals, final List<UpdateOp> operations,
      final Map<XmlResourceId, XmlNodeTrx> writersByResource) {
    for (int i = 0; i < originals.size(); i++) {
      final UpdateOp operation = originals.get(i);
      if (operation.getTarget() instanceof XmlDBNode source) {
        final XmlNodeTrx writer = requireNonNull(writersByResource.get(XmlResourceId.of(source.getTrx())));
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
        release(writer, failed);
      }
    }
  }

  /**
   * Rolls back and closes a writer opened by a failed update application. A failure to release is
   * attached to the original failure, which stays the one reported.
   */
  private static void release(final NodeTrx writer, final Throwable failure) {
    try {
      writer.rollback();
    } catch (final RuntimeException releaseFailure) {
      // A refused rollback (spec: TXN-705: the commit outcome is unknown) must not leave the writer
      // open on its session.
      failure.addSuppressed(releaseFailure);
    }
    try {
      writer.close();
    } catch (final RuntimeException releaseFailure) {
      failure.addSuppressed(releaseFailure);
    }
  }

  /** The distinct sessions of JSON update targets that hold no writer before the updates apply. */
  private static Set<JsonResourceSession> jsonSessionsWithoutWriter(final List<UpdateOp> operations) {
    // Identity set: one entry per session however many operations target it.
    final Set<JsonResourceSession> sessions = Collections.newSetFromMap(new IdentityHashMap<>(2));
    for (final UpdateOp operation : operations) {
      if (operation.getTarget() instanceof JsonDBItem item) {
        final JsonResourceSession session = item.getTrxUnpositioned().getResourceSession();
        if (session.getNodeTrx().isEmpty()) {
          sessions.add(session);
        }
      }
    }
    return sessions;
  }

  private static void clearRolledBackJsonTargets(final List<UpdateOp> operations,
      final Set<JsonResourceSession> sessions) {
    for (final UpdateOp operation : operations) {
      if (operation.getTarget() instanceof JsonDBObject target && sessions.contains(target.getResourceSession())) {
        target.clearMemo();
      }
    }
  }

  private record XmlResourceId(long databaseId, long resourceId) {
    private static XmlResourceId of(final XmlNodeReadOnlyTrx reader) {
      final ResourceConfiguration configuration = reader.getResourceSession().getResourceConfig();
      return new XmlResourceId(configuration.getDatabaseId(), configuration.getID());
    }
  }

  private void commitXmlTrx(final List<XmlNodeTrx> writers) {
    for (final XmlNodeTrx writer : writers) {
      writer.commit(commitMessage, commitTimestamp);
      invalidateStatisticsForResource(writer);
      writer.close();
    }
  }

  private void commitJsonTrx(List<UpdateOp> updateList) {
    final Function<Sequence, Optional<JsonNodeTrx>> mapDBNodeToWtx = sequence -> {
      if (sequence instanceof JsonDBItem jsonItem) {
        return jsonItem.getTrxUnpositioned().getResourceSession().getNodeTrx();
      }
      return Optional.empty();
    };

    final var trxIDs = new IntArraySet();

    updateList.stream()
              .map(UpdateOp::getTarget)
              .map(mapDBNodeToWtx)
              .flatMap(Optional::stream)
              .filter(trx -> trxIDs.add(trx.getId()))
              .toList()
              .forEach(trx -> {
                trx.commit(commitMessage, commitTimestamp);
                invalidateStatisticsForResource(trx);
                trx.close();
              });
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
    return queryContextDelegate.resolve(name);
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
    return queryContextDelegate.getContextItem();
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
