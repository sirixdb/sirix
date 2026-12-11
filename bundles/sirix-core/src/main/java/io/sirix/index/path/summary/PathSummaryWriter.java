package io.sirix.index.path.summary;

import io.sirix.access.Utils;
import io.sirix.access.trx.node.DescendantCountMaintenance;
import io.sirix.access.trx.node.NodeFactory;
import io.sirix.api.Axis;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.axis.ChildAxis;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.LevelOrderAxis;
import io.sirix.axis.PostOrderAxis;
import io.sirix.axis.filter.FilterAxis;
import io.sirix.axis.filter.PathKindFilter;
import io.sirix.axis.filter.PathNameFilter;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.immutable.xml.ImmutableElement;
import io.sirix.node.interfaces.DataRecord;
import org.jspecify.annotations.Nullable;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.settings.Fixed;
import io.brackit.query.atomic.QNm;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import io.sirix.node.json.ArrayNode;

import java.util.ArrayDeque;

import static java.util.Objects.requireNonNull;

/**
 * Path summary writer organizing the path classes of a resource.
 *
 * @author Johannes Lichtenberger, University of Konstanz
 */
public final class PathSummaryWriter<R extends NodeCursor & NodeReadOnlyTrx>
    extends AbstractForwardingPathSummaryReader {

  /**
   * Operation type to determine behavior of path summary updates during renames and subtree moves.
   */
  public enum OPType {
    /**
     * Move from and to is on the same level (before and after the move, the node has the same parent).
     */
    MOVED_ON_SAME_LEVEL,

    /**
     * Move from and to is not on the same level (before and after the move, the node has a different
     * parent).
     */
    MOVED,

    /**
     * A new {@link QNm} is set.
     */
    SETNAME,
  }

  /**
   * Determines if a path subtree must be deleted or not.
   */
  private enum RemoveSubtreePath {
    /**
     * Yes, it must be deleted.
     */
    YES,

    /**
     * No, it must not be deleted.
     */
    NO
  }

  /**
   * Sirix {@link StorageEngineWriter}.
   */
  private final StorageEngineWriter storageEngineWriter;

  /**
   * Sirix {@link PathSummaryReader}.
   */
  private @Nullable PathSummaryReader pathSummaryReader;

  /**
   * The reader of the committed epoch, held until this epoch's first path operation takes it over;
   * see {@link #createSuccessor}. It still refers to the predecessor's storage.
   */
  private @Nullable PathSummaryReader carriedReader;

  /**
   * Whether path records were written to this epoch's storage without this writer; see
   * {@link #pathRecordsWrittenDirectly()}.
   */
  private boolean writtenDirectly;

  /**
   * The path nodes this epoch removed and the former names of those it renamed: the before-image that
   * answers the paths of the revision this epoch began on. Kept only where something asks for those
   * paths, which is the update diff of a JSON resource; {@code null} otherwise.
   */
  private final @Nullable PathSummaryEpochChanges epochChanges;

  private final ResourceSession<R, ? extends NodeTrx> resourceSession;

  /**
   * Sirix {@link NodeFactory} to create new nodes.
   */
  private final NodeFactory nodeFactory;

  /**
   * The read-only trx.
   */
  private final R nodeRtx;

  /**
   * Determines if number of children is stored or not.
   */
  private final boolean storeChildCount;

  /**
   * Descendant-count maintenance of the path nodes, owned by the write transaction; {@code null}
   * until the transaction binds it.
   */
  private @Nullable DescendantCountMaintenance counts;

  /**
   * Determines if per-path value statistics (count, nullCount, sum, min, max, HLL) are maintained on
   * PathSummary nodes. Gated once at construction to make the {@code recordValue}/{@code removeValue}
   * hot path branch-free (JIT dead-code-eliminates the body when the flag is false).
   */
  private final boolean withPathStatistics;

  /**
   * Deferred per-path statistics accumulator. The naive path calls
   * {@link StorageEngineWriter#prepareRecordForModification} — a COW op — once per value insert, on
   * top of the stats-update itself. On a 100M-record shred that's hundreds of millions of COWs just
   * to maintain per-path aggregates. Here we keep the pending deltas in a primitive-keyed map and
   * flush them to the underlying PathNodes in one pass at commit (or when the map exceeds a sanity
   * threshold). Distinct-path cardinality in real JSON schemas is O(10-100), so the map is tiny in
   * practice.
   *
   * <p>
   * Semantics: values deferred here are NOT yet visible to readers of the PathSummary. Queries that
   * need live stats must call {@link #flushPendingStats()} before opening a reader. The standard
   * commit path does so via the pre-commit hook in
   * {@link io.sirix.access.trx.node.AbstractNodeTrxImpl}.
   */
  private final Long2ObjectOpenHashMap<PathStatsAccumulator> pendingStats;

  /** Hard cap on deferred entries — forces a flush when exceeded to bound memory. */
  private static final int MAX_PENDING_PATH_ENTRIES = 4096;

  // The per-path insert-side delta previously lived here as the private inner class
  // DeferredStats. It is now the shared top-level PathStatsAccumulator, so the bulk loaders
  // accumulate through EXACTLY the observation semantics this writer flushes — one classifier,
  // one NaN/overflow policy, one fraction carry. Remove paths still flush synchronously, so no
  // remove deltas are carried.

  /** Pool of recycled {@link PathStatsAccumulator}; avoids GC pressure across flushes. */
  private final ArrayDeque<PathStatsAccumulator> deferredStatsPool = new ArrayDeque<>();

  private PathStatsAccumulator acquireDeferredStats() {
    final PathStatsAccumulator d = deferredStatsPool.pollFirst();
    return d != null
        ? d
        : new PathStatsAccumulator();
  }

  private void releaseDeferredStats(final PathStatsAccumulator d) {
    d.reset();
    deferredStatsPool.addLast(d);
  }

  /**
   * Fold an externally accumulated per-path delta into the pending map — the bulk loaders' merge
   * entry point. A parallel import collects one {@link PathStatsAccumulator} per (chunk, path) in its
   * workers and the coordinator drains them here in DOCUMENT order. Every lane except one is
   * order-free (count, nullCount, min, max, byte bounds, HLL, page witnesses and the 128-bit integral
   * sum with its trust verdict), so document order is required only by {@code sumFraction}, a double
   * accumulator whose low bits depend on addition order — and which nothing serves. A future caller
   * wiring a new drain must preserve document order for that reason; see
   * {@link PathStatsAccumulator#mergeFrom}. The standard pre-commit {@link #flushPendingStats()} then
   * applies everything through the ordinary COW path — one prepared record per path, the same as
   * cursor ingestion.
   *
   * <p>
   * {@code delta} is consumed by copy ({@link PathStatsAccumulator#mergeFrom}); the caller may
   * recycle it afterwards. No-op when statistics are disabled or the delta is empty.
   */
  public void mergeExternalStats(final long pathNodeKey, final PathStatsAccumulator delta) {
    if (!withPathStatistics || pathNodeKey < 0 || delta.isEmpty()) {
      return;
    }
    acquireOrCreate(pathNodeKey).mergeFrom(delta);
    maybeFlushIfOverflow();
  }

  /**
   * Constructor.
   *
   * @param storageEngineWriter Sirix {@link StorageEngineWriter}
   * @param resMgr The resource session
   * @param nodeFactory The node factory to create path nodes
   * @param rtx the read-only trx
   */
  public PathSummaryWriter(final StorageEngineWriter storageEngineWriter,
      final ResourceSession<R, ? extends NodeTrx> resMgr, final NodeFactory nodeFactory, final R rtx) {
    this(storageEngineWriter, resMgr, nodeFactory, rtx, false, null);
  }

  /**
   * Prepare the path summary of the epoch that follows a successful commit. The successor takes over
   * the reader its predecessor built, with every path node in it, so a transaction decodes its path
   * summary once and not once per commit; see {@link PathSummaryReader#continueOn} for why the
   * carried nodes equal the committed ones. Like a lazy writer the successor reads nothing until its
   * first path operation, which moves the carried reader onto this epoch's storage. A predecessor
   * that never built its reader, or whose epoch wrote path records without it
   * ({@link #pathRecordsWrittenDirectly()}), hands over nothing, and the successor then reads the
   * summary from its storage on its first path operation.
   *
   * @param predecessor the path summary writer of the committed epoch, or {@code null}
   * @param storageEngineWriter the storage writer of the next epoch
   * @param resMgr the resource session
   * @param nodeFactory the node factory to create path nodes
   * @param rtx the read-only trx
   * @param <R> the cursor type
   * @return the path summary writer of the next epoch
   */
  public static <R extends NodeCursor & NodeReadOnlyTrx> PathSummaryWriter<R> createSuccessor(
      final @Nullable PathSummaryWriter<R> predecessor, final StorageEngineWriter storageEngineWriter,
      final ResourceSession<R, ? extends NodeTrx> resMgr, final NodeFactory nodeFactory, final R rtx) {
    // The committed epoch's record of removed and renamed path nodes has been read by now (the update
    // diff is written before the epochs change), so the next epoch refills the same maps.
    final PathSummaryEpochChanges emptied = predecessor == null || predecessor.epochChanges == null
        ? null
        : predecessor.epochChanges.emptied();
    final PathSummaryWriter<R> successor =
        new PathSummaryWriter<>(storageEngineWriter, resMgr, nodeFactory, rtx, true, emptied);
    if (predecessor != null && !predecessor.writtenDirectly) {
      final PathSummaryReader reader = predecessor.pathSummaryReader != null
          ? predecessor.pathSummaryReader
          : predecessor.carriedReader;
      if (reader != null && !reader.isClosed()) {
        // The predecessor gives the reader up: it is retired and must not use or close it again.
        predecessor.pathSummaryReader = null;
        predecessor.carriedReader = null;
        successor.carriedReader = reader;
      }
    }
    return successor;
  }

  /**
   * Prepare a path summary without traversing it until the first path operation. The reader is built
   * from this writer's own storage on first use. Closing an unused writer releases its storage
   * without constructing a reader.
   */
  public static <R extends NodeCursor & NodeReadOnlyTrx> PathSummaryWriter<R> createLazy(
      final StorageEngineWriter storageEngineWriter, final ResourceSession<R, ? extends NodeTrx> resMgr,
      final NodeFactory nodeFactory, final R rtx) {
    return new PathSummaryWriter<>(storageEngineWriter, resMgr, nodeFactory, rtx, true, null);
  }

  private PathSummaryWriter(final StorageEngineWriter storageEngineWriter,
      final ResourceSession<R, ? extends NodeTrx> resMgr, final NodeFactory nodeFactory, final R rtx,
      final boolean lazy, final @Nullable PathSummaryEpochChanges emptied) {
    this.storageEngineWriter = requireNonNull(storageEngineWriter);
    resourceSession = requireNonNull(resMgr);
    nodeRtx = requireNonNull(rtx);
    this.nodeFactory = requireNonNull(nodeFactory);
    storeChildCount = resMgr.getResourceConfig().storeChildCount();
    withPathStatistics = resMgr.getResourceConfig().withPathStatistics;
    if (emptied != null) {
      epochChanges = emptied;
    } else {
      epochChanges = resMgr instanceof JsonResourceSession && resMgr.getResourceConfig().storeDiffs()
          ? new PathSummaryEpochChanges()
          : null;
    }
    // Tiny initial capacity — real JSON schemas see O(10-100) distinct paths.
    pendingStats = withPathStatistics
        ? new Long2ObjectOpenHashMap<>(32)
        : null;
    if (!lazy) {
      pathSummaryReader = PathSummaryReader.getInstance(storageEngineWriter, resMgr);
    }
  }

  /**
   * Binds the owning transaction's path-count maintenance. A path node that is created or removed
   * reports its delta there; every node whose count is then stored replaces its cached instance. The
   * maintenance modifies the cached instance of an ancestor where there is one: this writer puts
   * every path node it modifies back into the cache, so the cached instance equals the stored record.
   *
   * @param counts the transaction's path-summary count maintenance
   */
  public void setCountMaintenance(final DescendantCountMaintenance counts) {
    this.counts = counts;
    counts.setListener(this::cacheCountedPathNode);
    counts.setKnownRecords(this::cachedPathNode);
  }

  private @Nullable StructNode cachedPathNode(final long pathNodeKey) {
    return getPathSummary().getPathNodeForPathNodeKey(pathNodeKey);
  }

  private void cacheCountedPathNode(final StructNode pathNode) {
    getPathSummary().putMapping(pathNode.getNodeKey(), pathNode);
  }

  /**
   * Get the path summary reader, initializing it on first access for a lazy writer.
   *
   * @return {@link PathSummaryReader} instance
   * @throws IllegalStateException if initialization is requested after storage has closed
   */
  public PathSummaryReader getPathSummary() {
    PathSummaryReader reader = pathSummaryReader;
    if (reader == null) {
      if (storageEngineWriter.isClosed()) {
        throw new IllegalStateException("Path summary storage is already closed.");
      }
      reader = carriedReader;
      if (reader == null) {
        reader = PathSummaryReader.getInstance(storageEngineWriter, resourceSession);
      } else {
        reader.continueOn(storageEngineWriter);
        carriedReader = null;
      }
      pathSummaryReader = reader;
    }
    return reader;
  }

  /**
   * Declares that path records are about to be written to this epoch's storage without this writer,
   * as the revision import does. Only records written through this writer are known to be mirrored by
   * the reader, so a reader carried over from the committed epoch is given up here and the next
   * access reads the summary from the storage, and the epoch after this one reads it again rather
   * than taking this epoch's reader over.
   */
  public void pathRecordsWrittenDirectly() {
    writtenDirectly = true;
    final PathSummaryReader carried = carriedReader;
    if (carried != null) {
      carriedReader = null;
      carried.discard();
    }
  }

  /**
   * The reader that holds this transaction's path nodes, if there is one, without reading anything:
   * the reader in use, or else the one carried over from the committed epoch that no path operation
   * of this epoch has taken over yet. Either holds the summary as this transaction last left it; the
   * carried one still refers to closed storage and serves only {@link PathSummaryReader#lendTo}.
   *
   * @return the reader, or {@code null} if this transaction has not read its path summary or its
   *         epoch wrote path records without this writer
   */
  public @Nullable PathSummaryReader getPathSummaryIfHeld() {
    if (writtenDirectly) {
      return null;
    }
    final PathSummaryReader reader = pathSummaryReader;
    return reader != null
        ? reader
        : carriedReader;
  }

  /**
   * What this writer's epoch removed from and renamed in the path summary, for
   * {@link PathSummaryReader#pathAtEpochStart} on the reader of {@link #getPathSummaryIfHeld()}.
   * Only records written through this writer are recorded here, so an epoch that wrote path records
   * without it ({@link #pathRecordsWrittenDirectly()}) has nothing to tell and is not asked: it
   * holds no reader either.
   *
   * @return the changes of this epoch, or {@code null} if this resource writes no update diff
   */
  public @Nullable PathSummaryEpochChanges getEpochChanges() {
    assert !writtenDirectly : "an epoch that wrote path records itself does not record its changes";
    return epochChanges;
  }

  @Override
  public boolean isClosed() {
    final PathSummaryReader reader = pathSummaryReader;
    return reader == null
        ? storageEngineWriter.isClosed()
        : reader.isClosed();
  }

  @Override
  public void close() {
    final PathSummaryReader reader = pathSummaryReader;
    if (reader != null) {
      reader.close();
      return;
    }
    final PathSummaryReader carried = carriedReader;
    if (carried != null) {
      // Its storage is the predecessor's, which is not this writer's to close.
      carriedReader = null;
      carried.discard();
    }
    if (!storageEngineWriter.isClosed()) {
      storageEngineWriter.close();
    }
  }

  /**
   * Look up or create an {@code __array__/ARRAY} child path node under the path summary entry
   * identified by {@code parentPathNodeKey}, then return that ARRAY child's path node key.
   *
   * <p>
   * iter#32 P2 structural fusion: a single {@code OBJECT_NAMED_ARRAY} record collapses the legacy
   * {@code OBJECT_KEY + ARRAY} pair. Path-summary semantics still need the {@code []}
   * (anonymous-array) layer so that user paths like {@code /features/[]/type} resolve. This helper
   * anchors the ARRAY layer underneath the OBJECT_KEY layer the field name created.
   * </p>
   *
   * <p>
   * Idempotent: if an {@code __array__/ARRAY} child already exists, its reference count is
   * incremented and the existing key is returned.
   * </p>
   *
   * @param parentPathNodeKey path node key of the OBJECT_KEY parent (must be a valid path node)
   * @return path node key of the {@code __array__/ARRAY} child (existing or freshly inserted)
   */
  public long getArrayChildPathNodeKey(final long parentPathNodeKey) {
    if (parentPathNodeKey < 0) {
      throw new IllegalArgumentException("parentPathNodeKey must be a valid path node key");
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final QNm arrayName = ARRAY_PATH_QNM;
    final long existing = pathSummaryReader.findChild(parentPathNodeKey, arrayName, NodeKind.ARRAY);
    if (existing >= 0) {
      final PathNode pathNode = storageEngineWriter.prepareRecordForModification(existing, IndexType.PATH_SUMMARY, 0);
      pathNode.incrementReferenceCount();
      persistPathSummaryRecord(pathNode);
      pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
      return existing;
    }
    pathSummaryReader.moveTo(parentPathNodeKey);
    final int level = pathSummaryReader.getLevel();
    insertPathAsFirstChild(arrayName, NodeKind.ARRAY, level + 1);
    return pathSummaryReader.getNodeKey();
  }

  /**
   * Apply {@code delta} deferred reference-count increments to an existing path node in ONE record
   * touch. The bulk assembler resolves a path class once (which counts its first occurrence via the
   * ordinary resolution path) and counts repeats locally; this applies the accumulated repeats at
   * epoch boundaries, so committed reference counts are EXACTLY what per-occurrence counting produces
   * while the per-occurrence record modifications disappear. The equivalence oracle's path-summary
   * dump (references included) pins that equality.
   *
   * @param pathNodeKey the existing path node
   * @param delta how many additional references to record; must be positive
   */
  public void addReferences(final long pathNodeKey, final int delta) {
    if (delta <= 0) {
      throw new IllegalArgumentException("delta must be positive: " + delta);
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final PathNode pathNode = storageEngineWriter.prepareRecordForModification(pathNodeKey, IndexType.PATH_SUMMARY, 0);
    pathNode.setReferenceCount(pathNode.getReferences() + delta);
    persistPathSummaryRecord(pathNode);
    pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
  }

  /** Canonical name of the synthetic {@code __array__/ARRAY} path-summary layer. */
  public static final QNm ARRAY_PATH_QNM = new QNm("__array__");

  /**
   * Look up the parent path node key (an OBJECT_KEY entry) of an {@code __array__/ARRAY} path entry —
   * used to balance ref counts when a fused {@code OBJECT_NAMED_ARRAY} record is removed.
   *
   * @param arrayPathNodeKey path node key of an {@code __array__/ARRAY} entry
   * @return parent OBJECT_KEY path node key, or {@code -1L} if not found / not an array entry
   */
  public long lookupArrayPathParentKey(final long arrayPathNodeKey) {
    if (arrayPathNodeKey < 0) {
      return -1L;
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    if (!pathSummaryReader.moveTo(arrayPathNodeKey)) {
      return -1L;
    }
    final PathNode arrayPathNode = pathSummaryReader.getPathNode();
    if (arrayPathNode == null || arrayPathNode.getPathKind() != NodeKind.ARRAY) {
      return -1L;
    }
    final long parent = arrayPathNode.getParentKey();
    if (parent < 0 || parent == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
      return -1L;
    }
    return parent;
  }

  /**
   * Decrement the reference count on the path-summary entry identified by {@code pathNodeKey}. If the
   * resulting count is zero, the path subtree is removed (matches the
   * {@link #remove(ImmutableNameNode)} contract). Used to balance the parent OBJECT_KEY ref the fused
   * {@code OBJECT_NAMED_ARRAY} insertion bumped via {@link #getArrayChildPathNodeKey(long)}.
   *
   * @param pathNodeKey path node key whose reference count should be decremented
   */
  public void decrementObjectKeyRefByKey(final long pathNodeKey) {
    if (pathNodeKey < 0) {
      return;
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    if (!pathSummaryReader.moveTo(pathNodeKey)) {
      return;
    }
    final PathNode parentPathNode = pathSummaryReader.getPathNode();
    if (parentPathNode == null) {
      return;
    }
    if (parentPathNode.getReferences() <= 1) {
      removePathSummaryNode(RemoveSubtreePath.YES);
    } else {
      decrementAndPersist(pathNodeKey);
    }
  }

  /**
   * Rename the OBJECT_KEY path-summary entry for a fused array field. An exclusive class with no
   * destination class is renamed in place; otherwise the subtree's path classes are remapped. Used
   * when {@code setObjectKeyName} renames a fused {@link NodeKind#OBJECT_NAMED_ARRAY} field — the
   * OBJECT_KEY layer that carries the field name lives one level above the fused record's
   * {@code __array__/ARRAY} pathNodeKey, so the rename targets that parent entry.
   *
   * @param objectKeyPathNodeKey path node key of the OBJECT_KEY entry to rename
   * @param newName new name for the entry
   * @param newLocalNameKey pre-allocated NamePage local-name key for the new name
   */
  public long renameObjectKeyPathEntry(final long objectKeyPathNodeKey, final QNm newName, final int newLocalNameKey) {
    if (objectKeyPathNodeKey < 0) {
      return -1;
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    if (!pathSummaryReader.moveTo(objectKeyPathNodeKey)) {
      return -1;
    }
    final PathNode existing = pathSummaryReader.getPathNode();
    if (existing == null) {
      return -1;
    }
    final long parentKey = existing.getParentKey();
    final NodeKind pathKind = existing.getPathKind();
    final long destination = pathSummaryReader.findChild(parentKey, newName, pathKind);
    if (existing.getReferences() <= 1 && destination < 0) {
      // EXCLUSIVE path class: rename in place, and refresh the (parent, name, kind) child-lookup
      // cache — without the refresh, findChild for the OLD name kept resolving to this renamed
      // entry, so a later insert of a field with the old name incremented the WRONG path class.
      final PathNode pathNode =
          storageEngineWriter.prepareRecordForModification(objectKeyPathNodeKey, IndexType.PATH_SUMMARY, 0);
      renamePathNode(pathNode, newName, -1, -1, newLocalNameKey);
      // The __array__/ARRAY child layer is unchanged for an exclusive rename.
      return pathSummaryReader.findChild(objectKeyPathNodeKey, ARRAY_PATH_QNM, NodeKind.ARRAY);
    }

    adaptPathForMovedSubtree(nodeRtx.getNodeKey());
    return nodeRtx.getPathNodeKey();
  }

  /**
   * Remove the old lookup identity before changing the name, then publish the new identity and
   * invalidate cached paths, including descendants whose path text includes the renamed step.
   */
  private void renamePathNode(final PathNode pathNode, final QNm name, final int uriKey, final int prefixKey,
      final int localNameKey) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final QNm oldName = pathSummaryReader.getName();
    if (epochChanges != null) {
      epochChanges.renamed(pathNode.getNodeKey(), oldName);
    }
    final long parentKey = pathNode.getParentKey();
    final NodeKind pathKind = pathNode.getPathKind();
    pathSummaryReader.removeChildLookup(parentKey, oldName, pathKind);
    pathSummaryReader.removeQNameMapping(pathNode, oldName);
    pathNode.setPrefixKey(prefixKey);
    pathNode.setLocalNameKey(localNameKey);
    pathNode.setURIKey(uriKey);
    pathNode.setName(name);
    persistPathSummaryRecord(pathNode);
    pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
    pathSummaryReader.moveTo(pathNode.getNodeKey());
    pathSummaryReader.putQNameMapping(pathNode, name);
    pathSummaryReader.putChildLookup(parentKey, name, pathKind, pathNode.getNodeKey());
    pathSummaryReader.clearCache();
    final DescendantAxis descendants = new DescendantAxis(pathSummaryReader, IncludeSelf.YES);
    while (descendants.hasNext()) {
      descendants.nextLong();
      pathSummaryReader.getPathNode().setPath(null);
    }
    pathSummaryReader.moveTo(pathNode.getNodeKey());
  }

  /**
   * Insert a new path node or increment the counter of an existing node and return the path node key.
   *
   * @param name the name of the path node to search for
   * @param pathKind the kind of the path node to search for
   * @return a path node key of the found node, or the path node key of a new inserted node
   * @throws SirixException if anything went wrong
   */
  public long getPathNodeKey(final QNm name, final NodeKind pathKind) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final NodeKind kind = nodeRtx.getKind();
    int level = 0;
    if (kind == NodeKind.XML_DOCUMENT || kind == NodeKind.JSON_DOCUMENT) {
      pathSummaryReader.moveTo(Fixed.DOCUMENT_NODE_KEY.getStandardProperty());
    } else {
      movePathSummary();
      level = pathSummaryReader.getLevel();
    }

    final long parentNodeKey = pathSummaryReader.getNodeKey();

    return getPathNodeKey(name, pathKind, parentNodeKey, level);
  }

  /**
   * Insert or resolve a path node below an explicitly known path-summary parent.
   *
   * <p>
   * This is the cursor-independent twin of {@link #getPathNodeKey(QNm, NodeKind)}. Insert callers
   * that already know the structural parent's path node key must not move the document cursor to the
   * parent merely so this writer can discover the same key again. The path-summary cursor is still
   * positioned on the explicit parent before a miss is inserted, preserving the ordinary method's
   * lookup, reference-count, and insertion semantics.
   * </p>
   *
   * @param parentPathNodeKey path node key of the new entry's parent; {@code 0} is the document root
   * @param name the name of the path node to search for
   * @param pathKind the kind of the path node to search for
   * @return the existing or newly inserted child path node key
   */
  public long getPathNodeKey(final long parentPathNodeKey, final QNm name, final NodeKind pathKind) {
    requireNonNull(name);
    requireNonNull(pathKind);
    if (parentPathNodeKey < Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
      throw new IllegalArgumentException("parentPathNodeKey must be a valid path node key");
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    if (!pathSummaryReader.moveTo(parentPathNodeKey)) {
      throw new IllegalStateException("Path-summary parent does not exist: " + parentPathNodeKey);
    }
    final int parentLevel = parentPathNodeKey == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()
        ? 0
        : pathSummaryReader.getLevel();
    return getPathNodeKey(name, pathKind, parentPathNodeKey, parentLevel);
  }

  /**
   * Resolve a path node's parent without moving the path-summary cursor.
   *
   * @param pathNodeKey child path node key
   * @return its parent path node key, or {@code -1} when the child is absent or is the document root
   */
  public long getParentPathNodeKey(final long pathNodeKey) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final PathNode pathNode = pathSummaryReader.getPathNodeForPathNodeKey(pathNodeKey);
    return pathNode == null
        ? Fixed.NULL_NODE_KEY.getStandardProperty()
        : pathNode.getParentKey();
  }

  private long getPathNodeKey(final QNm name, final NodeKind pathKind, final long parentNodeKey,
      final int parentLevel) {
    requireNonNull(name);
    requireNonNull(pathKind);
    final PathSummaryReader pathSummaryReader = getPathSummary();

    final long childNodeKey = pathSummaryReader.findChild(parentNodeKey, name, pathKind);

    long retVal;
    if (childNodeKey >= 0) {
      // Found existing child - increment reference count
      retVal = childNodeKey;
      final PathNode pathNode = storageEngineWriter.prepareRecordForModification(retVal, IndexType.PATH_SUMMARY, 0);
      pathNode.incrementReferenceCount();
      persistPathSummaryRecord(pathNode);
      pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
    } else {
      // Child not found - insert new path node
      assert parentNodeKey == pathSummaryReader.getNodeKey();
      insertPathAsFirstChild(name, pathKind, parentLevel + 1);
      retVal = pathSummaryReader.getNodeKey();
    }
    return retVal;
  }

  /**
   * Move path summary cursor to the path node which is references by the current node.
   */
  private void movePathSummary() {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    NodeKind currentKind = nodeRtx.getKind();
    // Bare OBJECT/ARRAY containers don't carry a pathNodeKey of their own — the OBJECT_KEY
    // (or fused OBJECT_NAMED_OBJECT/ARRAY) anchor does. Hop up so the path-summary cursor
    // can reuse the parent's pathNodeKey. DO carry their
    // own pathNodeKey, so do not hop past them.
    if (currentKind == NodeKind.OBJECT) {
      nodeRtx.moveToParent();
      currentKind = nodeRtx.getKind();
    }

    final long pathNodeKey = nodeRtx.getPathNodeKey();
    if (pathNodeKey >= 0) {
      pathSummaryReader.moveTo(pathNodeKey);
      return;
    }

    final var node = nodeRtx.getNode();
    throw new IllegalStateException("movePathSummary: unexpected node kind=" + currentKind + " nodeClass="
        + (node != null
            ? node.getClass().getName()
            : "null")
        + " nodeKey=" + nodeRtx.getNodeKey() + " pathNodeKey=" + pathNodeKey + " instanceOfImmutableNameNode="
        + (node instanceof ImmutableNameNode));
  }

  /**
   * Insert a path node as first child.
   *
   * @param name {@link QNm} of the path node (not stored) twice
   * @param pathKind kind of node to index
   * @param level level in the path summary
   * @return this path writer instance
   * @throws SirixException if an I/O error occurs
   */
  public PathSummaryWriter<R> insertPathAsFirstChild(final QNm name, final NodeKind pathKind, final int level) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final long parentKey = pathSummaryReader.getNodeKey();
    final long leftSibKey = Fixed.NULL_NODE_KEY.getStandardProperty();
    final long rightSibKey = pathSummaryReader.getFirstChildKey();
    final PathNode node = nodeFactory.createPathNode(parentKey, leftSibKey, rightSibKey, name, pathKind, level);

    pathSummaryReader.removeFromCache(name);
    pathSummaryReader.putMapping(node.getNodeKey(), node);
    pathSummaryReader.moveTo(node.getNodeKey());
    adaptForInsert(node);
    if (counts != null) {
      // One path node more below each of its path-summary ancestors (TXN-901).
      counts.add(storageEngineWriter, parentKey, 1);
    }
    pathSummaryReader.moveTo(node.getNodeKey());
    pathSummaryReader.putQNameMapping(node, name);

    // Add to O(1) child lookup cache (primitives only)
    pathSummaryReader.putChildLookup(parentKey, name, pathKind, node.getNodeKey());

    return this;
  }

  /**
   * Adapting everything for insert operations.
   *
   * @param newNode pointer of the new node to be inserted
   * @throws SirixIOException if anything weird happens
   */
  private void adaptForInsert(final Node newNode) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    assert newNode != null;

    if (newNode instanceof StructNode strucNode) {
      final StructNode parent =
          storageEngineWriter.prepareRecordForModification(newNode.getParentKey(), IndexType.PATH_SUMMARY, 0);
      if (storeChildCount) {
        parent.incrementChildCount();
      }
      parent.setFirstChildKey(newNode.getNodeKey());
      persistPathSummaryRecord(parent);
      pathSummaryReader.putMapping(parent.getNodeKey(), parent);

      if (strucNode.hasRightSibling()) {
        final StructNode rightSiblingNode =
            storageEngineWriter.prepareRecordForModification(strucNode.getRightSiblingKey(), IndexType.PATH_SUMMARY, 0);
        rightSiblingNode.setLeftSiblingKey(newNode.getNodeKey());
        persistPathSummaryRecord(rightSiblingNode);
        pathSummaryReader.putMapping(rightSiblingNode.getNodeKey(), rightSiblingNode);
      }
      if (strucNode.hasLeftSibling()) {
        final StructNode leftSiblingNode =
            storageEngineWriter.prepareRecordForModification(strucNode.getLeftSiblingKey(), IndexType.PATH_SUMMARY, 0);
        leftSiblingNode.setRightSiblingKey(newNode.getNodeKey());
        persistPathSummaryRecord(leftSiblingNode);
        pathSummaryReader.putMapping(leftSiblingNode.getNodeKey(), leftSiblingNode);
      }
    }
  }

  /**
   * Re-attribute a moved subtree under its new structural ancestry. Resolve parents before their
   * children, and acquire every destination reference before releasing old references in reverse
   * order. The destination may be an old path class (same-parent or shared-path moves), so deleting
   * old records first would invalidate records still needed by the move.
   *
   * @param rootNodeKey document key of the moved subtree, after pointer surgery
   */
  public void adaptPathForMovedSubtree(final long rootNodeKey) {
    // The path nodes this creates and removes report their count deltas together (TXN-901).
    beginCountedChange();
    try {
      remapMovedSubtree(rootNodeKey);
    } finally {
      endCountedChange();
    }
  }

  private void beginCountedChange() {
    if (counts != null) {
      counts.begin();
    }
  }

  private void endCountedChange() {
    if (counts != null) {
      counts.end(storageEngineWriter);
    }
  }

  private void remapMovedSubtree(final long rootNodeKey) {
    if (!nodeRtx.moveTo(rootNodeKey)) {
      throw new IllegalArgumentException("Moved subtree does not exist: " + rootNodeKey);
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final LongArrayList oldPaths = new LongArrayList();
    final Long2IntOpenHashMap oldReferences = new Long2IntOpenHashMap();
    final DescendantAxis descendants = new DescendantAxis(nodeRtx, IncludeSelf.YES);
    while (descendants.hasNext()) {
      descendants.nextLong();
      final long nodeKey = nodeRtx.getNodeKey();
      final NodeKind kind = nodeRtx.getKind();
      if (kind == NodeKind.ELEMENT || kind == NodeKind.PROCESSING_INSTRUCTION || kind.playsObjectKeyRole()
          || kind == NodeKind.ARRAY) {
        remapMovedPath(oldPaths, oldReferences);
      }
      if (kind == NodeKind.ELEMENT) {
        final XmlNodeReadOnlyTrx xml = (XmlNodeReadOnlyTrx) nodeRtx;
        final int namespaces = xml.getNamespaceCount();
        final int attributes = xml.getAttributeCount();
        for (int i = 0; i < namespaces; i++) {
          xml.moveToNamespace(i);
          remapMovedPath(oldPaths, oldReferences);
          xml.moveTo(nodeKey);
        }
        for (int i = 0; i < attributes; i++) {
          xml.moveToAttribute(i);
          remapMovedPath(oldPaths, oldReferences);
          xml.moveTo(nodeKey);
        }
      }
    }
    for (int i = oldPaths.size() - 1; i >= 0; i--) {
      final long oldPath = oldPaths.getLong(i);
      if (!pathSummaryReader.moveTo(oldPath)) {
        throw new IllegalStateException("Old path class disappeared during move: " + oldPath);
      }
      final int removedReferences = oldReferences.get(oldPath);
      final int references = pathSummaryReader.getReferences();
      if (references < removedReferences) {
        throw new IllegalStateException("Insufficient references for old path class: " + oldPath);
      }
      if (references == removedReferences) {
        removePathSummaryNode(RemoveSubtreePath.NO);
      } else {
        final PathNode pathNode = storageEngineWriter.prepareRecordForModification(oldPath, IndexType.PATH_SUMMARY, 0);
        pathNode.setReferenceCount(references - removedReferences);
        persistPathSummaryRecord(pathNode);
        pathSummaryReader.putMapping(oldPath, pathNode);
      }
    }
    nodeRtx.moveTo(rootNodeKey);
    if (nodeRtx.getPathNodeKey() >= 0) {
      pathSummaryReader.moveTo(nodeRtx.getPathNodeKey());
    }
  }

  private static void rememberOldPath(final LongArrayList oldPaths, final Long2IntOpenHashMap oldReferences,
      final long oldPath) {
    // Aggregate repeated classes: a move of millions of identically shaped records needs memory
    // and old-record modifications proportional to distinct paths, rather than document size.
    if (oldReferences.addTo(oldPath, 1) == 0) {
      oldPaths.add(oldPath);
    }
  }

  private void remapMovedPath(final LongArrayList oldPaths, final Long2IntOpenHashMap oldReferences) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final long nodeKey = nodeRtx.getNodeKey();
    final long oldPath = nodeRtx.getPathNodeKey();
    final NodeKind kind = nodeRtx.getKind();
    final QNm name = kind == NodeKind.ARRAY
        ? ARRAY_PATH_QNM
        : nodeRtx.getName();
    final NodeKind pathKind = kind.isFusedAnyNamed()
        ? NodeKind.OBJECT_NAMED_OBJECT
        : kind;
    nodeRtx.moveToParent();
    // Anonymous objects contribute no path step. Arrays do, including the virtual array layer
    // represented by a fused named-array record's pathNodeKey.
    while (nodeRtx.getKind() == NodeKind.OBJECT) {
      nodeRtx.moveToParent();
    }
    final long parentPath = nodeRtx.getKind() == NodeKind.XML_DOCUMENT || nodeRtx.getKind() == NodeKind.JSON_DOCUMENT
        ? 0
        : nodeRtx.getPathNodeKey();
    nodeRtx.moveTo(nodeKey);
    final long oldFieldPath = kind == NodeKind.OBJECT_NAMED_ARRAY
        ? getParentPathNodeKey(oldPath)
        : oldPath;
    pathSummaryReader.moveTo(oldFieldPath);
    if (getParentPathNodeKey(oldFieldPath) == parentPath && name.equals(pathSummaryReader.getName())) {
      // Sibling reordering and moving between instances of the same path change no path classes.
      return;
    }
    final long newFieldPath = getPathNodeKey(parentPath, name, pathKind);
    rememberOldPath(oldPaths, oldReferences, oldFieldPath);
    final long newPath;
    if (kind == NodeKind.OBJECT_NAMED_ARRAY) {
      newPath = getArrayChildPathNodeKey(newFieldPath);
      rememberOldPath(oldPaths, oldReferences, oldPath);
    } else {
      newPath = newFieldPath;
    }
    if (kind == NodeKind.ARRAY) {
      final ArrayNode array = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
      array.setPathNodeKey(newPath);
    } else {
      final NameNode named = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
      named.setPathNodeKey(newPath);
    }
  }

  /**
   * Adapt the path summary for a rename or delegate a move to {@link #adaptPathForMovedSubtree}.
   *
   * @param node the node for which the path node needs to be adapted
   * @param name the new name for a rename; ignored for moves
   * @param uriKey namespace URI key for a rename; ignored for moves
   * @param prefixKey prefix key for a rename; ignored for moves
   * @param localNameKey local name key for a rename; ignored for moves
   * @param type whether the operation is a rename or a move
   * @throws SirixException if a Sirix operation fails
   * @throws NullPointerException if {@code node} is null, or {@code name} is null for a rename
   */
  public void adaptPathForChangedNode(final ImmutableNameNode node, final QNm name, final int uriKey,
      final int prefixKey, final int localNameKey, final OPType type) {
    // The path nodes this creates and removes report their count deltas together (TXN-901).
    beginCountedChange();
    try {
      adaptPathForRenamedOrMovedNode(node, name, uriKey, prefixKey, localNameKey, type);
    } finally {
      endCountedChange();
    }
  }

  private void adaptPathForRenamedOrMovedNode(final ImmutableNameNode node, final QNm name, final int uriKey,
      final int prefixKey, final int localNameKey, final OPType type) {
    if (type != OPType.SETNAME) {
      adaptPathForMovedSubtree(node.getNodeKey());
      return;
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    // Possibly either reset a path node or decrement its reference counter
    // and search for the new path node or insert it.
    movePathSummary();

    final long oldPathNodeKey = pathSummaryReader.getNodeKey();
    if (node.getKind() == NodeKind.OBJECT_NAMED_OBJECT && (pathSummaryReader.getReferences() > 1
        || pathSummaryReader.findChild(pathSummaryReader.getParentKey(), name, NodeKind.OBJECT_NAMED_OBJECT) >= 0)) {
      adaptPathForMovedSubtree(node.getNodeKey());
      return;
    }

    // An exclusively referenced path class can be renamed in place if no destination class exists.
    // Fused OBJECT_NAMED_* records are represented as OBJECT_KEY entries in the path summary, so
    // the filter needs the logical path kind, not the physical record kind.
    final NodeKind nodeKind = node.getKind();
    final NodeKind pathFilterKind = nodeKind.isFusedAnyNamed()
        ? NodeKind.OBJECT_NAMED_OBJECT
        : nodeKind;
    if (pathSummaryReader.getReferences() == 1) {
      moveSummaryGetLevel(node);
      // Search for new path entry.
      final Axis axis = new FilterAxis<>(new ChildAxis(pathSummaryReader),
          new PathNameFilter(pathSummaryReader, Utils.buildName(name)),
          new PathKindFilter(pathSummaryReader, pathFilterKind));
      if (axis.hasNext()) {
        axis.nextLong();

        long nodeKey = decrementReferenceCountOrRemove(node);

        pathSummaryReader.moveTo(nodeKey);

        // Found node.
        processFoundPathNode(oldPathNodeKey, pathSummaryReader.getNodeKey(), node.getNodeKey(), name, uriKey, prefixKey,
            localNameKey);
      } else {
        /* The path summary just needs to be updated for the new renamed node. */
        pathSummaryReader.moveTo(oldPathNodeKey);
        final PathNode pathNode =
            storageEngineWriter.prepareRecordForModification(pathSummaryReader.getNodeKey(), IndexType.PATH_SUMMARY, 0);
        renamePathNode(pathNode, name, uriKey, prefixKey, localNameKey);
      }
    } else {
      int level = moveSummaryGetLevel(node);
      // TODO: Johannes: Optimize? (either use this or use the name-mapping,
      // depending on the number of child nodes or nodes with a certain name).

      // Search for new path entry.
      final Axis axis = new FilterAxis<>(new ChildAxis(pathSummaryReader),
          new PathNameFilter(pathSummaryReader, Utils.buildName(name)),
          new PathKindFilter(pathSummaryReader, pathFilterKind));
      if (axis.hasNext()) {
        axis.nextLong();
        if (pathSummaryReader.getNodeKey() == oldPathNodeKey) {
          // Removing the final reference would delete the same path class we need to retain.
          return;
        }

        long nodeKey = decrementReferenceCountOrRemove(node);

        pathSummaryReader.moveTo(nodeKey);

        // Found node.
        processFoundPathNode(oldPathNodeKey, pathSummaryReader.getNodeKey(), node.getNodeKey(), name, uriKey, prefixKey,
            localNameKey);
      } else {
        long nodeKey = decrementReferenceCountOrRemove(node);

        pathSummaryReader.moveTo(nodeKey);

        // Not found => create new path nodes for the whole subtree.
        boolean firstRun = true;
        for (final Axis descendants = new DescendantAxis(nodeRtx, IncludeSelf.YES); descendants.hasNext();) {
          descendants.nextLong();
          final NodeKind rtxKind = nodeRtx.getKind();
          if (rtxKind == NodeKind.ELEMENT || rtxKind.playsObjectKeyRole()) {
            // Fused OBJECT_NAMED_* play the OBJECT_KEY role in the path-summary.
            final NodeKind pathKind = rtxKind == NodeKind.ELEMENT
                ? NodeKind.ELEMENT
                : NodeKind.OBJECT_NAMED_OBJECT;
            // Path Summary : New mapping.
            if (firstRun) {
              insertPathAsFirstChild(name, pathKind, ++level);
              nodeKey = pathSummaryReader.getNodeKey();
            } else {
              insertPathAsFirstChild(nodeRtx.getName(), pathKind, ++level);
            }
            resetPathNodeKey(nodeRtx.getNodeKey());

            if (nodeRtx instanceof XmlNodeReadOnlyTrx rtx) {
              // Namespaces.
              for (int i = 0, nsps = rtx.getNamespaceCount(); i < nsps; i++) {
                rtx.moveToNamespace(i);
                // Path Summary : New mapping.
                insertPathAsFirstChild(rtx.getName(), NodeKind.NAMESPACE, level + 1);
                resetPathNodeKey(rtx.getNodeKey());
                rtx.moveToParent();
                pathSummaryReader.moveToParent();
              }

              // Attributes.
              for (int i = 0, atts = rtx.getAttributeCount(); i < atts; i++) {
                rtx.moveToAttribute(i);
                // Path Summary : New mapping.
                insertPathAsFirstChild(rtx.getName(), NodeKind.ATTRIBUTE, level + 1);
                resetPathNodeKey(rtx.getNodeKey());
                rtx.moveToParent();
                pathSummaryReader.moveToParent();
              }
            }

            if (firstRun) {
              firstRun = false;
            } else {
              pathSummaryReader.moveToParent();
              level--;
            }
          }
        }

        pathSummaryReader.moveTo(nodeKey);
      }
    }
  }

  // Decrement reference count or remove path summary node.
  private long decrementReferenceCountOrRemove(final ImmutableNameNode node) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    long nodeKey = pathSummaryReader.getNodeKey();
    nodeRtx.moveTo(node.getNodeKey());

    for (final Axis descendants = new PostOrderAxis(nodeRtx, IncludeSelf.YES); descendants.hasNext();) {
      descendants.nextLong();

      if (nodeRtx.getKind() == NodeKind.ELEMENT) {
        final XmlNodeReadOnlyTrx rtx = (XmlNodeReadOnlyTrx) nodeRtx;
        final ImmutableElement element = (ImmutableElement) rtx.getNode();

        // Namespaces.
        for (int i = 0, nsps = element.getNamespaceCount(); i < nsps; i++) {
          rtx.moveToNamespace(i);
          deleteOrDecrement();
          rtx.moveToParent();
        }

        // Attributes.
        for (int i = 0, atts = element.getAttributeCount(); i < atts; i++) {
          rtx.moveToAttribute(i);
          deleteOrDecrement();
          rtx.moveToParent();
        }
      }

      deleteOrDecrement();
    }

    return nodeKey;
  }

  /**
   * Process a found path node.
   *
   * @param oldPathNodeKey key of old path node
   * @param newPathNodeKey key of new path node
   * @param oldNodeKey key of old node
   * @param uriKey key of URI
   * @param prefixKey key of prefix
   * @param localNameKey key of local name
   * @throws SirixException if Sirix fails to do so
   */
  private void processFoundPathNode(final long oldPathNodeKey, final long newPathNodeKey, final long oldNodeKey,
      final QNm name, final int uriKey, final int prefixKey, final int localNameKey) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    nodeRtx.moveTo(oldNodeKey);

    // Set new reference count of the root.
    final PathNode currNode =
        storageEngineWriter.prepareRecordForModification(pathSummaryReader.getNodeKey(), IndexType.PATH_SUMMARY, 0);
    currNode.setReferenceCount(currNode.getReferences() + 1);
    renamePathNode(currNode, name, uriKey, prefixKey, localNameKey);

    final long pathNodeKey = currNode.getNodeKey();

    processElementNonStructuralNodes(pathNodeKey, 0);

    // For all old path nodes: Merge paths and adapt reference counts.
    final boolean movedNodeCursorToFirstChild = nodeRtx.moveToFirstChild();
    final boolean movedPathSummaryToFirstChild = pathSummaryReader.moveToFirstChild();

    if (movedNodeCursorToFirstChild && movedPathSummaryToFirstChild) {
      final long pathRootNodeKey = pathSummaryReader.getNodeKey();

      for (final LevelOrderAxis levelOrderAxis =
          new LevelOrderAxis.Builder(nodeRtx).includeSelf().build(); levelOrderAxis.hasNext();) {
        levelOrderAxis.nextLong();

        if (nodeRtx.getNode() instanceof ImmutableNameNode) {
          adaptPathSummary(levelOrderAxis.getCurrentLevel(), pathRootNodeKey);

          processElementNonStructuralNodes(pathRootNodeKey, levelOrderAxis.getCurrentLevel());
        }
      }
    } else if (movedNodeCursorToFirstChild) {
      for (final LevelOrderAxis levelOrderAxis =
          new LevelOrderAxis.Builder(nodeRtx).includeSelf().build(); levelOrderAxis.hasNext();) {
        levelOrderAxis.nextLong();

        if (nodeRtx.getNode() instanceof ImmutableNameNode) {
          adaptForNewPathNode();

          processElementNonStructuralNodes(pathSummaryReader.getNodeKey(), levelOrderAxis.getCurrentLevel());
        }
      }
    } else if (movedPathSummaryToFirstChild) {
      // Only move back.
      pathSummaryReader.moveToParent();
    }

    pathSummaryReader.moveTo(pathNodeKey);

    // The moved/renamed node itself must now point at the FOUND path node — the descendant
    // walk above only adapts child NameNodes, and the create-new branch resets the root via
    // resetPathNodeKey. Without this the root keeps its OLD pathNodeKey, so path-scoped
    // consumers (path-filtered scans, path indexes) keep attributing it to the old path.
    // Runs AFTER the descendant walk: the walk's parent-path positioning
    // (moveToPathNodeOfParentNode) reads the root's pathNodeKey and must observe the
    // PRE-move value to merge existing children correctly.
    resetPathNodeKey(oldNodeKey);
  }

  private void processElementNonStructuralNodes(final long pathRootNodeKey, final int level) {
    if (nodeRtx.getNode().getKind() == NodeKind.ELEMENT) {
      final XmlNodeReadOnlyTrx rtx = (XmlNodeReadOnlyTrx) nodeRtx;
      final ImmutableElement element = (ImmutableElement) rtx.getNode();

      for (int i = 0, nspCount = element.getNamespaceCount(); i < nspCount; i++) {
        rtx.moveToNamespace(i);
        adaptPathSummary(level, pathRootNodeKey);
        rtx.moveToParent();
      }
      for (int i = 0, attCount = element.getAttributeCount(); i < attCount; i++) {
        rtx.moveToAttribute(i);
        adaptPathSummary(level, pathRootNodeKey);
        rtx.moveToParent();
      }
    }
  }

  private void adaptPathSummary(int level, long newPathNodeKey) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    // Fused OBJECT_NAMED_* records live in the path summary under the OBJECT_KEY pathKind, so
    // normalise the physical record kind to the logical path kind for filtering.
    final NodeKind rtxKind = nodeRtx.getKind();
    final NodeKind pathFilterKind = rtxKind.isFusedAnyNamed()
        ? NodeKind.OBJECT_NAMED_OBJECT
        : rtxKind;
    // Search for new path entry.
    final Axis axis =
        new FilterAxis<>(new LevelOrderAxis.Builder(pathSummaryReader).filterLevel(level).includeSelf().build(),
            new PathNameFilter(pathSummaryReader, Utils.buildName(nodeRtx.getName())),
            new PathKindFilter(pathSummaryReader, pathFilterKind));
    if (axis.hasNext()) {
      axis.nextLong();

      adaptForFoundPathNode();
    } else {
      adaptForNewPathNode();
    }

    pathSummaryReader.moveTo(newPathNodeKey);
  }

  private void adaptForNewPathNode() {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    // Move to parent path node.
    moveToPathNodeOfParentNode();

    // Insert new node. Fused OBJECT_NAMED_* records share the OBJECT_KEY pathKind slot.
    final NodeKind rtxKind = nodeRtx.getKind();
    final NodeKind pathKind = rtxKind.isFusedAnyNamed()
        ? NodeKind.OBJECT_NAMED_OBJECT
        : rtxKind;
    insertPathAsFirstChild(nodeRtx.getName(), pathKind, pathSummaryReader.getLevel() + 1);

    // Set reference count to one.
    setReferenceCountToOne();

    // Set new path node key.
    setNewPathNodeKey();
  }

  private void moveToPathNodeOfParentNode() {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final long nodeKey = nodeRtx.getNodeKey();

    final long pathNodeKey;

    if (nodeRtx instanceof XmlNodeReadOnlyTrx xmlNodeReadOnlyTrx) {
      xmlNodeReadOnlyTrx.moveToParent();
      pathNodeKey = xmlNodeReadOnlyTrx.getPathNodeKey();
    } else if (nodeRtx instanceof JsonNodeReadOnlyTrx jsonNodeReadOnlyTrx) {
      jsonNodeReadOnlyTrx.moveToParent();
      pathNodeKey = jsonNodeReadOnlyTrx.getPathNodeKey();
    } else {
      throw new IllegalStateException("Node transaction kind not known.");
    }

    pathSummaryReader.moveTo(pathNodeKey);
    nodeRtx.moveTo(nodeKey);
  }

  private void adaptForFoundPathNode() {
    // Increase reference count.
    increaseReferenceCount();

    // Set new path node.
    resetPathNodeKey(nodeRtx.getNodeKey());
  }

  private void setNewPathNodeKey() {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final NameNode node =
        storageEngineWriter.prepareRecordForModification(nodeRtx.getNodeKey(), IndexType.DOCUMENT, -1);
    node.setPathNodeKey(pathSummaryReader.getNodeKey());
    persistDocumentRecord(node);
  }

  private void setReferenceCountToOne() {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final PathNode currNode =
        storageEngineWriter.prepareRecordForModification(pathSummaryReader.getNodeKey(), IndexType.PATH_SUMMARY, 0);
    currNode.setReferenceCount(1);
    persistPathSummaryRecord(currNode);
    pathSummaryReader.putMapping(currNode.getNodeKey(), currNode);
  }

  private void increaseReferenceCount() {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    // Set new reference count.
    final PathNode currNode =
        storageEngineWriter.prepareRecordForModification(pathSummaryReader.getNodeKey(), IndexType.PATH_SUMMARY, 0);
    currNode.setReferenceCount(currNode.getReferences() + 1);
    persistPathSummaryRecord(currNode);
    pathSummaryReader.putMapping(currNode.getNodeKey(), currNode);
  }

  /**
   * Move path summary to the associated {@code parent} {@link PathNode} and get the level of the
   * node.
   *
   * @param node the node to lookup for it's {@link PathNode}
   * @return level of the path node
   */
  private int moveSummaryGetLevel(final ImmutableNode node) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    assert node != null;
    // Get parent path node and level.
    nodeRtx.moveToParent();
    if (nodeRtx.getKind() == NodeKind.OBJECT)
      nodeRtx.moveToParent();

    int level = 0;
    if (nodeRtx.getKind() == NodeKind.XML_DOCUMENT || nodeRtx.getKind() == NodeKind.JSON_DOCUMENT) {
      pathSummaryReader.moveToDocumentRoot();
    } else {
      movePathSummary();
      level = pathSummaryReader.getLevel();
    }
    nodeRtx.moveTo(node.getNodeKey());
    return level;
  }

  /**
   * Reset a path node key on a document record.
   *
   * <p>
   * Applies to every record that implements {@link NameNode}: XML {@code ELEMENT/ATTRIBUTE/
   * NAMESPACE}, JSON legacy {@code OBJECT_KEY}, and the iter#30 fused {@code OBJECT_NAMED_*} kinds.
   * Each of those types stores its own {@code pathNodeKey}; the narrow {@code NameNode} interface
   * exposes the setter uniformly. A previous implementation cast the else branch to
   * {@code ObjectKeyNode}, which blew up with a {@code ClassCastException} as soon as
   * {@code sirix.json.fuseNamedPrimitives=true} moved a primitive-valued field.
   *
   * @param nodeKey the nodeKey of the node to adapt
   * @throws SirixException if anything fails
   */
  @SuppressWarnings("unused")
  private void resetPathNodeKey(final long nodeKey) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final NameNode currNode = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
    currNode.setPathNodeKey(pathSummaryReader.getNodeKey());
    persistDocumentRecord(currNode);
  }

  /**
   * Remove a path summary node with the specified PCR.
   *
   * @throws SirixException if Sirix fails to remove the path node
   */
  private void removePathSummaryNode(final RemoveSubtreePath remove) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    pathSummaryReader.clearCache();
    // The removed node leaves with everything below it: its stored count plus itself (TXN-901).
    final long removedParentKey = pathSummaryReader.getParentKey();
    final PathNode removedNode = pathSummaryReader.getPathNode();
    final long removedSize = removedNode == null
        ? 1
        : removedNode.getDescendantCount() + 1;

    // Remove all descendant nodes.
    if (remove == RemoveSubtreePath.YES) {
      for (final Axis axis = new PostOrderAxis(pathSummaryReader); axis.hasNext();) {
        axis.nextLong();
        final PathNode pathNode = pathSummaryReader.getPathNode();
        if (pathNode != null) {
          // Remove from child lookup cache using parent key
          pathSummaryReader.removeChildLookup(pathNode.getParentKey(), pathSummaryReader.getName(),
              pathNode.getPathKind());
        }
        // Purge deferred stats: a pending entry whose PathNode record is gone otherwise blew up
        // at commit-time flushPendingStats (prepareRecordForModification on a removed record).
        if (pendingStats != null) {
          pendingStats.remove(pathSummaryReader.getNodeKey());
        }
        pathSummaryReader.removeMapping(pathSummaryReader.getNodeKey());
        pathSummaryReader.removeQNameMapping(pathNode, pathSummaryReader.getName());
        if (epochChanges != null && pathNode != null) {
          epochChanges.removed(pathNode);
        }
        storageEngineWriter.removeRecord(pathSummaryReader.getNodeKey(), IndexType.PATH_SUMMARY, 0);
      }
    }

    // Purge the node's own deferred stats too (it is removed below).
    if (pendingStats != null) {
      pendingStats.remove(pathSummaryReader.getNodeKey());
    }

    // Adapt left sibling node if there is one.
    if (pathSummaryReader.hasLeftSibling()) {
      final StructNode leftSibling = storageEngineWriter.prepareRecordForModification(
          pathSummaryReader.getLeftSiblingKey(), IndexType.PATH_SUMMARY, 0);
      leftSibling.setRightSiblingKey(pathSummaryReader.getRightSiblingKey());
      persistPathSummaryRecord(leftSibling);
      pathSummaryReader.putMapping(leftSibling.getNodeKey(), leftSibling);
    }

    // Adapt right sibling node if there is one.
    if (pathSummaryReader.hasRightSibling()) {
      final StructNode rightSibling = storageEngineWriter.prepareRecordForModification(
          pathSummaryReader.getRightSiblingKey(), IndexType.PATH_SUMMARY, 0);
      rightSibling.setLeftSiblingKey(pathSummaryReader.getLeftSiblingKey());
      persistPathSummaryRecord(rightSibling);
      pathSummaryReader.putMapping(rightSibling.getNodeKey(), rightSibling);
    }

    // Adapt parent. If node has no left sibling it is a first child.
    StructNode parent =
        storageEngineWriter.prepareRecordForModification(pathSummaryReader.getParentKey(), IndexType.PATH_SUMMARY, 0);
    if (!pathSummaryReader.hasLeftSibling()) {
      parent.setFirstChildKey(pathSummaryReader.getRightSiblingKey());
    }
    if (storeChildCount) {
      parent.decrementChildCount();
    }
    persistPathSummaryRecord(parent);
    pathSummaryReader.putMapping(parent.getNodeKey(), parent);

    // Remove current node from child lookup cache
    final PathNode currentPathNode = pathSummaryReader.getPathNode();
    if (currentPathNode != null) {
      pathSummaryReader.removeChildLookup(currentPathNode.getParentKey(), pathSummaryReader.getName(),
          currentPathNode.getPathKind());
    }

    // Remove node.
    pathSummaryReader.removeMapping(pathSummaryReader.getNodeKey());
    pathSummaryReader.removeQNameMapping(currentPathNode, pathSummaryReader.getName());
    if (epochChanges != null && currentPathNode != null) {
      epochChanges.removed(currentPathNode);
    }
    storageEngineWriter.removeRecord(pathSummaryReader.getNodeKey(), IndexType.PATH_SUMMARY, 0);
    if (counts != null) {
      counts.add(storageEngineWriter, removedParentKey, -removedSize);
    }

    // pathSummaryReader.moveToDocumentRoot();
    //
    // System.out.println("removed: =====================");
    //
    // for (final var descendantAxis = new DescendantAxis(pathSummaryReader); descendantAxis.hasNext();
    // ) {
    // descendantAxis.nextLong();
    // System.out.println("path: " + pathSummaryReader.getPath());
    // System.out.println("nodeKey: " + pathSummaryReader.getNodeKey());
    // System.out.println("rightSiblingKey: " + pathSummaryReader.getRightSiblingKey());
    // System.out.println("references: " + pathSummaryReader.getReferences());
    // }
  }

  private void deleteOrDecrement() {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    if (nodeRtx.getNode() instanceof ImmutableNameNode) {
      movePathSummary();
      if (pathSummaryReader.getReferences() == 1) {
        removePathSummaryNode(RemoveSubtreePath.NO);
      } else if (pathSummaryReader.getReferences() > 1) {
        decrementAndPersist(pathSummaryReader.getNodeKey());
      }
    }
  }

  /**
   * Decrements the reference-counter of the node or removes the path node if the reference-counter
   * would be zero otherwise.
   *
   * @param node node which is going to be removed from the storage
   * @throws SirixException if anything went wrong
   */
  public void remove(final ImmutableNameNode node) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    if (pathSummaryReader.moveTo(node.getPathNodeKey())) {
      if (pathSummaryReader.getReferences() == 1) {
        removePathSummaryNode(RemoveSubtreePath.YES);
      } else if (pathSummaryReader.getReferences() > 1) {
        decrementAndPersist(pathSummaryReader.getNodeKey());
      }
    }
  }

  private void decrementAndPersist(final long nodeKey) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final PathNode pathNode = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.PATH_SUMMARY, 0);
    pathNode.decrementReferenceCount();
    persistPathSummaryRecord(pathNode);
    pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
  }

  private void persistDocumentRecord(final DataRecord record) {
    // No-op: records are mutated in-place via prepareRecordForModification()
    // and serialized at commit time via processEntries(). No slot sync needed.
  }

  private void persistPathSummaryRecord(final DataRecord record) {
    // No-op: records are mutated in-place via prepareRecordForModification()
    // and serialized at commit time via processEntries(). No slot sync needed.
  }

  // =====================================================================
  // PathStatistics maintenance — see ResourceConfiguration.withPathStatistics
  // and PathNode's record/remove mutators. Each method short-circuits when
  // stats are disabled so callers don't need a guard.
  // =====================================================================

  /**
   * Record a numeric value observation for the path identified by {@code pathNodeKey}. No-op if path
   * statistics are disabled or the key is negative (no path node).
   *
   * <p>
   * Update is deferred into {@link #pendingStats}; the actual PathNode COW happens at flush time
   * (commit or size-threshold). This turns N value inserts per path into 1 COW per path per commit, a
   * ~4-5 order magnitude reduction for analytical shreds.
   */
  public void recordValue(final long pathNodeKey, final long numericValue) {
    recordValue(pathNodeKey, numericValue, -1L);
  }

  /** Record a byte-sequence value observation (string / utf-8). No-op if stats disabled. */
  public void recordValue(final long pathNodeKey, final byte[] bytesValue) {
    recordValue(pathNodeKey, bytesValue, -1L);
  }

  /** Record a boolean value observation. No-op if stats disabled. */
  public void recordBooleanValue(final long pathNodeKey, final boolean value) {
    recordBooleanValue(pathNodeKey, value, -1L);
  }

  /** Record a null value observation. No-op if stats disabled. */
  public void recordNullValue(final long pathNodeKey) {
    recordNullValue(pathNodeKey, -1L);
  }

  /**
   * {@code pageSourceNodeKey}-aware variant. The caller passes the node key of the just-inserted
   * value node (or its enclosing OBJECT_KEY); the leaf pageKey is derived as
   * {@code nodeKey >>> INP_REFERENCE_COUNT_EXPONENT} and folded into the PathNode's presence bitmap
   * at flush time. Pass {@code -1L} to skip page-skip tracking — callers that don't yet have the
   * nodeKey (or resources where the bitmap is useless) can use the un-keyed overload.
   */
  public void recordValue(final long pathNodeKey, final long numericValue, final long pageSourceNodeKey) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathStatsAccumulator d = acquireOrCreate(pathNodeKey);
    d.addLong(numericValue);
    recordPageFor(d, pageSourceNodeKey);
    maybeFlushIfOverflow();
  }

  /**
   * Record a numeric observation given as a {@code double}, exactly.
   *
   * <p>
   * The integral part joins the long accumulator and the remainder is carried separately, so a
   * non-integral column no longer loses its fraction on the way in — which is what made a summary sum
   * silently disagree with the scan.
   */
  public void recordValue(final long pathNodeKey, final double numericValue, final long pageSourceNodeKey) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathStatsAccumulator d = acquireOrCreate(pathNodeKey);
    d.addDouble(numericValue);
    recordPageFor(d, pageSourceNodeKey);
    maybeFlushIfOverflow();
  }

  /** Remove a numeric observation given as a {@code double}. */
  public void removeValue(final long pathNodeKey, final double numericValue) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    flushPendingStats();
    final PathNode pathNode = pathNodeForStatUpdate(pathNodeKey);
    if (pathNode == null) {
      return;
    }
    pathNode.removeDoubleValue(numericValue);
    persistPathSummaryRecord(pathNode);
    pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
  }

  public void recordValue(final long pathNodeKey, final byte[] bytesValue, final long pageSourceNodeKey) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathStatsAccumulator d = acquireOrCreate(pathNodeKey);
    d.addBytes(bytesValue);
    recordPageFor(d, pageSourceNodeKey);
    maybeFlushIfOverflow();
  }

  /**
   * Range variant of {@link #recordValue(long, byte[], long)} for callers holding the value inside a
   * reused parser buffer (the sequential bulk assembler) — records {@code buf[0, length)} without
   * materializing an exact-length copy.
   */
  public void recordValue(final long pathNodeKey, final byte[] buf, final int length, final long pageSourceNodeKey) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathStatsAccumulator d = acquireOrCreate(pathNodeKey);
    d.addBytes(buf, 0, length);
    recordPageFor(d, pageSourceNodeKey);
    maybeFlushIfOverflow();
  }

  /**
   * Record a numeric observation through the shared classifier
   * ({@link PathStatsAccumulator#addNumber}) — the same integral-vs-floating dispatch the cursor's
   * record/remove hooks use, exposed for the bulk loaders.
   */
  public void recordNumberValue(final long pathNodeKey, final Number value, final long pageSourceNodeKey) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathStatsAccumulator d = acquireOrCreate(pathNodeKey);
    d.addNumber(value);
    recordPageFor(d, pageSourceNodeKey);
    maybeFlushIfOverflow();
  }

  public void recordBooleanValue(final long pathNodeKey, final boolean value, final long pageSourceNodeKey) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathStatsAccumulator d = acquireOrCreate(pathNodeKey);
    d.addLong(value
        ? 1L
        : 0L);
    recordPageFor(d, pageSourceNodeKey);
    maybeFlushIfOverflow();
  }

  public void recordNullValue(final long pathNodeKey, final long pageSourceNodeKey) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathStatsAccumulator d = acquireOrCreate(pathNodeKey);
    d.addNull();
    recordPageFor(d, pageSourceNodeKey);
    maybeFlushIfOverflow();
  }

  private PathStatsAccumulator acquireOrCreate(final long pathNodeKey) {
    PathStatsAccumulator d = pendingStats.get(pathNodeKey);
    if (d == null) {
      d = acquireDeferredStats();
      pendingStats.put(pathNodeKey, d);
    }
    return d;
  }

  private static void recordPageFor(final PathStatsAccumulator d, final long nodeKey) {
    // Single source of truth for the page-key derivation — shared with the bulk loaders.
    d.recordPageOfNode(nodeKey);
  }

  /** Bound the deferred buffer; distinct-path cardinality should be small in practice. */
  private void maybeFlushIfOverflow() {
    if (pendingStats.size() >= MAX_PENDING_PATH_ENTRIES) {
      flushPendingStats();
    }
  }

  /**
   * Apply every deferred stats delta to its PathNode via a single
   * {@link StorageEngineWriter#prepareRecordForModification} per path, then clear the map. Called by
   * {@link io.sirix.access.trx.node.AbstractNodeTrxImpl} as the first pre-commit step AND by readers
   * that need live stats.
   *
   * <p>
   * Safe to call when {@code withPathStatistics == false} (no-op) or when the pending map is empty.
   * Idempotent; back-to-back calls are cheap.
   */
  public void flushPendingStats() {
    if (!withPathStatistics || pendingStats == null || pendingStats.isEmpty()) {
      return;
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final var it = pendingStats.long2ObjectEntrySet().fastIterator();
    while (it.hasNext()) {
      final var entry = it.next();
      final long pathNodeKey = entry.getLongKey();
      final PathStatsAccumulator d = entry.getValue();
      if (d.count == 0 && d.nullCount == 0) {
        releaseDeferredStats(d);
        continue;
      }
      final PathNode pathNode = pathNodeForStatUpdate(pathNodeKey);
      if (pathNode == null) {
        // Path removed while its counts were still pending; nothing left to fold them into.
        releaseDeferredStats(d);
        continue;
      }
      applyDeferredStats(pathNode, d);
      persistPathSummaryRecord(pathNode);
      pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
      releaseDeferredStats(d);
    }
    pendingStats.clear();
  }

  /**
   * Merge one {@link PathStatsAccumulator} into a PathNode in a single update. Splice the precomputed
   * aggregates directly; HLL is union-merged with the node's existing sketch. Remove paths don't flow
   * through here — they flush-then-synchronously-apply.
   *
   * <p>
   * The integral sum crosses as the 128-bit value it is, and only an UNACCUMULABLE observation (NaN,
   * an infinity) marks the node untrusted here — whether the total is representable is asked of the
   * node's own accumulator by {@link PathNode#isStatsSumTrustworthy()}. That is what makes the
   * persisted statistics independent of how many flushes the load took.
   */
  static void applyDeferredStats(final PathNode pn, final PathStatsAccumulator d) {
    if (d.kind == 1 && d.count > 0) {
      pn.mergeLongStats(d.count, d.sumLo, d.sumHi, d.min, d.max);
      if (d.sumFraction != 0.0d) {
        pn.mergeSumFraction(d.sumFraction);
      }
      if (d.doubleTyped) {
        pn.markDoubleTyped();
      }
      if (d.untrustedObservation) {
        pn.markValueStatsUntrusted();
      }
    } else if (d.kind == 2 && d.count > 0) {
      pn.mergeBytesStats(d.count, d.minBytes, d.maxBytes);
    }
    if (d.nullCount > 0) {
      pn.incrementNullCount(d.nullCount);
    }
    if (d.hll != null) {
      pn.unionHll(d.hll);
    }
    if (d.seenPages != null && !d.seenPages.isEmpty()) {
      pn.mergePageKeys(d.seenPages);
    }
  }

  /**
   * Decrement stats on delete. Flushes any pending inserts first so the dirty-bound check sees the
   * correct pre-delete state, then applies the decrement synchronously. Removes are much rarer than
   * inserts in analytical shreds; the per-remove flush is cheap (flushes are O(distinct paths) and
   * typically O(10)).
   */
  public void removeValue(final long pathNodeKey, final long numericValue) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    flushPendingStats();
    final PathNode pathNode = pathNodeForStatUpdate(pathNodeKey);
    if (pathNode == null) {
      return;
    }
    pathNode.removeLongValue(numericValue);
    persistPathSummaryRecord(pathNode);
    pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
  }

  public void removeValue(final long pathNodeKey, final byte[] bytesValue) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    flushPendingStats();
    final PathNode pathNode = pathNodeForStatUpdate(pathNodeKey);
    if (pathNode == null) {
      return;
    }
    pathNode.removeBytesValue(bytesValue);
    persistPathSummaryRecord(pathNode);
    pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
  }

  public void removeBooleanValue(final long pathNodeKey, final boolean value) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    flushPendingStats();
    final PathNode pathNode = pathNodeForStatUpdate(pathNodeKey);
    if (pathNode == null) {
      return;
    }
    pathNode.removeBooleanValue(value);
    persistPathSummaryRecord(pathNode);
    pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
  }

  public void removeNullValue(final long pathNodeKey) {
    if (!withPathStatistics || pathNodeKey < 0) {
      return;
    }
    final PathSummaryReader pathSummaryReader = getPathSummary();
    flushPendingStats();
    final PathNode pathNode = pathNodeForStatUpdate(pathNodeKey);
    if (pathNode == null) {
      return;
    }
    pathNode.removeNullValue();
    persistPathSummaryRecord(pathNode);
    pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
  }

  /**
   * The path node to fold a statistics update into, or {@code null} when it no longer exists.
   *
   * <p>
   * Removing the last occurrence of a path deletes its {@link PathNode} and leaves a
   * {@link io.sirix.node.DeletedNode} tombstone at the same key. The statistics live ON that node, so
   * once it is gone there is nothing to decrement — but the delete path still asks, and the unchecked
   * cast turned that ordinary sequence into a ClassCastException. It went unnoticed because path
   * statistics were opt-in: every delete under the feature's own configuration crashed, and no
   * default-configuration test could reach it.
   */
  private @Nullable PathNode pathNodeForStatUpdate(final long pathNodeKey) {
    final DataRecord record = storageEngineWriter.prepareRecordForModification(pathNodeKey, IndexType.PATH_SUMMARY, 0);
    return record instanceof PathNode pathNode
        ? pathNode
        : null;
  }

  /**
   * Mark the statistics of {@code pathNodeKey} and every path below it stale.
   *
   * <p>
   * The blunt instrument, kept for a caller that genuinely cannot attribute what changed. Subtree
   * moves no longer use it: they subtract each moved record's observation from its old path and add
   * it back under the new one, which keeps {@code count} exact on both ends — see
   * {@code JsonNodeTrxImpl#transferPathStatsForMovedSubtree}. Reach for this only when the set of
   * affected records is genuinely unknowable, and note what it costs: nothing clears
   * {@code countDirty}, and the reader disqualifies every aggregate on a stale count, so one call
   * switches summary-served aggregates off for a whole path subtree for the life of the resource.
   *
   * <p>
   * Descendants are included because a move re-parents a whole subtree, not one node.
   */
  public void invalidateStatsForMovedSubtree(final long pathNodeKey) {
    if (!withPathStatistics || pathNodeKey <= 0) {
      return;
    }
    flushPendingStats();
    markStaleRecursively(pathNodeKey);
  }

  private void markStaleRecursively(final long pathNodeKey) {
    final PathSummaryReader pathSummaryReader = getPathSummary();
    final PathNode pathNode = pathNodeForStatUpdate(pathNodeKey);
    if (pathNode == null) {
      return;
    }
    pathNode.markStatsStale();
    persistPathSummaryRecord(pathNode);
    pathSummaryReader.putMapping(pathNode.getNodeKey(), pathNode);
    // PathNodes are StructNodes, so the summary's children are reachable through the ordinary
    // first-child / right-sibling links; the child keys must be read BEFORE recursing, since the
    // recursion prepares other records for modification.
    long childKey = pathNode.getFirstChildKey();
    while (childKey != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      final PathNode child = pathSummaryReader.getPathNodeForPathNodeKey(childKey);
      final long nextSibling = child == null
          ? Fixed.NULL_NODE_KEY.getStandardProperty()
          : child.getRightSiblingKey();
      markStaleRecursively(childKey);
      childKey = nextSibling;
    }
  }

  /** For callers that want to avoid redundant work when stats are off. */
  public boolean isPathStatisticsEnabled() {
    return withPathStatistics;
  }

  @Override
  protected PathSummaryReader delegate() {
    return getPathSummary();
  }
}
