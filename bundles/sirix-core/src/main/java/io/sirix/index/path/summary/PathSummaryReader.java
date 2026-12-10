package io.sirix.index.path.summary;

import io.sirix.utils.CommitTimestamps;
import io.sirix.utils.ReplayWorkDiagnostics;
import io.sirix.utils.ToStringHelper;
import io.brackit.query.atomic.QNm;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathException;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.access.trx.node.CommitCredentials;
import io.sirix.access.trx.node.DescendantCountSupport;
import io.sirix.api.Axis;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineReader.RecordPageGuard;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.filter.FilterAxis;
import io.sirix.axis.filter.PathNameFilter;
import io.sirix.axis.pathsummary.LevelOrderSettingInMemoryInstancesAxis;
import io.sirix.cache.Cache;
import io.sirix.cache.PathSummaryChildIndex;
import io.sirix.cache.PathSummaryData;
import io.sirix.cache.PathSummaryCacheKey;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.NodeKind;
import io.sirix.node.NullNode;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.immutable.json.ImmutableJsonDocumentRootNode;
import io.sirix.node.immutable.xml.ImmutableXmlDocumentRootNode;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.json.JsonDocumentRootNode;
import io.sirix.node.xml.XmlDocumentRootNode;
import io.sirix.settings.Constants;
import io.sirix.settings.DiagnosticSettings;
import io.sirix.settings.Fixed;
import io.sirix.utils.NamePageHash;
import it.unimi.dsi.fastutil.longs.LongHash;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;
import it.unimi.dsi.fastutil.objects.ObjectOpenHashSet;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * Path summary reader organizing the path classes of a resource.
 *
 * @author Johannes Lichtenberger, University of Konstanz
 */
@SuppressWarnings({"unused", "UnusedReturnValue"})
public final class PathSummaryReader implements NodeReadOnlyTrx, NodeCursor {

  private static final Logger LOGGER = LoggerFactory.getLogger(PathSummaryReader.class);

  /**
   * Debug flag for path summary operations.
   * 
   * @see DiagnosticSettings#PATH_SUMMARY_DEBUG
   */
  private static final boolean DEBUG_PATH_SUMMARY = DiagnosticSettings.PATH_SUMMARY_DEBUG;

  /**
   * Strong reference to currently selected node.
   */
  private StructNode currentNode;

  /**
   * Storage engine reader. It changes only in {@link #continueOn(StorageEngineReader)}.
   */
  private StorageEngineReader storageEngineReader;

  /**
   * {@link ResourceSession} reference.
   */
  private final ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> resourceSession;

  /**
   * Determines if path summary is closed or not.
   */
  private boolean isClosed;

  /**
   * Mapping of a path node key to the path node/document root node.
   */
  private StructNode[] pathNodeMapping;

  /**
   * Mapping of a {@link QNm} to a set of path nodes.
   */
  private final Map<QNm, Set<PathNode>> qnmMapping;

  /**
   * Lazy SIMD-friendly localName → PathNodes index. Built on first call to
   * {@link #findPathsByLocalName(String)} (or {@link #containsLocalName(String)}) from
   * {@link #qnmMapping}; invalidated by {@link #putQNameMapping} / {@link #removeQNameMapping}.
   * PathSummary mutations are rare relative to lookups so the rebuild cost amortises trivially.
   */
  private final PathLocalNameIndex localNameIndex = new PathLocalNameIndex();

  /**
   * The path cache.
   */
  private final Map<Path<QNm>, LongSet> pathCache;

  /**
   * O(1) child path node lookups: {@code (parentNodeKey, childName, childKind) -> childPathNodeKey}.
   * Open-addressed, allocation-free on the probe, and exact — it stores the whole triple rather than
   * a hash of it.
   */
  private PathSummaryChildIndex childLookupCache;

  private boolean init = true;

  private final LongArrayList epochStartAncestors = new LongArrayList();

  /** Imported ancestor renames must not reuse expressions cached on untouched descendant nodes. */
  private boolean importedPathExpressions;

  /**
   * Private constructor.
   *
   * @param storageEngineReader the storage engine reader
   * @param resourceSession {@link ResourceSession} reference
   */
  private PathSummaryReader(final StorageEngineReader storageEngineReader,
      final ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> resourceSession) {
    pathCache = new HashMap<>();
    this.storageEngineReader = storageEngineReader;
    isClosed = false;
    this.resourceSession = resourceSession;

    final Cache<PathSummaryCacheKey, PathSummaryData> pathSummaryCache =
        storageEngineReader.getBufferManager().getPathSummaryCache();
    final PathSummaryCacheKey cacheKey = new PathSummaryCacheKey(storageEngineReader.getDatabaseId(),
        storageEngineReader.getResourceId(), storageEngineReader.getRevisionNumber());
    final PathSummaryData pathSummaryData = pathSummaryCache.get(cacheKey);

    if (pathSummaryData == null || storageEngineReader.hasTrxIntentLog()) {
      if (DEBUG_PATH_SUMMARY) {
        LOGGER.debug("[PATH_SUMMARY-INIT] Initializing pathNodeMapping: hasTrxIntentLog={}, revision={}",
            storageEngineReader.hasTrxIntentLog(), storageEngineReader.getRevisionNumber());
      }

      currentNode =
          this.storageEngineReader.getRecord(Fixed.DOCUMENT_NODE_KEY.getStandardProperty(), IndexType.PATH_SUMMARY, 0);

      if (currentNode == null) {
        throw new IllegalStateException("Node couldn't be fetched from persistent storage!");
      }

      final int maxNrOfNodes =
          (int) this.storageEngineReader.getPathSummaryPage(this.storageEngineReader.getActualRevisionRootPage())
                                        .getMaxNodeKey(0);
      final int maxNrOfNodesForMap = (int) Math.ceil(maxNrOfNodes / 0.75);
      pathNodeMapping = new StructNode[maxNrOfNodes + 1];
      qnmMapping = new HashMap<>(maxNrOfNodesForMap);
      // One entry per path node, so size from the node count rather than from the map-growth
      // headroom figure above (the index applies its own load factor).
      childLookupCache = new PathSummaryChildIndex(maxNrOfNodes + 1);
      boolean first = true;
      boolean hasMoved = moveToFirstChild();
      if (hasMoved) {
        int nodesLoaded = 0;
        var axis = new LevelOrderSettingInMemoryInstancesAxis.Builder(this).includeSelf().build();
        while (axis.hasNext()) {
          final var pathNode = axis.next();
          pathNodeMapping[(int) pathNode.getNodeKey()] = pathNode;
          moveTo(pathNode.getNodeKey());
          assert this.getNodeKey() == pathNode.getNodeKey();
          qnmMapping.computeIfAbsent(this.getName(), (unused) -> new ObjectOpenHashSet<>()).add(pathNode);

          // Populate parent-child lookup cache for O(1) lookups
          childLookupCache.put(pathNode.getParentKey(), this.getName(), pathNode.getPathKind(), pathNode.getNodeKey());

          nodesLoaded++;
          // assert Objects.equals(this.getName(), pathNode.getName());
        }

        if (DEBUG_PATH_SUMMARY) {
          LOGGER.debug("[PATH_SUMMARY-INIT]   -> Loaded {} nodes into pathNodeMapping, arraySize={}", nodesLoaded,
              pathNodeMapping.length);
        }

        moveToDocumentRoot();
      }
      if (!storageEngineReader.hasTrxIntentLog()) {
        final PathSummaryCacheKey putKey = new PathSummaryCacheKey(storageEngineReader.getDatabaseId(),
            storageEngineReader.getResourceId(), storageEngineReader.getRevisionNumber());
        pathSummaryCache.put(putKey, new PathSummaryData(currentNode, pathNodeMapping, qnmMapping, childLookupCache));
      }
    } else {
      if (DEBUG_PATH_SUMMARY) {
        LOGGER.debug("[PATH_SUMMARY-INIT] Using cached pathSummaryData from revision {}",
            storageEngineReader.getRevisionNumber());
      }
      currentNode = pathSummaryData.currentNode();
      pathNodeMapping = pathSummaryData.pathNodeMapping();
      qnmMapping = pathSummaryData.qnmMapping();
      childLookupCache = pathSummaryData.childLookupCache();
    }

    init = false;
  }

  /**
   * A second cursor over the path nodes of {@code source}, reading names and the document root from
   * {@code committed}.
   */
  private PathSummaryReader(final PathSummaryReader source, final StorageEngineReader committed) {
    pathCache = new HashMap<>();
    storageEngineReader = committed;
    resourceSession = source.resourceSession;
    pathNodeMapping = source.pathNodeMapping;
    qnmMapping = source.qnmMapping;
    childLookupCache = source.childLookupCache;
    importedPathExpressions = source.importedPathExpressions;
    currentNode = committed.getRecord(Fixed.DOCUMENT_NODE_KEY.getStandardProperty(), IndexType.PATH_SUMMARY, 0);
    if (currentNode == null) {
      throw new IllegalStateException("Node couldn't be fetched from persistent storage!");
    }
    init = false;
  }

  /**
   * Lends the path nodes of a write transaction's summary to a reader of the revision that
   * transaction has just committed, so that reading the new revision's paths right after the commit
   * does not decode the summary a second time. Between its commit and its next modification the
   * transaction's nodes are the committed revision's nodes.
   *
   * <p>
   * The returned reader has its own cursor and closes {@code committed}, and nothing else, when it is
   * closed. The caller closes it before the transaction modifies the summary again and hands it to
   * nobody: the nodes stay the transaction's, which changes them in its next epoch.
   *
   * @param committed a read-only storage reader of the revision the transaction committed
   * @return a reader of that revision's path summary over this reader's nodes
   * @throws IllegalArgumentException if {@code committed} belongs to a write transaction
   */
  public PathSummaryReader lendTo(final StorageEngineReader committed) {
    assertNotClosed();
    if (requireNonNull(committed).hasTrxIntentLog()) {
      throw new IllegalArgumentException("The borrower must read a committed revision");
    }
    return new PathSummaryReader(this, committed);
  }

  /** Answer of {@link #parentKeyAtEpochStart} for a path node this reader cannot tell about. */
  public static final long UNKNOWN_AT_EPOCH_START = Long.MIN_VALUE;

  /**
   * The path a path node had when the running or just-committed epoch of this summary's write
   * transaction began, taken from the nodes held here and from what the epoch removed and renamed.
   * Nothing is read from the summary of the revision the epoch began on. A repeated question for the
   * same path node allocates nothing: the path is kept on the node where it is also the node's
   * present path, and in {@code changes} otherwise.
   *
   * <p>
   * The answer is {@code null} wherever this reader cannot tell: the epoch's path records were not
   * all written through its writer, the path node is neither held nor recorded as removed, or a
   * removed path node's name was never resolved. The caller then reads the stored summary.
   *
   * @param pathNodeKey the path node, by the key it had when the epoch began
   * @param changes what the epoch removed and renamed
   * @param epochStart a storage reader of the revision the epoch began on, for the name of a path
   *        node the epoch did not rename and whose name is not resolved yet
   * @return the path at the beginning of the epoch, or {@code null} if this reader cannot tell
   */
  public @Nullable Path<QNm> pathAtEpochStart(final long pathNodeKey, final PathSummaryEpochChanges changes,
      final StorageEngineReader epochStart) {
    assertNotClosed();
    if (!changes.isComplete() || importedPathExpressions) {
      return null;
    }
    final PathNode held = heldPathNode(pathNodeKey);
    if (held != null && !changes.hasRenames()) {
      // No path node was renamed, so one that is still there has the path it began with.
      Path<QNm> path = held.getPath();
      if (path == null) {
        path = new Path<>();
        if (!appendStepsAtEpochStart(path, held, changes, epochStart)) {
          return null;
        }
        held.setPath(path);
      }
      return path;
    }
    final PathNode node = held != null
        ? held
        : changes.removedNode(pathNodeKey);
    if (node == null) {
      return null;
    }
    Path<QNm> path = changes.formerPath(pathNodeKey);
    if (path == null) {
      path = new Path<>();
      if (!appendStepsAtEpochStart(path, node, changes, epochStart)) {
        return null;
      }
      changes.rememberFormerPath(pathNodeKey, path);
    }
    return path;
  }

  /**
   * The parent of a path node when the epoch began; a path node's parent never changes, so this is
   * the parent of the node held here or recorded as removed.
   *
   * @param pathNodeKey the path node, by the key it had when the epoch began
   * @param changes what the epoch removed and renamed
   * @return the parent's key, or {@link #UNKNOWN_AT_EPOCH_START} if this reader cannot tell
   */
  public long parentKeyAtEpochStart(final long pathNodeKey, final PathSummaryEpochChanges changes) {
    assertNotClosed();
    if (!changes.isComplete()) {
      return UNKNOWN_AT_EPOCH_START;
    }
    PathNode node = heldPathNode(pathNodeKey);
    if (node == null) {
      node = changes.removedNode(pathNodeKey);
    }
    return node == null
        ? UNKNOWN_AT_EPOCH_START
        : node.getParentKey();
  }

  private @Nullable PathNode heldPathNode(final long pathNodeKey) {
    return pathNodeKey >= 0 && pathNodeKey < pathNodeMapping.length
        && pathNodeMapping[(int) pathNodeKey] instanceof final PathNode pathNode
            ? pathNode
            : null;
  }

  private boolean appendStepsAtEpochStart(final Path<QNm> path, final PathNode node,
      final PathSummaryEpochChanges changes, final StorageEngineReader epochStart) {
    epochStartAncestors.clear();
    PathNode ancestor = node;
    while (true) {
      epochStartAncestors.add(ancestor.getNodeKey());
      final long parentKey = ancestor.getParentKey();
      if (parentKey == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
        break;
      }
      ancestor = heldPathNode(parentKey);
      if (ancestor == null) {
        ancestor = changes.removedNode(parentKey);
      }
      if (ancestor == null) {
        return false;
      }
    }
    for (int step = epochStartAncestors.size() - 1; step >= 0; step--) {
      final long key = epochStartAncestors.getLong(step);
      PathNode pathNode = heldPathNode(key);
      final boolean held = pathNode != null;
      if (!held) {
        pathNode = changes.removedNode(key);
      }
      final NodeKind kind = pathNode.getPathKind();
      if (kind == NodeKind.ARRAY) {
        path.childArray();
        continue;
      }
      QNm name = changes.formerName(key);
      if (name == null) {
        name = pathNode.getName();
        if (name == null) {
          if (!held) {
            return false;
          }
          name = nameOf(pathNode, epochStart);
        }
      }
      appendStep(path, kind, name);
    }
    return true;
  }

  /** Appends the step of a named path node; an array step has no name and is not appended here. */
  private static void appendStep(final Path<QNm> path, final NodeKind kind, final QNm name) {
    if (kind == NodeKind.ATTRIBUTE) {
      path.attribute(name);
    } else if (kind == NodeKind.OBJECT_NAMED_OBJECT) {
      path.childObjectField(name);
    } else {
      path.child(name);
    }
  }

  /**
   * Find a child path node by parent key, name, and kind in O(1) time. This is much faster than
   * iterating through all children with ChildAxis.
   *
   * <p>
   * The answer is exact in both directions: {@link PathSummaryChildIndex} stores the whole triple in
   * the slot, so a hit is the child that was actually inserted and a miss really means the parent has
   * no such child. It previously probed a map keyed on a lossy pack of the triple and returned
   * whatever it found, which merged sibling names whose hashes collided into a single path node.
   *
   * @param parentNodeKey the parent path node key
   * @param childName the child name to find
   * @param childKind the child node kind
   * @return the child path node key, or -1 if not found
   */
  public long findChild(final long parentNodeKey, final QNm childName, final NodeKind childKind) {
    assertNotClosed();
    return childLookupCache.get(parentNodeKey, childName, childKind);
  }

  /**
   * Resolve a path node's name without moving the cursor, materializing it from the name dictionary
   * on first use and memoizing it on the node.
   *
   * @param pathNode the path node whose name is wanted
   * @return the name, never {@code null}
   */
  private QNm nameOf(final PathNode pathNode) {
    return nameOf(pathNode, storageEngineReader);
  }

  /** As {@link #nameOf(PathNode)}, reading an unresolved name through {@code names}. */
  private static QNm nameOf(final PathNode pathNode, final StorageEngineReader names) {
    final QNm name = pathNode.getName();
    if (name != null) {
      return name;
    }

    final int uriKey = pathNode.getURIKey();
    final String uri = uriKey == -1 || names.getResourceSession() instanceof JsonResourceSession
        ? ""
        : names.getName(uriKey, NodeKind.NAMESPACE);
    final int prefixKey = pathNode.getPrefixKey();
    final String prefix = prefixKey == -1
        ? ""
        : names.getName(prefixKey, pathNode.getPathKind());
    final int localNameKey = pathNode.getLocalNameKey();
    final String localName = localNameKey == -1
        ? ""
        : names.getName(localNameKey, pathNode.getPathKind());

    final QNm qNm = new QNm(uri, prefix, localName);
    pathNode.setName(qNm);
    return qNm;
  }

  /**
   * Add a child to the lookup cache. Called when a new path node is inserted.
   *
   * @param parentNodeKey the parent path node key
   * @param childName the child name
   * @param childKind the child node kind
   * @param childNodeKey the child path node key
   */
  void putChildLookup(final long parentNodeKey, final QNm childName, final NodeKind childKind,
      final long childNodeKey) {
    childLookupCache.put(parentNodeKey, childName, childKind, childNodeKey);
  }

  /**
   * Remove a child from the lookup cache. Called when a path node is deleted.
   *
   * <p>
   * Removal is exact too, which the lossy key could not manage: it dropped the single entry two
   * colliding sibling names shared, so deleting one orphaned the other and the survivor read as
   * absent.
   *
   * @param parentNodeKey the parent path node key
   * @param childName the child name
   * @param childKind the child node kind
   */
  void removeChildLookup(final long parentNodeKey, final QNm childName, final NodeKind childKind) {
    childLookupCache.remove(parentNodeKey, childName, childKind);
  }

  @Override
  public Optional<User> getUser() {
    return storageEngineReader.getActualRevisionRootPage().getUser();
  }

  @Override
  public boolean storeDeweyIDs() {
    return false;
  }

  @Override
  public StorageEngineReader getStorageEngineReader() {
    return storageEngineReader;
  }

  /**
   * Get a new path summary reader instance.
   *
   * @param storageEngineReader the {@link StorageEngineReader} instance
   * @param resourceSession the {@link ResourceSession} instance
   * @return new path summary reader instance
   */
  public static PathSummaryReader getInstance(final StorageEngineReader storageEngineReader,
      final ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> resourceSession) {
    return new PathSummaryReader(requireNonNull(storageEngineReader), requireNonNull(resourceSession));
  }

  /**
   * Carries this reader over a successful commit of its write transaction, onto the storage of the
   * transaction's next epoch. Called by the next epoch's first path operation, so a commit itself
   * reads nothing. An epoch that writes path records to the storage itself, as the revision import
   * does, gives the carried reader up first (see
   * {@link PathSummaryWriter#pathRecordsWrittenDirectly}), so this is only ever called while the
   * storage still holds the committed summary. The transaction keeps every path node this reader
   * holds: it has put each node it modified back into the mapping, and the commit serialized the
   * stored records from those same objects, so the mapping equals the committed summary and decoding
   * it again would only produce copies. No other transaction has seen these objects (a committed page
   * drops its record objects when it is serialized, and a read-only reader decodes its own).
   *
   * <p>
   * Not for a rollback, a revert or a failed commit: there the mapping no longer equals the storage
   * and the summary has to be read again.
   *
   * @param successor the storage writer of the next epoch, based on the committed revision
   */
  void continueOn(final StorageEngineReader successor) {
    assertNotClosed();
    storageEngineReader = requireNonNull(successor);
    if (pathNodeMapping.length > 0) {
      // The document root is read through the storage on every move; an instance left here may be
      // bound to page memory of the closed epoch.
      pathNodeMapping[0] = null;
    }
    if (importedPathExpressions) {
      // An import leaves path expressions memoized on untouched nodes that may be stale. A summary
      // read from storage has none, so drop them all and memoize again from here on.
      for (final StructNode node : pathNodeMapping) {
        if (node instanceof PathNode pathNode) {
          pathNode.setPath(null);
        }
      }
      importedPathExpressions = false;
    }
    pathCache.clear();
    currentNode = null;
    if (!moveToDocumentRoot()) {
      throw new IllegalStateException("Node couldn't be fetched from persistent storage!");
    }
    assert ReplayWorkDiagnostics.uncounted(this::differenceFromStoredSummary) == null
        : "the carried path summary differs from the committed one: " + differenceFromStoredSummary();
  }

  /**
   * Closes this reader without closing its storage: for a reader carried over a commit that no path
   * operation took over, whose storage belongs to the committed epoch.
   */
  void discard() {
    currentNode = null;
    isClosed = true;
  }

  /**
   * Assertion only: every path node of the mapping serializes to the bytes of the stored record with
   * its key, and the storage holds no path node the mapping lacks. Decoding the stored summary is
   * what carrying the reader over avoids, so this never runs in production.
   *
   * @return the first difference, or {@code null} if the mapping equals the stored summary
   */
  private @Nullable String differenceFromStoredSummary() {
    final ResourceConfiguration config = resourceSession.getResourceConfig();
    final long maxNodeKey =
        storageEngineReader.getPathSummaryPage(storageEngineReader.getActualRevisionRootPage()).getMaxNodeKey(0);
    final long end = Math.max(maxNodeKey + 1, pathNodeMapping.length);
    for (long key = 1; key < end; key++) {
      final DataRecord stored = key <= maxNodeKey
          ? storageEngineReader.getRecord(key, IndexType.PATH_SUMMARY, 0)
          : null;
      final StructNode mapped = key < pathNodeMapping.length
          ? pathNodeMapping[(int) key]
          : null;
      final boolean isStored = stored instanceof PathNode;
      final boolean isMapped = mapped instanceof PathNode;
      if (!isStored && !isMapped) {
        continue;
      }
      if (isStored != isMapped) {
        return "path node " + key + " is " + (isStored
            ? "stored but not held: " + stored
            : "held but not stored: " + mapped);
      }
      final BytesOut<?> storedBytes = Bytes.elasticOffHeapByteBuffer();
      final BytesOut<?> mappedBytes = Bytes.elasticOffHeapByteBuffer();
      config.recordPersister.serialize(storedBytes, stored, config);
      config.recordPersister.serialize(mappedBytes, mapped, config);
      final byte[] storedRecord = storedBytes.toByteArray();
      final byte[] mappedRecord = mappedBytes.toByteArray();
      if (!Arrays.equals(storedRecord, mappedRecord)) {
        return "path node " + key + " is stored as " + stored + " (" + HexFormat.of().formatHex(storedRecord)
            + ") but held as " + mapped + " (" + HexFormat.of().formatHex(mappedRecord) + ")";
      }
    }
    return null;
  }

  // package private, only used in writer to keep the mapping always up-to-date
  void putMapping(final long pathNodeKey, final StructNode node) {
    if (DEBUG_PATH_SUMMARY) {
      if (node instanceof PathNode pn) {
        LOGGER.debug("[PATH_SUMMARY-PUT-MAPPING] Updating cache: nodeKey={}, refCount={}, level={}", pathNodeKey,
            pn.getReferences(), pn.getLevel());
      } else {
        LOGGER.debug("[PATH_SUMMARY-PUT-MAPPING] Updating cache: nodeKey={}", pathNodeKey);
      }
    }

    if (pathNodeKey >= pathNodeMapping.length) {
      var nodeCountTimes2 = Constants.NDP_NODE_COUNT << 1;
      pathNodeMapping = Arrays.copyOf(pathNodeMapping, pathNodeKey >= nodeCountTimes2
          ? (int) pathNodeKey * 2
          : nodeCountTimes2);
    }
    if (pathNodeMapping[(int) pathNodeKey] instanceof final PathNode previous
        && node instanceof final PathNode replacement && previous != replacement) {
      final Set<PathNode> named = qnmMapping.get(nameOf(previous));
      if (named != null && named.remove(previous)) {
        named.add(replacement);
      }
    }
    pathNodeMapping[(int) pathNodeKey] = node;
  }

  // package private, only used in writer to keep the mapping always up-to-date
  StructNode removeMapping(final long pathNodeKey) {
    return pathNodeMapping[(int) pathNodeKey] = null;
  }

  // package private, only used in writer to keep the mapping always up-to-date
  void putQNameMapping(final PathNode node, final QNm name) {
    final Set<PathNode> pathNodes = qnmMapping.computeIfAbsent(name, (unused) -> new ObjectOpenHashSet<>());
    pathNodes.add(node);
    localNameIndex.invalidate();
  }

  // package private, only used in writer to keep the mapping always up-to-date
  void removeQNameMapping(final PathNode node, final QNm name) {
    final Set<PathNode> pathNodes = qnmMapping.get(name);
    if (pathNodes != null && pathNodes.remove(node) && pathNodes.isEmpty()) {
      qnmMapping.remove(name);
    }
    localNameIndex.invalidate();
  }

  /**
   * Match all descendants of the node denoted by its {@code pathNodeKey} with the given {@code name}.
   *
   * @param name the QName
   * @param pathNodeKey the path node key to start the search from
   * @param includeSelf if current node should be included or not
   * @return a set with bits set for each matching path node (its {@code pathNodeKey})
   */
  public BitSet matchDescendants(final QNm name, final long pathNodeKey, final IncludeSelf includeSelf) {
    assertNotClosed();
    final Set<PathNode> set = qnmMapping.get(name);
    if (set == null) {
      return new BitSet(0);
    }
    moveTo(pathNodeKey);
    final BitSet matches = new BitSet();
    for (final long nodeKey : new FilterAxis<>(new DescendantAxis(this, includeSelf),
        new PathNameFilter(this, name.toString()))) {
      matches.set((int) nodeKey);
    }
    return matches;
  }

  /**
   * Match a {@link QNm} with a minimum level.
   *
   * @param name the QName
   * @param minLevel minimum level
   * @return a set with bits set for each matching path node
   */
  public BitSet match(final QNm name, final int minLevel) {
    assertNotClosed();
    final Set<PathNode> set = qnmMapping.get(name);
    if (set == null) {
      return new BitSet(0);
    }
    final BitSet matches = new BitSet();
    for (final PathNode psn : set) {
      if (psn.getLevel() >= minLevel) {
        matches.set((int) psn.getNodeKey());
      }
    }
    return matches;
  }

  /**
   * Match a {@link QNm} with a minimum level.
   *
   * @param name the QName
   * @param minLevel minimum level
   * @return a set with bits set for each matching path node
   */
  public BitSet match(final QNm name, final int minLevel, NodeKind nodeKind) {
    assertNotClosed();
    final Set<PathNode> set = qnmMapping.get(name);
    if (set == null) {
      return new BitSet(0);
    }
    final BitSet matches = new BitSet();
    for (final PathNode psn : set) {
      if (psn.getLevel() >= minLevel && psn.getPathKind() == nodeKind) {
        matches.set((int) psn.getNodeKey());
      }
    }
    return matches;
  }

  /**
   * Match a {@link QNm} with a specific level.
   *
   * @param name the QName
   * @param level minimum level
   * @param nodeKind the node type
   * @return a set with bits set for each matching path node
   */
  public Optional<PathNode> matchLevel(final QNm name, final int level, NodeKind nodeKind) {
    assertNotClosed();
    final Set<PathNode> set = qnmMapping.get(name);
    if (set == null) {
      return Optional.empty();
    }
    for (final PathNode pathNode : set) {
      if (pathNode.getLevel() == level && pathNode.getPathKind() == nodeKind) {
        return Optional.of(pathNode);
      }
    }

    return Optional.empty();
  }

  /**
   * Find every PathNode whose local name equals {@code localName}, regardless of namespace URI or
   * path depth. Used by the query-time PathStatistics short-circuit in
   * {@code SirixVectorizedExecutor} — for a query like {@code sum($doc[].age)} the caller passes
   * {@code "age"} and unions the stats across all matching paths.
   *
   * <p>
   * Scan is O(#distinct-paths) — PathSummary is small (typically &lt; 100 paths), so a linear walk
   * over {@link #qnmMapping} is faster than maintaining a second index. Returns an empty list if no
   * path matches.
   */
  public List<PathNode> findPathsByLocalName(final String localName) {
    assertNotClosed();
    if (localName == null) {
      return List.of();
    }
    if (!localNameIndex.isBuilt()) {
      localNameIndex.build(qnmMapping);
    }
    return localNameIndex.findByLocalName(localName);
  }

  /**
   * Existence-only variant of {@link #findPathsByLocalName(String)} — returns {@code true} when at
   * least one path's QNm has the given localName. Allocates nothing on the hot path; SIMD-scans
   * {@link #qnmMapping}'s dense localName-key array and stops on the first verified hit.
   */
  public boolean containsLocalName(final String localName) {
    assertNotClosed();
    if (localName == null) {
      return false;
    }
    if (!localNameIndex.isBuilt()) {
      localNameIndex.build(qnmMapping);
    }
    return localNameIndex.containsLocalName(localName);
  }

  /**
   * Get a set of PCRs matching the specified collection of paths
   *
   * @param expressions the paths to lookup
   * @return a set of PCRs matching the specified collection of paths
   * @throws SirixException if parsing a path fails
   */
  public LongSet getPCRsForPaths(final Collection<Path<QNm>> expressions) throws PathException {
    assertNotClosed();
    final LongSet pcrs = new LongOpenHashSet();
    for (final Path<QNm> path : expressions) {
      pcrs.addAll(getPCRsForPath(path));
    }
    return pcrs;
  }

  /**
   * Get the path node corresponding to the key.
   *
   * @param pathNodeKey path node key
   * @return path node corresponding to the provided key, or null if not found or deleted
   */
  public PathNode getPathNodeForPathNodeKey(final long pathNodeKey) {
    assertNotClosed();

    // Safe bounds check
    if (pathNodeKey < 0 || pathNodeKey >= pathNodeMapping.length) {
      return null;
    }

    final StructNode node = pathNodeMapping[(int) pathNodeKey];
    // Return null if the node is not a PathNode (e.g., if it's a DeletedNode)
    return node instanceof PathNode pathNode
        ? pathNode
        : null;
  }

  @Override
  public ImmutableNode getNode() {
    assertNotClosed();
    if (currentNode instanceof XmlDocumentRootNode) {
      return ImmutableXmlDocumentRootNode.of((XmlDocumentRootNode) currentNode);
    } else if (currentNode instanceof JsonDocumentRootNode) {
      return ImmutableJsonDocumentRootNode.of((JsonDocumentRootNode) currentNode);
    }
    return ImmutablePathNode.of((PathNode) currentNode);
  }

  /**
   * Get path class records (PCRs) for the specified path.
   *
   * @param path the path for which to get a set of PCRs
   * @return set of PCRs belonging to the specified path
   * @throws SirixException if anything went wrong
   */
  public LongSet getPCRsForPath(final Path<QNm> path) throws PathException {
    var pcrSet = pathCache.get(path);

    if (pcrSet != null) {
      return pcrSet;
    }

    // A writer's path summary shares its record reader with the document cursor. Keep its pin
    // while the cache-miss walk fetches the path-summary root through that reader.
    try (final RecordPageGuard guard = storageEngineReader.preserveRecordPageGuard()) {
      pcrSet = new LongOpenHashSet();

      final boolean isAttributePattern = path.isAttribute();
      final int pathLength = path.getLength();

      final long nodeKey = currentNode.getNodeKey();
      moveToDocumentRoot();
      for (final Axis axis = new DescendantAxis(this); axis.hasNext();) {
        axis.nextLong();
        final PathNode node = this.getPathNode();

        if (node == null) {
          continue;
        }

        if (node.getLevel() < pathLength) {
          continue;
        }

        if (isAttributePattern ^ (node.getPathKind() == NodeKind.ATTRIBUTE)) {
          continue;
        }

        final Path<QNm> nodePath = getPath();
        assert nodePath != null;
        if (path.matches(nodePath)) {
          pcrSet.add(node.getNodeKey());
        }
      }
      moveTo(nodeKey);
      pathCache.put(path, pcrSet);
      return pcrSet;
    }
  }

  @Override
  public boolean hasChildren() {
    assertNotClosed();
    return getStructuralNode().hasFirstChild();
  }

  /**
   * Get a path node.
   *
   * @return {@link PathNode} reference or null for the document root.
   */
  public PathNode getPathNode() {
    assertNotClosed();
    if (currentNode instanceof PathNode) {
      return (PathNode) currentNode;
    }
    return null;
  }

  @Override
  public boolean moveTo(final long nodeKey) {
    ReplayWorkDiagnostics.pathStep();
    assertNotClosed();

    if (!init && nodeKey != 0) {
      // Safe bounds check to avoid ArrayIndexOutOfBoundsException
      if (nodeKey < 0 || nodeKey >= pathNodeMapping.length) {
        if (DEBUG_PATH_SUMMARY) {
          LOGGER.debug("[PATH_SUMMARY-MOVETO] nodeKey out of bounds: nodeKey={}, arrayLength={}", nodeKey,
              pathNodeMapping.length);
        }
        return false;
      }

      final StructNode mappedNode = pathNodeMapping[(int) nodeKey];

      // Check if node exists AND is a PathNode (not a DeletedNode)
      if (mappedNode instanceof PathNode node) {
        if (DEBUG_PATH_SUMMARY) {
          LOGGER.debug("[PATH_SUMMARY-MOVETO] Found in pathNodeMapping: nodeKey={}", nodeKey);
        }
        currentNode = node;
        return true;
      } else {
        if (DEBUG_PATH_SUMMARY) {
          LOGGER.debug(
              "[PATH_SUMMARY-MOVETO] NOT in pathNodeMapping or deleted: nodeKey={}, arrayLength={}, init={}, nodeType={}",
              nodeKey, pathNodeMapping.length, init, mappedNode != null
                  ? mappedNode.getClass().getSimpleName()
                  : "null");
        }
        return false;
      }
    }

    if (DEBUG_PATH_SUMMARY) {
      LOGGER.debug("[PATH_SUMMARY-MOVETO] Loading from page (init={}): nodeKey={}", init, nodeKey);
    }

    // Remember old node and fetch new one.
    final StructNode oldNode = currentNode;
    StructNode newNode;
    try {
      newNode = storageEngineReader.getRecord(nodeKey, IndexType.PATH_SUMMARY, 0);
    } catch (final SirixIOException e) {
      newNode = null;
    }

    if (newNode == null) {
      if (DEBUG_PATH_SUMMARY) {
        LOGGER.debug("[PATH_SUMMARY-MOVETO]   -> Failed to load from page: nodeKey={}", nodeKey);
      }
      currentNode = oldNode;
      return false;
    } else {
      if (DEBUG_PATH_SUMMARY) {
        if (newNode instanceof PathNode pn) {
          LOGGER.debug("[PATH_SUMMARY-MOVETO]   -> Loaded from page: nodeKey={}, refCount={}, level={}", nodeKey,
              pn.getReferences(), pn.getLevel());
        } else {
          LOGGER.debug("[PATH_SUMMARY-MOVETO]   -> Loaded from page: nodeKey={}", nodeKey);
        }
      }
      currentNode = newNode;
      return true;
    }
  }

  /**
   * Follow a direct in-memory {@link PathNode} reference only when it is provably coherent: the
   * referenced instance must carry the node key the structural pointer names, and it must be the
   * instance {@link #pathNodeMapping} currently holds for that key.
   *
   * <p>
   * The in-memory parent/child/sibling references are wired once, at bulk-load time (see
   * {@code LevelOrderSettingInMemoryInstancesAxis}). {@link PathSummaryWriter} mutations do NOT
   * rewire them — a structural fix-up goes through {@code prepareRecordForModification}, which
   * replaces the mapping's instance with a fresh copy while the stale twin stays referenced by its
   * old neighbours. Following such a stale twin resurrects removed subtrees: a {@code PostOrderAxis}
   * walk then computes node keys that no longer resolve ("Failed to move to nodeKey: N", issue
   * #1099). The identity check against the mapping degrades those cases to the authoritative
   * {@link #moveTo(long)} path; in read-only readers the mapping and the reference graph hold the
   * same instances, so the fast path still always hits there.
   *
   * <p>
   * During construction ({@code init}) the mapping is still being populated from the very instances
   * being wired, so the reference is trusted as before.
   *
   * @param target the in-memory referenced instance (may be {@code null})
   * @param expectedKey the node key the structural pointer of the current node names
   * @return {@code true} if the cursor moved to {@code target}
   */
  private boolean moveToInMemoryInstance(final @Nullable PathNode target, final long expectedKey) {
    if (target == null || target.getNodeKey() != expectedKey) {
      return false;
    }
    if (!init) {
      final long key = target.getNodeKey();
      if (key < 0 || key >= pathNodeMapping.length || pathNodeMapping[(int) key] != target) {
        return false;
      }
    }
    currentNode = target;
    return true;
  }

  @Override
  public boolean moveToParent() {
    assertNotClosed();
    final StructNode node = getStructuralNode();
    if (!node.hasParent()) {
      return false;
    }
    if (node instanceof PathNode pathNode && moveToInMemoryInstance(pathNode.getParent(), pathNode.getParentKey())) {
      return true;
    }
    return moveTo(node.getParentKey());
  }

  @Override
  public boolean moveToFirstChild() {
    assertNotClosed();
    final StructNode node = getStructuralNode();
    if (!node.hasFirstChild()) {
      return false;
    }
    if (node instanceof PathNode pathNode
        && moveToInMemoryInstance(pathNode.getFirstChild(), pathNode.getFirstChildKey())) {
      return true;
    }
    return moveTo(node.getFirstChildKey());
  }

  @Override
  public boolean moveToLeftSibling() {
    assertNotClosed();
    final StructNode node = getStructuralNode();
    if (!node.hasLeftSibling()) {
      return false;
    }
    if (node instanceof PathNode pathNode
        && moveToInMemoryInstance(pathNode.getLeftSibling(), pathNode.getLeftSiblingKey())) {
      return true;
    }
    return moveTo(node.getLeftSiblingKey());
  }

  @Override
  public boolean moveToRightSibling() {
    assertNotClosed();
    final StructNode node = getStructuralNode();
    if (!node.hasRightSibling()) {
      return false;
    }
    if (node instanceof PathNode pathNode
        && moveToInMemoryInstance(pathNode.getRightSibling(), pathNode.getRightSiblingKey())) {
      return true;
    }
    return moveTo(node.getRightSiblingKey());
  }

  @Override
  public void close() {
    if (!isClosed) {
      // Immediately release all references.
      currentNode = null;
      isClosed = true;

      if (storageEngineReader != null && !storageEngineReader.isClosed()) {
        storageEngineReader.close();
      }
    }
  }

  /**
   * Make sure that the path summary is not yet closed when calling this method. Uses assert for zero
   * overhead in production (assertions disabled by default). Enable with -ea JVM flag during
   * development/testing.
   */
  private void assertNotClosed() {
    assert !isClosed : "Path summary is already closed.";
  }

  @Override
  public boolean moveToDocumentRoot() {
    return moveTo(Fixed.DOCUMENT_NODE_KEY.getStandardProperty());
  }

  /**
   * Get the current node as a structural node.
   *
   * @return structural node
   */
  private StructNode getStructuralNode() {
    if (currentNode != null) {
      return currentNode;
    }
    return new NullNode(null);
  }

  @Override
  public int getId() {
    throw new UnsupportedOperationException();
  }

  @Override
  public int getRevisionNumber() {
    assertNotClosed();
    return storageEngineReader.getRevisionNumber();
  }

  @Override
  public Instant getRevisionTimestamp() {
    assertNotClosed();
    return CommitTimestamps.toInstant(storageEngineReader.getActualRevisionRootPage().getRevisionTimestampMicros());
  }

  @Override
  public long getMaxNodeKey() {
    assertNotClosed();
    return storageEngineReader.getPathSummaryPage(storageEngineReader.getActualRevisionRootPage()).getMaxNodeKey(0);
  }

  @Override
  public boolean moveToNextFollowing() {
    assertNotClosed();
    while (!getStructuralNode().hasRightSibling() && currentNode.hasParent()) {
      moveToParent();
    }
    return moveToRightSibling();
  }

  @Override
  public QNm getName() {
    assertNotClosed();
    // Every named node this cursor can stand on is a PathNode -- the previous body already cast
    // currentNode to one unconditionally to read its path kind, so a NameNode that was not a
    // PathNode would have thrown here rather than returning anything.
    return currentNode instanceof PathNode pathNode
        ? nameOf(pathNode)
        : null;
  }

  @Override
  public int keyForName(final String pName) {
    assertNotClosed();
    return NamePageHash.generateHashForString(pName);
  }

  @Override
  public String nameForKey(final int key) {
    assertNotClosed();
    if (currentNode instanceof PathNode node) {
      return storageEngineReader.getName(key, node.getPathKind());
    } else {
      return "";
    }
  }

  @Override
  public boolean isClosed() {
    return isClosed;
  }

  @Override
  public ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> getResourceSession() {
    assertNotClosed();
    return resourceSession;
  }

  @Override
  public boolean moveToLastChild() {
    assertNotClosed();
    if (getStructuralNode().hasFirstChild()) {
      moveToFirstChild();

      while (getStructuralNode().hasRightSibling()) {
        moveToRightSibling();
      }

      return true;
    }
    return false;
  }

  /**
   * Get the path up to the root path node.
   *
   * @return path up to the root
   */
  public Path<QNm> getPath() {
    PathNode currNode = getPathNode();
    PathNode node = currNode;
    if (node == null) {
      moveToFirstChild();
      node = getPathNode();

      if (node == null) {
        return null;
      }
    }
    final Path<QNm> pathFromNode = node.getPath();
    if (!importedPathExpressions && pathFromNode != null) {
      return pathFromNode;
    }
    final long nodeKey = getNodeKey();
    moveTo(node.getNodeKey());
    final PathNode[] paths = new PathNode[node.getLevel()];
    for (int i = node.getLevel() - 1; i >= 0; i--) {
      paths[i] = node;
      moveToParent();
      node = getPathNode();
    }

    final Path<QNm> path = new Path<>();
    for (final PathNode pathNode : paths) {
      moveTo(pathNode.getNodeKey());
      if (pathNode.getPathKind() == NodeKind.ARRAY) {
        path.childArray();
      } else {
        appendStep(path, pathNode.getPathKind(), getName());
      }
    }
    moveTo(nodeKey);
    assert currNode != null;
    if (!importedPathExpressions) {
      currNode.setPath(path);
    }
    return path;
  }

  @Override
  public String toString() {
    final ToStringHelper helper = ToStringHelper.of(this);

    if (currentNode instanceof PathNode node) {
      helper.add("uri", storageEngineReader.getName(node.getURIKey(), node.getPathKind()));
      helper.add("prefix", storageEngineReader.getName(node.getPrefixKey(), node.getPathKind()));
      helper.add("localName", storageEngineReader.getName(node.getLocalNameKey(), node.getPathKind()));
    }

    helper.add("node", currentNode);
    return helper.toString();
  }

  /**
   * Get level of currently selected path node.
   *
   * @return level of currently selected path node
   */
  public int getLevel() {
    assertNotClosed();
    if (currentNode instanceof PathNode) {
      assert getPathNode() != null;
      return getPathNode().getLevel();
    }
    return 0;
  }

  @Override
  public boolean hasNode(final long key) {
    assertNotClosed();
    final long currNodeKey = currentNode.getNodeKey();
    final boolean retVal = moveTo(key);
    final boolean movedBack = moveTo(currNodeKey);
    assert movedBack : "moveTo(currNodeKey) must succeed!";
    return retVal;
  }

  @Override
  public boolean hasParent() {
    assertNotClosed();
    return currentNode.hasParent();
  }

  @Override
  public boolean hasFirstChild() {
    assertNotClosed();
    return getStructuralNode().hasFirstChild();
  }

  @Override
  public boolean hasLastChild() {
    assertNotClosed();
    // If it has a first child it also has a last child :)
    return getStructuralNode().hasFirstChild();
  }

  @Override
  public boolean hasLeftSibling() {
    assertNotClosed();
    return getStructuralNode().hasLeftSibling();
  }

  @Override
  public boolean hasRightSibling() {
    assertNotClosed();
    return getStructuralNode().hasRightSibling();
  }

  @Override
  public long getNodeKey() {
    assertNotClosed();
    return currentNode.getNodeKey();
  }

  @Override
  public long getLeftSiblingKey() {
    assertNotClosed();
    return getStructuralNode().getLeftSiblingKey();
  }

  @Override
  public long getRightSiblingKey() {
    assertNotClosed();
    return getStructuralNode().getRightSiblingKey();
  }

  @Override
  public long getFirstChildKey() {
    assertNotClosed();
    return getStructuralNode().getFirstChildKey();
  }

  @Override
  public long getLastChildKey() {
    assertNotClosed();
    if (getStructuralNode().hasFirstChild()) {
      moveToFirstChild();
      while (getStructuralNode().hasRightSibling()) {
        moveToRightSibling();
      }
      return currentNode.getNodeKey();
    }
    return Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public long getParentKey() {
    assertNotClosed();
    return currentNode.getParentKey();
  }

  @Override
  public NodeKind getKind() {
    assertNotClosed();
    return currentNode.getKind();
  }

  @Override
  public long getPathNodeKey() {
    assertNotClosed();
    return -1;
  }

  @Override
  public NodeKind getPathKind() {
    assertNotClosed();
    if (currentNode instanceof PathNode) {
      return ((PathNode) currentNode).getPathKind();
    }
    return NodeKind.NULL;
  }

  @Override
  public long getChildCount() {
    assertNotClosed();
    return getStructuralNode().getChildCount();
  }

  @Override
  public long getDescendantCount() {
    assertNotClosed();
    final ResourceConfiguration resourceConfig = resourceSession.getResourceConfig();
    if (!resourceConfig.hasDescendantCounts()) {
      // JAPI-112: path nodes of a resource without counts store none.
      throw DescendantCountSupport.refusal(resourceConfig);
    }
    return getStructuralNode().getDescendantCount();
  }

  @Override
  public NodeKind getFirstChildKind() {
    assertNotClosed();
    return NodeKind.PATH;
  }

  @Override
  public NodeKind getLastChildKind() {
    assertNotClosed();
    return NodeKind.PATH;
  }

  @Override
  public NodeKind getLeftSiblingKind() {
    assertNotClosed();
    return NodeKind.PATH;
  }

  @Override
  public NodeKind getParentKind() {
    assertNotClosed();
    if (currentNode.getParentKey() == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
      final var currentStructNode = getStructuralNode();
      moveToParent();
      final var parentKind = currentNode.getKind();
      currentNode = currentStructNode;
      return parentKind;
    }
    if (currentNode.getParentKey() == Fixed.NULL_NODE_KEY.getStandardProperty()) {
      return NodeKind.UNKNOWN;
    }
    return NodeKind.PATH;
  }

  @Override
  public NodeKind getRightSiblingKind() {
    assertNotClosed();
    return NodeKind.PATH;
  }

  /**
   * Get references.
   *
   * @return number of references of a node
   */
  public int getReferences() {
    assertNotClosed();
    if (currentNode.getKind() == NodeKind.XML_DOCUMENT) {
      return 1;
    } else {
      assert getPathNode() != null;
      return getPathNode().getReferences();
    }
  }

  @Override
  public boolean isDocumentRoot() {
    assertNotClosed();
    return currentNode.getKind() == NodeKind.XML_DOCUMENT || currentNode.getKind() == NodeKind.JSON_DOCUMENT;
  }

  @Override
  public boolean moveToPrevious() {
    assertNotClosed();
    final StructNode node = getStructuralNode();
    if (node.hasLeftSibling()) {
      // Left sibling node.
      boolean leftSiblMove = moveTo(node.getLeftSiblingKey());
      // Now move down to rightmost descendant node if it has one.
      while (hasFirstChild()) {
        moveToLastChild();
      }
      return leftSiblMove;
    }
    // Parent node.
    return moveTo(node.getParentKey());
  }

  @Override
  public boolean moveToNext() {
    assertNotClosed();
    final StructNode node = getStructuralNode();
    if (node.hasRightSibling()) {
      // Right sibling node.
      return moveTo(node.getRightSiblingKey());
    }
    // Next following node.
    return moveToNextFollowing();
  }

  @Override
  public CommitCredentials getCommitCredentials() {
    assertNotClosed();
    return storageEngineReader.getCommitCredentials();
  }

  public boolean isNameNode() {
    assertNotClosed();
    return currentNode instanceof NameNode;
  }

  public int getLocalNameKey() {
    assertNotClosed();
    if (currentNode instanceof NameNode) {
      return ((NameNode) currentNode).getLocalNameKey();
    }
    return -1;
  }

  public int getPrefixKey() {
    assertNotClosed();
    if (currentNode instanceof NameNode nameNode) {
      return nameNode.getPrefixKey();
    }
    return -1;
  }

  @Override
  public long getHash() {
    throw new UnsupportedOperationException();
  }

  @Override
  public String getValue() {
    throw new UnsupportedOperationException();
  }

  @Override
  public SirixDeweyID getDeweyID() {
    throw new UnsupportedOperationException();
  }

  @Override
  public int getPreviousRevisionNumber() {
    throw new UnsupportedOperationException();
  }

  /**
   * Install changed cache entries after a private identity import. Null entries remove a path;
   * logical roots name renamed/reparented/created/deleted path classes, including their descendants.
   * Existing cached path queries are repaired in place instead of rescanning the whole namespace.
   */
  public void applyImportedChanges(final Long2ObjectMap<StructNode> records, final LongSet logicalRoots) {
    assertNotClosed();
    requireNonNull(records);
    requireNonNull(logicalRoots);
    if (!storageEngineReader.hasTrxIntentLog()) {
      throw new IllegalStateException("Only a private write transaction may import paths");
    }
    if (records.isEmpty()) {
      return;
    }
    final long savedKey = currentNode.getNodeKey();
    // Remove every old binding before adding any new binding; renamed paths can exchange slots.
    for (final var keys = records.keySet().iterator(); keys.hasNext();) {
      final long key = keys.nextLong();
      final StructNode old = key < pathNodeMapping.length
          ? pathNodeMapping[(int) key]
          : null;
      if (old instanceof final PathNode path) {
        final QNm oldName = nameOf(path);
        final Set<PathNode> named = qnmMapping.get(oldName);
        if (named != null) {
          named.remove(path);
          if (named.isEmpty()) {
            qnmMapping.remove(oldName);
          }
        }
        childLookupCache.remove(path.getParentKey(), oldName, path.getPathKind());
      }
    }
    for (final var entry : records.long2ObjectEntrySet()) {
      final long key = entry.getLongKey();
      final StructNode node = entry.getValue();
      if (node == null) {
        if (key < pathNodeMapping.length) {
          pathNodeMapping[(int) key] = null;
        }
      } else {
        putMapping(key, node);
        if (node instanceof final PathNode path) {
          final QNm name = nameOf(path);
          qnmMapping.computeIfAbsent(name, ignored -> new ObjectOpenHashSet<>()).add(path);
          childLookupCache.put(path.getParentKey(), name, path.getPathKind(), key);
        }
      }
    }
    localNameIndex.invalidate();
    if (!logicalRoots.isEmpty()) {
      importedPathExpressions = true;
      refreshImportedPathMatches(logicalRoots);
    }
    if (!moveTo(savedKey)) {
      moveToDocumentRoot();
    }
  }

  private void refreshImportedPathMatches(final LongSet logicalRoots) {
    if (pathCache.isEmpty()) {
      return;
    }
    final LongSet affected = new LongOpenHashSet();
    final LongArrayList pending = new LongArrayList(logicalRoots.size());
    for (final var roots = logicalRoots.iterator(); roots.hasNext();) {
      pending.add(roots.nextLong());
    }
    while (!pending.isEmpty()) {
      final long key = pending.removeLong(pending.size() - 1);
      if (!affected.add(key)) {
        continue;
      }
      if (!moveTo(key)) {
        for (final LongSet matches : pathCache.values()) {
          matches.remove(key);
        }
        continue;
      }
      final PathNode node = getPathNode();
      if (node == null) {
        throw new IllegalStateException("Imported path class is not a path node: " + key);
      }
      final Path<QNm> actual = getPath();
      for (final var entry : pathCache.entrySet()) {
        final Path<QNm> pattern = entry.getKey();
        final LongSet matches = entry.getValue();
        if (node.getLevel() >= pattern.getLength()
            && pattern.isAttribute() == (node.getPathKind() == NodeKind.ATTRIBUTE) && pattern.matches(actual)) {
          matches.add(key);
        } else {
          matches.remove(key);
        }
      }
      long child = node.getFirstChildKey();
      while (child >= 0) {
        pending.add(child);
        if (!moveTo(child)) {
          throw new IllegalStateException("Missing imported path child " + child);
        }
        child = getRightSiblingKey();
      }
    }
  }

  public void clearCache() {
    pathCache.clear();
  }

  public void removeFromCache(final QNm name) {
    // A cached query path can END IN AN ARRAY STEP (e.g. a projection root
    // like /records/[]), whose tail() is null — such entries are invalidated
    // conservatively on ANY path-node insertion (they re-resolve on the next
    // lookup) instead of NPE-ing the insertion.
    pathCache.keySet().removeIf(path -> {
      final QNm tail = path.tail();
      return tail == null || tail.equals(name);
    });
  }

  private static class DictionaryHashStrategy implements LongHash.Strategy {

    @Override
    public int hashCode(long l) {
      return (int) (l ^ (l >>> 32));
    }

    @Override
    public boolean equals(long l1, long l2) {
      return l1 == l2;
    }
  }
}
