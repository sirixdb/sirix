package io.sirix.access.trx.node;

import io.sirix.utils.CommitTimestamps;
import io.sirix.utils.ReplayWorkDiagnostics;
import io.sirix.access.ReadTransactionScope;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.ItemList;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.cache.PageGuard;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.IndexType;
import io.sirix.index.name.NameHash;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.json.ArrayNode;
import io.sirix.node.json.BooleanNode;
import io.sirix.node.json.JsonDocumentRootNode;
import io.sirix.node.json.NumberNode;
import io.sirix.node.json.ObjectNamedArrayNode;
import io.sirix.node.json.ObjectNamedBooleanNode;
import io.sirix.node.json.ObjectNamedNullNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.node.json.ObjectNamedObjectNode;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.node.json.NullNode;
import io.sirix.node.json.StringNode;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.xml.AttributeNode;
import io.sirix.node.xml.CommentNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.node.xml.NamespaceNode;
import io.sirix.node.xml.PINode;
import io.sirix.node.xml.TextNode;
import io.sirix.node.xml.XmlDocumentRootNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageCursor;
import io.sirix.page.PageLayout;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowFormDiagnostics;
import io.sirix.page.row.RowRecord;
import io.sirix.service.xml.xpath.AtomicValue;
import io.sirix.service.xml.xpath.ItemListImpl;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;
import io.sirix.utils.NamePageHash;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * A skeletal implementation of a read-only node transaction.
 *
 * @param <T> the type of node cursor
 */
public abstract class AbstractNodeReadOnlyTrx<T extends NodeCursor & NodeReadOnlyTrx, W extends NodeTrx & NodeCursor, N extends ImmutableNode>
    implements InternalNodeReadOnlyTrx<N>, NodeCursor, NodeReadOnlyTrx, PageCursor {

  /**
   * ID of transaction.
   */
  protected final int id;

  /**
   * State of transaction including all cached stuff.
   *
   * <p>
   * Volatile because auto-commit swaps the engine from the commit-timer thread
   * ({@code reInstantiate()} closes the old engine, then publishes the new one via
   * {@link #setPageReadTransaction(StorageEngineReader)}) while the owning thread may concurrently
   * read — a plain field could pin a stale (closed) engine forever.
   */
  protected volatile StorageEngineReader storageEngineReader;

  /**
   * The revision this transaction works on, cached from the engine at every engine handoff. The value
   * is immutable per engine instance, so reading it here instead of dereferencing
   * {@link #storageEngineReader} keeps {@link #getRevisionNumber()} safe against the post-auto-commit
   * swap window in which the field is momentarily {@code null} or still points at the just-closed
   * engine (auto-commit explicitly invites such cross-thread reads).
   */
  private volatile int revisionNumber;

  /** Whether the revision was asked for (QRY-814). Set before this transaction is handed on. */
  private boolean revisionRequested;

  /**
   * The current node.
   */
  private N currentNode;

  /**
   * Resource manager this write transaction is bound to.
   */
  protected final InternalResourceSession<T, W> resourceSession;

  /** The query scope this transaction was begun in, if any (QRY-802). Set before it is published. */
  private @Nullable ReadTransactionScope scope;

  /**
   * Tracks whether the transaction is closed.
   */
  private volatile boolean isClosed;

  /**
   * One-shot latch making {@link #close()} run exactly once. {@link #isClosed} is only set at the END
   * of the close body (so {@code assertNotClosed} stays quiet during cleanup), which used to let a
   * concurrent or reentrant second close pass the {@code !isClosed} check and close the underlying
   * {@code StorageEngineReader} twice — double-deregistering its epoch-tracker ticket (issue #1102).
   * Compared and set on entry; losers return immediately. A boolean, like the other flags: a query
   * opens a reader for each resource and revision, and the flags share the space of one word.
   */
  @SuppressWarnings("unused")
  private volatile boolean closeInitiated;

  private static final VarHandle CLOSE_INITIATED_VH;
  private static final VarHandle GUARDED_PAGE_VH;

  static {
    try {
      CLOSE_INITIATED_VH =
          MethodHandles.lookup().findVarHandle(AbstractNodeReadOnlyTrx.class, "closeInitiated", boolean.class);
      GUARDED_PAGE_VH =
          MethodHandles.lookup().findVarHandle(AbstractNodeReadOnlyTrx.class, "guardedPage", KeyValueLeafPage.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /** Atomic values of this reader, which have negative keys. {@code null} until somebody asks for the list. */
  private @Nullable ItemList<AtomicValue> itemList;

  // ==================== CURSOR STATE ====================

  /**
   * The current node's key (used for delta decoding).
   */
  private long currentNodeKey;

  /**
   * The current node's kind.
   */
  private NodeKind currentNodeKind;

  /**
   * The page a read-only cursor holds one guard on, or {@code null}. The guard has no object: this
   * field is its holder. It keeps the page of the current record from eviction and MUST be released
   * when the cursor leaves the page, takes a detached record or closes. A write cursor holds none,
   * the transaction-intent log keeps its pages.
   */
  private @Nullable KeyValueLeafPage guardedPage;

  /**
   * The key of the page a read-only cursor holds, or -1. Used to detect same-page moves and avoid
   * guard release/reacquire overhead. A write cursor asks its writer for the page on every move and
   * leaves this alone. A page of rows has {@link #ROWS} here, which is the key of no page: a move on a
   * slotted page then never asks for rows, and a move on a page of rows does not ask what only slots need.
   */
  private long currentPageKey = -1;

  /** {@link #currentPageKey} while the cursor holds a page of rows. */
  private static final long ROWS = -2;

  /**
   * The page of the current record. Cached to avoid re-lookup when moving within the same page.
   */
  private KeyValueLeafPage currentPage;

  /**
   * Reusable BytesIn instance for reading node data. Avoids allocation on every moveTo() call.
   */
  private final MemorySegmentBytesIn reusableBytesIn = new MemorySegmentBytesIn(MemorySegment.NULL);

  // ==================== STRUCTURAL-KEY CACHE ====================
  //
  // The four structural keys are by far the hottest thing asked of a cursor on a read-only
  // traversal. A full-document serialization asks for the first-child and right-sibling key about
  // three times per node each — once in {@code DescendantAxis.nextKey}, once in the emitter, once
  // in {@code AbstractSerializer.serializeRevision} — and every ask paid the same price: an
  // {@code instanceof}, a megamorphic {@link StructNode} call over a dozen possible singleton
  // types, and a delta-varint decode out of the page's {@link MemorySegment}. Those repeats read a
  // value that cannot have changed: nothing but a reposition can alter what the cursor is looking
  // at.
  //
  // So each key is decoded at most once per position and kept in a primitive field, with
  // {@link #structKeysCached} recording which fields are live. Every reposition clears the mask, so
  // a stale key is never observable.
  //
  // Population is lazy rather than eager at {@code moveTo} time on purpose: a point read
  // ({@code moveTo} + {@code getValue}) touches no structural key at all and would otherwise pay
  // four decodes for nothing.

  private static final int FIRST_CHILD_CACHED = 1;
  private static final int RIGHT_SIBLING_CACHED = 1 << 1;
  private static final int LEFT_SIBLING_CACHED = 1 << 2;
  private static final int PARENT_CACHED = 1 << 3;
  /** No key: the value of the current record of a row was read from the page. */
  private static final int VALUE_READ = 1 << 4;

  /**
   * {@code Fixed.NULL_NODE_KEY}, hoisted so the hot comparisons are against a compile-time constant.
   */
  private static final long NULL_NODE_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();

  /** Which of the {@code cached*Key} fields hold a value for the CURRENT position. */
  private int structKeysCached;

  private long cachedFirstChildKey;
  private long cachedRightSiblingKey;
  private long cachedLeftSiblingKey;
  private long cachedParentKey;

  /**
   * Whether decoded structural keys may be remembered at all.
   *
   * <p>
   * False for write transactions. A writer mutates the record under the cursor in place —
   * {@code setFirstChildKey} while inserting a child, {@code setRightSiblingKey} while linking a
   * sibling — without repositioning, so there is no moment at which the mask could be invalidated and
   * a cached key would go stale under it. Read-only cursors have no such mutation, which is exactly
   * why the repeats are safe to elide there.
   */
  private boolean structKeyCacheEnabled;

  /**
   * Drop every cached structural key. Called from each repositioning entry point; the cost is one
   * store of a zero, which is why it can sit unconditionally at the top of {@link #moveTo(long)}.
   */
  private void invalidateStructKeys() {
    structKeysCached = 0;
  }

  /**
   * Resource configuration cached for hash type checks.
   */
  protected final ResourceConfiguration resourceConfig;

  /** Whether records have a DeweyID, which every move has to know. */
  private final boolean storesDeweyIds;

  /**
   * Cached {@link NodeStorageEngineReader} resolved once from {@link #storageEngineReader}. For
   * read-only transactions, this is the reader itself. For write transactions, this is the delegate
   * reader extracted from the writer. Used by {@link #moveTo(long)} to enable singleton mode without
   * per-call instanceof checks.
   */
  private NodeStorageEngineReader cachedNodeReader;

  /**
   * Cached {@link StorageEngineWriter} reference, non-null only for write transactions. Used by
   * {@link #moveToSingletonWrite} to resolve pages the transaction modified.
   */
  private StorageEngineWriter cachedWriter;

  /**
   * Constructor.
   *
   * @param trxId the transaction ID
   * @param pageReadTransaction the underlying read-only page transaction
   * @param documentNode the document root node
   * @param resourceSession The resource manager for the current transaction
   */
  protected AbstractNodeReadOnlyTrx(final int trxId, final StorageEngineReader pageReadTransaction,
      final N documentNode, final InternalResourceSession<T, W> resourceSession) {
    this.resourceSession = requireNonNull(resourceSession);
    this.id = trxId;
    this.storageEngineReader = requireNonNull(pageReadTransaction);
    this.revisionNumber = pageReadTransaction.getActualRevisionRootPage().getRevision();
    this.currentNode = requireNonNull(documentNode);
    this.isClosed = false;
    this.resourceConfig = resourceSession.getResourceConfig();
    this.storesDeweyIds = resourceConfig.areDeweyIDsStored;
    this.cachedNodeReader = resolveNodeReader(pageReadTransaction);
    this.cachedWriter = (pageReadTransaction instanceof StorageEngineWriter w)
        ? w
        : null;
    this.structKeyCacheEnabled = this.cachedWriter == null;

    // Initialize cursor state from document node.
    this.currentNodeKey = documentNode.getNodeKey();
    this.currentNodeKind = documentNode.getKind();
    if (cachedWriter == null && cachedNodeReader != null) {
      holdPageOfFirstRecord(documentNode, cachedNodeReader);
    }
  }

  /**
   * Stand on the document root as a move would leave the cursor there: on a singleton bound to a page
   * this cursor holds (JAPI-121). The reader has just read the record and holds its page, but only
   * until it reads anything else, so that guard is taken over; the record itself belongs to nobody
   * else yet and becomes the singleton of its kind. A record that is a copy needs no page.
   */
  private void holdPageOfFirstRecord(final N documentNode, final NodeStorageEngineReader reader) {
    final KeyValueLeafPage page = reader.getCurrentPage();
    if (page == null) {
      return;
    }
    final RowPage rows = page.rows();
    if (rows != null) {
      // The record is a late copy of a row, which is bound to no page. The cursor stands on that row itself, as after a move.
      rowRecord = reader.handOverRowRecord();
      if (!rows.isPageOf(currentNodeKey) || moveOnRows(currentNodeKey, page, rows) != RECORD_BOUND) {
        return;
      }
    } else {
      if (!(documentNode instanceof FlyweightNode root) || !root.isBoundTo(page.getSlottedPage())) {
        return;
      }
      singletonByKindId[currentNodeKind.getId() & 0xFF] = documentNode;
      currentSingleton = documentNode;
      currentNode = null;
      singletonMode = true;
    }
    if (!reader.handOverCurrentPageGuard()) {
      throw new IllegalStateException("Transaction is already closed.");
    }
    holdPage(page, rows, page.getPageKey());
  }

  final void setScope(final ReadTransactionScope scope) {
    this.scope = scope;
  }

  final boolean isBegunIn(final ReadTransactionScope candidate) {
    return scope == candidate;
  }

  @Override
  public N getCurrentNode() {
    if (currentNode != null) {
      return currentNode;
    }

    // When in singleton mode, create a snapshot (deep copy) of the singleton.
    // Snapshot semantics are required because singleton instances are reused across moveTo calls.
    if (SINGLETON_ENABLED && singletonMode) {
      if (currentSingleton == null) {
        bindViewOfRow();
      }
      currentNode = createSingletonSnapshot();
      return currentNode;
    }

    return currentNode;
  }

  /**
   * Create a deep copy snapshot of the current singleton node. The snapshot is a new object with all
   * values copied, safe to hold across cursor moves.
   *
   * @return a snapshot of the current singleton
   */
  @SuppressWarnings("unchecked")
  private N createSingletonSnapshot() {
    return switch (currentNodeKind) {
      case OBJECT -> (N) ((ObjectNode) currentSingleton).toSnapshot();
      case ARRAY -> (N) ((ArrayNode) currentSingleton).toSnapshot();
      case STRING_VALUE -> (N) ((StringNode) currentSingleton).toSnapshot();
      case NUMBER_VALUE -> (N) ((NumberNode) currentSingleton).toSnapshot();
      case BOOLEAN_VALUE -> (N) ((BooleanNode) currentSingleton).toSnapshot();
      case NULL_VALUE -> (N) ((NullNode) currentSingleton).toSnapshot();
      case OBJECT_NAMED_BOOLEAN -> (N) ((ObjectNamedBooleanNode) currentSingleton).toSnapshot();
      case OBJECT_NAMED_NUMBER -> (N) ((ObjectNamedNumberNode) currentSingleton).toSnapshot();
      case OBJECT_NAMED_STRING -> (N) ((ObjectNamedStringNode) currentSingleton).toSnapshot();
      case OBJECT_NAMED_NULL -> (N) ((ObjectNamedNullNode) currentSingleton).toSnapshot();
      case OBJECT_NAMED_OBJECT -> (N) ((ObjectNamedObjectNode) currentSingleton).toSnapshot();
      case OBJECT_NAMED_ARRAY -> (N) ((ObjectNamedArrayNode) currentSingleton).toSnapshot();
      case JSON_DOCUMENT -> (N) ((JsonDocumentRootNode) currentSingleton).toSnapshot();
      case ELEMENT -> (N) ((ElementNode) currentSingleton).toSnapshot();
      case ATTRIBUTE -> (N) ((AttributeNode) currentSingleton).toSnapshot();
      case TEXT -> (N) ((TextNode) currentSingleton).toSnapshot();
      case COMMENT -> (N) ((CommentNode) currentSingleton).toSnapshot();
      case PROCESSING_INSTRUCTION -> (N) ((PINode) currentSingleton).toSnapshot();
      case NAMESPACE -> (N) ((NamespaceNode) currentSingleton).toSnapshot();
      case XML_DOCUMENT -> (N) ((XmlDocumentRootNode) currentSingleton).toSnapshot();
      default -> throw new IllegalStateException("Unexpected singleton kind: " + currentNodeKind);
    };
  }

  @Override
  public void setCurrentNode(final @Nullable N currentNode) {
    assertNotClosed();
    invalidateStructKeys();
    this.currentNode = currentNode;

    if (currentNode != null) {
      this.singletonMode = false;
      this.currentSingleton = null;
      this.currentNodeKey = currentNode.getNodeKey();
      this.currentNodeKind = currentNode.getKind();
      // Release page guard since we're not reading from slot anymore
      releaseCurrentPageGuard();
    }
  }

  @Override
  public boolean storeDeweyIDs() {
    return resourceSession.getResourceConfig().areDeweyIDsStored;
  }

  @Override
  public ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> getResourceSession() {
    return resourceSession;
  }

  @Override
  public Optional<User> getUser() {
    return storageEngineReader.getActualRevisionRootPage().getUser();
  }

  @Override
  public boolean moveToPrevious() {
    assertNotClosed();
    // Use flyweight getters to avoid node materialization
    if (hasLeftSibling()) {
      // Left sibling node.
      boolean leftSiblMove = moveTo(getLeftSiblingKey());
      // Now move down to rightmost descendant node if it has one.
      while (hasFirstChild()) {
        leftSiblMove = moveToLastChild();
      }
      return leftSiblMove;
    }
    // Parent node.
    return moveTo(getParentKey());
  }

  @Override
  public NodeKind getLeftSiblingKind() {
    assertNotClosed();
    if (hasLeftSibling()) {
      // Save current position using flyweight-compatible getters
      final long savedNodeKey = getNodeKey();
      moveToLeftSibling();
      final NodeKind leftSiblingKind = getKind();
      moveTo(savedNodeKey);
      return leftSiblingKind;
    }
    return NodeKind.UNKNOWN;
  }

  @Override
  public long getLeftSiblingKey() {
    assertNotClosed();
    if ((structKeysCached & LEFT_SIBLING_CACHED) != 0) {
      return cachedLeftSiblingKey;
    }
    return loadLeftSiblingKey();
  }

  /**
   * Decode the left-sibling key of the current position, remembering it when the cursor is allowed
   * to. Split out of {@link #getLeftSiblingKey()} so the cache hit — the overwhelmingly common case
   * on a traversal — inlines as a mask test and a field read.
   */
  private long loadLeftSiblingKey() {
    if (fusedSyntheticChildMode) {
      return NULL_NODE_KEY;
    }
    final long leftSiblingKey = SINGLETON_ENABLED && singletonMode && currentSingleton instanceof StructNode sn
        ? sn.getLeftSiblingKey()
        : isOnRow()
            ? rowRecord.leftSiblingKey()
            : getStructuralNodeView().getLeftSiblingKey();
    if (structKeyCacheEnabled) {
      cachedLeftSiblingKey = leftSiblingKey;
      structKeysCached |= LEFT_SIBLING_CACHED;
    }
    return leftSiblingKey;
  }

  @Override
  public boolean hasLeftSibling() {
    assertNotClosed();
    if ((structKeysCached & LEFT_SIBLING_CACHED) != 0) {
      return cachedLeftSiblingKey != NULL_NODE_KEY;
    }
    if (fusedSyntheticChildMode) {
      return false;
    }
    if (SINGLETON_ENABLED && singletonMode) {
      return loadLeftSiblingKey() != NULL_NODE_KEY;
    }
    return getStructuralNodeView().hasLeftSibling();
  }

  @Override
  public boolean moveToLeftSibling() {
    assertNotClosed();
    // Use flyweight getter if available to avoid node materialization
    if (!hasLeftSibling()) {
      return false;
    }
    return moveTo(getLeftSiblingKey());
  }

  @Override
  public int keyForName(final String name) {
    assertNotClosed();
    return NamePageHash.generateHashForString(name);
  }

  @Override
  public String nameForKey(final int key) {
    assertNotClosed();
    return storageEngineReader.getName(key, getKind());
  }

  @Override
  public long getPathNodeKey() {
    assertNotClosed();
    if (SINGLETON_ENABLED && singletonMode && currentSingleton != null) {
      if (currentSingleton instanceof NameNode nameNode) {
        return nameNode.getPathNodeKey();
      }
      if (currentSingleton instanceof ArrayNode arrayNode) {
        return arrayNode.getPathNodeKey();
      }
      if (currentNodeKind == NodeKind.XML_DOCUMENT || currentNodeKind == NodeKind.JSON_DOCUMENT) {
        return 0;
      }
      return -1;
    }
    if (isOnRow()) {
      return switch (currentNodeKind) {
        case ARRAY, OBJECT_NAMED_BOOLEAN, OBJECT_NAMED_NUMBER, OBJECT_NAMED_STRING, OBJECT_NAMED_NULL,
            OBJECT_NAMED_OBJECT, OBJECT_NAMED_ARRAY, ELEMENT, ATTRIBUTE, NAMESPACE, PROCESSING_INSTRUCTION ->
          rowRecord.pathNodeKey();
        case JSON_DOCUMENT, XML_DOCUMENT -> 0;
        default -> -1;
      };
    }

    final ImmutableNode node = getCurrentNode();
    if (node instanceof NameNode) {
      return ((NameNode) node).getPathNodeKey();
    }
    if (node instanceof ArrayNode arrayNode) {
      return arrayNode.getPathNodeKey();
    }
    if (node.getKind() == NodeKind.XML_DOCUMENT || node.getKind() == NodeKind.JSON_DOCUMENT) {
      return 0;
    }
    return -1;
  }

  @Override
  public int getId() {
    assertNotClosed();
    return id;
  }

  @Override
  public boolean isRevisionRequested() {
    return revisionRequested;
  }

  @Override
  public void markRevisionRequested() {
    revisionRequested = true;
  }

  @Override
  public int getRevisionNumber() {
    assertNotClosed();
    // Served from the cached value instead of the engine: during the post-commit engine swap
    // (KEEP_OPEN auto-commit) the engine reference is transiently null or already closed, and
    // dereferencing it from another thread raced into "Transaction is already closed!" errors.
    return revisionNumber;
  }

  @Override
  public Instant getRevisionTimestamp() {
    assertNotClosed();
    return CommitTimestamps.toInstant(storageEngineReader.getActualRevisionRootPage().getRevisionTimestampMicros());
  }

  @Override
  public boolean moveToDocumentRoot() {
    assertNotClosed();
    return moveTo(Fixed.DOCUMENT_NODE_KEY.getStandardProperty());
  }

  @Override
  public boolean moveToParent() {
    assertNotClosed();
    return moveTo(getParentKey());
  }

  @Override
  public boolean moveToFirstChild() {
    assertNotClosed();

    // iter#31 pivot to Option B: fused OBJECT_NAMED_* records are leaves. No synthetic
    // child is emitted. Callers read the inline primitive value directly via
    // rtx.getValue() / getNumberValue() / etc.

    // Use flyweight getter if available to avoid node materialization
    if (!hasFirstChild()) {
      return false;
    }
    return moveTo(getFirstChildKey());
  }

  /**
   * @return true if the cursor currently targets a fused {@code OBJECT_NAMED_*} record (and we are
   *         NOT already descended into its synthetic child).
   */
  private boolean isOnFusedNamedPrimitive() {
    if (fusedSyntheticChildMode) {
      return false;
    }
    final NodeKind kind = SINGLETON_ENABLED && singletonMode
        ? currentNodeKind
        : getCurrentNode() != null
            ? (NodeKind) getCurrentNode().getKind()
            : null;
    return kind == NodeKind.OBJECT_NAMED_BOOLEAN || kind == NodeKind.OBJECT_NAMED_NUMBER
        || kind == NodeKind.OBJECT_NAMED_STRING || kind == NodeKind.OBJECT_NAMED_NULL;
  }

  /**
   * @return the underlying (non-synthetic) kind of the cursor, regardless of whether we are in fused
   *         synthetic-child mode.
   */
  protected NodeKind getFusedParentKind() {
    if (SINGLETON_ENABLED && singletonMode) {
      return currentNodeKind;
    }
    final N node = getCurrentNode();
    return node != null
        ? (NodeKind) node.getKind()
        : null;
  }

  /**
   * @return true if we are currently viewing the synthetic primitive-value child of a fused
   *         {@code OBJECT_NAMED_*} record (Option A virtual navigation).
   */
  public boolean isFusedSyntheticChild() {
    return fusedSyntheticChildMode;
  }

  @Override
  public final void prepareForApprovedSelfMove() {
    prepareForMove();
  }

  /**
   * {@inheritDoc}
   *
   * <p>
   * The write cursor reads straight from the record page the transaction-intent log serves, including
   * a page the previous rotation froze: its content stays current until a copy-on-write, and nothing
   * leases it. In singleton mode the cursor's flyweight is bound to that page's frame; in object mode
   * {@link #bindWritePageSlot} hands out the page's own materialized record, which is a flyweight
   * bound to the same frame. The next rotation retires that snapshot once its pages are on disk,
   * closes them and releases their frames, so a cursor still bound to one of them reads whatever the
   * frame holds next (another page, or zeros) and the mutation that triggered the rotation validates
   * and links the wrong record. Only the physical binding is refreshed here, through the same
   * TIL-aware resolution an ordinary move uses: the retired page is now served from its durable
   * offset. Position and the approved self-move marker are untouched; the decoded structural keys are
   * dropped because they are re-read from the binding.
   * </p>
   */
  @Override
  public final void rebindAfterStorageEpochRotation() {
    if (cachedWriter == null || currentNodeKey < 0) {
      return;
    }
    if (singletonMode) {
      if (currentPage == null || cachedWriter.isReadOnlyPageForRead(currentPage)) {
        // A durable read page is leased by the writer and survives the rotation.
        return;
      }
    } else if (!(currentNode instanceof FlyweightNode flyweight && flyweight.isBound())) {
      // A detached record is a heap copy; nothing of it lives in a frame the snapshot owns.
      return;
    }
    invalidateStructKeys();
    if (!moveToSingletonWrite(currentNodeKey, cachedWriter)) {
      throw new IllegalStateException(
          "Write cursor lost node " + currentNodeKey + " while re-binding after a storage-epoch rotation");
    }
  }

  @Override
  public final boolean tryMoveToLastAllocatedDocumentNode(final StorageEngineWriter writer, final long nodeKey) {
    if (cachedWriter != writer || writer.getAllocNodeKey() != nodeKey) {
      return false;
    }

    final KeyValueLeafPage page = writer.getAllocKvl();
    final int slotOffset = writer.getAllocSlotOffset();
    final long pageKey = nodeKey >> Constants.NDP_NODE_COUNT_EXPONENT;
    final int expectedSlotOffset = (int) (nodeKey & ((1 << Constants.NDP_NODE_COUNT_EXPONENT) - 1));
    if (page == null || page.isClosed() || page.getPageKey() != pageKey || slotOffset != expectedSlotOffset) {
      return false;
    }

    // Insertion preflight (including an async epoch rotation, when due) runs before the factory
    // allocates this record. No commit check or second document allocation occurs between that
    // allocation and this immediate bind. We can therefore use the exact active KVL/slot without
    // resolving the page through the TIL again. The slot binder below rereads the directory entry,
    // so parent/sibling updates that resized the same page's heap cannot leave a stale offset.
    prepareForMove();
    return bindWritePageSlot(nodeKey, page, writer);
  }

  private void prepareForMove() {
    assertNotClosed();
    fusedSyntheticChildMode = false;
    invalidateStructKeys();
  }

  @Override
  public boolean moveTo(final long nodeKey) {
    ReplayWorkDiagnostics.recordVisited();
    // Any move implicitly exits fused synthetic-child mode and invalidates structural keys decoded
    // at the old position. Keep this prelude shared with the approved write-cursor self-move path
    // so skipping only the physical rebind never skips observable cursor state changes.
    prepareForMove();

    // Handle negative keys (item list) - fall back to object mode
    if (nodeKey < 0) {
      return moveToItemList(nodeKey);
    }

    // A write transaction must resolve through its transaction-intent log on EVERY move, also to the
    // node it stands on: after an async epoch rotation the TIL container is copied on write to a NEW
    // modified-page instance while the superseded frozen instance stays OPEN for the background flush,
    // so a cursor that reuses its page keeps serving the frozen one for the rest of the epoch --
    // splitting reads from writes and durably corrupting the sibling chain (#1077). See the same
    // warning in moveToSingletonWrite. Skipping a self-move of a writer broke DiffFileCreationTest,
    // HashTest and OverallTest exactly that way.
    //
    // Asked first, so that a writer passes none of the tests of a reader.
    final StorageEngineWriter writer = cachedWriter;
    if (writer != null) {
      return SINGLETON_ENABLED && cachedNodeReader != null
          ? moveToSingletonWrite(nodeKey, writer)
          : moveToLegacy(nodeKey);
    }

    // Self-move of a READ-ONLY transaction: the cursor already sits on this node, so re-resolving it
    // would repeat the whole singleton bind -- page lookup, slot lookup, kind decode, flyweight rebind
    // -- to arrive back where it already is. Re-anchoring at a known node key is how the query layer
    // keeps its place (JsonDBObject.moveRtx does it on entry to every field access, and a scan does
    // that once per record), which put moveRtx at 71.8% inclusive of a warm filter scan.
    //
    // Placed AFTER the fused-synthetic-child reset and invalidateStructKeys() above, so the
    // observable side effects of a moveTo still happen -- only the redundant re-bind is skipped.
    // There is no TIL here, and the guard keeps the bound page alive, so reusing the binding is sound
    // and nobody has to ask whether the page is closed. A reader that holds a page has a record on it.
    if (nodeKey == currentNodeKey && currentPage != null) {
      assert currentSingleton != null || currentNode != null || currentPageKey == ROWS : "no record at " + nodeKey;
      return true;
    }

    // Asked here and not behind one more call, which would cost a move on a page of rows a tenth of what it takes.
    if (currentPageKey == ROWS) {
      return moveFromRows(nodeKey);
    }

    final NodeStorageEngineReader reader = cachedNodeReader;
    if (SINGLETON_ENABLED && reader != null) {
      return moveToSingleton(nodeKey, reader);
    }

    // Fallback to traditional object mode
    return moveToLegacy(nodeKey);
  }

  /**
   * Toggle for singleton mode. Set to true to enable singleton node reuse. Singleton mode uses
   * mutable singleton nodes that are repopulated on each moveTo(). When combined with cache checking,
   * uses cached records when available.
   */
  private static final boolean SINGLETON_ENABLED = true;

  /**
   * Whether currently in singleton mode (using singleton nodes).
   */
  private boolean singletonMode = false;

  /**
   * The current singleton node (set when in singletonMode).
   */
  private ImmutableNode currentSingleton;

  /** Where the cursor stands in a page of rows; it keeps the row from move to move. Made for the first one. */
  private @Nullable RowRecord rowRecord;

  /** The rows of the current page while {@link #currentPageKey} is {@link #ROWS}. */
  private @Nullable RowPage currentRows;

  /**
   * Array-based singleton lookup indexed by NodeKind.getId(). Replaces the 19-case switch in
   * getSingletonForKind with O(1) array access. Lazily populated on first access per kind. Max
   * NodeKind ID is 58 (VECTOR_INDEX_METADATA); sized to 64 so iter#30 OBJECT_NAMED_* IDs (48-51) fit
   * headroom.
   */
  private final ImmutableNode[] singletonByKindId = new ImmutableNode[64];

  /**
   * Option-A virtual-child mode for fused {@code OBJECT_NAMED_*} kinds.
   *
   * <p>
   * When {@code true}, the cursor is conceptually positioned on the synthetic primitive value child
   * of a fused node, while physically still bound to the fused record. In this mode:
   * {@code getKind()} returns the corresponding {@code OBJECT_*_VALUE} kind, {@code getValue()} /
   * {@code getBooleanValue()} / {@code getNumberValue()} report the primitive payload,
   * {@code hasFirstChild()} / {@code hasLeftSibling()} / {@code hasRightSibling()} return false
   * (synthetic child is a leaf), and {@code moveToParent()} clears the flag so we "return" to the
   * fused node proper.
   *
   * <p>
   * The flag is cleared on every call to {@link #moveTo(long)} entry as well as on {@link #close()} /
   * {@link #releaseCurrentPageGuard()}.
   */
  private boolean fusedSyntheticChildMode = false;

  /**
   * Move to a node using singleton mode (zero allocation). Repopulates a mutable singleton instance
   * from serialized data. NO allocation happens here - only when getCurrentNode() is called.
   *
   * @param nodeKey the node key to move to
   * @param reader the storage engine reader
   * @return true if the move was successful
   */
  private boolean moveToSingleton(final long nodeKey, final NodeStorageEngineReader reader) {
    final KeyValueLeafPage page = currentPage;
    // No page is held when the key of the held page is -1, and no node key belongs to page -1. A page of rows is held
    // under no key of a page either, so a move on slots does not ask for it.
    if (currentPageKey != nodeKey >> Constants.NDP_NODE_COUNT_EXPONENT) {
      return moveToOtherPage(nodeKey, reader);
    }
    // Not asked on each move: a page that is held refuses to be closed, and only closing frees it.
    assert !page.isClosed() : "page " + currentPageKey + " was closed under the cursor that holds it";
    // Same page: the guard this cursor holds covers the new record as well. The page is the complete
    // one of this revision, so a slot it does not have is settled without a second lookup.
    final int outcome = bindRecord(nodeKey, page);
    return outcome == RECORD_BOUND || outcome == RECORD_NOT_INLINE && moveToLegacy(nodeKey);
  }

  /**
   * Move a read-only cursor to a record of a page it does not hold.
   *
   * <p>
   * The page comes from the reader with one guard on it, and that guard becomes the cursor's. The
   * page the cursor stood on is given up last, after the cursor is bound to the new record, so a move
   * that finds nothing or throws leaves the cursor on its old record with the page of that record
   * held, and gives the new guard back (JAPI-121).
   * </p>
   */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  @SuppressWarnings("java:S1181")
  private boolean moveToOtherPage(final long nodeKey, final NodeStorageEngineReader reader) {
    RowFormDiagnostics.pageLookup();
    final KeyValueLeafPage page = reader.acquireDocumentPage(nodeKey);
    if (page == null) {
      return false;
    }
    final RowPage rows;
    final int outcome;
    try {
      rows = page.rows();
      if (rows == null) {
        outcome = bindRecord(nodeKey, page);
      } else {
        if (rowRecord == null) {
          rowRecord = new RowRecord();
        }
        outcome = moveOnRows(nodeKey, page, rows);
      }
    } catch (final RuntimeException | Error failure) {
      PageGuard.release(page);
      throw failure;
    }
    if (outcome != RECORD_BOUND) {
      PageGuard.release(page);
      return outcome == RECORD_NOT_INLINE && moveToLegacy(nodeKey);
    }
    holdPage(page, rows, nodeKey >> Constants.NDP_NODE_COUNT_EXPONENT);
    return true;
  }

  /**
   * The guard on the page is the cursor's from here on, and the one of the page it leaves is given back. On a page of rows it is
   * in singleton mode until it leaves it.
   *
   * <p>
   * {@link #close()} may run on another thread. It sets its latch before it takes the guard, and this method stores the
   * guard before it looks at the latch, so at least one of them gives it back. The exchange is the fence between
   * the two. It is paid once per page, never by a move within a page.
   * </p>
   */
  private void holdPage(final KeyValueLeafPage page, final @Nullable RowPage rows, final long pageKey) {
    final KeyValueLeafPage previous = (KeyValueLeafPage) GUARDED_PAGE_VH.getAndSet(this, page);
    if (previous != null) {
      PageGuard.release(previous);
    }
    if (closeInitiated) {
      releaseCurrentPageGuard();
      throw new IllegalStateException("Transaction is already closed.");
    }
    currentPage = page;
    if (rows == null) {
      currentPageKey = pageKey;
    } else {
      currentPageKey = ROWS;
      currentRows = rows;
      singletonMode = true;
    }
  }

  /** {@link #bindRecord}: the cursor stands on the record. */
  private static final int RECORD_BOUND = 0;

  /** {@link #bindRecord}: the page has no such record; the cursor is where it was. */
  private static final int RECORD_ABSENT = 1;

  /**
   * {@link #bindRecord}: the record is not complete on its page and has to be read as an object; the
   * cursor is where it was.
   */
  private static final int RECORD_NOT_INLINE = 2;

  /**
   * Put the cursor on a record of a page that stays readable while this method runs. The one place
   * that finds a slot and binds a singleton to it, for read and for write transactions; which page
   * the cursor holds afterwards is the caller's business. A read-only cursor comes here with a page of
   * slots only ({@link #moveOnRows} is for rows); for a write cursor a page of rows makes its slots.
   *
   * <p>
   * Everything that can fail on damaged or missing data (expanding a chunk, decoding the kind,
   * resolving the symbol table, reading the DeweyID) happens before the first field of the cursor or
   * of the singleton changes, because the singleton of the new record is the one the cursor stands on
   * whenever both have the same kind.
   * </p>
   *
   * @param nodeKey the node key
   * @param page the page of that key
   * @return {@link #RECORD_BOUND}, {@link #RECORD_ABSENT} or {@link #RECORD_NOT_INLINE}
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private int bindRecord(final long nodeKey, final KeyValueLeafPage page) {
    final int slotOffset = (int) (nodeKey & ((1 << Constants.NDP_NODE_COUNT_EXPONENT) - 1));

    // Check records[] first: Java objects are authoritative during write transactions
    // (modifications via prepareRecordForModification are NOT synced back to page heap)
    final DataRecord fromRecords = page.getRecord(slotOffset);
    if (fromRecords != null) {
      if (fromRecords.getKind() == NodeKind.DELETE) {
        return RECORD_ABSENT;
      }
      @SuppressWarnings("unchecked")
      final N node = (N) fromRecords;
      this.currentNode = node;
      this.currentNodeKind = (NodeKind) fromRecords.getKind();
      this.currentNodeKey = nodeKey;
      this.currentSingleton = null;
      this.singletonMode = false;
      return RECORD_BOUND;
    }

    // Locate the slot in place rather than through KeyValueLeafPage.getSlot, which materializes a
    // MemorySegment view per call. The bitmap decides whether there is a slot: the directory entry of
    // an empty slot is not cleared when a page is read from the store.
    final MemorySegment slottedPage = page.getSlottedPage();
    if (slottedPage == null || !PageLayout.isSlotPopulated(slottedPage, slotOffset)) {
      // Large-value overflow record (#1076): no slot, but the page carries an overflow reference.
      // Resolve through the object path — its record-persister deserialization matches the overflow
      // byte format for every node kind, whereas the singleton readFrom parsers expect the legacy
      // slot layout. Without this, moveTo of an overflow record returned false and
      // hasLeftSibling()/moveToLeftSibling() loops spun forever.
      return page.getPageReference(nodeKey) != null
          ? RECORD_NOT_INLINE
          : RECORD_ABSENT;
    }
    // A page loaded to answer one point lookup holds its records compressed until read. This is
    // the door that bypasses getSlot, so it is also the one that has to open the chunk itself; a
    // no-op branch on any eagerly decoded page.
    page.ensureChunkFor(slotOffset);
    // ONE 8-byte directory read for heap offset, length and kind. The kind of a flyweight slot is in
    // the entry, so the scattered heap byte is not fetched for it. A zero id means "not a flyweight
    // slot", where the heap byte remains authoritative.
    final long dirEntry = PageLayout.getDirEntry(slottedPage, slotOffset);
    final int heapOffset = PageLayout.dirEntryHeapOffset(dirEntry);
    final int nodeKindId = PageLayout.dirEntryNodeKindId(dirEntry);
    final int kindId = nodeKindId > 0
        ? nodeKindId
        : slottedPage.get(ValueLayout.JAVA_BYTE, (long) PageLayout.HEAP_START + heapOffset) & 0xFF;
    final NodeKind kind = NodeKind.getKind((byte) kindId);

    final ImmutableNode singleton = getSingletonForKind(kindId, kind);
    if (singleton == null) {
      if (kind == NodeKind.DELETE) {
        return RECORD_ABSENT;
      }
      throw new IllegalStateException("Record " + nodeKey + " has the kind " + kind + ", which no document node has");
    }

    // MUST always be set on the singleton (even null) to clear what its previous record left.
    // setDeweyIDBytes stores raw bytes lazily — no SirixDeweyID parsing until getDeweyID() is called.
    final byte[] deweyId = storesDeweyIds
        ? page.getDeweyIdAsByteArray(slotOffset)
        : null;

    // Kind 0 marks a record inline in its generic form, because its flyweight form is too long for a
    // slot: those bytes have no offset table to bind to.
    if (nodeKindId > 0) {
      final long recordBase = PageLayout.heapAbsoluteOffset(heapOffset);
      // Bind to the slotted page (zero-copy, no parsing). A switch and not one call through
      // FlyweightNode: every move of every cursor comes through here, so that call would see all kinds
      // and could not be inlined. The kinds a document is made of have a call of their own. The switch
      // stands in this method because a method that holds it is too large to be inlined itself.
      //
      // Two checks belong to single kinds. A named string or number can keep metadata in its slot
      // while its value is on another page. A string needs the symbol table of its page, resolved
      // before the bind because that can fail; null is meaningful and clears the previous table.
      switch (kind) {
        case OBJECT -> ((ObjectNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
        case ARRAY -> ((ArrayNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
        case STRING_VALUE -> {
          final byte[] fsstTable = resolvedFsstSymbolTable(page, storageEngineReader);
          final StringNode node = (StringNode) singleton;
          node.bind(slottedPage, recordBase, nodeKey, slotOffset);
          node.setFsstSymbolTable(fsstTable);
        }
        case NUMBER_VALUE -> ((NumberNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
        case BOOLEAN_VALUE -> ((BooleanNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
        case OBJECT_NAMED_BOOLEAN ->
          ((ObjectNamedBooleanNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
        case OBJECT_NAMED_NUMBER -> {
          if (page.isFusedOverflowDescriptor(slotOffset, recordBase, false)) {
            return RECORD_NOT_INLINE;
          }
          ((ObjectNamedNumberNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
        }
        case OBJECT_NAMED_STRING -> {
          if (page.isFusedOverflowDescriptor(slotOffset, recordBase, true)) {
            return RECORD_NOT_INLINE;
          }
          final byte[] fsstTable = resolvedFsstSymbolTable(page, storageEngineReader);
          final ObjectNamedStringNode node = (ObjectNamedStringNode) singleton;
          node.bind(slottedPage, recordBase, nodeKey, slotOffset);
          node.setFsstSymbolTable(fsstTable);
        }
        case OBJECT_NAMED_OBJECT ->
          ((ObjectNamedObjectNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
        case OBJECT_NAMED_ARRAY ->
          ((ObjectNamedArrayNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
        case ELEMENT -> ((ElementNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
        case ATTRIBUTE -> ((AttributeNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
        case TEXT -> ((TextNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
        default -> ((FlyweightNode) singleton).bind(slottedPage, recordBase, nodeKey, slotOffset);
      }
      if (storesDeweyIds && singleton instanceof Node node) {
        node.setDeweyIDBytes(deweyId);
      }
    } else {
      final int recordLength = PageLayout.getRecordOnlyLength(slottedPage, slotOffset);
      if (recordLength <= 0) {
        return page.getPageReference(nodeKey) != null
            ? RECORD_NOT_INLINE
            : RECORD_ABSENT;
      }
      populateFromGenericForm(singleton,
          slottedPage.asSlice((long) PageLayout.HEAP_START + heapOffset, recordLength), nodeKey, deweyId, kind, page);
    }

    this.currentSingleton = singleton;
    this.currentNodeKind = kind;
    this.currentNodeKey = nodeKey;
    this.currentNode = null; // Clear - will be created lazily by getCurrentNode()
    this.singletonMode = true;
    return RECORD_BOUND;
  }

  /**
   * Fill a singleton from a record in its generic form, whose parser writes field by field: damaged
   * bytes stop it half way. If the cursor stands on that very singleton, it is bound to its own
   * record again before the failure is passed on.
   */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  @SuppressWarnings("java:S1181")
  private void populateFromGenericForm(final ImmutableNode singleton, final MemorySegment recordSegment,
      final long nodeKey, final byte @Nullable [] deweyId, final NodeKind kind, final KeyValueLeafPage page) {
    // Reuse BytesIn instance - just reset to new segment and offset (skip kind byte)
    reusableBytesIn.reset(recordSegment, 1);
    try {
      populateSingleton(singleton, reusableBytesIn, nodeKey, deweyId, kind, page);
    } catch (final RuntimeException | Error failure) {
      if (singletonMode && singleton == currentSingleton && nodeKey != currentNodeKey && currentPage != null
          && !currentPage.isClosed()) {
        try {
          if (currentPageKey == ROWS) {
            moveOnRows(currentNodeKey, currentPage, currentRows); // a view of the row is made again when it is asked for
          } else {
            bindRecord(currentNodeKey, currentPage);
          }
        } catch (final RuntimeException | Error rebindFailure) {
          failure.addSuppressed(rebindFailure);
        }
      }
      throw failure;
    }
  }

  /**
   * Move from a page of rows, which the cursor holds: nobody can close it, and it keeps its rows when somebody
   * else makes slots of them. So a move inside the row asks nothing about the page (FMT-272, rule 5).
   */
  private boolean moveFromRows(final long nodeKey) {
    final RowRecord currentRow = rowRecord;
    final int kindId = currentRow.isInRow(nodeKey)
        ? currentRow.moveInRow(nodeKey)
        : currentRow.isInNextRow(nodeKey)
            ? currentRow.moveInNextRow(nodeKey)
            : currentRow.moveToRow(currentRows, nodeKey);
    if (kindId > 0) {
      standOnRow(nodeKey, kindId);
      return true;
    }
    return moveBesideRows(nodeKey, kindId);
  }

  /** A move on a page of rows to a slot whose record no row has. */
  private boolean moveBesideRows(final long nodeKey, final int kindId) {
    return switch (kindId) {
      case RowRecord.GONE -> false;
      case RowRecord.NO_ROW -> switch (bindSlotBesideRows(nodeKey, currentPage,
          StorageEngineReader.recordPageOffset(nodeKey))) {
        case RECORD_BOUND -> true;
        case RECORD_ABSENT -> false;
        default -> leaveRows(nodeKey);
      };
      default -> leaveRows(nodeKey);
    };
  }

  /** Move to another page, or to a record in an overflow page of this one. */
  private boolean leaveRows(final long nodeKey) {
    final RowRecord currentRow = rowRecord;
    final RowPage left = currentRows;
    // This is the complete page of the revision: what it does not have itself is settled without a second lookup.
    final boolean moved = left.isPageOf(nodeKey)
        ? moveToLegacy(nodeKey)
        : moveToOtherPage(nodeKey, cachedNodeReader);
    if (moved && (currentPageKey != ROWS || currentRows != left) && currentRow.isOn(left)) {
      currentRow.leave(); // a view of it must not read what is not held any more
    }
    return moved;
  }

  /**
   * Put the cursor on a record of a page of rows (FMT-272, rules 2 and 8). There is no view of it before somebody
   * needs one: the cursor answers from the row. Which page the cursor holds afterwards is the caller's business.
   *
   * @return {@link #RECORD_BOUND}, {@link #RECORD_ABSENT} or {@link #RECORD_NOT_INLINE}
   */
  private int moveOnRows(final long nodeKey, final KeyValueLeafPage page, final RowPage rows) {
    final int slotOffset = StorageEngineReader.recordPageOffset(nodeKey);
    assert page.getRecord(slotOffset) == null : "a page of rows keeps an object of record " + nodeKey;
    final int kindId = rowRecord.moveTo(rows, slotOffset);
    if (kindId > 0 && kindId != RowRecord.REMOVED) {
      standOnRow(nodeKey, kindId);
      return RECORD_BOUND;
    }
    return switch (kindId) {
      case RowRecord.NO_ROW -> bindSlotBesideRows(nodeKey, page, slotOffset);
      case RowRecord.REMOVED -> RECORD_ABSENT;
      default -> RECORD_NOT_INLINE;
    };
  }

  private void standOnRow(final long nodeKey, final int kindId) {
    currentNodeKind = NodeKind.getKind((byte) kindId);
    currentNodeKey = nodeKey;
    // Most moves find these as they are, and to look is cheaper than to store a reference.
    if (currentSingleton != null) {
      currentSingleton = null;
    }
    if (currentNode != null) {
      currentNode = null;
    }
  }

  /** A slot that a page of rows has from a fragment in the slotted form. */
  private int bindSlotBesideRows(final long nodeKey, final KeyValueLeafPage page, final int slotOffset) {
    final KeyValueLeafPage rest = page.slottedRest();
    if (rest == null || !rest.hasSlot(slotOffset)) {
      return page.getPageReference(nodeKey) == null
          ? RECORD_ABSENT
          : RECORD_NOT_INLINE;
    }
    if (rest.isFusedOverflowDescriptor(slotOffset)) {
      return RECORD_NOT_INLINE;
    }
    final int kindId = rest.getSlotNodeKindId(slotOffset);
    if (kindId == 0) {
      // Stored without a directory kind, as a removed marker is. The object path parses what is none.
      return rest.isRemovedMarker(slotOffset)
          ? RECORD_ABSENT
          : RECORD_NOT_INLINE;
    }
    final NodeKind kind = NodeKind.getKind((byte) kindId);
    final ImmutableNode singleton = getSingletonForKind(kindId, kind);
    final MemorySegment slots = rest.getSlottedPage();
    ((FlyweightNode) singleton).bind(slots,
        PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(slots, slotOffset)), nodeKey, slotOffset);
    if (storesDeweyIds) {
      ((Node) singleton).setDeweyIDBytes(rest.getDeweyIdAsByteArray(slotOffset));
    }
    // The merge has decompressed the texts, so there is no symbol table to hand on.
    currentSingleton = singleton;
    currentNodeKind = kind;
    currentNodeKey = nodeKey;
    currentNode = null;
    singletonMode = true;
    return RECORD_BOUND;
  }

  /** Whether the cursor stands on a record of a row of which nobody has asked for a view yet. */
  private boolean isOnRow() {
    return currentSingleton == null && singletonMode;
  }

  /**
   * What answers a question about the current record, or {@code null} if {@link #currentRow} does. One question tells
   * both: to ask for the row first and for the view after it costs each read of a slot a second look.
   */
  protected final @Nullable ImmutableNode viewUnlessOnRow() {
    if (currentNode != null) {
      return currentNode;
    }
    if (SINGLETON_ENABLED && singletonMode) {
      return currentSingleton;
    }
    throw new IllegalStateException("An open cursor must have a current node");
  }

  /** The record of the row on which the cursor stands. Only right where {@link #viewUnlessOnRow} is {@code null}. */
  protected final RowRecord currentRow() {
    return rowRecord;
  }

  /**
   * {@link #currentRow} for somebody who takes the value out of the page. Whoever asks for the value a second time gets
   * {@code null} and has to take the view, which keeps the value, so that it is read twice at most.
   */
  protected final @Nullable RowRecord rowForValue() {
    if ((structKeysCached & VALUE_READ) != 0) {
      bindViewOfRow();
      return null;
    }
    structKeysCached |= VALUE_READ;
    return rowRecord;
  }

  /** Make the view of the record of a row, for whoever needs a node. It stays that of the cursor until it moves. */
  protected final ImmutableNode bindViewOfRow() {
    final ImmutableNode singleton = getSingletonForKind(currentNodeKind.getId() & 0xFF, currentNodeKind);
    ((FlyweightNode) singleton).bindRow(rowRecord);
    if (storesDeweyIds) {
      ((Node) singleton).setDeweyIDBytes(rowRecord.label());
    }
    currentSingleton = singleton;
    return singleton;
  }

  /**
   * Write-transaction singleton moveTo. Uses the writer for current-revision page resolution. Falls
   * back to moveToLegacy when the page is unchanged from the committed base revision.
   *
   * @param nodeKey the node key to move to
   * @param writer the storage engine writer (for TIL page resolution)
   * @return true if the move was successful
   */
  private boolean moveToSingletonWrite(final long nodeKey, final StorageEngineWriter writer) {
    // Inline pageKey: all index types use exponent 10, avoids assertNotClosed + switch overhead
    final long targetPageKey = nodeKey >> Constants.NDP_NODE_COUNT_EXPONENT;
    final KeyValueLeafPage previousPage = currentPage;
    KeyValueLeafPage page;

    // Resolve through the writer's TIL on EVERY move (getModifiedPageForRead has an O(1)
    // most-recent-container fast path). Do NOT reuse currentPage by (pageKey, !isClosed) alone:
    // after an async epoch rotation the TIL container is CoW'd to a NEW modified-page instance
    // while the superseded frozen instance stays OPEN for the background flush — an
    // isClosed()-based reuse check keeps serving the frozen instance for the rest of the epoch,
    // splitting reads (stale frozen page) from writes (CoW page). For a hot parent whose
    // firstChildKey advances with every insert, that durably corrupts the sibling chain: each
    // new node links to the stale first child, silently orphaning everything inserted after the
    // epoch boundary (#1077). On the synchronous path the superseded instance is closed by
    // TransactionIntentLog.put, which is why the old fast path appeared safe.
    page = writer.getModifiedPageForRead(targetPageKey, IndexType.DOCUMENT, -1);
    if (page == null) {
      final boolean moved = moveToLegacy(nodeKey);
      if (moved) {
        writer.releasePageForRead(previousPage);
        currentPage = null;
      }
      return moved;
    }

    if (writer.isReadOnlyPageForRead(page)) {
      final boolean moved;
      try {
        moved = moveToDetachedWritePage(nodeKey, page, writer);
      } catch (final RuntimeException | Error failure) {
        if (page != previousPage) {
          writer.releasePageForRead(page);
        }
        currentPage = previousPage;
        throw failure;
      }
      if (moved) {
        if (previousPage != page) {
          writer.releasePageForRead(previousPage);
        }
        currentPage = page;
      } else {
        if (page != previousPage) {
          writer.releasePageForRead(page);
        }
        currentPage = previousPage;
      }
      return moved;
    }

    boolean moved = bindWritePageSlot(nodeKey, page, writer);
    if (!moved) {
      // A record that cannot be read throws here, before anything of the cursor has changed (FMT-248).
      // A page of a bulk import is finished: a record that is not in its heap is read, never prepared.
      moved = page.isAdoptedImmutableForFlush()
          ? moveToDetachedWritePage(nodeKey, page, writer)
          : moveToLegacyWrite(nodeKey, writer);
    }
    if (moved) {
      if (singletonMode) {
        if (previousPage != page) {
          writer.releasePageForRead(previousPage);
        }
      } else {
        writer.releasePageForRead(previousPage);
        writer.releasePageForRead(page);
        currentPage = null;
      }
    } else {
      if (page != previousPage) {
        writer.releasePageForRead(page);
      }
      currentPage = previousPage;
    }
    return moved;
  }

  private boolean moveToDetachedWritePage(final long nodeKey, final KeyValueLeafPage page,
      final StorageEngineWriter writer) {
    final DataRecord newNode = writer.getDetachedRecordForRead(page, nodeKey);
    if (newNode == null) {
      return false;
    }
    setCurrentNode((N) newNode);
    return true;
  }

  private boolean moveToLegacyWrite(final long nodeKey, final StorageEngineWriter writer) {
    final DataRecord newNode = writer.getRecord(nodeKey, IndexType.DOCUMENT, -1);
    if (newNode == null) {
      return false;
    }
    setCurrentNode((N) newNode);
    currentNodeKey = nodeKey;
    return true;
  }

  /**
   * Bind this cursor's own singleton to a record on an already-resolved write page.
   *
   * <p>
   * The node factory owns a separate set of reusable creation singletons. Never installing one of
   * those objects as the cursor node is essential: the next same-kind creation rebinds the factory
   * singleton in place. This method instead selects and binds the read cursor's private singleton,
   * exactly like the ordinary TIL-aware write move.
   * </p>
   */
  private boolean bindWritePageSlot(final long nodeKey, final KeyValueLeafPage page, final StorageEngineWriter writer) {
    if (bindRecord(nodeKey, page) != RECORD_BOUND) {
      return false;
    }
    // No guard: the transaction-intent log, or the writer's own lease, keeps this page.
    replaceCurrentWritePage(page, writer);
    return true;
  }

  private void replaceCurrentWritePage(final KeyValueLeafPage page, final StorageEngineWriter writer) {
    final KeyValueLeafPage previousPage = currentPage;
    if (previousPage != page) {
      assert guardedPage == null : "a write cursor gives pages back to its writer and holds no guard";
      currentPage = page;
      page.setCursor(this);
      writer.releasePageForRead(previousPage);
    }
  }

  /**
   * A change of a record made its page grow: this cursor goes on reading the same bytes (TXN-924).
   */
  @Override
  public void frameReplaced(final MemorySegment former, final MemorySegment frame) {
    if (!(currentSingleton instanceof FlyweightNode node)) {
      return;
    }
    if (node.isBoundTo(former)) {
      node.moveToFrame(frame);
    } else if (!node.isBound()) {
      // A record in its general form reads its fields from the former frame when they are asked for.
      currentNode = getCurrentNode();
      currentSingleton = null;
      singletonMode = false;
    }
  }

  /**
   * Resolve a cold page's dictionary reference before a singleton reads FSST payload bytes.
   * Already-resolved pages take one field read and one predictable branch; dictionary access is paid
   * only once, when a positive table id has not yet been resolved to bytes.
   */
  private static byte[] resolvedFsstSymbolTable(final KeyValueLeafPage page, final StorageEngineReader reader) {
    byte[] fsstTable = page.getFsstSymbolTable();
    if (fsstTable != null || page.getFsstSymbolTableId() == KeyValueLeafPage.NO_FSST_SYMBOL_TABLE_ID) {
      return fsstTable;
    }

    reader.ensureFsstSymbolTable(page);
    fsstTable = page.getFsstSymbolTable();
    if (fsstTable == null) {
      throw new IllegalStateException("FSST symbol table " + page.getFsstSymbolTableId()
          + " remained unresolved for document record page " + page.getPageKey());
    }
    return fsstTable;
  }

  /**
   * Get the singleton instance for a given node kind. Lazily creates singletons on first use.
   *
   * @param id the id of the kind, not negative
   * @param kind the node kind
   * @return the singleton instance, or null if not supported
   */
  private ImmutableNode getSingletonForKind(final int id, final NodeKind kind) {
    if (id >= singletonByKindId.length) {
      return null;
    }
    ImmutableNode singleton = singletonByKindId[id];
    if (singleton != null) {
      return singleton;
    }
    singleton = createSingletonForKind(kind);
    if (singleton != null) {
      singletonByKindId[id] = singleton;
    }
    return singleton;
  }

  /**
   * Create a singleton instance for the given node kind (cold path, called once per kind).
   */
  private ImmutableNode createSingletonForKind(NodeKind kind) {
    return switch (kind) {
      case OBJECT -> new ObjectNode(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, resourceConfig.nodeHashFunction, (byte[]) null);
      case ARRAY -> new ArrayNode(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, resourceConfig.nodeHashFunction, (byte[]) null);
      case STRING_VALUE -> new StringNode(0, 0, 0, 0, 0, 0, 0, null, resourceConfig.nodeHashFunction, (byte[]) null);
      case NUMBER_VALUE -> new NumberNode(0, 0, 0, 0, 0, 0, 0, 0, resourceConfig.nodeHashFunction, (byte[]) null);
      case BOOLEAN_VALUE -> new BooleanNode(0, 0, 0, 0, 0, 0, 0, false, resourceConfig.nodeHashFunction, (byte[]) null);
      case NULL_VALUE -> new NullNode(0, 0, 0, 0, 0, 0, 0, resourceConfig.nodeHashFunction, (byte[]) null);
      case OBJECT_NAMED_BOOLEAN -> new ObjectNamedBooleanNode(0, resourceConfig.nodeHashFunction);
      case OBJECT_NAMED_NUMBER -> new ObjectNamedNumberNode(0, resourceConfig.nodeHashFunction);
      case OBJECT_NAMED_STRING -> new ObjectNamedStringNode(0, resourceConfig.nodeHashFunction);
      case OBJECT_NAMED_NULL -> new ObjectNamedNullNode(0, resourceConfig.nodeHashFunction);
      case OBJECT_NAMED_OBJECT -> new ObjectNamedObjectNode(0, resourceConfig.nodeHashFunction);
      case OBJECT_NAMED_ARRAY -> new ObjectNamedArrayNode(0, resourceConfig.nodeHashFunction);
      case JSON_DOCUMENT -> new JsonDocumentRootNode(0, resourceConfig.nodeHashFunction);
      case ELEMENT -> new ElementNode(0, resourceConfig.nodeHashFunction);
      case ATTRIBUTE -> new AttributeNode(0, resourceConfig.nodeHashFunction);
      case TEXT -> new TextNode(0, resourceConfig.nodeHashFunction);
      case COMMENT -> new CommentNode(0, resourceConfig.nodeHashFunction);
      case PROCESSING_INSTRUCTION -> new PINode(0, resourceConfig.nodeHashFunction);
      case NAMESPACE -> new NamespaceNode(0, resourceConfig.nodeHashFunction);
      case XML_DOCUMENT -> new XmlDocumentRootNode(0, resourceConfig.nodeHashFunction);
      default -> null;
    };
  }

  /**
   * Populate a singleton node from serialized data.
   *
   * @param singleton the singleton to populate
   * @param source the BytesIn source positioned after the kind byte
   * @param nodeKey the node key
   * @param deweyId the DeweyID bytes
   * @param kind the node kind
   */
  private void populateSingleton(ImmutableNode singleton, BytesIn<?> source, long nodeKey, byte[] deweyId,
      NodeKind kind, KeyValueLeafPage page) {
    switch (kind) {
      case OBJECT ->
        ((ObjectNode) singleton).readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
      case ARRAY ->
        ((ArrayNode) singleton).readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
      case STRING_VALUE -> {
        StringNode stringNode = (StringNode) singleton;
        stringNode.readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
        stringNode.setFsstSymbolTable(resolvedFsstSymbolTable(page, storageEngineReader));
      }
      case NUMBER_VALUE ->
        ((NumberNode) singleton).readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
      case BOOLEAN_VALUE ->
        ((BooleanNode) singleton).readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
      case NULL_VALUE ->
        ((NullNode) singleton).readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
      case OBJECT_NAMED_BOOLEAN -> ((ObjectNamedBooleanNode) singleton).readFrom(source, nodeKey, deweyId,
          resourceConfig.nodeHashFunction, resourceConfig);
      case OBJECT_NAMED_NUMBER -> ((ObjectNamedNumberNode) singleton).readFrom(source, nodeKey, deweyId,
          resourceConfig.nodeHashFunction, resourceConfig);
      case OBJECT_NAMED_STRING -> {
        ObjectNamedStringNode namedStr = (ObjectNamedStringNode) singleton;
        namedStr.readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
        namedStr.setFsstSymbolTable(resolvedFsstSymbolTable(page, storageEngineReader));
      }
      case OBJECT_NAMED_NULL -> ((ObjectNamedNullNode) singleton).readFrom(source, nodeKey, deweyId,
          resourceConfig.nodeHashFunction, resourceConfig);
      case OBJECT_NAMED_OBJECT -> ((ObjectNamedObjectNode) singleton).readFrom(source, nodeKey, deweyId,
          resourceConfig.nodeHashFunction, resourceConfig);
      case OBJECT_NAMED_ARRAY -> ((ObjectNamedArrayNode) singleton).readFrom(source, nodeKey, deweyId,
          resourceConfig.nodeHashFunction, resourceConfig);
      case JSON_DOCUMENT -> ((JsonDocumentRootNode) singleton).readFrom(source, nodeKey, deweyId,
          resourceConfig.nodeHashFunction, resourceConfig);
      case ELEMENT ->
        ((ElementNode) singleton).readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
      case ATTRIBUTE ->
        ((AttributeNode) singleton).readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
      case TEXT ->
        ((TextNode) singleton).readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
      case COMMENT ->
        ((CommentNode) singleton).readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
      case PROCESSING_INSTRUCTION ->
        ((PINode) singleton).readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
      case NAMESPACE ->
        ((NamespaceNode) singleton).readFrom(source, nodeKey, deweyId, resourceConfig.nodeHashFunction, resourceConfig);
      case XML_DOCUMENT -> ((XmlDocumentRootNode) singleton).readFrom(source, nodeKey, deweyId,
          resourceConfig.nodeHashFunction, resourceConfig);
      default -> throw new IllegalStateException("Unexpected singleton kind: " + kind);
    }
  }

  /** The list of items of this reader; made for the first caller, as no query of Brackit has one. */
  protected final ItemList<AtomicValue> itemList() {
    if (itemList == null) {
      itemList = new ItemListImpl();
    }
    return itemList;
  }

  /**
   * Move to an item in the item list (negative keys). Falls back to object mode since item list uses
   * objects.
   *
   * @param nodeKey the negative node key
   * @return true if the move was successful
   */
  private boolean moveToItemList(final long nodeKey) {
    if (itemList != null && itemList.size() > 0) {
      DataRecord item = itemList.getItem(nodeKey);
      if (item != null) {
        // Move succeeded - release previous page guard and switch to object mode
        releaseCurrentPageGuard();
        // noinspection unchecked
        setCurrentNode((N) item);
        this.currentNodeKey = nodeKey;
        return true;
      }
    }
    // Item not found - keep the current position unchanged
    return false;
  }

  /**
   * Legacy object-based moveTo for when flyweight mode is not available.
   *
   * @param nodeKey the node key to move to
   * @return true if the move was successful
   */
  private boolean moveToLegacy(final long nodeKey) {
    // An unreadable page fails the move; "false" says that there is no such node (JAPI-105, FMT-248).
    final DataRecord newNode = storageEngineReader.getRecord(nodeKey, IndexType.DOCUMENT, -1);

    if (newNode == null) {
      return false;
    } else {
      // Only release guard if we were in singleton mode.
      if (singletonMode) {
        releaseCurrentPageGuard();
        singletonMode = false;
      }
      // noinspection unchecked
      setCurrentNode((N) newNode);
      this.currentNodeKey = nodeKey;
      return true;
    }
  }

  /**
   * Release the current page guard if one is held. This allows the page to be evicted if needed. A
   * session may be closed by another thread: one exchange decides which of the two threads takes the
   * guard out of its field, and only that one gives it back (MEM-104).
   */
  protected void releaseCurrentPageGuard() {
    final KeyValueLeafPage guarded = guardedPage == null
        ? null
        : (KeyValueLeafPage) GUARDED_PAGE_VH.getAndSet(this, (KeyValueLeafPage) null);
    if (guarded != null) {
      currentPage = null;
      currentPageKey = -1;
      PageGuard.release(guarded);
    }
  }

  @Override
  public boolean moveToRightSibling() {
    assertNotClosed();
    // Use flyweight getter if available to avoid node materialization
    if (!hasRightSibling()) {
      return false;
    }
    return moveTo(getRightSiblingKey());
  }

  @Override
  public long getNodeKey() {
    assertNotClosed();
    if (SINGLETON_ENABLED && singletonMode) {
      return currentNodeKey;
    }
    return getCurrentNode().getNodeKey();
  }

  @Override
  public long getHash() {
    assertNotClosed();
    final ImmutableNode node;
    final NodeKind kind;
    if (SINGLETON_ENABLED && singletonMode) {
      if (currentSingleton != null) {
        node = currentSingleton;
      } else {
        final long stored = rowRecord.hash();
        if (stored != 0L) {
          return stored; // it is the whole hash, and needs no view
        }
        node = bindViewOfRow();
      }
      kind = currentNodeKind;
    } else {
      node = currentNode;
      kind = node == null
          ? null
          : node.getKind();
    }
    if (node == null) {
      return 0L;
    }
    final long hash = node.getHash();
    // A record without children stores no hash, and does not know the text of its name (TXN-909).
    if (AbstractNodeHashing.isNamedValueNode(kind)) {
      return hash + NameHash.part(storageEngineReader, (ImmutableNameNode) node, kind);
    }
    return hash == 0L && kind == NodeKind.NAMESPACE
        ? node.computeHash(Bytes.threadLocalHashBuffer()) + NameHash.partOf(storageEngineReader, node)
        : hash;
  }

  @Override
  public NodeKind getKind() {
    assertNotClosed();
    if (SINGLETON_ENABLED && singletonMode) {
      return currentNodeKind;
    }
    final N node = getCurrentNode();
    return node != null
        ? (NodeKind) node.getKind()
        : null;
  }

  /**
   * Make sure that the transaction is not yet closed when calling this method.
   */
  public void assertNotClosed() {
    if (isClosed) {
      throw new IllegalStateException("Transaction is already closed.");
    }
  }

  /**
   * Get the {@link StorageEngineReader}.
   *
   * @return current {@link StorageEngineReader}
   */
  public StorageEngineReader getPageTransaction() {
    assertNotClosed();
    return storageEngineReader;
  }

  /**
   * Replace the current {@link NodeStorageEngineReader}.
   *
   * @param pageReadTransaction {@link NodeStorageEngineReader} instance
   */
  public final void setPageReadTransaction(@Nullable final StorageEngineReader pageReadTransaction) {
    assertNotClosed();
    if (pageReadTransaction != null) {
      // Refresh BEFORE publishing the engine so a concurrent getRevisionNumber() never sees the
      // new engine paired with the old revision. While the engine reference is null (the swap
      // window) the previous revision stays readable — it was the true value an instant ago.
      revisionNumber = pageReadTransaction.getActualRevisionRootPage().getRevision();
    }
    storageEngineReader = pageReadTransaction;
    cachedNodeReader = resolveNodeReader(pageReadTransaction);
    cachedWriter = (pageReadTransaction instanceof StorageEngineWriter w)
        ? w
        : null;
    structKeyCacheEnabled = cachedWriter == null;
    // The engine handoff can re-resolve the same node key against a different revision, so keys
    // decoded under the previous engine cannot be carried across it.
    invalidateStructKeys();
  }

  /**
   * Resolve the underlying {@link NodeStorageEngineReader} from a storage engine reader. For
   * read-only transactions, this is the reader itself. For write transactions (where the reader is a
   * {@link StorageEngineWriter}), extracts the delegate reader via
   * {@link StorageEngineWriter#getStorageEngineReader()}.
   */
  private static NodeStorageEngineReader resolveNodeReader(@Nullable final StorageEngineReader reader) {
    if (reader instanceof NodeStorageEngineReader r) {
      return r;
    }
    if (reader instanceof StorageEngineWriter w && w.getStorageEngineReader() instanceof NodeStorageEngineReader r) {
      return r;
    }
    return null;
  }

  @Override
  public final long getMaxNodeKey() {
    assertNotClosed();
    return storageEngineReader.getActualRevisionRootPage().getMaxNodeKeyInDocumentIndex();
  }

  /**
   * Retrieve the current node as a structural node.
   *
   * @return structural node instance of current node
   */
  public final StructNode getStructuralNode() {
    N node = getCurrentNode();
    if (node instanceof StructNode structNode) {
      return structNode;
    }
    return new io.sirix.node.NullNode(node);
  }

  @Override
  public final StructNode getStructuralNodeView() {
    return structural(getCurrentNodeView());
  }

  protected final StructNode structural(final ImmutableNode view) {
    return view instanceof StructNode structNode
        ? structNode
        : getStructuralNode();
  }

  /**
   * Get a live, allocation-free view of the current node. In singleton mode this returns the reused
   * per-kind singleton bound to the current position instead of a deep-copy snapshot — callers must
   * consume it before the next cursor move and must never retain it. Non-singleton positions fall
   * back to {@link #getCurrentNode()}. Single source of the view dispatch chain
   * ({@link #getStructuralNodeView()} is expressed through it).
   *
   * @return live view of the current node
   */
  protected final ImmutableNode getCurrentNodeView() {
    if (currentNode != null) {
      return currentNode;
    }
    if (SINGLETON_ENABLED && singletonMode) {
      return currentSingleton != null
          ? currentSingleton
          : bindViewOfRow();
    }
    throw new IllegalStateException("An open cursor must have a current node");
  }

  @Override
  public boolean moveToNextFollowing() {
    assertNotClosed();
    // Use flyweight getters to avoid node materialization
    while (!hasRightSibling() && hasParent()) {
      moveToParent();
    }
    return moveToRightSibling();
  }

  @Override
  public boolean hasNode(final long key) {
    assertNotClosed();
    // Save current position using flyweight-compatible getters
    final long savedNodeKey = getNodeKey();
    final boolean retVal = moveTo(key);
    // Restore to the saved position
    moveTo(savedNodeKey);
    return retVal;
  }

  @Override
  public boolean hasParent() {
    assertNotClosed();
    if ((structKeysCached & PARENT_CACHED) != 0) {
      return cachedParentKey != NULL_NODE_KEY;
    }
    return loadParentKey() != NULL_NODE_KEY;
  }

  @Override
  public boolean hasFirstChild() {
    assertNotClosed();
    if ((structKeysCached & FIRST_CHILD_CACHED) != 0) {
      return cachedFirstChildKey != NULL_NODE_KEY;
    }
    // Synthetic child of a fused record is a leaf — no further descent.
    if (fusedSyntheticChildMode) {
      return false;
    }
    if (SINGLETON_ENABLED && singletonMode) {
      return loadFirstChildKey() != NULL_NODE_KEY;
    }
    return getStructuralNodeView().hasFirstChild();
  }

  @Override
  public boolean hasRightSibling() {
    assertNotClosed();
    if ((structKeysCached & RIGHT_SIBLING_CACHED) != 0) {
      return cachedRightSiblingKey != NULL_NODE_KEY;
    }
    // Synthetic child has no siblings; real siblings live on the fused parent.
    if (fusedSyntheticChildMode) {
      return false;
    }
    if (SINGLETON_ENABLED && singletonMode) {
      return loadRightSiblingKey() != NULL_NODE_KEY;
    }
    return getStructuralNodeView().hasRightSibling();
  }

  @Override
  public long getRightSiblingKey() {
    assertNotClosed();
    if ((structKeysCached & RIGHT_SIBLING_CACHED) != 0) {
      return cachedRightSiblingKey;
    }
    return loadRightSiblingKey();
  }

  /**
   * Decode the right-sibling key of the current position; see {@link #loadLeftSiblingKey()}.
   */
  private long loadRightSiblingKey() {
    if (fusedSyntheticChildMode) {
      return NULL_NODE_KEY;
    }
    final long rightSiblingKey = SINGLETON_ENABLED && singletonMode && currentSingleton instanceof StructNode sn
        ? sn.getRightSiblingKey()
        : isOnRow()
            ? rowRecord.rightSiblingKey()
            : getStructuralNodeView().getRightSiblingKey();
    if (structKeyCacheEnabled) {
      cachedRightSiblingKey = rightSiblingKey;
      structKeysCached |= RIGHT_SIBLING_CACHED;
    }
    return rightSiblingKey;
  }

  @Override
  public long getFirstChildKey() {
    assertNotClosed();
    if ((structKeysCached & FIRST_CHILD_CACHED) != 0) {
      return cachedFirstChildKey;
    }
    return loadFirstChildKey();
  }

  /**
   * Decode the first-child key of the current position; see {@link #loadLeftSiblingKey()}.
   */
  private long loadFirstChildKey() {
    if (fusedSyntheticChildMode) {
      return NULL_NODE_KEY;
    }
    final long firstChildKey = SINGLETON_ENABLED && singletonMode && currentSingleton instanceof StructNode sn
        ? sn.getFirstChildKey()
        : isOnRow()
            ? rowRecord.firstChildKey()
            : getStructuralNodeView().getFirstChildKey();
    if (structKeyCacheEnabled) {
      cachedFirstChildKey = firstChildKey;
      structKeysCached |= FIRST_CHILD_CACHED;
    }
    return firstChildKey;
  }

  @Override
  public long getParentKey() {
    assertNotClosed();
    if ((structKeysCached & PARENT_CACHED) != 0) {
      return cachedParentKey;
    }
    return loadParentKey();
  }

  /**
   * Decode the parent key of the current position; see {@link #loadLeftSiblingKey()}. The fused
   * synthetic-child answer is deliberately NOT cached: it is the cursor's own node key rather than a
   * decoded field, and the mode is cleared by the same {@code moveTo} that clears the mask.
   */
  private long loadParentKey() {
    // From the synthetic primitive child, parent is the fused node's own nodeKey (we are still
    // physically bound to it). Callers use this to navigate back up.
    if (fusedSyntheticChildMode) {
      return currentNodeKey;
    }
    final long parentKey = SINGLETON_ENABLED && singletonMode && currentSingleton != null
        ? currentSingleton.getParentKey()
        : isOnRow()
            ? rowRecord.parentKey()
            : getCurrentNode().getParentKey();
    if (structKeyCacheEnabled) {
      cachedParentKey = parentKey;
      structKeysCached |= PARENT_CACHED;
    }
    return parentKey;
  }

  @Override
  public NodeKind getParentKind() {
    assertNotClosed();
    final long parentKey = getParentKey();
    if (parentKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
      return NodeKind.UNKNOWN;
    }
    final long savedNodeKey = getNodeKey();
    moveToParent();
    final NodeKind parentKind = getKind();
    moveTo(savedNodeKey);
    return parentKind;
  }

  @Override
  public boolean moveToNext() {
    assertNotClosed();
    // Use flyweight getter if available
    if (hasRightSibling()) {
      // Right sibling node.
      return moveTo(getRightSiblingKey());
    }
    // Next following node.
    return moveToNextFollowing();
  }

  @Override
  public boolean hasLastChild() {
    assertNotClosed();
    // Use flyweight getter - if it has a first child, it also has a last child
    return hasFirstChild();
  }

  @Override
  public NodeKind getLastChildKind() {
    assertNotClosed();
    if (hasLastChild()) {
      // Save current position using flyweight-compatible getters
      final long savedNodeKey = getNodeKey();
      moveToLastChild();
      final NodeKind lastChildKind = getKind();
      moveTo(savedNodeKey);
      return lastChildKind;
    }
    return NodeKind.UNKNOWN;
  }

  @Override
  public NodeKind getFirstChildKind() {
    assertNotClosed();
    if (hasFirstChild()) {
      // Save current position using flyweight-compatible getters
      final long savedNodeKey = getNodeKey();
      moveToFirstChild();
      final NodeKind firstChildKind = getKind();
      moveTo(savedNodeKey);
      return firstChildKind;
    }
    return NodeKind.UNKNOWN;
  }

  @Override
  public long getLastChildKey() {
    assertNotClosed();
    if (hasLastChild()) {
      // Save current position using flyweight-compatible getters
      final long savedNodeKey = getNodeKey();
      moveToLastChild();
      final long lastChildNodeKey = getNodeKey();
      moveTo(savedNodeKey);
      return lastChildNodeKey;
    }
    return Fixed.NULL_NODE_KEY.getStandardProperty();
  }

  @Override
  public long getChildCount() {
    assertNotClosed();
    final ImmutableNode view = viewUnlessOnRow();
    return view == null
        ? rowRecord.childCount()
        : structural(view).getChildCount();
  }

  @Override
  public boolean hasChildren() {
    assertNotClosed();
    if (SINGLETON_ENABLED && singletonMode) {
      return hasFirstChild();
    }
    return getStructuralNodeView().hasFirstChild();
  }

  @Override
  public long getDescendantCount() {
    assertNotClosed();
    if (!resourceConfig.hasDescendantCounts()) {
      // JAPI-112: no number, for any node kind, on a resource without counts.
      throw DescendantCountSupport.refusal(resourceConfig);
    }
    final ImmutableNode view = viewUnlessOnRow();
    return view == null
        ? rowRecord.descendantCount()
        : structural(view).getDescendantCount();
  }

  @Override
  public NodeKind getPathKind() {
    assertNotClosed();
    return NodeKind.UNKNOWN;
  }

  @Override
  public NodeKind getRightSiblingKind() {
    assertNotClosed();
    if (hasRightSibling()) {
      // Save current position using flyweight-compatible getters
      final long savedNodeKey = getNodeKey();
      moveToRightSibling();
      final NodeKind rightSiblingKind = getKind();
      moveTo(savedNodeKey);
      return rightSiblingKind;
    }
    return NodeKind.UNKNOWN;
  }

  @Override
  public StorageEngineReader getStorageEngineReader() {
    assertNotClosed();
    return storageEngineReader;
  }

  @Override
  public CommitCredentials getCommitCredentials() {
    assertNotClosed();
    return storageEngineReader.getCommitCredentials();
  }

  /** The label of a row needs no view. What has none, such as the document root, is the view's to answer. */
  private SirixDeweyID deweyIDOfRow() {
    final byte[] label = storesDeweyIds
        ? rowRecord.label()
        : null;
    return label == null
        ? bindViewOfRow().getDeweyID()
        : new SirixDeweyID(label);
  }

  @Override
  public SirixDeweyID getDeweyID() {
    assertNotClosed();
    if (SINGLETON_ENABLED && singletonMode) {
      return currentSingleton != null
          ? currentSingleton.getDeweyID()
          : deweyIDOfRow();
    }
    return currentNode != null
        ? currentNode.getDeweyID()
        : null;
  }

  @Override
  public int getPreviousRevisionNumber() {
    assertNotClosed();
    final ImmutableNode view = viewUnlessOnRow();
    return view == null
        ? rowRecord.previousRevision()
        : view.getPreviousRevisionNumber();
  }

  @Override
  public int getLastModifiedRevisionNumber() {
    assertNotClosed();
    final ImmutableNode view = viewUnlessOnRow();
    return view == null
        ? rowRecord.lastModifiedRevision()
        : view.getLastModifiedRevisionNumber();
  }

  @Override
  public boolean isClosed() {
    return isClosed;
  }

  /**
   * Check if flyweight mode is currently active. Package-private for testing purposes.
   *
   * @return always {@code false}; flyweight mode has been removed.
   */
  boolean isFlyweightMode() {
    return false;
  }

  /**
   * Check if singleton mode is currently active. Package-private for testing purposes.
   *
   * @return true if singleton mode is active (using mutable singleton nodes)
   */
  boolean isSingletonMode() {
    return singletonMode;
  }

  /**
   * Check if zero-allocation mode is active. Package-private for testing purposes.
   *
   * @return true if singleton mode is active
   */
  boolean isZeroAllocationMode() {
    return singletonMode;
  }

  @Override
  // Retain Error until independent cleanup/worker fencing is complete, then propagate it.
  @SuppressWarnings("java:S1181")
  public void close() {
    if (!CLOSE_INITIATED_VH.compareAndSet(this, false, true)) {
      return;
    }
    Throwable failure = null;
    try {
      // Unconditional, because a plain look at the field could come before the latch is set.
      final KeyValueLeafPage guarded = (KeyValueLeafPage) GUARDED_PAGE_VH.getAndSet(this, (KeyValueLeafPage) null);
      if (guarded != null) {
        PageGuard.release(guarded);
      }
    } catch (final RuntimeException | Error e) {
      failure = e;
    } finally {
      currentPage = null;
      currentPageKey = -1;
    }
    try {
      if (cachedWriter == null && storageEngineReader != null) {
        storageEngineReader.close();
      }
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      resourceSession.closeReadTransaction(id);
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      setPageReadTransaction(null);
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    } finally {
      storageEngineReader = null;
      cachedNodeReader = null;
      cachedWriter = null;
      currentNode = null;
      isClosed = true;
    }
    ShardedPageCache.rethrowCleanupFailure(failure);
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o) {
      return true;
    }

    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    final AbstractNodeReadOnlyTrx<?, ?, ?> that = (AbstractNodeReadOnlyTrx<?, ?, ?>) o;
    return getNodeKey() == that.getNodeKey()
        && storageEngineReader.getRevisionNumber() == that.storageEngineReader.getRevisionNumber();
  }

  @Override
  public int hashCode() {
    return Objects.hash(getNodeKey(), storageEngineReader.getRevisionNumber());
  }
}
