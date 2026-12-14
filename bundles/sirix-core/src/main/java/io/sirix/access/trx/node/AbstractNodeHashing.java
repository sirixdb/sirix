package io.sirix.access.trx.node;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.StorageEngineWriter;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;

public abstract class AbstractNodeHashing<N extends ImmutableNode, T extends NodeCursor & NodeReadOnlyTrx> {

  /**
   * Prime for computing the hash.
   */
  protected static final long PRIME = 77081L;

  /**
   * The hash type.
   */
  protected final HashType hashType;

  /**
   * The node read-only trx.
   */
  protected final T nodeReadOnlyTrx;

  /**
   * The storage engine writer.
   */
  protected final StorageEngineWriter storageEngineWriter;

  /**
   * {@code true} if bulk inserting is enabled, {@code false} otherwise
   */
  private boolean bulkInsert;

  private boolean autoCommit;

  /**
   * Count maintenance of the owning transaction; it works only where no hash walk carries the counts
   * (counts stored, hash kind NONE). Set by the transaction right after construction.
   */
  private DescendantCountMaintenance countMaintenance;

  private final BytesOut<?> bytes = Bytes.elasticOffHeapByteBuffer();

  /**
   * Own-hash refresh of a structural change (TXN-910): the own hash each captured record contributed
   * before the change, by node key. Scratch storage, reused between changes; empty outside a refresh.
   * Created by the first refresh, so a transaction that never moves or renames a hashed record, and
   * every transaction of a resource without hashes, allocates nothing for it.
   */
  private Long2LongOpenHashMap ownHashBaselines;

  /** The captured node keys in insertion order; drained by the finish. */
  private LongArrayList ownHashBaselineKeys;

  /**
   * The move in progress (TXN-910 clause 6): the node keys of the path from the former parent upwards
   * to just below the lowest common ancestor of the former and the new parent. Scratch storage,
   * reused between moves.
   */
  private LongArrayList moveFormerPathKeys;

  /** The same for the path from the new parent upwards. */
  private LongArrayList moveNewPathKeys;

  /** The records the two path walks of the capture have visited; empty outside the capture. */
  private LongOpenHashSet movePathRecords;

  /** The lowest common ancestor of the former and the new parent of the move in progress. */
  private long moveAncestorKey;

  /**
   * The records beside the moved one whose links the move changes, which are the two parents and the
   * two records that get a new left sibling, and the own hash each had before the move. Every other
   * record of the two paths changes its descendant count only, which the finish does itself.
   */
  private long[] moveCapturedKeys;

  private long[] moveCapturedOwnHashes;

  private int moveCapturedCount;

  /** The hash the former ancestors of the moved record hold for it. */
  private long movedContribution;

  /** The own hash of the moved record before the move, if it stores a hash. */
  private long movedOwnHash;

  /** The descendant count of the moved record. */
  private long movedDescendantCount;

  /** Whether the moved record is a leaf, whose hash is its own hash and is not stored. */
  private boolean movedIsValue;

  /** The record that followed the moved one, or the null node key. */
  private long moveFormerRightKey;

  /**
   * Whether that record lies on the path from the new parent, whose walk then replaces its own hash.
   */
  private boolean moveFormerRightOnPath;

  /** The record the moved one is placed before, or the null node key. */
  private long moveNewRightKey;

  /** Whether that record lies on the path from the former parent. */
  private boolean moveNewRightOnPath;

  /**
   * What the finish still has to add to the hash of a record that waits for its turn, for its changed
   * children, by node key: the sum of the children's hash changes, not yet multiplied. Scratch
   * storage of the finish.
   */
  private Long2LongOpenHashMap ownHashCarries;

  /** The most records a move captures besides the moved one: two parents and two neighbours. */
  private static final int MOVE_CAPTURES = 4;

  /** {@code true} between {@link #beginOwnHashRefresh()} and {@link #finishOwnHashRefresh()}. */
  private boolean ownHashRefreshActive;

  /**
   * Constructor.
   *
   * @param resourceConfig the resource configuration
   * @param nodeReadOnlyTrx the internal read-only node trx
   * @param storageEngineWriter the storage engine writer
   */
  protected AbstractNodeHashing(final ResourceConfiguration resourceConfig, final T nodeReadOnlyTrx,
      final StorageEngineWriter storageEngineWriter) {
    this.hashType = resourceConfig.hashType;
    this.nodeReadOnlyTrx = nodeReadOnlyTrx;
    this.storageEngineWriter = storageEngineWriter;
  }

  public void setBulkInsert(final boolean value) {
    this.bulkInsert = value;
  }

  public void setAutoCommit(final boolean value) {
    this.autoCommit = value;
  }

  public boolean isAutoCommit() {
    return autoCommit;
  }

  /**
   * Adapting the structure with a hash for all ancestors only with insert. Uses the current cursor
   * position as the start node.
   *
   * @throws SirixIOException if an I/O error occurs
   */
  public void adaptHashesWithAdd() {
    adaptHashesWithAdd(nodeReadOnlyTrx.getNodeKey());
  }

  /**
   * Adapting the structure with a hash for all ancestors only with insert. Accepts the start node key
   * directly, avoiding a moveTo to position the cursor. With hash kind NONE this maintains the
   * ancestors' descendant counts alone, so a counted resource without hashes is served by the same
   * call.
   *
   * @param startNodeKey the node key to start hashing from
   * @throws SirixIOException if an I/O error occurs
   */
  public void adaptHashesWithAdd(final long startNodeKey) {
    if (maintainsPerOperation()) {
      switch (hashType) {
        case ROLLING -> rollingAdd(startNodeKey);
        case NONE -> countsAdd(startNodeKey);
      }
    }
  }

  /**
   * Whether hashes and counts follow each operation. A bulk insertion without auto-commit computes
   * them once at its end instead.
   */
  private boolean maintainsPerOperation() {
    return !bulkInsert || autoCommit;
  }

  /**
   * Adapting the structure with a hash for all ancestors only with remove. With hash kind NONE this
   * maintains the ancestors' descendant counts alone, as the insert counterpart does.
   *
   * @throws SirixIOException if an I/O error occurs
   */
  public void adaptHashesWithRemove() {
    if (maintainsPerOperation()) {
      switch (hashType) {
        case ROLLING -> rollingRemove(false);
        case NONE -> countsRemove();
      }
    }
  }

  /**
   * Detaches the subtree at the cursor for a move. Like {@link #adaptHashesWithRemove()}, except that
   * with ROLLING hashes the subtree's root keeps its stored hash, which holds its children's part
   * (TXN-910).
   *
   * @throws SirixIOException if an I/O error occurs
   */
  public void adaptHashesWithMoveFrom() {
    if (maintainsPerOperation()) {
      switch (hashType) {
        case ROLLING -> rollingRemove(true);
        case NONE -> countsRemove();
      }
    }
  }

  /**
   * Attaches a moved subtree at its new position, inside the own-hash refresh of the move. The root
   * of the subtree kept its stored hash when it was detached, so that hash joins the new ancestors as
   * it is and the refresh replaces the root's own part afterwards (TXN-910).
   *
   * @param startNodeKey the root of the moved subtree
   * @throws SirixIOException if an I/O error occurs
   */
  public void adaptHashesWithMoveTo(final long startNodeKey) {
    if (maintainsPerOperation()) {
      switch (hashType) {
        case ROLLING -> {
          final Node moved = storageEngineWriter.getRecord(startNodeKey, IndexType.DOCUMENT, -1);
          if (isValueNode(moved.getKind())) {
            // A leaf's hash is its own hash and follows its fields: what is added below is the new
            // one already, so the refresh has nothing left to replace for it.
            ownHashBaselines.remove(startNodeKey);
          }
          rollingAdd(startNodeKey);
        }
        case NONE -> countsAdd(startNodeKey);
      }
    }
  }

  /**
   * Opens the own-hash refresh of one structural change (TXN-910). The caller captures every record
   * whose hashed fields the change may alter before it alters them, and finishes the refresh after
   * the last alteration. A value update of a captured record in between is left to the finish.
   *
   * <p>
   * The caller opens it only where a failure makes the transaction rollback-only: a rollback replaces
   * this object, so no capture outlives its change.
   *
   * @return {@code true} if hashes are maintained for this change and the refresh is open
   * @throws IllegalStateException if own-hash captures of an earlier change remain
   */
  public boolean beginOwnHashRefresh() {
    if (hashType != HashType.ROLLING || !maintainsPerOperation()) {
      return false;
    }
    if (ownHashBaselines == null) {
      ownHashBaselines = new Long2LongOpenHashMap();
      ownHashBaselineKeys = new LongArrayList();
      moveFormerPathKeys = new LongArrayList();
      moveNewPathKeys = new LongArrayList();
      movePathRecords = new LongOpenHashSet();
      moveCapturedKeys = new long[MOVE_CAPTURES];
      moveCapturedOwnHashes = new long[MOVE_CAPTURES];
      ownHashCarries = new Long2LongOpenHashMap();
    }
    if (!ownHashBaselineKeys.isEmpty() || !ownHashBaselines.isEmpty() || !moveFormerPathKeys.isEmpty()
        || !moveNewPathKeys.isEmpty() || moveCapturedCount != 0) {
      throw new IllegalStateException("Leftover own-hash captures of an earlier change");
    }
    ownHashRefreshActive = true;
    return true;
  }

  /**
   * Captures the own hash of one record for the open refresh; a record is captured once.
   *
   * @param nodeKey the record, or the null node key for none
   */
  public void captureOwnHash(final long nodeKey) {
    if (nodeKey == Fixed.NULL_NODE_KEY.getStandardProperty() || ownHashBaselines.containsKey(nodeKey)) {
      return;
    }
    final DataRecord stored = storageEngineWriter.getRecord(nodeKey, IndexType.DOCUMENT, -1);
    if (stored instanceof Node node && stored.getKind() != NodeKind.DELETE) {
      captureOwnHash(nodeKey, node.computeHash(bytes));
    }
  }

  /**
   * Captures an own hash the caller already computed from the record's unchanged fields.
   *
   * @param nodeKey the record
   * @param ownHash its own hash before the change
   */
  public void captureOwnHash(final long nodeKey, final long ownHash) {
    // The first capture wins and queues the record; a lambda here would capture the key list.
    final int captured = ownHashBaselines.size();
    ownHashBaselines.putIfAbsent(nodeKey, ownHash);
    if (ownHashBaselines.size() != captured) {
      ownHashBaselineKeys.add(nodeKey);
    }
  }

  /**
   * Captures the own hashes of a record and of its ancestors, up to the first one already captured.
   *
   * @param nodeKey the record, or the null node key for none
   */
  public void captureOwnHashPath(final long nodeKey) {
    long key = nodeKey;
    while (key >= 0 && !ownHashBaselines.containsKey(key)) {
      final DataRecord stored = storageEngineWriter.getRecord(key, IndexType.DOCUMENT, -1);
      if (!(stored instanceof Node node) || stored.getKind() == NodeKind.DELETE) {
        return;
      }
      // Read the parent first: computing the hash may rebind a shared record view.
      final long parentKey = node.getParentKey();
      captureOwnHash(key, node.computeHash(bytes));
      key = parentKey;
    }
  }

  /**
   * Opens the hash maintenance of a move that removes no record (TXN-910 clause 6), in place of
   * {@link #adaptHashesWithMoveFrom()}, {@link #adaptHashesWithMoveTo(long)} and the own-hash
   * captures; the caller relinks the records and then calls
   * {@link #finishMoveBelowCommonAncestor(long)}. Must follow {@link #beginOwnHashRefresh()}.
   *
   * <p>
   * Such a move changes links of the moved record, of the two records that get a new left sibling and
   * of the former and the new parent, and the descendant count of the ancestors of the two parents
   * below their lowest common ancestor. Above the two parents every count and link is the same
   * afterwards, so only stored hashes change there. This captures the own hash of the records whose
   * links change, before the caller relinks them, and finds the two paths.
   *
   * <p>
   * Every record it reads is rewritten by the move: its links by the caller, its stored hash by the
   * finish. They are therefore read through the write path, which binds the engine's reusable record
   * instead of creating a view per read and dirties no page that would stay clean.
   *
   * @param moved the root of the subtree to move, as read before the move
   * @param formerParentKey its parent
   * @param newParentKey the parent it moves below
   * @param formerRightKey its right sibling, or the null node key
   * @param newRightKey its right sibling after the move, or the null node key
   */
  public void beginMoveBelowCommonAncestor(final StructNode moved, final long formerParentKey, final long newParentKey,
      final long formerRightKey, final long newRightKey) {
    movedIsValue = isValueNode(moved.getKind());
    movedDescendantCount = moved.getDescendantCount();
    movedContribution = moved.getHash();
    if (!movedIsValue) {
      movedOwnHash = moved.computeHash(bytes);
    }
    captureMovePaths(formerParentKey, newParentKey);
    // A neighbour on a path (the subtree moves below its former right sibling, or before an ancestor
    // of its former parent) has its own hash replaced by the walk of that path.
    moveFormerRightKey = formerRightKey;
    moveFormerRightOnPath = movePathRecords.contains(formerRightKey);
    moveNewRightKey = newRightKey;
    moveNewRightOnPath = movePathRecords.contains(newRightKey);
    movePathRecords.clear();
    if (formerRightKey != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      captureLinkedRecord(formerRightKey);
    }
    if (newRightKey != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      captureLinkedRecord(newRightKey);
    }
  }

  /**
   * Finds the two paths from the former and the new parent up to their lowest common ancestor and
   * captures the own hashes of the two parents.
   *
   * <p>
   * The two paths are walked in turn, one record each, until one of them meets a record of the other:
   * that record is their lowest common ancestor. The path that is the shorter one below the ancestor
   * runs past it by at most the difference of the two lengths; the walk reads the parent key of those
   * records and nothing else. The work is bounded by twice the longer path below the common ancestor,
   * whatever the depth of the document.
   *
   * @param formerParentKey the record that starts the first path
   * @param newParentKey the record that starts the second path
   */
  private void captureMovePaths(final long formerParentKey, final long newParentKey) {
    final long none = Fixed.NULL_NODE_KEY.getStandardProperty();
    movePathRecords.add(formerParentKey);
    moveFormerPathKeys.add(formerParentKey);
    long former = captureLinkedRecord(formerParentKey);
    long next = newParentKey;
    while (former != none || next != none) {
      if (next != none) {
        if (!movePathRecords.add(next)) {
          // Visited by the other path, so it lies on both: the lowest common ancestor.
          keepPathBelowAncestor(moveFormerPathKeys, next);
          return;
        }
        moveNewPathKeys.add(next);
        next = next == newParentKey
            ? captureLinkedRecord(next)
            : parentKeyThroughWritePath(next);
      }
      if (former != none) {
        if (!movePathRecords.add(former)) {
          keepPathBelowAncestor(moveNewPathKeys, former);
          return;
        }
        moveFormerPathKeys.add(former);
        former = parentKeyThroughWritePath(former);
      }
    }
    throw new IllegalStateException("The former and the new parent of a move share no ancestor");
  }

  /**
   * Takes the common ancestor and the records the walk visited above it off the path that reached it.
   *
   * @param path the keys of the path that reached the ancestor, from its start upwards
   * @param ancestor the lowest common ancestor of the two paths, a record of {@code path}
   */
  private void keepPathBelowAncestor(final LongArrayList path, final long ancestor) {
    moveAncestorKey = ancestor;
    long key;
    do {
      // The ancestor itself, after the records the walk visited above it.
      key = path.removeLong(path.size() - 1);
    } while (key != ancestor);
  }

  /**
   * Captures the own hash of a record whose links the move in progress changes. A neighbour that is
   * also one of the two parents is captured as both, with the same own hash; the four captures hold
   * them, because the neighbour and the parent then share one record.
   *
   * @param key the record, an existing one
   * @return its parent key
   */
  private long captureLinkedRecord(final long key) {
    final Node node = storageEngineWriter.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
    // Read the parent first: computing the hash may rebind a shared record view.
    final long parentKey = node.getParentKey();
    moveCapturedKeys[moveCapturedCount] = key;
    moveCapturedOwnHashes[moveCapturedCount++] = node.computeHash(bytes);
    return parentKey;
  }

  /**
   * Where the own hash a record had before the move in progress was captured.
   *
   * @param key the record
   * @return its index in the captures, or -1 if the move changes none of its links
   */
  private int capturedIndex(final long key) {
    for (int i = 0; i < moveCapturedCount; i++) {
      if (moveCapturedKeys[i] == key) {
        return i;
      }
    }
    return -1;
  }

  /**
   * The parent of a path record the move in progress rewrites.
   *
   * @param key the record
   * @return its parent key
   */
  private long parentKeyThroughWritePath(final long key) {
    final Node node = storageEngineWriter.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
    return node.getParentKey();
  }

  /**
   * Closes the hash maintenance {@link #beginMoveBelowCommonAncestor} opened, after the caller
   * relinked the records: the stored hashes then hold what a rehash of the document gives.
   *
   * <p>
   * Each path below the common ancestor is walked once, from its start upwards: the former path loses
   * the moved subtree and its records, the new path gains them, and each record's own hash is
   * replaced on the way. What the two paths hand up is one change of the ancestor's hash, which one
   * walk carries from there to the document root; it computes no own hash above the ancestor and
   * changes no count, since the ancestor and every record above it hold the moved subtree before and
   * after. Does not move the cursor.
   *
   * @param movedKey the root of the moved subtree
   */
  public void finishMoveBelowCommonAncestor(final long movedKey) {
    ownHashRefreshActive = false;
    long formerCarry = moveFormerRightOnPath
        ? 0L
        : replaceNeighbourOwnHash(moveFormerRightKey);
    long newCarry = moveNewRightOnPath
        ? 0L
        : replaceNeighbourOwnHash(moveNewRightKey);
    final Node moved = storageEngineWriter.prepareRecordForModification(movedKey, IndexType.DOCUMENT, -1);
    long contribution = moved.computeHash(bytes);
    if (!movedIsValue) {
      // Its stored hash keeps its children's part; only its own part is replaced.
      contribution += moved.getHash() - movedOwnHash;
      moved.setHash(contribution);
    }
    formerCarry -= movedContribution;
    newCarry += contribution;
    final long carry =
        walkMovePath(moveFormerPathKeys, formerCarry, true) + walkMovePath(moveNewPathKeys, newCarry, false);
    Node node = storageEngineWriter.prepareRecordForModification(moveAncestorKey, IndexType.DOCUMENT, -1);
    long parentKey = node.getParentKey();
    long delta = carry * PRIME;
    final int captured = capturedIndex(moveAncestorKey);
    if (captured >= 0) {
      // The ancestor is one of the two parents, so the move changed its links.
      delta += node.computeHash(bytes) - moveCapturedOwnHashes[captured];
    }
    node.setHash(node.getHash() + delta);
    while (parentKey != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      node = storageEngineWriter.prepareRecordForModification(parentKey, IndexType.DOCUMENT, -1);
      parentKey = node.getParentKey();
      delta *= PRIME;
      node.setHash(node.getHash() + delta);
    }
    moveCapturedCount = 0;
  }

  /**
   * Replaces the own hash of a record that got a new left sibling.
   *
   * @param key the record, or the null node key for none
   * @return the change of its hash
   */
  private long replaceNeighbourOwnHash(final long key) {
    if (key == Fixed.NULL_NODE_KEY.getStandardProperty()) {
      return 0L;
    }
    final Node node = storageEngineWriter.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
    final long delta = node.computeHash(bytes) - moveCapturedOwnHashes[capturedIndex(key)];
    // A leaf's hash is not stored: it is its own hash, so only its ancestors have to follow.
    if (!isValueNode(node.getKind())) {
      node.setHash(node.getHash() + delta);
    }
    return delta;
  }

  /**
   * Walks one path below the common ancestor from its start upwards: each record loses or gains the
   * moved subtree in its descendant count, has its own hash replaced and takes the change of its
   * child.
   *
   * @param path the node keys of the path, drained here
   * @param childCarry the change of the hashes of the children of the path's first record; of the
   *        ancestor's children if the path is empty
   * @param former whether this is the path the subtree left
   * @return the change of the hash of the path's last record, or {@code childCarry} if it is empty
   */
  private long walkMovePath(final LongArrayList path, final long childCarry, final boolean former) {
    long carry = childCarry;
    for (int i = 0; i < path.size(); i++) {
      final long key = path.getLong(i);
      final Node node = storageEngineWriter.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
      final int captured = capturedIndex(key);
      // A record that is not captured keeps its links: its count, changed below, is all that differs.
      final long ownHashBefore = captured >= 0
          ? moveCapturedOwnHashes[captured]
          : node.computeHash(bytes);
      if (former) {
        setRemoveDescendants(movedDescendantCount, node);
      } else {
        setAddDescendants(true, node, movedDescendantCount + 1);
      }
      carry = carry * PRIME + node.computeHash(bytes) - ownHashBefore;
      node.setHash(node.getHash() + carry);
    }
    path.clear();
    return carry;
  }

  /**
   * Closes the own-hash refresh: every captured record that still exists has its former own hash
   * replaced by its present one in its stored hash, and each replacement reaches every ancestor
   * (TXN-910). What a record's children contribute stays as it is. Does not move the cursor.
   *
   * <p>
   * A record's change goes to its parent. A parent that is still captured has a later turn of its
   * own: it receives the change as a carry and applies it then, so a record whose children were
   * captured before it is read and written once, however many of them changed. The captures of a move
   * that merges texts are queued that way: the records beside the paths first, then each path from
   * its start upwards. A parent that is not captured has no turn, so the change climbs through it at
   * once, as far as the document root or the next captured record: a rename climbs from the renamed
   * record in one walk.
   */
  public void finishOwnHashRefresh() {
    ownHashRefreshActive = false;
    for (int i = 0; i < ownHashBaselineKeys.size(); i++) {
      replaceOwnHash(ownHashBaselineKeys.getLong(i));
    }
    ownHashBaselineKeys.clear();
  }

  /**
   * Takes the turn of one queued record: applies the carry of its changed children and, if it is
   * still captured, the replacement of its own hash, and sends the sum upwards until a captured
   * record takes it as a carry or the document root is done.
   *
   * @param queuedKey the queued record
   */
  private void replaceOwnHash(final long queuedKey) {
    long key = queuedKey;
    long carried = ownHashCarries.remove(key);
    boolean captured = ownHashBaselines.containsKey(key);
    while (true) {
      // With a carry the stored hash changes for certain: prepare the record instead of reading it twice.
      final boolean prepared = carried != 0L;
      final DataRecord stored = queuedRecord(key, prepared);
      if (!(stored instanceof Node current) || stored.getKind() == NodeKind.DELETE) {
        // Removed by the change (a merged text); its removal took its hash off the ancestors.
        ownHashBaselines.remove(key);
        return;
      }
      final long parentKey = current.getParentKey();
      final NodeKind kind = current.getKind();
      long delta = carried * PRIME;
      if (captured) {
        delta += current.computeHash(bytes) - ownHashBaselines.remove(key);
      }
      if (delta == 0L) {
        // Unchanged, or a moved leaf whose capture was taken when its present hash joined its new
        // ancestors.
        return;
      }
      storeReplacedHash(current, key, kind, delta, prepared);
      if (parentKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
        return;
      }
      if (ownHashBaselines.containsKey(parentKey)) {
        // The parent's own turn comes later and takes every child's change together.
        ownHashCarries.addTo(parentKey, delta);
        return;
      }
      key = parentKey;
      carried = delta;
      captured = false;
    }
  }

  /**
   * Reads one queued record for its turn.
   *
   * @param key the record
   * @param prepared whether its stored hash changes for certain, so that it is prepared at once
   * @return the record
   */
  private DataRecord queuedRecord(final long key, final boolean prepared) {
    return prepared
        ? storageEngineWriter.prepareRecordForModification(key, IndexType.DOCUMENT, -1)
        : storageEngineWriter.getRecord(key, IndexType.DOCUMENT, -1);
  }

  /**
   * Stores the hash of a record whose own hash or children's part changed. A leaf's hash is not
   * stored: it is its own hash, so only its ancestors have to follow.
   *
   * @param current the record as its turn read it
   * @param key its key
   * @param kind its kind
   * @param delta the change of its hash
   * @param prepared whether {@code current} is already the transaction's own copy
   */
  private void storeReplacedHash(final Node current, final long key, final NodeKind kind, final long delta,
      final boolean prepared) {
    if (isValueNode(kind)) {
      return;
    }
    // The prepared record is the transaction's own copy; setting the hash on it is the write.
    final Node node = prepared
        ? current
        : storageEngineWriter.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
    node.setHash(kind == NodeKind.NAMESPACE
        ? node.computeHash(bytes)
        : node.getHash() + delta);
  }

  /**
   * Adapting the structure with a hash for all ancestors only with update.
   *
   * <p>
   * The record at the cursor must store no hash (TXN-909 clause 3): its own hash is derived from its
   * present fields, so the walk starts at its parent and writes no hash on the record itself.
   *
   * @param oldHash the updated record's own hash before the change
   * @throws SirixIOException if an I/O error occurs
   */
  public void adaptHashedWithUpdate(final long oldHash) {
    if (maintainsPerOperation()) {
      switch (hashType) {
        case ROLLING -> rollingUpdate(oldHash);
        case NONE -> {
        }
      }
    }
  }

  protected abstract StructNode getStructuralNode();

  /** A nested removal during a text-merging move leaves link corrections to the outer refresh. */
  protected final boolean isRefreshingOwnHashes() {
    return ownHashRefreshActive;
  }

  /**
   * Binds the owning transaction's count maintenance.
   *
   * @param countMaintenance the transaction's count maintenance
   */
  public void setCountMaintenance(final DescendantCountMaintenance countMaintenance) {
    this.countMaintenance = countMaintenance;
  }

  /**
   * Counts without hashes, insert: the subtree at {@code startNodeKey} joined its parent's chain.
   * Attributes and namespaces are not counted (TXN-901) and report nothing.
   */
  private void countsAdd(final long startNodeKey) {
    final DescendantCountMaintenance counts = countMaintenance;
    if (counts == null || !counts.isEnabled()) {
      return;
    }
    final DataRecord start = storageEngineWriter.getRecord(startNodeKey, IndexType.DOCUMENT, -1);
    if (start instanceof StructNode subtreeRoot) {
      counts.add(storageEngineWriter, subtreeRoot.getParentKey(), subtreeRoot.getDescendantCount() + 1);
    }
  }

  /** Counts without hashes, remove: the subtree at the cursor leaves its parent's chain. */
  private void countsRemove() {
    final DescendantCountMaintenance counts = countMaintenance;
    if (counts == null || !counts.isEnabled()) {
      return;
    }
    final DataRecord start = storageEngineWriter.getRecord(nodeReadOnlyTrx.getNodeKey(), IndexType.DOCUMENT, -1);
    if (start instanceof StructNode subtreeRoot) {
      counts.add(storageEngineWriter, subtreeRoot.getParentKey(), -(subtreeRoot.getDescendantCount() + 1));
    }
  }

  private void persistNode(final Node node) {
    // Ensure the mutated node is stored in the TIL's modified page.
    storageEngineWriter.persistRecord(node, IndexType.DOCUMENT, -1);
  }

  /**
   * Adapt the rolling hash of all ancestors after an in-place value UPDATE. The updated record must
   * store no hash; its own hash is derived from its current fields.
   *
   * <p>
   * CHAINS PER LEVEL, exactly like rollingAdd/rollingRemove: each ancestor's delta is its own CHILD's
   * (old, new) hash pair, so the change scales by PRIME per level (parent by PRIME·Δ, grandparent by
   * PRIME²·Δ, …). The previous code applied the LEAF's (oldHash, newHash) pair to every ancestor —
   * under-propagating at higher levels — so update-adapted ancestor hashes did not equal what an
   * equivalent remove+insert or a fresh recompute produces, weakening the "equal hash ⇒ equal
   * subtree" invariant the hashed diff relies on. (Pre-release, V0: stored hashes are recomputed by
   * this same convention on the next write of each node; the test corpus's expected hashes were
   * updated to the corrected values.)
   *
   * @param oldHash the updated record's own hash before the change
   * @throws SirixIOException if an I/O error occurs
   */
  private void rollingUpdate(final long oldHash) {
    final long newNodeKey = nodeReadOnlyTrx.getNodeKey();
    if (ownHashRefreshActive && ownHashBaselines.containsKey(newNodeKey)) {
      // The open refresh replaces this record's own hash, value included, when it finishes; the
      // record may be detached from its ancestors right now (a text merged while it is moved).
      return;
    }
    final Node newNode = storageEngineWriter.prepareRecordForModification(newNodeKey, IndexType.DOCUMENT, -1);
    long currentKey = newNode.getParentKey();
    long childOldHash = oldHash;
    long childNewHash = newNode.computeHash(bytes);

    // go the path to the root — track position via local key to avoid moveTo allocations
    do {
      final Node node = storageEngineWriter.prepareRecordForModification(currentKey, IndexType.DOCUMENT, -1);
      final long ancestorOldHash = node.getHash();
      final long resultNew = ancestorOldHash - childOldHash * PRIME + childNewHash * PRIME;
      childOldHash = ancestorOldHash;
      childNewHash = resultNew;
      node.setHash(resultNew);
      persistNode(node);
      currentKey = node.getParentKey();
    } while (currentKey >= 0);

    nodeReadOnlyTrx.moveTo(newNodeKey);
  }

  /**
   * The hash a removal takes off the ancestors of the removed record.
   *
   * @param startNode the removed record
   * @param startNodeKey its key
   * @param removedLeaf whether a leaf leaves the document, as opposed to a record that moves
   * @return the hash its ancestors hold for it
   */
  private long hashOfRemovedRecord(final Node startNode, final long startNodeKey, final boolean removedLeaf) {
    if (removedLeaf && ownHashRefreshActive && ownHashBaselines.containsKey(startNodeKey)) {
      // A leaf's hash follows its fields. The open refresh already relinked this one (a text merged
      // away by a move); its ancestors still hold the hash it had when the refresh opened.
      return ownHashBaselines.remove(startNodeKey);
    }
    final long stored = startNode.getHash();
    return stored == 0L
        ? startNode.computeHash(bytes)
        : stored;
  }

  /**
   * Adapting the structure with a rolling hash for all ancestors only with remove.
   */
  private void rollingRemove(final boolean keepStartHash) {
    final Node startNode =
        storageEngineWriter.prepareRecordForModification(nodeReadOnlyTrx.getNodeKey(), IndexType.DOCUMENT, -1);
    final long startNodeKey = startNode.getNodeKey();
    // Capture all needed values from startNode before any subsequent prepareRecordForModification
    // calls, which may return the same write-path singleton and overwrite startNode's fields.
    final long startParentKey = startNode.getParentKey();
    final boolean startNodeIsValue = isValueNode(startNode.getKind());
    final boolean startNodeIsStruct = startNode instanceof StructNode;
    final long startDescendantCount = startNodeIsStruct
        ? ((StructNode) startNode).getDescendantCount()
        : 0;
    long hashToRemove = hashOfRemovedRecord(startNode, startNodeKey, !keepStartHash && startNodeIsValue);
    long hashToAdd = 0;
    long newHash;
    // go the path to the root — track position via local key to avoid moveTo allocations. A moved
    // node keeps its hash, which holds its children's part, and a value record stores no hash at
    // all, so both cases start the walk at the parent.
    long currentKey = keepStartHash || startNodeIsValue
        ? startParentKey
        : startNodeKey;
    do {
      final Node node = storageEngineWriter.prepareRecordForModification(currentKey, IndexType.DOCUMENT, -1);
      if (node.getNodeKey() == startNodeKey) {
        // the hash for the start node is always 0
        newHash = 0L;
      } else if (node.getNodeKey() == startParentKey) {
        // the parent node is just removed
        newHash = node.getHash() - hashToRemove * PRIME;
        hashToRemove = node.getHash();
        if (startNodeIsStruct) {
          setRemoveDescendants(startDescendantCount, node);
        }
      } else {
        // the ancestors are all touched regarding the modification
        newHash = node.getHash() - hashToRemove * PRIME;
        newHash = newHash + hashToAdd * PRIME;
        hashToRemove = node.getHash();
        if (startNodeIsStruct) {
          setRemoveDescendants(startDescendantCount, node);
        }
      }
      node.setHash(newHash);
      persistNode(node);
      hashToAdd = newHash;
      currentKey = node.getParentKey();
    } while (currentKey >= 0);

    nodeReadOnlyTrx.moveTo(startNodeKey);
  }

  /**
   * Set new descendant count of ancestor after a remove-operation.
   *
   * @param startDescendantCount the descendant count of the removed node (pre-captured as local)
   * @param ancestorNode the ancestor node to update (from prepareRecordForModification)
   */
  private void setRemoveDescendants(final long startDescendantCount, final Node ancestorNode) {
    if (ancestorNode instanceof StructNode structAncestor) {
      final long count = structAncestor.getDescendantCount();
      final long updated = count - startDescendantCount - 1;
      if (updated < 0) {
        throw negativeCount(ancestorNode.getNodeKey(), count, updated - count);
      }
      structAncestor.setDescendantCount(updated);
    }
  }

  /**
   * The refusal of a count below zero (TXN-902), raised through the owning transaction's count
   * maintenance so that every refusal, whichever walk carries the counts, marks that transaction
   * rollback-only. The transaction binds its maintenance right after constructing this hashing and
   * again after every reinstantiation, so a hash walk always has one.
   *
   * @param key the container whose count would become negative
   * @param count its stored count
   * @param delta the change asked for
   * @return the failure to throw
   */
  public final IllegalStateException negativeCount(final long key, final long count, final long delta) {
    return countMaintenance.refuseNegative(key, count, delta);
  }

  /**
   * Adapting the structure with a rolling hash for all ancestors only with insert.
   *
   * @throws SirixIOException if an I/O error occurs
   */
  private void rollingAdd(final long startNodeKey) {
    // Position cursor on start node — needed for getStructuralNode().getDescendantCount()
    // and to restore position at end. The caller eliminated the moveTo before adaptForInsert
    // which is the bigger win (adaptForInsert is called unconditionally; rollingAdd only
    // when hashing is enabled).
    nodeReadOnlyTrx.moveTo(startNodeKey);
    // start with hash to add — startNodeKey passed directly
    final Node startNode = storageEngineWriter.prepareRecordForModification(startNodeKey, IndexType.DOCUMENT, -1);
    // Capture all needed values from startNode before any subsequent prepareRecordForModification
    // calls, which may return the same write-path singleton and overwrite startNode's fields.
    final long startParentKey = startNode.getParentKey();
    final NodeKind startNodeKind = startNode.getKind();
    final boolean startIsStruct = startNode instanceof StructNode;
    final long oldDescendantCount = getStructuralNode().getDescendantCount();
    final long descendantCount = oldDescendantCount == 0
        ? 1
        : oldDescendantCount + 1;
    bytes.clear();
    long hashToAdd;
    long newHash;
    long possibleOldHash = 0L;

    long currentKey;
    if (isValueNode(startNodeKind)) {
      hashToAdd = startNode.computeHash(bytes);
      currentKey = startParentKey;
    } else {
      if (startNode.getHash() == 0L) {
        hashToAdd = startNode.computeHash(bytes);
        startNode.setHash(hashToAdd);
        persistNode(startNode);
      } else {
        hashToAdd = startNode.getHash();
      }
      currentKey = startNodeKey;
    }

    // go the path to the root — track position via local key to avoid moveTo allocations
    Node node;
    long nodeParentKey;
    do {
      node = storageEngineWriter.prepareRecordForModification(currentKey, IndexType.DOCUMENT, -1);
      nodeParentKey = node.getParentKey();
      if (node.getNodeKey() == startNodeKey) {
        // first, take the hashcode of the node only
        newHash = hashToAdd;
      } else if (node.getNodeKey() == startParentKey) {
        // at the parent level, just add the node
        final long newMultipliedHash = hashToAdd * PRIME;
        possibleOldHash = node.getHash();
        newHash = possibleOldHash + newMultipliedHash;
        hashToAdd = newHash;
        setAddDescendants(startIsStruct, node, descendantCount);
      } else {
        // at the rest, remove the existing old key for this element and add the new one
        final long oldMultipliedHash = possibleOldHash * PRIME;
        final long newMultipliedHash = hashToAdd * PRIME;
        newHash = node.getHash() - oldMultipliedHash + newMultipliedHash;
        hashToAdd = newHash;
        possibleOldHash = node.getHash();
        setAddDescendants(startIsStruct, node, descendantCount);
      }
      node.setHash(newHash);
      persistNode(node);
      currentKey = nodeParentKey;
    } while (currentKey >= 0);
    nodeReadOnlyTrx.moveTo(startNodeKey);
  }

  /**
   * Whether a record of this kind cannot have children and therefore stores no hash: its hash is its
   * own hash, derived from its present fields on every read (TXN-909 clause 3). The fused JSON object
   * members holding a scalar are such records as well. A hash walk therefore reads the present
   * contribution of such a record and then starts at its parent: a hash written to the record itself
   * would be ignored.
   *
   * @param kind the record kind
   * @return {@code true} if a record of this kind derives its hash from its fields
   */
  public static boolean isValueNode(final NodeKind kind) {
    return kind == NodeKind.STRING_VALUE || kind == NodeKind.BOOLEAN_VALUE || kind == NodeKind.NUMBER_VALUE
        || kind == NodeKind.NULL_VALUE || kind == NodeKind.ATTRIBUTE || kind == NodeKind.TEXT
        || kind == NodeKind.COMMENT || kind == NodeKind.PROCESSING_INSTRUCTION || kind == NodeKind.OBJECT_NAMED_STRING
        || kind == NodeKind.OBJECT_NAMED_NUMBER || kind == NodeKind.OBJECT_NAMED_BOOLEAN
        || kind == NodeKind.OBJECT_NAMED_NULL;
  }

  /**
   * Add a hash and descendant count from a pre-captured start node to the current parent. Values are
   * pre-captured to avoid singleton aliasing — the start node's singleton may be overwritten by
   * prepareRecordForModification for the parent.
   *
   * @param hashToAdd pre-computed hash of the start node
   * @param startIsStruct whether the start node is a StructNode
   * @param startDescendantCount descendant count of the start node (only used if startIsStruct)
   */
  public void addParentHash(final long hashToAdd, final boolean startIsStruct, final long startDescendantCount) {
    switch (hashType) {
      case ROLLING:
        final Node parentNode =
            storageEngineWriter.prepareRecordForModification(nodeReadOnlyTrx.getNodeKey(), IndexType.DOCUMENT, -1);
        final long hash = parentNode.getHash();
        parentNode.setHash(hash + hashToAdd * PRIME);
        if (startIsStruct && parentNode instanceof StructNode parentStruct) {
          parentStruct.setDescendantCount(parentStruct.getDescendantCount() + startDescendantCount + 1);
        }
        persistNode(parentNode);
        break;
      case NONE:
      default:
    }
  }

  /**
   * Add a hash and the descendant count. Called during postorder traversal to compute hashes from
   * leaves to root.
   */
  public void addHashAndDescendantCount() {
    switch (hashType) {
      case ROLLING -> {
        // Setup.
        final Node startNode =
            storageEngineWriter.prepareRecordForModification(nodeReadOnlyTrx.getNodeKey(), IndexType.DOCUMENT, -1);
        final long startNodeKey = startNode.getNodeKey();
        // Capture all needed values from startNode before any subsequent prepareRecordForModification
        // calls, which may return the same write-path singleton and overwrite startNode's fields.
        final boolean startHasParent = startNode.hasParent();
        final long startParentKey = startNode.getParentKey();
        final boolean startIsStruct = startNode instanceof StructNode;
        final long oldDescendantCount = getStructuralNode().getDescendantCount();
        final long descendantCount = oldDescendantCount == 0
            ? 1
            : oldDescendantCount + 1;

        // Set start node's hash.
        // If hash is already set (from child processing), use it as-is.
        // The parent's computeHash() was already added when the first child was processed.
        // If hash is 0 (leaf node), compute it now.
        long hashToAdd = startNode.getHash() == 0L
            ? startNode.computeHash(bytes)
            : startNode.getHash(); // Already includes own data hash from child processing
        Node node =
            storageEngineWriter.prepareRecordForModification(nodeReadOnlyTrx.getNodeKey(), IndexType.DOCUMENT, -1);
        node.setHash(hashToAdd);
        persistNode(node);

        // Set parent node's hash.
        if (startHasParent) {
          nodeReadOnlyTrx.moveTo(startParentKey);
          node = storageEngineWriter.prepareRecordForModification(nodeReadOnlyTrx.getNodeKey(), IndexType.DOCUMENT, -1);
          final long currentNodeHash = node.getHash();
          // If parent's hash is 0, initialize with its own data hash.
          // Otherwise, use existing hash (which already includes parent's data hash).
          long hash = currentNodeHash == 0L
              ? node.computeHash(bytes)
              : currentNodeHash;
          node.setHash(hash + hashToAdd * PRIME);

          setAddDescendants(startIsStruct, node, descendantCount);
          persistNode(node);
        }
        nodeReadOnlyTrx.moveTo(startNodeKey);
      }
      case NONE -> {
      }
    }
  }

  /**
   * Set new descendant count of ancestor after an add-operation.
   *
   * @param startIsStruct whether the start node is a StructNode (pre-captured as local)
   * @param nodeToModify node to modify
   * @param descendantCount the descendantCount to add
   */
  private static void setAddDescendants(final boolean startIsStruct, final Node nodeToModify,
      final long descendantCount) {
    assert nodeToModify != null;
    if (startIsStruct && nodeToModify instanceof StructNode node) {
      final long oldDescendantCount = node.getDescendantCount();
      node.setDescendantCount(oldDescendantCount + descendantCount);
    }
  }

  /**
   * Returns the shared bytes buffer used for hash computation. Exposed for callers that need to
   * pre-compute hashes before traversal.
   */
  public BytesOut<?> getBytes() {
    return bytes;
  }

  public boolean isBulkInsert() {
    return bulkInsert;
  }

}
