package io.sirix.access.trx.node.json;

import io.sirix.access.trx.node.HashType;
import io.sirix.api.StorageEngineWriter;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.PostOrderAxis;
import io.sirix.index.IndexType;
import io.sirix.index.name.NameHash;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.StructNode;
import org.jspecify.annotations.Nullable;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import static io.sirix.access.trx.node.AbstractNodeHashing.isNamedValueNode;
import static io.sirix.access.trx.node.AbstractNodeHashing.isValueNode;

/**
 * Writer-local hash/count maintenance for a structural mutation. Capture only changed boundary
 * records and their ancestors before changing links, then propagate their final contributions.
 * ROLLING never reads the unchanged child prefix. Scratch storage is reused between mutations.
 */
final class JsonHashingMutation {
  private static final long PRIME = 77081L;
  private static final int WIDTH = 9;
  private static final int KEY = 0;
  private static final int OLD_PARENT = 1;
  private static final int OLD_BASE = 2;
  private static final int OLD_HASH = 3;
  private static final int OLD_COUNT = 4;
  private static final int HASH_DELTA = 5;
  private static final int COUNT_DELTA = 6;
  private static final int NEW_PARENT = 7;
  private static final int PENDING = 8;
  /**
   * An entry of {@link #open}: the key of a container first, then the hashes and records its visited
   * children add.
   */
  private static final int OPEN_WIDTH = 3;
  private static final int OPEN_HASHES = 1;
  private static final int OPEN_COUNT = 2;

  private final StorageEngineWriter writer;
  private final InternalJsonNodeReadOnlyTrx cursor;
  private final HashType hashType;
  private final BytesOut<?> bytes;
  /** The owning hash maintenance, which refuses a negative count for the transaction (TXN-902). */
  private final JsonNodeHashing hashing;
  private final Long2IntOpenHashMap offsets = new Long2IntOpenHashMap(16);
  private final LongArrayList states = new LongArrayList(16 * WIDTH);
  private final LongArrayList ready = new LongArrayList(16);
  /**
   * Made by the first subtree: most transactions store none, and each commit makes a new one of
   * these.
   */
  private @Nullable LongArrayList open;

  JsonHashingMutation(final StorageEngineWriter writer, final InternalJsonNodeReadOnlyTrx cursor,
      final HashType hashType, final BytesOut<?> bytes, final JsonNodeHashing hashing) {
    this.hashing = hashing;
    this.writer = writer;
    this.cursor = cursor;
    this.hashType = hashType;
    this.bytes = bytes;
    offsets.defaultReturnValue(-1);
  }

  boolean begin() {
    if (hashType == HashType.NONE) {
      return false;
    }
    // A large earlier move may have grown the map. Clearing its entire backing array on
    // every subsequent scalar insert would make those inserts scale with that old move.
    for (int offset = 0; offset < states.size(); offset += WIDTH) {
      offsets.remove(states.getLong(offset + KEY));
    }
    states.clear();
    ready.clear();
    return true;
  }

  void capturePath(long key) {
    while (key >= 0 && !offsets.containsKey(key)) {
      final StructNode node = writer.getRecord(key, IndexType.DOCUMENT, -1);
      final long parent = node.getParentKey();
      final long hash = node.getHash();
      final long ownHash = isValueNode(node.getKind()) || key == 0 && node.getFirstChildKey() == -1 && hash == 0
          ? hash
          : node.computeHash(bytes);
      final int offset = states.size();
      offsets.put(key, offset);
      states.add(key);
      states.add(parent);
      states.add(ownHash);
      states.add(hash);
      states.add(node.getDescendantCount());
      states.add(0);
      states.add(0);
      states.add(-1);
      states.add(0);
      key = parent;
    }
  }

  /**
   * Captures a record that leaves its parent, and its path. What its parent holds for it includes its
   * name part, which the finish can no longer read from a removed record. The neighbours and
   * ancestors keep their names, so their captures leave the part out on both sides (TXN-909 clause 8).
   * Call it before any other capture can reach the record.
   *
   * @param key the record
   */
  void captureLeaving(final long key) {
    capturePath(key);
    final StructNode node = writer.getRecord(key, IndexType.DOCUMENT, -1);
    if (isNamedValueNode(node.getKind())) {
      final int offset = offsets.get(key) + OLD_HASH;
      states.set(offset, states.getLong(offset) + NameHash.partOf(writer, node));
    }
  }

  /**
   * Replaces the name part in the own hash of a captured record that got another name.
   *
   * @param key the renamed record
   * @param formerPart its name part before the rename
   * @param presentPart its name part now
   */
  void replaceNamePart(final long key, final long formerPart, final long presentPart) {
    // The finish adds what the own hash is now minus this base.
    final int offset = offsets.get(key) + OLD_BASE;
    states.set(offset, states.getLong(offset) + formerPart - presentPart);
  }

  void captureNeighborhood(final long key) {
    final StructNode node = writer.getRecord(key, IndexType.DOCUMENT, -1);
    final long right = node.getRightSiblingKey();
    final long first = node.getFirstChildKey();
    captureLeaving(key);
    capturePath(right);
    // Moving to first child changes the former first child's left link.
    capturePath(first);
  }

  void capturePathChanges(final long key) {
    final long saved = cursor.getNodeKey();
    cursor.moveTo(key);
    final var axis = new DescendantAxis(cursor, IncludeSelf.YES);
    while (axis.hasNext()) {
      final long descendant = axis.nextLong();
      if (cursor.getKind() == NodeKind.ARRAY) {
        capturePath(descendant);
      }
    }
    cursor.moveTo(saved);
  }

  void addNewLeaf(final long key) {
    recompute(key);
    addNewContribution(key);
  }

  /**
   * Stores the hash and the count of every container of a new subtree and hands the root's to its
   * parent. The walk visits children before their parent and carries what they contribute, one entry
   * per nesting level, so no record is read a second time (TXN-709).
   *
   * @param key the root of the new subtree
   * @param containerStored runs after each stored container, while no record of a page is held; it
   *        may write pages out
   */
  void addNewSubtree(final long key, final Runnable containerStored) {
    final long saved = cursor.getNodeKey();
    if (saved != key) {
      cursor.moveTo(key);
    }
    final long parent = cursor.getParentKey();
    LongArrayList containers = open;
    if (containers == null) {
      containers = new LongArrayList(16 * OPEN_WIDTH);
      open = containers;
    }
    containers.clear();
    if (cursor.hasFirstChild()) {
      final var axis = new PostOrderAxis(cursor, IncludeSelf.YES);
      while (axis.hasNext()) {
        addToParent(axis.nextLong(), containers, containerStored);
      }
    } else {
      // Primitive forests are common: do not allocate one axis/iterator per appended value.
      addToParent(key, containers, containerStored);
    }
    contribute(parent, containers.getLong(OPEN_HASHES), containers.getLong(OPEN_COUNT));
    if (cursor.getNodeKey() != saved) {
      cursor.moveTo(saved);
    }
  }

  /**
   * Stores the record under the cursor if it is a container and adds it to its parent's open entry.
   */
  private void addToParent(final long key, final LongArrayList containers, final Runnable containerStored) {
    final long parent = cursor.getParentKey();
    final long hash;
    long count = 0;
    if (isValueNode(cursor.getKind())) {
      hash = cursor.getHash();
    } else {
      long childHashes = 0;
      final int last = containers.size() - OPEN_WIDTH;
      if (last >= 0 && containers.getLong(last) == key) {
        childHashes = containers.getLong(last + OPEN_HASHES);
        count = containers.getLong(last + OPEN_COUNT);
        containers.size(last);
      }
      final StructNode node = writer.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
      node.setDescendantCount(count);
      hash = node.computeHash(bytes) + NameHash.partOf(writer, node) + childHashes * PRIME;
      node.setHash(hash);
      writer.persistRecord(node, IndexType.DOCUMENT, -1);
      containerStored.run();
      // The record may have moved inside its page, or its page out of memory: bind the cursor anew.
      cursor.moveTo(key);
    }
    final int top = containers.size() - OPEN_WIDTH;
    if (top >= 0 && containers.getLong(top) == parent) {
      containers.set(top + OPEN_HASHES, containers.getLong(top + OPEN_HASHES) + hash);
      containers.set(top + OPEN_COUNT, containers.getLong(top + OPEN_COUNT) + count + 1);
    } else {
      containers.add(parent);
      containers.add(hash);
      containers.add(count + 1);
    }
  }

  private void addNewContribution(final long key) {
    final StructNode node = writer.getRecord(key, IndexType.DOCUMENT, -1);
    contribute(node.getParentKey(), hashOf(node), node.getDescendantCount() + 1);
  }

  /** The whole hash of a stored record: one without children does not know its name part. */
  private long hashOf(final StructNode node) {
    return isNamedValueNode(node.getKind())
        ? node.getHash() + NameHash.partOf(writer, node)
        : node.getHash();
  }

  private void contribute(final long parent, final long hash, final long count) {
    final int offset = offsets.get(parent);
    if (offset >= 0) {
      states.set(offset + HASH_DELTA, states.getLong(offset + HASH_DELTA) + hash);
      states.set(offset + COUNT_DELTA, states.getLong(offset + COUNT_DELTA) + count);
    }
  }

  /** Finish in final-tree postorder, including changes of a boundary record's parent. */
  void finish() {
    for (int offset = 0; offset < states.size(); offset += WIDTH) {
      contribute(states.getLong(offset + OLD_PARENT), -states.getLong(offset + OLD_HASH),
          -states.getLong(offset + OLD_COUNT) - 1);
      final var record = writer.getRecord(states.getLong(offset + KEY), IndexType.DOCUMENT, -1);
      if (record instanceof StructNode node) {
        final long parent = node.getParentKey();
        states.set(offset + NEW_PARENT, parent);
        final int parentOffset = offsets.get(parent);
        if (parentOffset >= 0) {
          states.set(parentOffset + PENDING, states.getLong(parentOffset + PENDING) + 1);
        }
      }
    }
    for (int offset = 0; offset < states.size(); offset += WIDTH) {
      if (states.getLong(offset + PENDING) == 0) {
        ready.add(offset);
      }
    }
    int completed = 0;
    while (!ready.isEmpty()) {
      final int offset = (int) ready.removeLong(ready.size() - 1);
      completed++;
      final long key = states.getLong(offset + KEY);
      final var record = writer.getRecord(key, IndexType.DOCUMENT, -1);
      if (!(record instanceof StructNode original)) {
        continue;
      }
      final long descendants = states.getLong(offset + OLD_COUNT) + states.getLong(offset + COUNT_DELTA);
      if (descendants < 0) {
        throw hashing.negativeCount(key, states.getLong(offset + OLD_COUNT), states.getLong(offset + COUNT_DELTA));
      }
      final long hash = finishedHash(offset, key, original, descendants);
      final long parent = states.getLong(offset + NEW_PARENT);
      contribute(parent, hash, descendants + 1);
      releaseParent(parent);
    }
    if (completed != offsets.size()) {
      throw new IllegalStateException("Cyclic structural hash dependencies");
    }
  }

  /** The hash of a finished boundary record; a container's is stored with its descendant count. */
  private long finishedHash(final int offset, final long key, final StructNode original, final long descendants) {
    if (isValueNode(original.getKind())) {
      // The two captures differ by the name part of a record that left its parent or got a new name.
      return original.computeHash(bytes) + states.getLong(offset + OLD_HASH) - states.getLong(offset + OLD_BASE);
    }
    final StructNode node = writer.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
    node.setDescendantCount(descendants);
    final long hash = states.getLong(offset + OLD_HASH) - states.getLong(offset + OLD_BASE)
        + states.getLong(offset + HASH_DELTA) * PRIME + node.computeHash(bytes);
    node.setHash(hash);
    writer.persistRecord(node, IndexType.DOCUMENT, -1);
    return hash;
  }

  /** One child of a captured parent is finished; the parent is ready after its last one. */
  private void releaseParent(final long parent) {
    final int parentOffset = offsets.get(parent);
    if (parentOffset >= 0) {
      final long pending = states.getLong(parentOffset + PENDING) - 1;
      states.set(parentOffset + PENDING, pending);
      if (pending == 0) {
        ready.add(parentOffset);
      }
    }
  }

  /** Rebuild one new node after its children. */
  private void recompute(final long key) {
    final StructNode original = writer.getRecord(key, IndexType.DOCUMENT, -1);
    if (isValueNode(original.getKind())) {
      return;
    }
    long child = original.getFirstChildKey();
    long descendants = 0;
    long aggregate = 0;
    while (child >= 0) {
      final StructNode node = writer.getRecord(child, IndexType.DOCUMENT, -1);
      descendants += node.getDescendantCount() + 1;
      aggregate += hashOf(node) * PRIME;
      child = node.getRightSiblingKey();
    }
    final StructNode node = writer.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
    node.setDescendantCount(descendants);
    node.setHash(node.computeHash(bytes) + NameHash.partOf(writer, node) + aggregate);
    writer.persistRecord(node, IndexType.DOCUMENT, -1);
  }
}
