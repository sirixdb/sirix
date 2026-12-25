package io.sirix.service.json.serialize;

import io.sirix.api.StorageEngineReader;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import io.sirix.page.IndirectPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageLayout;
import io.sirix.page.PageReference;
import io.sirix.settings.Constants;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.lang.foreign.MemorySegment;


/**
 * Order-covering evidence for the computed source (REST-308). Compare the immutable document tries,
 * then compare records on differing leaves. Shared page addresses and fragment chains cover the
 * stored structural links and payload, not just the commutative ROLLING sum. Compare only differing
 * page images and position on changed or unresolved slots.
 */
final class DiffReadPageCandidates {
  /** The page loads REST-310 counts for reaching one record page: its trie path and its fragments. */
  private static final int PAGES_PER_RECORD = 16;

  private final StorageEngineReader oldStorage;
  private final StorageEngineReader newStorage;
  private final DiffReadWork work;
  private final DiffReadAllowance allowance;
  private final LongArrayList dirty = new LongArrayList();
  private final DiffReadValues values = new DiffReadValues();

  private DiffReadPageCandidates(final StorageEngineReader oldStorage, final StorageEngineReader newStorage,
      final DiffReadWork work, final DiffReadAllowance allowance) {
    this.oldStorage = oldStorage;
    this.newStorage = newStorage;
    this.work = work;
    this.allowance = allowance;
  }

  /**
   * Returns the resolved candidates of the whole document, or {@code null} when the pages give no
   * evidence or the scope is cheaper to compare.
   *
   * @param nodeId the scope root, 0 for the whole document
   * @param childRange whether the request selects a child range: its records outside the range must
   *        not be read (REST-309 clause 6), and the evidence would read those that changed
   */
  static DiffReadCandidates tryBuild(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader,
      final DiffReadWork work, final long nodeId, final boolean oldSide, final boolean childRange,
      final boolean withCounts) {
    final StorageEngineReader oldStorage = oldReader.getStorageEngineReader();
    final StorageEngineReader newStorage = newReader.getStorageEngineReader();
    final var oldRoot = oldStorage.getActualRevisionRootPage();
    final var newRoot = newStorage.getActualRevisionRootPage();
    final int height = oldRoot.getCurrentMaxLevelOfDocumentIndexIndirectPages();
    if (height != newRoot.getCurrentMaxLevelOfDocumentIndexIndirectPages()) {
      return null;
    }
    final boolean namesSame = sameReference(oldRoot.getNamePageReference(), newRoot.getNamePageReference());
    if (sameReference(oldRoot.getIndirectDocumentIndexPageReference(),
        newRoot.getIndirectDocumentIndexPageReference())) {
      return namesSame
          ? new DiffReadCandidates()
          : null;
    }
    final boolean subtree = nodeId != 0;
    if (childRange || subtree && !withCounts) {
      return null;
    }
    // The evidence covers the whole document. Many changes elsewhere must not cost a subtree scope
    // more than comparing it does.
    final DiffReadAllowance allowance = subtree
        ? new DiffReadAllowance(records(oldSide
            ? oldReader
            : newReader, nodeId, work) / 2)
        : DiffReadAllowance.unlimited();
    final DiffReadPageCandidates comparison = new DiffReadPageCandidates(oldStorage, newStorage, work, allowance);
    if (!comparison.changedLeaves(oldRoot.getIndirectDocumentIndexPageReference(),
        newRoot.getIndirectDocumentIndexPageReference(), height, 0)) {
      return null;
    }
    if (comparison.dirty.isEmpty()) {
      return namesSame
          ? new DiffReadCandidates()
          : null;
    }
    final LongArrayList keys =
        comparison.dirtyKeys(oldReader.getRevisionNumber(), newReader.getRevisionNumber(), namesSame);
    if (keys.isEmpty()) {
      return new DiffReadCandidates();
    }
    if (!allowance.spend(2L * keys.size())) {
      return null;
    }
    final DiffReadCandidates candidates = comparison.changedRecords(oldReader, newReader, keys);
    return candidates.resolve(oldReader, newReader, work, allowance)
        ? candidates
        : null;
  }

  /** The number of records of one subtree, from its stored descendant count. */
  private static long records(final JsonNodeReadOnlyTrx reader, final long key, final DiffReadWork work) {
    work.position(key, reader);
    // A missing key is refused where the scope is resolved.
    return reader.moveTo(key) && DiffReadTree.container(reader.getKind())
        ? reader.getDescendantCount() + 1
        : 0;
  }

  private boolean changedLeaves(final PageReference before, final PageReference after, final int height,
      final long prefix) {
    work.check();
    if (sameReference(before, after)) {
      return true;
    }
    if (!durable(before) || !durable(after)) {
      return false;
    }
    if (height == 0) {
      dirty.add(prefix);
      return allowance.spend(2);
    }
    final IndirectPage oldPage = before == null
        ? null
        : oldStorage.dereferenceIndirectPageReference(before);
    final IndirectPage newPage = after == null
        ? null
        : newStorage.dereferenceIndirectPageReference(after);
    work.pageLoads(2);
    for (int i = 0; i < Constants.INP_REFERENCE_COUNT; i++) {
      final PageReference oldChild = oldPage == null
          ? null
          : oldPage.referenceAt(i);
      final PageReference newChild = newPage == null
          ? null
          : newPage.referenceAt(i);
      if (!changedLeaves(oldChild, newChild, height - 1, (prefix << Constants.INP_REFERENCE_COUNT_EXPONENT) | i)) {
        return false;
      }
    }
    return true;
  }

  private static boolean durable(final PageReference ref) {
    return ref == null || ref.getKey() >= 0;
  }

  private static boolean sameReference(final PageReference left, final PageReference right) {
    if (left == null || right == null) {
      return left == right;
    }
    return left.getKey() >= 0 && left.getKey() == right.getKey()
        && left.getPageFragments().equals(right.getPageFragments());
  }

  /** Compare pinned page images before spending a single cursor read on unchanged slots. */
  private LongArrayList dirtyKeys(final int oldRevision, final int newRevision, final boolean namesSame) {
    final LongArrayList keys = new LongArrayList();
    final IndexLogKey oldKey = new IndexLogKey(IndexType.DOCUMENT, 0, 0, oldRevision);
    final IndexLogKey newKey = new IndexLogKey(IndexType.DOCUMENT, 0, 0, newRevision);
    try (var oldGuard = oldStorage.preserveRecordPageGuard(); var newGuard = newStorage.preserveRecordPageGuard()) {
      for (int i = 0; i < dirty.size(); i++) {
        work.check();
        final long pageKey = dirty.getLong(i);
        final long base = pageKey << Constants.NDP_NODE_COUNT_EXPONENT;
        final KeyValueLeafPage before = leaf(oldStorage, oldKey.setRecordPageKey(pageKey));
        final KeyValueLeafPage after = leaf(newStorage, newKey.setRecordPageKey(pageKey));
        work.pageLoads(2 * PAGES_PER_RECORD);
        for (int word = 0; word < Constants.NDP_NODE_COUNT / Long.SIZE; word++) {
          final long previous = before == null
              ? 0
              : before.logicalSlotBitmapWord(word);
          final long current = after == null
              ? 0
              : after.logicalSlotBitmapWord(word);
          long union = previous | current;
          while (union != 0) {
            final int bit = Long.numberOfTrailingZeros(union);
            union &= union - 1;
            final int slot = word * Long.SIZE + bit;
            final long mask = 1L << bit;
            final boolean oldPresent = (previous & mask) != 0;
            final boolean newPresent = (current & mask) != 0;
            if (oldPresent && newPresent && identicalSlot(before, after, slot, namesSame)) {
              continue;
            }
            // Tombstones are absent from both endpoint trees regardless of their bytes.
            final boolean oldLive = oldPresent && before.getSlotNodeKindId(slot) != NodeKind.DELETE.getId();
            final boolean newLive = newPresent && after.getSlotNodeKindId(slot) != NodeKind.DELETE.getId();
            if (oldLive || newLive) {
              keys.add(base + slot);
            }
          }
        }
      }
    }
    return keys;
  }

  private static KeyValueLeafPage leaf(final StorageEngineReader reader, final IndexLogKey key) {
    final var result = reader.getRecordPage(key);
    if (result == null) {
      return null;
    }
    return (KeyValueLeafPage) result.page();
  }

  private static boolean identicalSlot(final KeyValueLeafPage before, final KeyValueLeafPage after, final int slot,
      final boolean namesSame) {
    // Overflow and legacy shapes lack a complete inline image. Strings may
    // depend on a page's compression dictionary, so raw bytes alone do not
    // prove their values. Named records also need immutable name-page identity.
    if (!before.isSlotSet(slot) || !after.isSlotSet(slot)) {
      return false;
    }
    final int kindId = before.getSlotNodeKindId(slot);
    if (kindId <= 0 || kindId != after.getSlotNodeKindId(slot)) {
      return false;
    }
    final NodeKind kind = NodeKind.getKind((byte) kindId);
    if (kind == NodeKind.STRING_VALUE || kind == NodeKind.OBJECT_NAMED_STRING
        || (!namesSame && kind.isFusedAnyNamed())) {
      return false;
    }
    before.ensureChunkFor(slot);
    after.ensureChunkFor(slot);
    final MemorySegment oldPage = before.getSlottedPage();
    final MemorySegment newPage = after.getSlottedPage();
    final int length = PageLayout.getDirDataLength(oldPage, slot);
    if (length <= 0 || length != PageLayout.getDirDataLength(newPage, slot)) {
      return false;
    }
    final long oldOffset = PageLayout.HEAP_START + (long) PageLayout.getDirHeapOffset(oldPage, slot);
    final long newOffset = PageLayout.HEAP_START + (long) PageLayout.getDirHeapOffset(newPage, slot);
    // Range mismatch avoids allocating MemorySegment slices for each slot.
    return MemorySegment.mismatch(oldPage, oldOffset, oldOffset + length, newPage, newOffset, newOffset + length) == -1;
  }

  private DiffReadCandidates changedRecords(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader,
      final LongArrayList keys) {
    final DiffReadCandidates candidates = new DiffReadCandidates();
    final long oldMax = oldReader.getMaxNodeKey();
    final long newMax = newReader.getMaxNodeKey();
    for (int i = 0; i < keys.size(); i++) {
      final long key = keys.getLong(i);
      final boolean oldExists = seek(oldReader, key, oldMax);
      final boolean newExists = seek(newReader, key, newMax);
      if (oldExists != newExists) {
        candidates.structural(key);
      } else if (oldExists) {
        final NodeKind kind = oldReader.getKind();
        if (kind != newReader.getKind() || oldReader.getParentKey() != newReader.getParentKey()
            || oldReader.getLeftSiblingKey() != newReader.getLeftSiblingKey()
            || oldReader.getRightSiblingKey() != newReader.getRightSiblingKey()) {
          candidates.structural(key);
        }
        if (oldReader.getFirstChildKey() != newReader.getFirstChildKey()) {
          candidates.childListChanged(key);
        }
        if (values.changed(kind, oldReader, newReader)) {
          candidates.updated(key);
        }
      }
    }
    return candidates;
  }

  private boolean seek(final JsonNodeReadOnlyTrx reader, final long key, final long maxKey) {
    if (key > maxKey) {
      return false;
    }
    work.position(key, reader);
    return reader.moveTo(key);
  }

}
