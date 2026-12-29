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
import io.sirix.page.row.RowComparison;
import io.sirix.page.row.RowPage;
import io.sirix.settings.Constants;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;


/**
 * Order-covering evidence for the computed source (REST-308). Compare the immutable document tries,
 * then compare records on differing leaves. Shared page addresses and fragment chains cover the
 * stored structural links and payload, not just the commutative ROLLING sum. Compare only differing
 * page images and position on changed or unresolved slots.
 */
final class DiffReadPageCandidates {
  private final RowComparison rows = new RowComparison();
  private final StorageEngineReader oldStorage;
  private final StorageEngineReader newStorage;
  private final DiffReadWork work;
  private final LongArrayList dirty = new LongArrayList();
  private final DiffReadValues values = new DiffReadValues();

  private DiffReadPageCandidates(final StorageEngineReader oldStorage, final StorageEngineReader newStorage,
      final DiffReadWork work) {
    this.oldStorage = oldStorage;
    this.newStorage = newStorage;
    this.work = work;
  }

  static DiffReadCandidates tryBuild(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader,
      final DiffReadWork work, final boolean wholeDocument) {
    final StorageEngineReader oldStorage = oldReader.getStorageEngineReader();
    final StorageEngineReader newStorage = newReader.getStorageEngineReader();
    final var oldRoot = oldStorage.getActualRevisionRootPage();
    final var newRoot = newStorage.getActualRevisionRootPage();
    final int oldHeight = oldRoot.getCurrentMaxLevelOfDocumentIndexIndirectPages();
    final int newHeight = newRoot.getCurrentMaxLevelOfDocumentIndexIndirectPages();
    final boolean namesSame = sameReference(oldRoot.getNamePageReference(), newRoot.getNamePageReference());
    if (sameReference(oldRoot.getIndirectDocumentIndexPageReference(),
        newRoot.getIndirectDocumentIndexPageReference())) {
      return namesSame
          ? new DiffReadCandidates()
          : null;
    }
    if (!wholeDocument) {
      return null;
    }
    final DiffReadPageCandidates comparison = new DiffReadPageCandidates(oldStorage, newStorage, work);
    if (!comparison.changedLeaves(oldRoot.getIndirectDocumentIndexPageReference(), oldHeight,
        newRoot.getIndirectDocumentIndexPageReference(), newHeight, 0)) {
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
    return comparison.changedRecords(oldReader, newReader, keys);
  }

  /**
   * Collects the leaves on which two tries differ. A trie that outgrew its height has its former root
   * as the first child of the new one, so the lower trie is compared with the first child of each
   * extra level and has nothing at the others.
   */
  private boolean changedLeaves(final PageReference before, final int oldHeight, final PageReference after,
      final int newHeight, final long prefix) {
    work.check();
    if (sameReference(before, after)) {
      return true;
    }
    if (!durable(before) || !durable(after)) {
      return false;
    }
    final int height = Math.max(oldHeight, newHeight);
    if (height == 0) {
      dirty.add(prefix);
      return true;
    }
    final boolean descendOld = oldHeight == height;
    final boolean descendNew = newHeight == height;
    final IndirectPage oldPage = before == null || !descendOld
        ? null
        : oldStorage.dereferenceIndirectPageReference(before);
    final IndirectPage newPage = after == null || !descendNew
        ? null
        : newStorage.dereferenceIndirectPageReference(after);
    for (int i = 0; i < Constants.INP_REFERENCE_COUNT; i++) {
      final boolean oldBelow = !descendOld && i == 0;
      final boolean newBelow = !descendNew && i == 0;
      final PageReference oldChild = oldBelow
          ? before
          : oldPage == null
              ? null
              : oldPage.referenceAt(i);
      final PageReference newChild = newBelow
          ? after
          : newPage == null
              ? null
              : newPage.referenceAt(i);
      if (!changedLeaves(oldChild, oldBelow
          ? oldHeight
          : height - 1, newChild,
          newBelow
              ? newHeight
              : height - 1,
          (prefix << Constants.INP_REFERENCE_COUNT_EXPONENT) | i)) {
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
            final boolean oldLive = oldPresent && !isTombstone(before, slot);
            final boolean newLive = newPresent && !isTombstone(after, slot);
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

  /**
   * A removed record is stored in serialized form: the slot directory names no kind for it, its first
   * byte does. A live record close to the largest inline size can be stored in that form as well.
   */
  private static boolean isTombstone(final KeyValueLeafPage page, final int slot) {
    if (page.getSlotNodeKindId(slot) != 0 || !page.isSlotSet(slot)) {
      return false;
    }
    page.ensureChunkFor(slot);
    final MemorySegment stored = page.getSlottedPage();
    return stored.get(ValueLayout.JAVA_BYTE,
        PageLayout.HEAP_START + (long) PageLayout.getDirHeapOffset(stored, slot)) == NodeKind.DELETE.getId();
  }

  private boolean identicalSlot(final KeyValueLeafPage before, final KeyValueLeafPage after, final int slot,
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
    if (!namesSame && kind.isFusedAnyNamed()) {
      return false;
    }
    final RowPage oldRows = rowsOf(before, slot);
    final RowPage newRows = rowsOf(after, slot);
    if (oldRows != null && newRows != null) {
      // Rows have their texts as they are, so these prove a string too.
      return rows.isSame(oldRows, newRows, slot);
    }
    final MemorySegment oldPage = oldRows == null
        ? slotsOf(before, slot)
        : null;
    final MemorySegment newPage = newRows == null
        ? slotsOf(after, slot)
        : null;
    if (oldRows != null) {
      return newPage != null && rows.isSame(oldRows, newPage, slot);
    }
    if (newRows != null) {
      return oldPage != null && rows.isSame(newRows, oldPage, slot);
    }
    if (oldPage == null || newPage == null || kind == NodeKind.STRING_VALUE || kind == NodeKind.OBJECT_NAMED_STRING) {
      return false;
    }
    final int length = PageLayout.getDirDataLength(oldPage, slot);
    if (length <= 0 || length != PageLayout.getDirDataLength(newPage, slot)) {
      return false;
    }
    final long oldOffset = PageLayout.HEAP_START + (long) PageLayout.getDirHeapOffset(oldPage, slot);
    final long newOffset = PageLayout.HEAP_START + (long) PageLayout.getDirHeapOffset(newPage, slot);
    // Range mismatch avoids allocating MemorySegment slices for each slot.
    return MemorySegment.mismatch(oldPage, oldOffset, oldOffset + length, newPage, newOffset, newOffset + length) == -1;
  }

  /** The rows of a page if one of them has the slot. */
  private static @Nullable RowPage rowsOf(final KeyValueLeafPage page, final int slot) {
    final RowPage found = page.rows();
    return found != null && found.covers(slot)
        ? found
        : null;
  }

  /** The slotted page that has a slot that no row has, which can be a fragment beside the rows. */
  private static @Nullable MemorySegment slotsOf(final KeyValueLeafPage page, final int slot) {
    final KeyValueLeafPage slotted = page.rows() == null
        ? page
        : page.slottedRest();
    if (slotted == null || !slotted.isSlotSet(slot)) {
      return null;
    }
    slotted.ensureChunkFor(slot);
    return slotted.getSlottedPage();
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
