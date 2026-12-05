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
 * page images and position on changed or unresolved slots. A dense comparison with no shared page
 * evidence can use the endpoint traversal instead.
 */
final class DiffReadPageCandidates {
  private final StorageEngineReader oldStorage;
  private final StorageEngineReader newStorage;
  private final DiffReadWork work;
  private final LongArrayList dirty = new LongArrayList();
  private boolean sharedPageEvidence;
  private final DiffReadValues values = new DiffReadValues();

  private DiffReadPageCandidates(final StorageEngineReader oldStorage, final StorageEngineReader newStorage,
      final DiffReadWork work) {
    this.oldStorage = oldStorage;
    this.newStorage = newStorage;
    this.work = work;
  }

  static DiffReadCandidates tryBuild(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader,
      final DiffReadWork work, final boolean wholeDocument, final boolean withCounts) {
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
    if (!wholeDocument) {
      return null;
    }
    final DiffReadPageCandidates comparison = new DiffReadPageCandidates(oldStorage, newStorage, work);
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
    // The sparse path performs a candidate comparison and one ancestor
    // closure. Prefer a direct traversal for dense changes. Without counts,
    // the maximum key is only an upper bound; all candidates below are real
    // or conservatively unresolved endpoint records, not arbitrary empty slots.
    final long oldSize = withCounts
        ? documentSize(oldReader, work)
        : oldReader.getMaxNodeKey() + 1;
    final long newSize = withCounts
        ? documentSize(newReader, work)
        : newReader.getMaxNodeKey() + 1;
    if (!comparison.sharedPageEvidence && (long) keys.size() > Math.min(oldSize, newSize) / 4) {
      return null;
    }
    return comparison.changedRecords(oldReader, newReader, keys);
  }

  private static long documentSize(final JsonNodeReadOnlyTrx reader, final DiffReadWork work) {
    work.position(0, reader);
    reader.moveToDocumentRoot();
    final long first = reader.getFirstChildKey();
    if (first < 0) {
      return 1;
    }
    work.position(first, reader);
    if (!reader.moveTo(first)) {
      throw new IllegalStateException("Missing root in committed document");
    }
    return reader.getDescendantCount() + 2;
  }

  private boolean changedLeaves(final PageReference before, final PageReference after, final int height,
      final long prefix) {
    work.check();
    if (sameReference(before, after)) {
      sharedPageEvidence |= before != null;
      return true;
    }
    if (!durable(before) || !durable(after)) {
      return false;
    }
    if (height == 0) {
      dirty.add(prefix);
      return true;
    }
    final IndirectPage oldPage = before == null
        ? null
        : oldStorage.dereferenceIndirectPageReference(before);
    final IndirectPage newPage = after == null
        ? null
        : newStorage.dereferenceIndirectPageReference(after);
    if (before != null && oldPage == null || after != null && newPage == null) {
      return false;
    }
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
    if (kind == null || kind == NodeKind.STRING_VALUE || kind == NodeKind.OBJECT_NAMED_STRING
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
