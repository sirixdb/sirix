package io.sirix.service.json.serialize;

import io.sirix.access.trx.node.HashType;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import io.sirix.page.IndirectPage;
import io.sirix.page.PageReference;
import io.sirix.settings.Constants;
import it.unimi.dsi.fastutil.longs.LongArrayList;


/**
 * Order-covering evidence for the computed source (REST-308). Compare the immutable document tries,
 * then compare records on differing leaves. Shared page addresses and fragment chains cover the
 * stored structural links and payload, not just the commutative ROLLING sum. The bounded sparse
 * path avoids a document comparison when only a few pages changed; all other requests use the
 * endpoint traversal.
 */
final class DiffReadPageCandidates {
  private static final int MAX_DIRTY_PAGES = 64;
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
      final DiffReadWork work) {
    // This sparse-page optimization is only used for whole-document reads
    // with exact stored sizes. A narrow/range scope never walks unrelated pages.
    if (newReader.getResourceSession().getResourceConfig().hashType != HashType.ROLLING) {
      return null;
    }
    final StorageEngineReader oldStorage = oldReader.getStorageEngineReader();
    final StorageEngineReader newStorage = newReader.getStorageEngineReader();
    final var oldRoot = oldStorage.getActualRevisionRootPage();
    final var newRoot = newStorage.getActualRevisionRootPage();
    final int height = oldRoot.getCurrentMaxLevelOfDocumentIndexIndirectPages();
    if (height != newRoot.getCurrentMaxLevelOfDocumentIndexIndirectPages()) {
      return null;
    }
    final DiffReadPageCandidates comparison = new DiffReadPageCandidates(oldStorage, newStorage, work);
    if (!comparison.changedLeaves(oldRoot.getIndirectDocumentIndexPageReference(),
        newRoot.getIndirectDocumentIndexPageReference(), height, 0)) {
      return null;
    }
    if (comparison.dirty.isEmpty()) {
      return new DiffReadCandidates();
    }
    final long oldSize = documentSize(oldReader, work);
    final long newSize = documentSize(newReader, work);
    // Bound the cursor work of comparing the dirty slots by a fraction of
    // ordinary endpoint traversal even when key allocation is sparse.
    if ((long) comparison.dirty.size() * Constants.INP_REFERENCE_COUNT > Math.min(oldSize, newSize) / 4) {
      return null;
    }
    return comparison.changedRecords(oldReader, newReader);
  }

  private static long documentSize(final JsonNodeReadOnlyTrx reader, final DiffReadWork work) {
    work.position(0);
    reader.moveToDocumentRoot();
    final long first = reader.getFirstChildKey();
    if (first < 0) {
      return 1;
    }
    work.position(first);
    if (!reader.moveTo(first)) {
      throw new IllegalStateException("Missing root in committed document");
    }
    return reader.getDescendantCount() + 2;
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
      if (dirty.size() == MAX_DIRTY_PAGES) {
        return false;
      }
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

  private DiffReadCandidates changedRecords(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader) {
    final DiffReadCandidates candidates = new DiffReadCandidates();
    final long maxKey = Math.max(oldReader.getMaxNodeKey(), newReader.getMaxNodeKey());
    final long oldMax = oldReader.getMaxNodeKey();
    final long newMax = newReader.getMaxNodeKey();
    for (int i = 0; i < dirty.size(); i++) {
      final long base = dirty.getLong(i) << Constants.INP_REFERENCE_COUNT_EXPONENT;
      final int slots = (int) (Math.min(Constants.INP_REFERENCE_COUNT - 1L, maxKey - base) + 1);
      for (int slot = 0; slot < slots; slot++) {
        final long key = base + slot;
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
    }
    return candidates;
  }

  private boolean seek(final JsonNodeReadOnlyTrx reader, final long key, final long maxKey) {
    if (key > maxKey) {
      return false;
    }
    work.position(key);
    return reader.moveTo(key);
  }

}
