package io.sirix.service.json.replay;

import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathNode;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.StructNode;
import org.jspecify.annotations.Nullable;

import java.util.Arrays;
import java.util.Objects;
import it.unimi.dsi.fastutil.ints.Int2ObjectSortedMap;
import it.unimi.dsi.fastutil.ints.IntIterator;
import it.unimi.dsi.fastutil.ints.IntRBTreeSet;

import static java.util.Objects.requireNonNull;

/**
 * What a committed revision changes against the one before it, visited by ascending key and never
 * collected (FMT-702). Pages that both revisions share are skipped with everything below them.
 */
public final class JsonRevisionChanges {

  /** Receives one change; the record is {@code null} when the revision removed it. */
  @FunctionalInterface
  public interface Visitor<T> {
    void visit(long key, @Nullable T record);
  }

  /** Receives a changed node history. */
  @FunctionalInterface
  public interface HistoryVisitor {
    /**
     * @param key the node key
     * @param before the revisions stored for the node before; empty if there were none
     * @param after the revisions stored for it now, or {@code null} when the entry was removed
     */
    void visit(long key, int[] before, int @Nullable [] after);
  }

  private static final int[] NO_REVISIONS = new int[0];

  private final JsonNodeReadOnlyTrx before;
  private final JsonNodeReadOnlyTrx after;
  private final boolean complete;

  /**
   * @param before a cursor over the revision before
   * @param after a cursor over the revision
   * @param complete whether every record of the revision is visited, as if none existed before
   */
  public JsonRevisionChanges(final JsonNodeReadOnlyTrx before, final JsonNodeReadOnlyTrx after,
      final boolean complete) {
    this.before = requireNonNull(before);
    this.after = requireNonNull(after);
    this.complete = complete;
  }

  /** Visit the added, changed and removed nodes. */
  public void nodes(final Visitor<JsonReplayRecord> visitor) {
    requireNonNull(visitor);
    final var oldReader = before.getStorageEngineReader();
    final var newReader = after.getStorageEngineReader();
    final var oldRoot = oldReader.getActualRevisionRootPage();
    final var newRoot = newReader.getActualRevisionRootPage();
    new JsonReplayPageWalk(oldReader, newReader, IndexType.DOCUMENT, -1, (key, oldExists, newExists) -> {
      final JsonReplayRecord old = !complete && oldExists && before.moveTo(key)
          ? JsonReplayRecord.capture(before)
          : null;
      final JsonReplayRecord current = newExists && after.moveTo(key)
          ? JsonReplayRecord.capture(after)
          : null;
      if (!Objects.equals(old, current)) {
        visitor.visit(key, current);
      }
    }).read(oldRoot.getIndirectDocumentIndexPageReference(), oldRoot.getCurrentMaxLevelOfDocumentIndexIndirectPages(),
        newRoot.getIndirectDocumentIndexPageReference(), newRoot.getCurrentMaxLevelOfDocumentIndexIndirectPages());
  }

  /** Visit the added, changed and removed classes of the path summary; statistics are no change. */
  public void paths(final Visitor<JsonReplayPathRecord> visitor) {
    requireNonNull(visitor);
    final var oldReader = before.getStorageEngineReader();
    final var newReader = after.getStorageEngineReader();
    final var oldPage = oldReader.getPathSummaryPage(oldReader.getActualRevisionRootPage());
    final var newPage = newReader.getPathSummaryPage(newReader.getActualRevisionRootPage());
    new JsonReplayPageWalk(oldReader, newReader, IndexType.PATH_SUMMARY, 0, (key, oldExists, newExists) -> {
      final JsonReplayPathRecord old = !complete && oldExists
          ? path(oldReader, key)
          : null;
      final JsonReplayPathRecord current = newExists
          ? path(newReader, key)
          : null;
      if (!Objects.equals(old, current)) {
        visitor.visit(key, current);
      }
    }).read(oldPage.getIndirectPageReference(0), oldPage.getCurrentMaxLevelOfIndirectPages(0),
        newPage.getIndirectPageReference(0), newPage.getCurrentMaxLevelOfIndirectPages(0));
  }

  /** Visit the changed node histories of a resource that stores them. */
  public void histories(final HistoryVisitor visitor) {
    requireNonNull(visitor);
    final var oldReader = before.getStorageEngineReader();
    final var newReader = after.getStorageEngineReader();
    final var oldRoot = oldReader.getActualRevisionRootPage();
    final var newRoot = newReader.getActualRevisionRootPage();
    new JsonReplayPageWalk(oldReader, newReader, IndexType.RECORD_TO_REVISIONS, 0, (key, oldExists, newExists) -> {
      final int[] old = !complete && oldExists
          ? history(oldReader, key)
          : null;
      final int[] current = newExists
          ? history(newReader, key)
          : null;
      if (!Arrays.equals(old, current)) {
        visitor.visit(key, old == null
            ? NO_REVISIONS
            : old, current);
      }
    }).read(oldRoot.getIndirectRecordToRevisionsIndexPageReference(),
        oldRoot.getCurrentMaxLevelOfRecordToRevisionsIndexIndirectPages(),
        newRoot.getIndirectRecordToRevisionsIndexPageReference(),
        newRoot.getCurrentMaxLevelOfRecordToRevisionsIndexIndirectPages());
  }

  /**
   * Visit the names whose entry stays without a node that carries them, and those that did (FMT-503).
   */
  public void keptNames(final Visitor<String> visitor) {
    requireNonNull(visitor);
    final var oldReader = before.getStorageEngineReader();
    final var newReader = after.getStorageEngineReader();
    final var oldRoot = oldReader.getActualRevisionRootPage();
    final var newRoot = newReader.getActualRevisionRootPage();
    if (oldRoot.getNamePageReference().getKey() == newRoot.getNamePageReference().getKey()) {
      return;
    }
    final Int2ObjectSortedMap<String> old = oldReader.getNamePage(oldRoot).keptJsonNames(oldReader);
    final Int2ObjectSortedMap<String> current = newReader.getNamePage(newRoot).keptJsonNames(newReader);
    final var keys = new IntRBTreeSet(old.keySet());
    keys.addAll(current.keySet());
    for (final IntIterator iterator = keys.iterator(); iterator.hasNext();) {
      final int key = iterator.nextInt();
      final String name = current.get(key);
      if (!Objects.equals(old.get(key), name)) {
        visitor.visit(key, name);
      }
    }
  }

  private static int @Nullable [] history(final StorageEngineReader reader, final long key) {
    final DataRecord record = reader.getRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
    return record instanceof final RevisionReferencesNode references
        ? references.getRevisions()
        : null;
  }

  private static @Nullable JsonReplayPathRecord path(final StorageEngineReader reader, final long key) {
    final DataRecord record = reader.getRecord(key, IndexType.PATH_SUMMARY, 0);
    if (record == null) {
      return null;
    }
    final var node = (StructNode) record;
    if (node instanceof final PathNode path) {
      return new JsonReplayPathRecord(key, path.getPathKind(), JsonReplayPaths.name(reader, path).getLocalName(),
          path.getLocalNameKey(), path.getParentKey(), path.getLeftSiblingKey(), path.getRightSiblingKey(),
          path.getFirstChildKey(), path.getLastChildKey(), path.getChildCount(), path.getDescendantCount(),
          path.getLevel(), path.getReferences(), path.isNameRepeated(), path.getPreviousRevisionNumber(),
          path.getLastModifiedRevisionNumber());
    }
    return new JsonReplayPathRecord(key, NodeKind.JSON_DOCUMENT, null, -1, -1, -1, -1, node.getFirstChildKey(),
        node.getLastChildKey(), node.getChildCount(), node.getDescendantCount(), 0, 0, false, -1, -1);
  }
}
