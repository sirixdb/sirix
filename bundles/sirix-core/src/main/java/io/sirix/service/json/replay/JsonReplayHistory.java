package io.sirix.service.json.replay;

import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.index.IndexType;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import org.jspecify.annotations.Nullable;

import java.util.Arrays;

/** Imports exact authoritative node-history events, including histories of deleted identities. */
public final class JsonReplayHistory {
  private JsonReplayHistory() {}

  public static void importChanges(final JsonNodeReadOnlyTrx source, final StorageEngineWriter target,
      final JsonReplayManifest manifest) {
    if (!((InternalResourceSession<?, ?>) source.getResourceSession()).storesNodeHistory()) {
      return;
    }
    final int offset = manifest.targetRevision() - manifest.destinationRevision();
    try (final var base = source.getResourceSession().beginNodeReadOnlyTrx(manifest.baseRevision());
        final var earlier = offset == 0
            ? null
            : new JsonReplayEarlierStates(source, offset + 1)) {
      final var oldReader = base.getStorageEngineReader();
      final var newReader = source.getStorageEngineReader();
      final var oldRoot = oldReader.getActualRevisionRootPage();
      final var newRoot = newReader.getActualRevisionRootPage();
      new JsonReplayPageWalk(oldReader, newReader, IndexType.RECORD_TO_REVISIONS, 0, (key, oldExists, newExists) -> {
        if (key == 0) {
          return;
        }
        final RevisionReferencesNode old = oldExists
            ? history(oldReader, key)
            : null;
        final RevisionReferencesNode current = newExists
            ? history(newReader, key)
            : null;
        if (current == null) {
          if (old != null && target.getRecord(key, IndexType.RECORD_TO_REVISIONS, 0) != null) {
            target.removeRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
          }
          return;
        }
        if (old != null && Arrays.equals(old.getRevisions(), current.getRevisions())) {
          return;
        }
        // A copy of every revision numbers them as its source does.
        final int[] mapped = earlier == null
            ? current.getRevisions().clone()
            : earlier.map(key, current.getRevisions());
        if (mapped != null) {
          target.persistRecord(new RevisionReferencesNode(key, mapped), IndexType.RECORD_TO_REVISIONS, 0);
        } else if (target.getRecord(key, IndexType.RECORD_TO_REVISIONS, 0) != null) {
          target.removeRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
        }
      }).read(oldRoot.getIndirectRecordToRevisionsIndexPageReference(),
          oldRoot.getCurrentMaxLevelOfRecordToRevisionsIndexIndirectPages(),
          newRoot.getIndirectRecordToRevisionsIndexPageReference(),
          newRoot.getCurrentMaxLevelOfRecordToRevisionsIndexIndirectPages());
      target.getActualRevisionRootPage()
            .setMaxNodeKeyInRecordToRevisionsIndex(newRoot.getMaxNodeKeyInRecordToRevisionsIndex());
    }
  }

  private static @Nullable RevisionReferencesNode history(final StorageEngineReader reader, final long key) {
    final DataRecord record = reader.getRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
    if (record == null) {
      return null;
    }
    if (!(record instanceof RevisionReferencesNode history)) {
      throw new IllegalStateException("Invalid history record for identity " + key);
    }
    return history;
  }
}
