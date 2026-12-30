package io.sirix.access.trx.node.json;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.IndexType;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.service.json.replay.JsonIdentityDeltaReader;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.sirix.access.trx.node.json.JsonIdentityImportTest.assertSnapshot;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Isolated
@Verifies("TXN-406")
final class JsonIdentityHistoryTest {
  @TempDir
  Path directory;

  static Stream<Arguments> configurations() {
    return JsonIdentityImportTest.configurations();
  }

  @ParameterizedTest
  @MethodSource("configurations")
  void coldHistoryPreservesExactSourceEventsAndSuffixBoundary(final VersioningType versioning, final HashType hash,
      final boolean dewey) {
    final Path sourcePath = directory.resolve("source");
    try (final var database = JsonIdentityImportTest.create(sourcePath, versioning, hash, dewey);
        final var source = database.beginResourceSession("resource");
        final var writer = source.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"x\":1},0]"), JsonNodeTrx.Commit.NO);
      writer.moveTo(1);
      writer.insertStringValueAsLastChild("transient");
      writer.remove();
      writer.commit();
      writer.moveTo(3);
      writer.setNumberValue(2);
      writer.setNumberValue(3);
      writer.commit();
      writer.moveTo(2);
      writer.remove();
      writer.commit();
      writer.revertTo(1);
      writer.commit();
      writer.moveTo(3);
      writer.setObjectKeyName("renamed");
      writer.commit();
      writer.commit();
    }
    for (final int start : new int[] {1, 3, 4}) {
      final Path targetPath = directory.resolve("target-" + start);
      try (final var sourceDb = Databases.openJsonDatabase(sourcePath);
          final var targetDb = JsonIdentityImportTest.create(targetPath, versioning, hash, dewey);
          final var source = sourceDb.beginResourceSession("resource");
          final var target = targetDb.beginResourceSession("resource");
          final var writer = target.beginNodeTrx()) {
        for (int revision = start; revision <= source.getMostRecentRevisionNumber(); revision++) {
          final int destination = revision - start + 1;
          try (final var reader = source.beginNodeReadOnlyTrx(revision)) {
            if (revision == start) {
              ((InternalJsonNodeTrx) writer).importRevision(JsonIdentityDeltaReader.snapshot(reader, 1), reader);
            } else {
              try (final var base = source.beginNodeReadOnlyTrx(revision - 1)) {
                ((InternalJsonNodeTrx) writer).importRevision(
                    JsonIdentityDeltaReader.between(base, reader, destination), reader);
              }
            }
          }
        }
      }
      Databases.clearGlobalCaches();
      try (final var sourceDb = Databases.openJsonDatabase(sourcePath);
          final var targetDb = Databases.openJsonDatabase(targetPath);
          final var source = sourceDb.beginResourceSession("resource");
          final var target = targetDb.beginResourceSession("resource")) {
        for (int revision = start; revision <= source.getMostRecentRevisionNumber(); revision++) {
          try (final var original = source.beginNodeReadOnlyTrx(revision);
              final var copied = target.beginNodeReadOnlyTrx(revision - start + 1)) {
            assertSnapshot(original, copied, start - 1);
            assertHistories(original, copied, start);
          }
        }
      }
    }
  }

  private static void assertHistories(final JsonNodeReadOnlyTrx original, final JsonNodeReadOnlyTrx copied,
      final int start) {
    final var source = original.getStorageEngineReader();
    final var target = copied.getStorageEngineReader();
    final long frontier = source.getActualRevisionRootPage().getMaxNodeKeyInRecordToRevisionsIndex();
    assertEquals(frontier, target.getActualRevisionRootPage().getMaxNodeKeyInRecordToRevisionsIndex());
    // This fixture intentionally has a tiny bounded frontier. Production must enumerate pages.
    assertTrue(frontier < 100);
    for (long key = 1; key <= frontier; key++) {
      final RevisionReferencesNode expected = source.getRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
      final RevisionReferencesNode actual = target.getRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
      if (expected == null) {
        assertNull(actual, "unexpected history for identity " + key);
        continue;
      }
      final int[] events = copiedEntry(original, key, expected.getRevisions(), start);
      if (events.length == 0) {
        assertNull(actual, "history of identity " + key + " for a node no copied revision holds");
      } else {
        assertNotNull(actual, "missing history for identity " + key);
        assertArrayEquals(events, actual.getRevisions(), "history for identity " + key);
      }
    }
  }

  /**
   * The entry TXN-406 asks for, found by a walk over the copied source revisions: the first one that
   * holds the node; the first one that shows the state last written before the copy, unless a copied
   * write came first; and every copied write. Empty when none of them holds the node. A node written
   * in copied commits only keeps the entry of the source, also when one commit created and removed it
   * (VER-207).
   */
  private static int[] copiedEntry(final JsonNodeReadOnlyTrx original, final long key, final int[] entry,
      final int start) {
    final int[] older = Arrays.stream(entry).filter(revision -> revision < start).toArray();
    final int[] written = Arrays.stream(entry).filter(revision -> revision >= start).toArray();
    int held = 0;
    int shown = 0;
    for (int revision = start; revision <= original.getRevisionNumber(); revision++) {
      try (final var at = original.getResourceSession().beginNodeReadOnlyTrx(revision)) {
        if (held == 0 && at.moveTo(key)) {
          held = revision;
        }
        final RevisionReferencesNode then =
            at.getStorageEngineReader().getRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
        if (shown == 0 && older.length > 0 && then != null && Arrays.equals(older, then.getRevisions())
            && (written.length == 0 || revision < written[0])) {
          shown = revision;
        }
      }
    }
    return held == 0 && older.length > 0
        ? new int[0]
        : IntStream.concat(IntStream.of(older.length > 0
            ? held
            : 0, shown), Arrays.stream(written))
                   .filter(revision -> revision != 0)
                   .map(revision -> revision - start + 1)
                   .distinct()
                   .sorted()
                   .toArray();
  }
}
