/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service.json.replay;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSeam;
import io.sirix.counts.CountSteps;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongSets;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JAPI-112's clause on engine code that can work without a count: the JSON replay validators MUST
 * decide whether counts exist from {@code hasDescendantCounts()} rather than from {@code hashKind},
 * MUST still check counts where they exist (also with hashing off, the 1.0 default) and MUST NOT
 * call the refusing {@code getDescendantCount()} where they do not.
 *
 * <p>
 * Written from {@code spec/JAPI-java-api.md} alone, before the implementation (CONV-103); planned
 * at descendant-count step 2 ({@link CountSteps#COUNTS}). The replay mechanics follow
 * {@link JsonReplayTransitionValidatorTest}.
 */
final class DescendantCountReplayValidatorConformanceTest {

  @TempDir
  Path directory;

  /** The settings pairs that matter here: counts with hashing off, and no counts. */
  enum Pair {
    COUNTS_WITHOUT_HASHES(true), NO_COUNTS(false);

    final boolean counts;

    Pair(final boolean counts) {
      this.counts = counts;
    }
  }

  private static Database<JsonResourceSession> create(final Path path, final boolean counts) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    database.createResource(CountSeam.builder("resource", counts)
                                     .storageType(StorageType.FILE_CHANNEL)
                                     .hashKind(HashType.NONE)
                                     .useDeweyIDs(false)
                                     .build());
    return database;
  }

  @ParameterizedTest
  @EnumSource(Pair.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "JAPI-112")
  @DisplayName("JAPI-112: replay validators check counts where they exist and never call the refusing getter otherwise")
  void validatorsAreGatedOnTheAccessor(final Pair pair) {
    try (final Database<JsonResourceSession> sourceDb = create(directory.resolve("source"), pair.counts);
        final Database<JsonResourceSession> targetDb = create(directory.resolve("target"), pair.counts);
        final JsonResourceSession source = sourceDb.beginResourceSession("resource");
        final JsonResourceSession target = targetDb.beginResourceSession("resource")) {
      try (final JsonNodeTrx writer = source.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[[1,2],{\"a\":[3]}]"), JsonNodeTrx.Commit.NO);
        writer.commit();
        writer.moveTo(2);
        writer.insertNumberValueAsFirstChild(0);
        writer.commit();
      }
      try (final var first = source.beginNodeReadOnlyTrx(1);
          final var second = source.beginNodeReadOnlyTrx(2);
          final JsonNodeTrx writer = target.beginNodeTrx()) {
        final InternalJsonNodeTrx importer = (InternalJsonNodeTrx) writer;
        importer.importRevision(JsonIdentityDeltaReader.snapshot(first, 1), first);
        final JsonIdentityDelta valid = JsonIdentityDeltaReader.between(first, second, 2);
        if (pair.counts) {
          // A replay record whose stored count disagrees with its subtree must be refused.
          final var records = new Long2ObjectOpenHashMap<>(JsonIdentityDeltaReader.snapshot(second, 1).puts());
          final JsonReplayRecord root = requireNonNull(records.get(1));
          records.put(1L,
              new JsonReplayRecord(root.key(), root.kind(), root.parent(), root.left(), root.right(), root.firstChild(),
                  root.lastChild(), root.childCount(), root.descendantCount() + 1, root.pathKey(), root.nameKey(),
                  root.previousRevision(), root.lastModifiedRevision(), root.hash(), root.deweyID(), root.name(),
                  root.stringValue(), root.numberValue(), root.booleanValue()));
          final JsonIdentityDelta wrong = new JsonIdentityDelta(valid.manifest(), records, LongSets.emptySet());
          assertThrows(IllegalStateException.class, () -> importer.importRevision(wrong, second),
              "with counts on and hashing off, the validators MUST still check counts");
          assertEquals(1, target.getMostRecentRevisionNumber());
        }
        assertDoesNotThrow(() -> JsonReplayGraphValidator.validate(writer),
            "the graph validator must not call the refusing getter on a resource without counts");
        assertDoesNotThrow(() -> importer.importRevision(valid, second),
            "the transition validator must not call the refusing getter on a resource without counts");
        assertEquals(2, target.getMostRecentRevisionNumber());
        assertDoesNotThrow(() -> JsonReplayGraphValidator.validate(writer));
      }
    }
  }
}
