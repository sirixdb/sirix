package io.sirix.budget;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.counts.CountModel;
import io.sirix.io.StorageType;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.PageKind;
import io.sirix.service.json.serialize.DiffReadSerializer;
import io.sirix.service.json.serialize.DiffReadWork;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-309 clauses 1 and 2 for revisions whose page tries differ in height: the computed source
 * reads in proportion to the change, both when the document outgrows its trie and when a revert
 * makes it fit the smaller one again. Work is counted in record reads, never in time.
 */
@Isolated
@Verifies("REST-309")
@Verifies("REST-308")
final class DiffReadTrieHeightWorkBudgetTest {

  /**
   * The histories: how many records lie in the untouched subtree, and how many together with those
   * removed again before the measured edit. Only the first allocates too few to outgrow its trie.
   */
  private static final int[][] HISTORIES =
      {{100, 500}, {100, Constants.NDP_NODE_COUNT - 24}, {900, Constants.NDP_NODE_COUNT - 24}};

  private static final int APPENDED = 40;

  @TempDir
  Path directory;

  private record Work(long reads, long hiddenReads, long checks, JsonObject body) {
  }

  private record Keys(long branch, long tail) {
  }

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void aPairOfDifferentTrieHeightsReadsInProportionToTheChange(final StorageType storage) {
    assertReadsFollowTheChange(storage, VersioningType.SLIDING_SNAPSHOT);
  }

  /**
   * The same under the opt-in chunk-framed body, where a removed record is known only once its part
   * of the page is expanded. Only a page of one full image is expanded in part.
   */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void aPairOfDifferentTrieHeightsReadsTheSameUnderTheChunkFramedBody(final StorageType storage) {
    final boolean previous = ChunkedBodyConfig.setEnabledForTesting(true);
    final int previousTarget = ChunkedBodyConfig.setTargetChunkBytesForTesting(256);
    try {
      final long written = PageKind.chunkedBodiesWritten();
      assertReadsFollowTheChange(storage, VersioningType.FULL);
      assertTrue(PageKind.chunkedBodiesWritten() > written,
          "no record page was written chunk-framed, so this case would prove nothing");
    } finally {
      ChunkedBodyConfig.setTargetChunkBytesForTesting(previousTarget);
      ChunkedBodyConfig.setEnabledForTesting(previous);
    }
  }

  private void assertReadsFollowTheChange(final StorageType storage, final VersioningType versioning) {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      for (final CountModel.Settings settings : CountModel.Settings.values()) {
        final long[] baseline = new long[2];
        for (int history = 0; history < HISTORIES.length; history++) {
          final String resource = settings.name() + history;
          database.createResource(ResourceConfiguration.newBuilder(resource)
                                                       .hashType(settings.hashKind)
                                                       .descendantCounts(settings.counts)
                                                       .storageType(storage)
                                                       .versioningApproach(versioning)
                                                       .storeDiffs(false)
                                                       .build());
          try (var session = database.beginResourceSession(resource)) {
            final Keys keys = revisions(session, HISTORIES[history][0], HISTORIES[history][1]);
            assertEquals(history > 0, height(session, 2) < height(session, 3),
                "the appended records must need a taller trie in all but the first history");
            assertEquals(height(session, 2), height(session, 4), "the revert must bring the smaller trie back");
            final int[][] pairs = {{2, 3}, {3, 4}};
            for (int pair = 0; pair < pairs.length; pair++) {
              final Work work = read(session, pairs[pair][0], pairs[pair][1], keys);
              final String message = resource + " " + pairs[pair][0] + ".." + pairs[pair][1];
              final JsonObject diff = work.body.getAsJsonObject("diff");
              assertEquals(APPENDED, diff.get("totalChanges").getAsInt(), message);
              assertEquals(APPENDED, diff.getAsJsonObject("totalChangeCounts")
                                         .get(pair == 0
                                             ? "inserted"
                                             : "deleted")
                                         .getAsInt(),
                  message);
              assertEquals(0, work.hiddenReads, message + ": the unchanged subtree must not be read");
              // E entries at depth 2 below the document node; K the child lists of the document node and
              // the root array; P those of the root array, whose children changed; M the document node, the
              // root array and its children. No C, because the counts are stored.
              final long children = 2 + 2 + APPENDED;
              final long bound = 8 * (APPENDED * (2 + 1) + (2 + children) + children + (2 + 2 + APPENDED)) + 16;
              assertTrue(work.reads <= bound, message + ": " + work.reads + " record reads, allowed " + bound);
              // The request looks for its cancellation once for each page reference and each leaf it
              // compares: here those of one inner page and three leaves, and a few times beside them.
              final long comparisons = Constants.INP_REFERENCE_COUNT + 3 + 16;
              assertTrue(work.checks <= comparisons,
                  message + ": " + work.checks + " page comparisons, allowed " + comparisons);
              if (history == 0) {
                baseline[pair] = work.reads;
              } else {
                assertEquals(baseline[pair], work.reads,
                    message + ": neither the trie's growth nor the unchanged subtree may cost a read");
              }
            }
          }
        }
      }
    }
  }

  /**
   * r1 {@code [[0 × hidden], 0, [0 × rest]]}, r2 without the last array, r3 with {@code APPENDED}
   * numbers behind the tail, r4 a revert to r2.
   */
  private static Keys revisions(final JsonResourceSession session, final int hidden, final int allocated) {
    final String json = "[[0" + ",0".repeat(hidden - 1) + "],0,[0" + ",0".repeat(allocated - hidden - 1) + "]]";
    try (var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
      writer.commit();
      assertTrue(writer.moveToDocumentRoot());
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      final long branch = writer.getNodeKey();
      assertTrue(writer.moveToRightSibling());
      final long tail = writer.getNodeKey();
      assertTrue(writer.moveToRightSibling());
      writer.remove();
      writer.commit();
      assertTrue(writer.moveTo(tail));
      for (int value = 0; value < APPENDED; value++) {
        writer.insertNumberValueAsRightSibling(value);
      }
      writer.commit();
      writer.revertTo(2);
      writer.commit();
      return new Keys(branch, tail);
    }
  }

  private static int height(final JsonResourceSession session, final int revision) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      return reader.getStorageEngineReader()
                   .getActualRevisionRootPage()
                   .getCurrentMaxLevelOfDocumentIndexIndirectPages();
    }
  }

  private static Work read(final JsonResourceSession session, final int oldRevision, final int newRevision,
      final Keys keys) {
    final long[] reads = new long[3];
    final var observer = new DiffReadWork.Observer() {
      @Override
      public void recordRead(final long key) {
        reads[0]++;
        if (key > keys.branch && key < keys.tail) {
          reads[1]++;
        }
      }
    };
    final var output = new ByteArrayOutputStream();
    // The pages come from the file and not from the writer's cache, first for the lookup of one node.
    Databases.getGlobalBufferManager().clearAllCaches();
    try (var before = session.beginNodeReadOnlyTrx(oldRevision);
        var after = session.beginNodeReadOnlyTrx(newRevision)) {
      assertTrue(before.moveTo(keys.tail) && after.moveTo(keys.tail));
      new DiffReadSerializer(before, after, "db", session.getResourceConfig().getName(), 0, false, -1, false, -1, false,
          3, 5000, 8, false, output, new DiffReadWork(() -> {
            reads[2]++;
            return false;
          }, observer)).serialize();
    }
    return new Work(reads[0], reads[1], reads[2],
        JsonParser.parseString(output.toString(StandardCharsets.UTF_8)).getAsJsonObject());
  }
}
